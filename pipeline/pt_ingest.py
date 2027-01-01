#!/usr/bin/env python3
"""pt_ingest.py —— 把 pt_fetch 下好的本地文件装进库（上传 → 登记 → NFO → 送扫）。

为什么要单独一个脚本
-------------------
PT 取回来的文件在**本机**，不是 HTTP 直链，走不了 gha_next3 那套「给 runner 一个 URL」
的路径。本机就是控制面，自己跑 slot1/2/3/5 的上传会话，所以整条链可以本地闭环：

    pt_fetch → pt_ingest(upload→register) → nfo → scan

纪律（都来自项目既有铁律）
--------------------------
1. 上传会话**只用本机 slot**；远程节点的 session 从子进程环境里摘掉（双 IP = 废号）。
2. 登记只走 `pc_register.py`（唯一出口），不自己 INSERT。
3. 送扫只打**集条目（叶子）**，不刷 Series（会枚举季目录造重复条目）。
4. 装完必须读回（206）才算成功，不能只看登记返回。

用法
----
    python3 pt_ingest.py --file /opt/pt/x.mkv \
        --folder "TV/国漫/遮天 (2023) {tmdb=224839}/Season 01" \
        --name "遮天 S01E193 - 2160p.mp4" --apply
"""
import argparse
import json
import os
import re
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
RUNNER = "/opt/embytg-runner"
sys.path.insert(0, HERE)
sys.path.insert(0, RUNNER)

import best_pick as BP                                          # noqa: E402
import ingest_quota as Q                                        # noqa: E402
import quality_gate as QG                                       # noqa: E402  (E562 唯一判档口径)
import read_verify as RV                                        # noqa: E402
import replace_movie_from_source as R                           # noqa: E402
from movie_layout import canonical_movie_folder

# 存储频道**不写死**：走 embytg_conf.store_channel()（env → scale.json → config 三级回退）。
# 写死一个 id 就是「加频道要改三个文件」的老毛病（E106）。
try:
    import embytg_conf as _C
    STORE_CH = _C.store_channel() or 4413117262
except Exception:                                              # noqa: BLE001
    STORE_CH = 4413117262
MOUNT = "/opt/embytg/mnt/embytg"   # 注意：不是 /mnt/embytg（rclone 挂在这里）


def probe(path):
    r = subprocess.run(["ffprobe", "-v", "error", "-show_entries",
                        "format=duration,size,bit_rate",
                        "-show_entries", "stream=width,height",
                        "-of", "json", path], capture_output=True, text=True)
    try:
        d = json.loads(r.stdout)
    except Exception:                                          # noqa: BLE001
        return {}
    st = (d.get("streams") or [{}])[0]
    fm = d.get("format") or {}
    dur = float(fm.get("duration") or 0)
    size = float(fm.get("size") or 0)
    br = float(fm.get("bit_rate") or 0) or (size * 8 / dur if dur else 0)
    return {"dur": dur, "size": size, "mbps": br / 1e6,
            "width": int(st.get("width") or 0), "height": int(st.get("height") or 0)}


def quality_gate(info):
    """按 `best_pick.FLOOR` 判：低于地板线不入库（与 HTTP 源同一口径）。

    E562（2026-12-13）：档位**必须**委托 `quality_gate.tier_canon`。旧实现自己手抄了
    一套 `w>=3000 or h>=2000` 的映射：没有 1440p 档、也不换边判竖屏 ——
    2560x1440 被折成 1080p（地板 1.5，比 1440p 该有的 2.0 松一档，2.0Mbps 的 1440p
    会被当「达标 1080p」放进来），而 1080x1920 竖屏 1080p 被判成 2160p（地板 3.0，
    2.5Mbps 的正常竖屏片被误杀）。库内实测两种形状分别 12 行 / 16 行。
    """
    w = int(info.get("width") or 0)
    h = int(info.get("height") or 0)
    tier = QG.tier_canon(w, h)
    floor = float(BP.FLOOR.get(tier, 0) or 0)
    mbps = float(info.get("mbps") or 0)
    return mbps >= floor, "%s %.2f Mbps（地板 %.1f）" % (tier, mbps, floor)


def _leased_slots():
    """本机当前被**任何**在途上传/车道持有的 slot（读 cred_leases，只读）。

    2026-12-10 01:0x 事故：`_pick_upload_slot()` 只按实测吞吐挑最快的号，不看租约，
    结果挑了 lane 正在用的 slot2 → pc_upload 的凭据闸门放行（同机同号），
    300 秒后续约时发现 acct 租约已归另一个进程 → `SESSION_LEASE_LOST` 自杀，
    2.84GB 的 PT 上传白跑 5 分钟、manifest 只落了 1 片。
    号只有 4 个（1/2/3/5），lane 优先，PT 补集必须自己避开在途租约。
    """
    import slot_lease as SL
    now = time.time()
    busy = {}
    try:
        c = SL.conn()
        try:
            for key, slot, owner, exp in c.execute(
                    "select key, slot, owner, expires from cred_leases"):
                if float(exp or 0) > now:
                    busy.setdefault(int(slot or 0), []).append(str(owner or ""))
        finally:
            c.close()
    except Exception as e:                                      # noqa: BLE001
        print("  读租约失败（按全忙处理）：%s" % e, flush=True)
        return None
    return busy


def _pick_free_slot(cands, busy):
    """按优先级返回第一个没被租用的 slot；全忙返回 0（纯函数，便于回归）。"""
    if busy is None:
        return 0
    for s in cands:
        if int(s) not in busy:
            return int(s)
    return 0


def _slot_candidates():
    """本机 slot 的尝试顺序：首选仍是实测最快的那个，其余按编号补齐。"""
    first = int(R._pick_upload_slot() or 0)
    local, _remote = R._upload_slot_for_this_machine()
    order = [first] if first else []
    for s in sorted(int(x) for x in local):
        if s not in order:
            order.append(s)
    return order


def upload(path, name, slot=None):
    import tg_common as Y
    env = os.environ.copy()
    for k, v in Y.load_env().items():
        env.setdefault(k, v)
    if slot is None:
        busy = _leased_slots()
        slot = _pick_free_slot(_slot_candidates(), busy)
        if not slot:
            raise SystemExit("NO_FREE_SLOT：本机 slot %s 都在在途租约里（lane 优先），等下一轮"
                             % sorted((busy or {}).keys()))
    _local, remote = R._upload_slot_for_this_machine()
    for n in remote:
        env.pop("TG_SESSION_STRING_%d" % n, None)
    import faststart_upload
    cmd = [sys.executable, os.path.join(RUNNER, "pc_upload.py"), path,
           "--name", name, "--session-slot", str(slot),
           "--store-ch", str(STORE_CH)]
    print("  上传 slot=%d → %s" % (slot, name), flush=True)
    r = faststart_upload.run_pc_upload(cmd, path, cwd=RUNNER, capture_output=True, text=True, env=env)
    if r.returncode != 0:
        print((r.stdout or "")[-500:], (r.stderr or "")[-300:], flush=True)
        raise SystemExit("上传失败 rc=%d" % r.returncode)
    man = None
    for line in (r.stdout or "").splitlines():
        if line.startswith("MANIFEST="):
            man = line.split("=", 1)[1].strip()
    if not man or not os.path.exists(man):
        raise SystemExit("没拿到 manifest")
    with open(man, encoding="utf-8") as f:
        mf = json.load(f)
    parts = [{"part_no": int(p["part_no"]),
              "channel_id": int(p.get("channel_id") or STORE_CH),
              "message_id": int(p["message_id"]),
              "plain_size": int(p["plain_size"])} for p in mf["parts"]]
    return parts


def lib_quality_name(name, width, height):
    """库内文件名的画质词按 ffprobe 实测分辨率校正。

    源站/种子名会写错或漏写画质（写库的字符串只能来自真实数据，M8）；只替换
    已有的 ` - 2160p.` 这类 token，不动名字的其它部分。
    """
    import tgpipe as TG
    q = TG.parse_quality(width or 0, height or 0, "")
    return re.sub(r" - (2160p|1080p|720p|SD)(?=\.)", lambda m: " - " + q, name, flags=re.I)


def _nfo_present(media):
    """盘上有没有同名非空 .nfo（判据只看文件，不看任何返回值）。"""
    nfo = os.path.splitext(media)[0] + ".nfo"
    try:
        return os.path.exists(nfo) and os.path.getsize(nfo) > 0
    except OSError:
        return False


def _tmdb_runtime(tid):
    """(秒, 标题)。取不到返回 (0, "")。"""
    import nfo_gen
    md = nfo_gen.http_json("%s/movie/%s?language=zh-CN"
                           % (nfo_gen.TMDB_API, int(tid))) or {}
    return float(md.get("runtime") or 0) * 60, (md.get("title") or "")


def _note_resource(rel, note):
    """把认片疑点写进台账 note（巡检/告警的读入口，不是新表）。"""
    import sqlite3
    try:
        c = sqlite3.connect(os.path.join(HERE, "tg.db"))
        c.execute("UPDATE resource_state SET note=? WHERE rel=?", (note, rel))
        c.commit()
        c.close()
    except Exception as e:                                     # noqa: BLE001
        print("  台账 note 写入失败：%s" % str(e)[:80], flush=True)


def is_movie(folder, rel=""):
    """库内电影 vs 剧集：只认库根目录名（Movies/TV），不猜文件名。"""
    head = (folder or "").strip("/").split("/")[0]
    if head == "Movies":
        return True
    if head == "TV":
        return False
    return (rel or "").startswith("Movies/")


def finish_nfo(folder, rel, dur=0.0):
    """② NFO：电影与剧集是两条不同出口。返回 (ok, note)。

    2026-12-10 事故 1：这一步原来无条件调 `nfo_episodes_tmdb.py --series <tmdb>`，
    而它是**剧集**工具。电影传 tmdb id 会 `剧=0` 空跑、rc=0，子进程输出又被
    capture 掉 → 每部 PT 电影都无 NFO 入库（`怪物猎人们 (2020)` 00:07 落地、
    00:25 才被 invariant_audit 的 A6 抓到）。
    判据改成「盘上有没有非空 .nfo」，没有就返回 False 让调用方失败。

    2026-12-10 事故 2（同一部片）：tmdb=736485 是 The Asylum《怪物狩猎者》90min，
    实际内容是《怪物猎人》103min（片头 Screen Gems/Tencent、片尾 CAPCOM 已核）。
    标题能撞名，**片长不会**——所以写 NFO 前先用 ffprobe 时长核 tmdb runtime，
    差 >10% 只写最小 NFO（标题+年份）并把疑点写进台账，宁缺勿错。
    """
    media = os.path.join(MOUNT, rel)
    # tmdb id 可能在目录名（剧集）也可能在文件名（电影：`xxx {tmdb=N} - 1080p.mkv`），
    # 只在目录里找会让电影整段跳过认片校验（2026-12-10 实测踩到）。
    m = re.search(r"\{tmdb=(\d+)\}", "%s %s" % (folder or "", rel or ""))
    tid = m.group(1) if m else ""
    if is_movie(folder, rel):
        import nfo_gen
        title = re.sub(r"\s*\{tmdb=\d+\}", "",
                       os.path.basename((folder or "").rstrip("/"))).strip()
        ym = re.search(r"\((\d{4})\)", title)
        year = ym.group(1) if ym else ""
        note = ""
        if tid:
            rt, t_title = _tmdb_runtime(tid)
            if rt and dur and abs(float(dur) - rt) / rt > 0.10:
                note = ("identity_mismatch:tmdb=%s《%s》%.0fmin vs 本地 %.1fmin"
                        % (tid, t_title, rt / 60, float(dur) / 60))
                print("  NFO: 片长不符 %s → 只写最小 NFO" % note, flush=True)
            else:
                try:
                    _it, res = nfo_gen.fetch_movie({"kind": "movie", "id": int(tid),
                                                    "media": media})
                except Exception as e:                         # noqa: BLE001
                    print("  NFO: TMDB 拉取失败 %s" % str(e)[:80], flush=True)
                    res = None
                if (res or {}).get("nfo") and _nfo_present(media):
                    return True, note
        # 查无此片 / 认片可疑 都要有侧车（C4）：最小 NFO 比「没有 NFO」好
        nfo_gen.write_minimal_nfo(media, title, year)
        return _nfo_present(media), note
    ser = tid or os.path.basename((folder or "").rstrip("/").rsplit("/Season", 1)[0])
    subprocess.run([sys.executable, os.path.join(HERE, "nfo_episodes_tmdb.py"),
                    "--apply", "--series", str(ser), "--allow-placeholder"],
                   capture_output=True, text=True)
    return _nfo_present(media), ""


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--file", required=True)
    ap.add_argument("--folder", required=True, help="库内目录（相对 TV/ 或 Movies/）")
    ap.add_argument("--name", required=True, help="库内文件名")
    ap.add_argument("--slot", type=int, default=0)
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--skip-nfo", action="store_true")
    ap.add_argument("--dry", action="store_true", help="只跑到画质/预算判定，不上传")
    ap.add_argument("--allow-below-floor", action="store_true",
                    help="低于 FLOOR 也入库（仅在「所有源都没有更好版本」时用，会写进备注）")
    ap.add_argument("--force", action="store_true",
                    help="忽略出口预算（默认预算不够就拒绝）")
    ap.add_argument("--allow-cam", action="store_true",
                    help="枪版闸门放行（仅确认不是枪版/抢先版时用）")
    a = ap.parse_args()

    if a.folder.strip('/').startswith('Movies/'):
        a.folder = canonical_movie_folder(a.folder)

    if not os.path.exists(a.file):
        raise SystemExit("文件不存在：%s" % a.file)
    info = probe(a.file)
    ok, why = quality_gate(info)
    print("  源：%s  %.2fGB  %.0fs  %dx%d  %s → %s" % (
        os.path.basename(a.file)[:60], info.get("size", 0) / 1024 ** 3,
        info.get("dur", 0), info.get("width", 0), info.get("height", 0),
        why, "过闸" if ok else "低于地板线"))
    if not ok and not a.allow_below_floor:
        raise SystemExit("画质低于 FLOOR，不入库（确认过没有更好版本时加 --allow-below-floor）")
    if not ok:
        print("  ⚠ 低于地板线但按「无替代」放行：%s" % why)
    # 枪版闸门（2027-01-01）：电影入库前查「上映窗口/时长/宽高/码率」，枪版不是低画质而是内容不对
    if a.folder.strip('/').startswith('Movies/') and not a.allow_cam:
        try:
            import sqlite3
            import cam_guard as CG
            rec = {"dur_sec": info.get("dur"), "width": info.get("width"),
                   "height": info.get("height"), "size": info.get("size"),
                   "mbps": info.get("mbps"), "landed_at": time.time()}
            mt = re.search(r"tmdb=(\d+)", a.folder + " " + a.name)
            if mt:
                row = sqlite3.connect("file:%s?mode=ro" % os.path.join(HERE, "tg.db"),
                                      uri=True).execute(
                    "select date, runtime, status from catalog where tmdb_id=? and kind='movie'",
                    (int(mt.group(1)),)).fetchone()
                if row:
                    rec.update({"release_date": row[0], "runtime": row[1], "status": row[2]})
            ok_cam, why_cam = CG.admit(rec)
            if not ok_cam:
                raise SystemExit("枪版闸门拒绝：%s（确认不是枪版可加 --allow-cam）" % why_cam)
        except SystemExit:
            raise
        except Exception as _e:  # noqa: BLE001
            print("  ⚠ 枪版闸门不可用（放行）：%s" % _e)
    name = lib_quality_name(a.name, info.get("width"), info.get("height"))
    if name != a.name:
        print("  文件名画质词校正：%s → %s" % (a.name, name))
    # 出口预算：PT 的下载是入口流量（不占额度），但**上传 TG 占本机出口**。
    # 控制面 `ingest_enabled=false` 的语义是「HTTP 拉片交给 runner」；
    # PT 是 runner 拿不到的源（BitTorrent），所以这里按**预算**放行，不看那个开关，
    # 但预算不够必须停 —— 这是唯一能挡住「月底把额度烧穿」的闸。
    if a.dry:
        print("（dry）目标：%s/%s" % (a.folder.rstrip("/"), a.name))
        return 0
    need = info.get("size", 0) / 1024 ** 3
    left = Q.left_gb()
    if left < need and not a.force:
        raise SystemExit("出口预算不足：剩 %.1fGB，本集 %.2fGB（--force 可强推）"
                         % (left, need))
    if not a.apply:
        print("（dry）目标：%s/%s" % (a.folder.rstrip("/"), name))
        return 0

    parts = upload(a.file, name, a.slot or None)
    total = sum(p["plain_size"] for p in parts)
    print("  分片 %d 段 合计 %.2fGB" % (len(parts), total / 1024 ** 3))

    mime = R.MIME.get(os.path.splitext(name)[1].lower(), "video/mp4")
    rg = R._register(a.folder, name, parts, mime)
    if rg.returncode not in (0, 3):
        print((rg.stdout or "")[-300:], (rg.stderr or "")[-300:], flush=True)
        raise SystemExit("登记失败 rc=%d" % rg.returncode)
    print("  登记 OK（rc=%d）" % rg.returncode)
    R._vfs(a.folder)
    rel = os.path.join(a.folder.strip("/"), name)
    if not R._wait_mount(rel, total):
        raise SystemExit("挂载不可见：%s" % rel)
    okv, err, ms = RV.verify(rel)
    print("  读回：%s %s（%d ms）" % ("OK" if okv else "FAIL", err, ms))
    if not okv:
        raise SystemExit("读回失败")

    if not a.skip_nfo:
        # ① 台账：resource_state 是 tg.db 的唯一写入口，NFO/巡检都读它
        subprocess.run([sys.executable, os.path.join(HERE, "resource_state.py"), "--scan"],
                       capture_output=True, text=True)
        # ② NFO：电影/剧集分流（见 finish_nfo 的事故注释）
        ok_nfo, note = finish_nfo(a.folder, rel, info.get("dur") or 0)
        if not ok_nfo:
            raise SystemExit("NFO 未生成：%s（盘上没有非空 .nfo）" % rel)
        if note:
            print("  ⚠ 认片可疑：%s" % note, flush=True)
            _note_resource(rel, note)
        # ③ 等 NFO 真的落盘（rclone VFS 有缓存，刚写完常看不到；
        #    2026-12-10 实测：立刻检查报「未生成」，几秒后文件其实在）
        nfo = os.path.join(MOUNT, os.path.splitext(rel)[0] + ".nfo")
        for _ in range(12):
            try:
                if os.path.getsize(nfo) > 0:
                    break
            except OSError:
                pass
            time.sleep(5)
        # ④ 送扫：只打集条目（叶子），别刷 Series
        import emby_scan as ES
        ES.scan_paths([os.path.join(MOUNT, rel)])
        if os.path.exists(nfo):
            print("  台账 + NFO + 送扫完成")
        else:
            print("  ⚠ 台账 + 送扫完成，但 NFO 仍未落盘：%s" % nfo)
    print("OK %s" % rel)
    return 0


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""drop_old.py —— 洗版后彻底删除旧的低画质文件（用户 2026-11-19 决定）。

用户口径：「不用移出到某个地方，直接删了，保持整洁度和完美度」。
所以旧的 `.superseded/` 方案作废，改为真删：
    ① 删 TG 存储频道里的消息（字节随之释放）
    ② 删 teldrive 的 files / file_parts 行
    ③ 删 resource_state 台账行 + 对应 state_key
    ④ 删 Emby 条目（仅在条目仍指向该文件时）
    ⑤ 清 VFS 缓存，让目录立刻刷新

安全闸：只允许删「同季同集存在更大文件」的那些 —— 绝不删掉该集唯一的一份。
用法：
    python3 drop_old.py --path "TV/欧美剧/幻视任务 (2026) {tmdb=213375}/Season 01/…1080p.mp4"
    python3 drop_old.py --path ... --force      # 跳过体积闸（仅用于已确认的重复条目）
"""
import argparse
import json
import os
import re
import sqlite3
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
MNT = "/opt/embytg/mnt/embytg"
DB = os.path.join(HERE, "tg.db")


def _rows(rel):
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
    try:
        return con.execute("select round(size/1e6) from resource_state where rel=?", (rel,)).fetchone()
    finally:
        con.close()


def _rank_of(width, height, rel):
    """画质档位：宽度优先（与 tgpipe.parse_quality 同口径）。0=未知。"""
    w, h = int(width or 0), int(height or 0)
    if w and h:
        from quality_gate import tier_canon
        return {'sd': 1, '720p': 2, '1080p': 3, '1440p': 3.5, '2160p': 4}[tier_canon(w, h)]
    # 没有探测值时退回文件名标签
    name = str(rel or "").lower()
    if "2160p" in name or "4k" in name:
        return 4
    if "1440p" in name:
        return 3.5
    if "1080p" in name:
        return 3
    if "720p" in name:
        return 2
    return 0


def _bigger_exists(rel):
    """同季同集是否还有**更好**的版本（有才允许删）。

    2026-11-30（E246）：**判据从「更大」改成「档位更高，同档才比大小」。**
    事故：恋爱小行星 S01E10 洗版成 2160p(427MB HEVC)，旧 1080p 是 635MB。
    旧逻辑只比字节 → 427 < 635 → 判「没有更大版本」→ 拒绝删除 →
    `.dup` 与 Emby 旧条目双双永久残留（索引对齐天天 FAIL，635MB 白占配额）。
    分辨率才是画质档位；HEVC 的 2160p 本来就比 H.264 1080p 小，
    用字节当判据会把「升级成功」误判成「这一集只有一份」。
    """
    m = re.search(r"^(.*)/Season \d+/(.*S\d+E\d+)", rel)
    if not m:
        return False, 0
    season_dir, stem = m.group(1), m.group(2)
    me = _rows(rel)
    my_mb = me[0] if me else 0
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
    try:
        # 自己的档位：台账有探测值就用，没有退回文件名标签
        mine = con.execute(
            "select coalesce(width,0), coalesce(height,0) from resource_state "
            "where rel=? order by landed_at desc limit 1", (rel,)).fetchone()
        rows = con.execute(
            "select rel, coalesce(size,0)/1e6, coalesce(width,0), coalesce(height,0) "
            "from resource_state where rel like ? and rel != ?",
            (season_dir + "/%/" + stem + "%", rel)).fetchall()
    finally:
        con.close()
    _mw, _mh = (mine or (0, 0))
    if not _mw or not _mh:
        return False, my_mb
    my_rank = _rank_of(_mw, _mh, rel)
    for cand_rel, cand_mb, cand_w, cand_h in rows:
        if not cand_w or not cand_h or not cand_mb:
            continue
        if os.path.dirname(cand_rel) != os.path.dirname(rel):
            continue
        if not re.match(re.escape(stem) + r'(?=\s|\.|$)', os.path.basename(cand_rel)):
            continue
        if _better_than(my_rank, my_mb,
                        _rank_of(cand_w, cand_h, cand_rel), cand_mb):
            return True, my_mb
    return False, my_mb


def _better_than(my_rank, my_mb, cand_rank, cand_mb):
    """替代版本是否更值得留：先比档位，同档才比体积。

    抽成纯函数是为了可测 —— 这条判据错一次就是「旧版永不删除」或「误删唯一一份」。
    """
    if cand_rank > my_rank:
        return True
    if cand_rank < my_rank:
        return False
    return float(cand_mb or 0) > float(my_mb or 0)


def _tg_delete(rel):
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
    try:
        base = os.path.basename(rel)
        rows = con.execute("select id from files where name=? and deleted_at is null", (base,)).fetchall() \
            if _pg_ok() else []
    finally:
        con.close()
    return rows


def _pg_ok():
    return True


def _psql(sql):
    return subprocess.run(["docker", "exec", "teldrive-postgres", "psql", "-U", "teldrive",
                           "-d", "teldrive", "-t", "-A", "-c", sql], capture_output=True, text=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--path", required=True)
    ap.add_argument("--force", action="store_true")
    a = ap.parse_args()
    rel = a.path.strip("/")
    name = os.path.basename(rel)

    bigger, my_mb = _bigger_exists(rel)
    if not bigger and not a.force:
        print("  拒绝：该集没有更大的版本，删了会空集（%s）" % rel)
        return 2

    # ① TG 消息（媒体 + 同名侧车）
    # 2026-11-30：洗版删旧画质时没删侧车 → teldrive 里留下 55 个「有 .nfo 没视频」的孤儿，
    # naming_health「无孤儿NFO」一直 FAIL。侧车与视频同 stem，一起删才干净。
    _stem = os.path.splitext(name)[0]
    _side = [_stem + e for e in (".nfo", "-poster.jpg", ".jpg", "-thumb.jpg")]

    def _rows_for(names):
        """返回 [(id, name)]，**同名多行时保留最新那行**。

        2026-12-05 根因：换片的新旧文件同名（都是 `… - 720p.mp4`）时，
        原来按 `delete from files where name=…` 删，把自己刚上传的新片一起删了
        （喊·山、彗星来的那一夜各中一次，都是 30 天内可恢复才没丢）。
        现在只删「除最新一行之外」的行，新上传的那行永远留。
        """
        drop = []
        for n in names:
            q = "'" + n.replace("'", "''") + "'"
            r = _psql("select id from files where name=%s and deleted_at is null "
                      "order by created_at desc" % q)
            ids = [x.strip() for x in (r.stdout or "").splitlines() if x.strip()]
            if len(ids) > 1:
                print("  同名 %s 有 %d 行，保留最新 %s，删其余 %d 行"
                      % (n, len(ids), ids[0][:8], len(ids) - 1))
            drop += ids[1:] if len(ids) > 1 else ids
        return drop

    def _msgs_for(ids):
        out = []
        for fid in ids:
            r = _psql("select message_id from file_parts where file_id='%s'" % fid)
            out += [int(x) for x in (r.stdout or "").strip().splitlines() if x.strip().isdigit()]
        return out

    _drop_ids = _rows_for([name] + _side)
    msgs = _msgs_for(_drop_ids)
    if msgs:
        try:
            import asyncio
            import gha_state as GS
            import tg_common as Y
            from telethon import TelegramClient
            from telethon.sessions import StringSession
            env = Y.load_env()

            async def _del():
                slot = 0
                for n in (1, 2, 3, 4):
                    if GS.slot_lease(n, "drop-old", ttl=600):
                        slot = n
                        break
                c = TelegramClient(StringSession(env.get("TG_SESSION_STRING_%d" % slot)
                                                 or env["TG_SESSION_STRING"]),
                                   int(env["TG_API_ID"]), env["TG_API_HASH"])
                await c.connect()
                await c.delete_messages(Y.STORE_CH, msgs)
                await c.disconnect()
                GS.slot_release(slot, "drop-old")
            asyncio.run(_del())
            print("  TG 消息已删: %s" % msgs)
        except Exception as e:                               # noqa: BLE001
            print("  TG 删除失败（继续清台账）: %s" % str(e)[:60])

    # ② teldrive 行（媒体 + 侧车）—— **按 id 删，不按名字删**
    # 同名新旧共存时按名字删会把刚上传的新片一起带走（2026-12-05 两次事故）。
    if _drop_ids:
        _ids_sql = ",".join("'%s'" % i.replace("'", "''") for i in _drop_ids)
        _psql("delete from file_parts where file_id in (%s);"
              "delete from files where id in (%s);" % (_ids_sql, _ids_sql))
        print("  teldrive 行已删 %d 条（含侧车候选）" % len(_drop_ids))
    else:
        print("  teldrive 无可删行（可能已被回收）")

    # ③ 台账 + state_key
    con = sqlite3.connect(DB, timeout=30)
    try:
        n1 = con.execute("delete from resource_state where rel=?", (rel,)).rowcount
        n2 = con.execute("delete from state_key where k like ?", ("%" + name + "%",)).rowcount
        # 2026-12-02（E299 后续）：读回表也要清，否则删掉的文件会在下一轮 backfill
        # 里被当「待重验」验成「幽灵」，契约 C5 把已删文件算成读回失败。
        _rstem = os.path.splitext(rel)[0]
        n3 = con.execute(
            "delete from read_verify where path=? or path like ? or path like ?",
            (rel, _rstem + ".%", _rstem + "-%")).rowcount
        con.commit()
    finally:
        con.close()
    print("  台账 %d 行 / state_key %d 行 / 读回 %d 行" % (n1, n2, n3))

    # ④ Emby 条目
    # 2026-11-24 根因修复：这里原来只查 IncludeItemTypes=Episode，**洗掉的是电影时
    # Emby 的 Movie 条目永远不会被删** → 227 条幽灵电影（点开播放失败），而五账只数
    # Episode，一直看不见。改成「先按精确 Path 查（O(1)），查不到再按文件名扫」，
    # 类型用 Episode,Movie，并且不再依赖 20000 条的枚举上限。
    try:
        import urllib.parse as _up
        import urllib.request as _ur
        sys.path.insert(0, HERE)
        from embytg_conf import cfg as _cfg
        _b = _cfg("emby_url").rstrip("/")
        _t = _cfg("emby_token")
        _full = "/mnt/embytg/" + rel.lstrip("/")
        _hit = []
        try:
            _q = _up.urlencode({"Recursive": "true", "IncludeItemTypes": "Episode,Movie",
                                "Fields": "Path", "Limit": "10", "Path": _full})
            with _ur.urlopen("%s/Items?%s&api_key=%s" % (_b, _q, _t), timeout=60) as _f:
                _hit = [i["Id"] for i in (json.loads(_f.read()) or {}).get("Items") or []]
        except Exception:                                    # noqa: BLE001
            _hit = []
        if not _hit:
            _want = os.path.basename(rel)
            # 2026-11-30（E246）：**`.dup` 是改名出来的，Emby 条目还指着原名。**
            # 只按当前文件名匹配会 0 命中 → 旧条目永远残留（恋爱小行星 E10 就是这样）。
            # 去掉 .dup 再匹配一次，把「旧版条目」一并收掉。
            _wants = [_want]
            if _want.endswith(".dup"):
                _wants.append(_want[:-4])
            _q = _up.urlencode({"Recursive": "true", "IncludeItemTypes": "Episode,Movie",
                                "Fields": "Path", "Limit": "20000"})
            with _ur.urlopen("%s/Items?%s&api_key=%s" % (_b, _q, _t), timeout=180) as _f:
                _items = (json.loads(_f.read()) or {}).get("Items") or []
            _hit = [i["Id"] for i in _items
                    if any((i.get("Path") or "").endswith("/" + w) for w in _wants)]
        for _i in _hit:
            _req = _ur.Request("%s/Items/%s?api_key=%s" % (_b, _i, _t), method="DELETE")
            try:
                _ur.urlopen(_req, timeout=60).read()
            except Exception:                                # noqa: BLE001
                pass
        print("  Emby 条目删除: %d 条" % len(_hit))
    except Exception as _e:                                  # noqa: BLE001
        print("  Emby 清理跳过: %s" % str(_e)[:50])

    # ⑤ VFS：rclone rc 的 dir 必须是**挂载内相对路径**。以前传绝对路径
    # /opt/embytg/mnt/embytg/TV/... ，rclone 会当成 <mount>/opt/embytg/... 找不到，
    # 异常又被 except pass 吞掉 = 假清理。实测 dir-cache-time=10m：目录缓存不刷，
    # 紧接着跑的 resource_state --scan 会把刚删的文件按陈旧列表写回台账（0x0 幽灵行），
    # 于是 dedupe/对账又看见它，天天重复处理。
    _vdir = os.path.dirname(rel).replace("\\", "/")
    _rc = {"forget": False, "refresh": False}
    for _ep in ("vfs/forget", "vfs/refresh"):
        try:
            import json as _j
            import urllib.request as _ur
            _body = {"dir": _vdir}
            if _ep == "vfs/refresh":
                _body["recursive"] = "false"
            _req = _ur.Request("http://127.0.0.1:5572/" + _ep, method="POST",
                               data=_j.dumps(_body).encode(),
                               headers={"Content-Type": "application/json"})
            _ur.urlopen(_req, timeout=8).read()
            _rc[_ep.split("/")[1]] = True
        except Exception as _e:                              # noqa: BLE001
            print("  ⚠ %s 失败：%s" % (_ep, str(_e)[:80]))
    if not (_rc["forget"] or _rc["refresh"]):
        print("  ⚠ rclone rc 不可用，目录缓存未清（10 分钟内 --scan 可能写回幽灵行）")
    for _ in range(20):
        if not os.path.exists(os.path.join(MNT, rel)):
            break
        time.sleep(1)
    else:
        print("  ⚠ 挂载上仍可见（缓存未过期），10 分钟内别跑 resource_state --scan")
    # ⑥ 删后自检（M51 规则② / E504）：同集**其它版本**的同名侧车必须仍可读，
    # 缺失就按标准写法（nfo_std 唯一写入器）当场重建。
    # 事故：2026-12-11 22:30:04 并存版本 `…2160p HQ.nfo` 被一次经挂载的删除带走
    # （teldrive 日志 DELETE /api/v1/files/d20dc0d7，UA=rclone），23:35 才被
    # naming_health 发现——1.5 小时盲区。这里把它压到秒级。
    try:
        import sidecar_selfcheck as SSC
        _sib = SSC.audit_group(rel, apply=True)
        if _sib["checked"] and (_sib["missing"] or _sib["unfixable"]):
            print("  同集其它版本侧车自检：查 %d / 缺 %d / 已重建 %d / 修不了 %d"
                  % (_sib["checked"], len(_sib["missing"]), len(_sib["repaired"]),
                     len(_sib["unfixable"])))
            for _m in _sib["missing"]:
                print("    ✗ %s（%s）" % (os.path.basename(_m["rel"]), _m["reason"]))
            if _sib["unfixable"]:
                try:
                    import alert
                    alert.alert("P1", "sidecar_missing",
                                "drop_old 删后自检：%d 条同集版本侧车缺失且重建失败（%s）"
                                % (len(_sib["unfixable"]), _sib["unfixable"][0]))
                except Exception:                            # noqa: BLE001
                    pass
    except Exception as _e:                                  # noqa: BLE001
        print("  ⚠ 侧车自检跳过：%s" % str(_e)[:80])
    print("  已删除 %s（原 %dMB）" % (name, my_mb))
    return 0


if __name__ == "__main__":
    sys.exit(main())

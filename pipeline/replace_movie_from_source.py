"""从源站换掉一部坏片（下载 → 校验 → 暂存上传 → 读回 → 换名 → 送扫 → 五账校验 → 删旧）。

安全顺序（2026-12-04 用户硬约束）：
  旧片在新片「入库 + 读回通过 + 送扫 + 五账一致」之前**不能删**。
  所以先把新片以 `<原名>.repair.<ext>` 暂存名上传登记、读回，
  再把旧名改成 `.dup`、新片换成正式名，NFO/送扫/台账齐了才 drop_old `.dup`。

安全闸
  1. 下载前先看源站详情：时长必须 ≥ 旧文件时长（不能拿更短的顶替）
  2. 校验 ffprobe 能读、时长 ≥ min-minutes
  3. 字节数必须与清单一致
  4. 换名只做 teldrive 行重登记（分片不动），任何一步失败都回滚旧名
  5. 五账（teldrive 行 / resource_state / Emby / 挂载读回 / TG 消息）有一项不齐就不删旧

用法：
  python3 replace_movie_from_source.py --src aaa.yusen6.ccwu.cc --src-id 985411 \
      --rel "Movies/犯罪片/空枪 (2026)/空枪 (2026) - 2160p.mkv" --min-minutes 150 [--dry]
"""
import argparse
import atexit
import fcntl
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import threading
import time

HERE = "/opt/embytg/pipeline"
RUNNER = "/opt/embytg-runner"
WORK = os.path.join(RUNNER, "work", "replace")
MNT = "/opt/embytg/mnt/embytg"
TGDB = os.path.join(HERE, "tg.db")
BACKUP = os.path.join(HERE, "logs", "replace_backup")
SRC_UA = "Hills Windows/1.5.1 (windows; 19041.vb_release.191206-1406)"

PSQL = ["docker", "exec", "-i", "teldrive-postgres", "psql", "-U", "teldrive",
        "-d", "teldrive", "-Atq", "-F", "\t"]
MIME = {".mkv": "video/x-matroska", ".mp4": "video/mp4", ".avi": "video/x-msvideo",
        ".ts": "video/mp2t", ".m4v": "video/mp4", ".mov": "video/quicktime"}

MOVIE_MUTATION_LOCK = "/run/embytg-movie-mutation.lock"


def movie_mutation_lock():
    if os.environ.get("EMBYTG_MOVIE_MUTATION_LOCK_HELD") == "1":
        return None
    fd = os.open(MOVIE_MUTATION_LOCK, os.O_CREAT | os.O_RDWR, 0o644)
    fcntl.flock(fd, fcntl.LOCK_EX)
    return fd


def release_movie_mutation_lock(fd):
    if fd is not None:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def wait_for_playback_idle():
    gate = os.path.join(HERE, "playback_upload_gate.py")
    while True:
        proc = subprocess.run([sys.executable, gate], capture_output=True, text=True, timeout=60)
        try:
            state = json.loads(proc.stdout or "{}")
        except Exception:
            state = {"allow": False, "reason": "playback_gate_invalid_output"}
        if state.get("allow"):
            return state
        print("  播放中，换片等待：%s" % state.get("reason", "unknown"), flush=True)
        time.sleep(max(15, int(state.get("wait_sec") or 45)))
# 旧片换下来后放这里，不放进 Emby 库（否则 drop_old 删它的 Emby 条目会按同名级联，
# 把已换好的新片一起软删 —— 2026-12-04 喊·山 实测）。
HOLD = "_holding/replace"
sys.path.insert(0, HERE)
sys.path.insert(0, RUNNER)
import faststart_upload
from movie_layout import canonical_movie_folder, layout_mode, parse_movie_rel


def _q(s):
    return "'" + str(s).replace("'", "''") + "'"


def normalize_movie_rel(rel):
    """Normalize a movie target to root_title before any mutation or registration.

    Legacy genre/title paths are converted only when the exact old path has one
    resource_state movie row with a valid TMDB id. TV paths pass through.
    """
    rel = str(rel or "").replace("\\", "/").strip("/")
    if not rel.startswith("Movies/"):
        return rel
    if layout_mode() != "root_title":
        raise ValueError("movie layout must be root_title")
    parsed = parse_movie_rel(rel)
    if not parsed:
        raise ValueError("movie target path is malformed: %s" % rel)
    if parsed["mode"] == "root_title":
        return rel
    con = sqlite3.connect("file:%s?mode=ro" % TGDB, uri=True, timeout=15)
    try:
        rows = con.execute(
            "select rel,tmdb,title from resource_state where kind='movie' and rel=?",
            (rel,),
        ).fetchall()
    finally:
        con.close()
    if len(rows) != 1:
        raise ValueError(
            "legacy movie path requires one resource_state row: %s (%d)"
            % (rel, len(rows))
        )
    try:
        tmdb = int(rows[0][1] or 0)
    except (TypeError, ValueError):
        tmdb = 0
    if tmdb <= 0:
        raise ValueError("legacy movie path has no valid TMDB: %s" % rel)
    folder = canonical_movie_folder(
        parsed["folder"],
        metadata={"genre_lib": parsed.get("genre") or "其他片"},
        mode="root_title",
    )
    normalized = folder + "/" + parsed["name"]
    target_rows = sqlite3.connect("file:%s?mode=ro" % TGDB, uri=True, timeout=15)
    try:
        conflicts = target_rows.execute(
            "select tmdb from resource_state where kind='movie' and rel=?",
            (normalized,),
        ).fetchall()
    finally:
        target_rows.close()
    if any(int(r[0] or 0) != tmdb for r in conflicts):
        raise ValueError("root movie target TMDB conflict: %s" % normalized)
    if not conflicts:
        # 2027-01-02：搬家（movie_root 迁移）没做/被用户数据挡住的片，根路径在台账里没有行。
        # 原来这里直接返回根路径 → 换片校验查不到行 → 误判「目标被移走」白下一遍。
        # 根路径没行就沿用旧路径（迁移完成后自然走根路径）。
        print("  ℹ 目标尚未搬到根目录（无根台账行），按旧路径换片：%s" % rel, flush=True)
        return rel
    return normalized


def replace_target_current(rel):
    """目标 rel 是否仍在 resource_state。

    2027-01-01：原实现任何 sqlite3.Error 都当「目标被移走」→ 并发 --scan 时库被锁，
    下载完 5.5GB 后误判并丢弃。现在锁冲突重试；仍失败则回退看盘上文件是否还在。
    """
    last = None
    missing = 0
    for _ in range(8):
        try:
            con = sqlite3.connect("file:%s?mode=ro" % TGDB, uri=True, timeout=30)
            try:
                row = con.execute("select 1 from resource_state where kind=\"movie\" and rel=?", (rel,)).fetchone()
            finally:
                con.close()
            if row:
                return True
            missing += 1
            if missing >= 3:
                return False
            time.sleep(2)
            continue
        except sqlite3.OperationalError as e:      # database is locked / busy
            last = e
            time.sleep(2)
        except sqlite3.Error as e:
            last = e
            break
    print("  ⚠ 目标状态读库异常（不当作被移走）：%s" % last, flush=True)
    try:
        return os.path.exists(os.path.join(MNT, rel.lstrip("/")))
    except OSError:
        return True


def _psql(sql):
    r = subprocess.run(PSQL + ["-c", sql], capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError((r.stderr or "psql failed")[:400])
    return [ln.split("\t") for ln in (r.stdout or "").splitlines() if ln.strip()]


def _parts_of(name):
    rows = _psql("select fp.part_no, fp.channel_id, fp.message_id, fp.plain_size, f.id "
                 "from files f join file_parts fp on fp.file_id=f.id "
                 "where f.name=%s and f.kind='file' and f.status='active' "
                 "order by fp.part_no" % _q(name))
    if not rows:
        return None, None
    parts = [{"part_no": int(r[0]), "channel_id": int(r[1]),
              "message_id": int(r[2]), "plain_size": int(r[3])} for r in rows]
    return parts, rows[0][4]


def _drop_rows(name):
    _psql("delete from file_parts where file_id in "
          "(select id from files where name=%s and kind='file'); "
          "delete from files where name=%s and kind='file';" % (_q(name), _q(name)))


def _register(folder, name, parts, mime):
    man = {"name": name, "src": "", "total_size": sum(p["plain_size"] for p in parts),
           "channel_id": 4413117262, "chunk_bytes": 0, "mime_type": mime,
           "parts": parts, "done": True}
    return subprocess.run([sys.executable, os.path.join(HERE, "pc_register.py"),
                           "--folders", folder],
                          input=json.dumps(man, ensure_ascii=False),
                          capture_output=True, text=True)


def _vfs(dir_rel):
    for ep in ("vfs/forget", "vfs/refresh"):
        subprocess.run(["rclone", "rc", ep, "dir=/" + dir_rel.strip("/")],
                       capture_output=True, text=True)



def _budget_ok(need_gb):
    """本机出口额度是否够下 need_gb —— 唯一判定入口是 ingest_quota.py --check。

    2026-12-08（E425）：换片是独立于 runner 的下载路径，原来完全不问预算闸门。
    实测 18:02 本机出口已 354.5/309GB（daily_exhausted）时它仍在拉 15GB 的片，
    一天超出用户自限 45GB。所有「要下载一个文件」的入口都必须先问这一句
    （ingest_quota 文件头的约定），否则 300GB/天 的自限只对 runner 生效。
    取不到闸门（脚本异常/超时/其它 rc）不拦 —— 与 budget_gate 的 budget_unknown
    口径一致：不知道预算就把整条链锁死，比超一点更糟。
    """
    if os.environ.get("EMBYTG_BUDGET_FORCE") == "1":
        return True
    try:
        r = subprocess.run([sys.executable, os.path.join(HERE, "ingest_quota.py"),
                            "--check", "--need", "%.2f" % max(float(need_gb), 0.01)],
                           capture_output=True, text=True, timeout=90)
    except Exception:                                          # noqa: BLE001
        return True
    if r.returncode == 0:
        return True
    if r.returncode == 3:
        line = [l.strip() for l in (r.stdout or "").splitlines() if "超限" in l]
        print("  %s" % (line[-1] if line else "本机出口额度不足"))
        return False
    return True


# 换片下载的磁盘闸（2026-12-10 磁盘事故：02:50 盘只剩 9G、03:00 剩 4.3G）
# 为什么额度闸不够：E425 只管出口流量，不管盘。实测一次「逆鳞 720p→2160p」
# 候选台账 24GB，与五路 lane 的 media.slotN 并发下载，把 99G 的盘压到 4G ——
# 再低一点 teldrive/PG/Emby 就写不进去，属于会伤库的红线。
DISK_MARGIN_GB = 20.0       # 片体积之外给系统/其它 lane 留的余量（对齐 wake_check disk_low 线 20G：换片不许把 free 压到 wake 线以下）
DISK_MIN_FREE_GB = 14.0     # 下载过程中低于这个值立刻中止（高于 autofix 回收线 16G 之下的硬地板，保护整机）


def _disk_ok(need_gb, path="/opt"):
    """下载前判盘：need×1.2 + 8GB 余量。返回 (ok, free_gb)。"""
    free_gb = shutil.disk_usage(path).free / 1e9
    return free_gb >= max(float(need_gb), 0.1) * 1.2 + DISK_MARGIN_GB, free_gb


def _run_download(cmd, dst, cap_bytes, min_free_gb=DISK_MIN_FREE_GB, poll_sec=2.0):
    """跑 curl 并在下载过程中盯体积、磁盘余量、**是否还在动**。

    三件必须在下行中拦、不能等下载完再核的东西：
      ① 体积：源谎报体积时（台账 2GB、实际推 22GB），curl `--max-filesize`
         只在响应带 Content-Length 时生效，流式源能一路写到盘满；
      ② 余量：与 lane 并发时 free 掉到 6GB 以下必须立刻停，宁可这一条失败；
      ③ 卡死：2026-12-13 实测「守护者们 S01E30」下载 7.5GB 后进程睡 80 分钟、
         /proc/<pid>/io 零变化，白占 slot1 的账号租约整整一小时。curl 对
         「连上了但不再给数据」默认不设防 —— 这里按体积停滞做兜底，
         另外命令行侧加了 --speed-limit/--speed-time 让 curl 自己先退。

    返回 (CompletedProcess, 中止原因 or None)。
    """
    # errors="replace"：curl 的进度/报错是按 4KB 块吐的，块边界会劈开多字节字符；
    # 2026-12-14 00:33 实测 communicate() 就是在这里抛 UnicodeDecodeError（0xe7 断在块首），
    # 把一次「下载其实已完成」的施工变成 rc=1。
    p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                         text=True, errors="replace")
    # E587（2026-12-14 00:18 实测）：**先起抽干线程，再进轮询**。
    # curl 的进度条写 stdout/stderr，1.66GB 一趟就有 >64KB（该次实测 wchar 超出片体 356,877B）；
    # 没人读 → 写满管道后 curl 阻塞在 write 里，于是
    #   ① p.poll() 永不返回：已经下完（文件 == 源 content-length 1656861386）的整片
    #      被外层判「900s 无增长（卡死）」并**删掉**（同形的「守护者们 S01E30 7.5GB 睡 80 分钟」
    #      也是这个形状，不是源站不给数据）；
    #   ② curl 自己的 --speed-limit/--speed-time 时钟也停摆——主循环卡在 write，定时器根本没机会跑。
    # 所以「让 curl 自己先退」不能替代抽干管道，两件事必须都有。
    _buf = {"out": [], "err": []}

    def _pump(stream, key):
        # 按块读（不用 readline）：curl 的进度只用 \r 不换行，readline 会一直攒着一整行
        try:
            while True:
                chunk = stream.read(65536)
                if not chunk:
                    break
                _buf[key].append(chunk)
                if len(_buf[key]) > 64:         # 只留尾部 ~4MB：进度条不许把内存吃满
                    del _buf[key][:32]
        except Exception:                       # noqa: BLE001
            pass

    _pumps = [threading.Thread(target=_pump, args=(p.stdout, "out"), daemon=True),
              threading.Thread(target=_pump, args=(p.stderr, "err"), daemon=True)]
    for _t in _pumps:
        _t.start()
    limit = int(cap_bytes * 1.2) if cap_bytes and cap_bytes > 0 else 0
    try:
        _stall_sec = float(os.environ.get("EMBYTG_REPLACE_STALL_SEC", "900"))
    except (TypeError, ValueError):
        _stall_sec = 900.0
    reason = None
    complete = False
    last_size, last_grow = -1, time.time()
    while p.poll() is None:
        time.sleep(poll_sec)
        try:
            size = os.path.getsize(dst)
        except OSError:
            size = 0
        if size > last_size:
            last_size, last_grow = size, time.time()
        if limit and size > limit:
            reason = "下载体积 %d > 台账×1.2（%d）" % (size, limit)
        elif shutil.disk_usage("/opt").free / 1e9 < min_free_gb:
            reason = "磁盘余量 < %.0fGB" % min_free_gb
        elif time.time() - last_grow > _stall_sec:
            # 字节已经到台账大小 → 是 curl 没收尾，不是源站没给够：不许把整片删掉
            if cap_bytes and size >= int(cap_bytes * 0.98):
                complete = True
                p.kill()
                break
            reason = "体积 %.2fGB 后 %ds 无增长（卡死）" % (size / 1e9, int(_stall_sec))
        if reason:
            p.kill()
            break
    for _t in _pumps:
        _t.join(timeout=5)
    for _s in (p.stdout, p.stderr):
        try:
            _s.close()
        except Exception:                       # noqa: BLE001
            pass
    out = "".join(_buf["out"])
    err = "".join(_buf["err"])
    try:
        p.wait(timeout=10)
    except Exception:                           # noqa: BLE001
        pass
    if complete and reason is None:
        return subprocess.CompletedProcess(cmd, 0, out, err), None
    return subprocess.CompletedProcess(cmd, p.returncode, out, err), reason

def _wait_mount(rel, size, timeout=180):
    p = os.path.join(MNT, rel)
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            if os.path.exists(p) and os.path.getsize(p) == size:
                return True
        except OSError:
            pass
        time.sleep(3)
    return False


def _proxy_args(label):
    """源站按出口地区封禁时走本地 SOCKS（config/source_proxy.json）。"""
    try:
        d = json.load(open(os.path.join(HERE, "config", "source_proxy.json"), encoding="utf-8"))
        v = (d or {}).get(label) or ""
        if not v:
            return []
        return ["--socks5-hostname", v.replace("socks5h://", "").replace("socks5://", "")]
    except Exception:                                          # noqa: BLE001
        return []


def _emby_url():
    from embytg_conf import cfg
    return cfg("emby_url").rstrip("/"), cfg("emby_token")


def _emby_items(rel):
    import urllib.parse as up
    import urllib.request as ur
    b, t = _emby_url()
    q = up.urlencode({"Recursive": "true", "IncludeItemTypes": "Movie,Episode",
                      "Fields": "Path,MediaSources", "Limit": "20",
                      "Path": "/mnt/embytg/" + rel.lstrip("/")})
    with ur.urlopen("%s/Items?%s&api_key=%s" % (b, q, t), timeout=60) as f:
        return (json.loads(f.read()) or {}).get("Items") or []


def _emby_verify_uid(cache={}):
    """验收用的**用户身份** —— 只看用户视图，不看 admin 视图。

    admin 的 `/Items` 对同 PUK 返回 2 行（设计），admin 自己永远看不到「用户那张卡」。
    取法：config `emby_verify_uid`（可换号，不写死）→ 否则 `/Users` 里第一个非管理员。
    2026-12-12 E522：判据查错条目就是因为缺这一步。
    """
    from embytg_conf import cfg
    uid = cfg("emby_verify_uid")
    if uid:
        return str(uid)
    if cache.get("uid"):
        return cache["uid"]
    import urllib.request as ur
    b, t = _emby_url()
    with ur.urlopen("%s/Users?api_key=%s" % (b, t), timeout=30) as f:
        us = json.loads(f.read()) or []
    for u in us:
        if not (u.get("Policy") or {}).get("IsAdministrator"):
            cache["uid"] = str(u.get("Id"))
            return cache["uid"]
    raise RuntimeError("找不到非管理员用户（emby_verify_uid 未配）")


def _emby_user_items(rel, uid=None):
    """用户作用域里这一集的条目 —— 用户真实点击的那条（同 PUK 折叠后只有 1 条）。"""
    import urllib.parse as up
    import urllib.request as ur
    b, t = _emby_url()
    uid = uid or _emby_verify_uid()
    q = up.urlencode({"Recursive": "true", "IncludeItemTypes": "Movie,Episode",
                      "Fields": "Path,MediaSources", "Limit": "20",
                      "Path": "/mnt/embytg/" + rel.lstrip("/")})
    with ur.urlopen("%s/Users/%s/Items?%s&api_key=%s" % (b, uid, q, t), timeout=60) as f:
        return (json.loads(f.read()) or {}).get("Items") or []


def _default_source_path(pb):
    """PlaybackInfo 里 `Type=Default` 那条的 Path（用户点开会播的那条）。"""
    for s in (pb or {}).get("MediaSources") or []:
        if str(s.get("Type") or "").lower() == "default":
            return s.get("Path")
    return None


def _emby_delete(rel):
    import urllib.request as ur
    try:
        for it in _emby_items(rel):
            req = ur.Request("%s/Items/%s?api_key=%s" % (_emby_url()[0], it["Id"],
                                                         _emby_url()[1]), method="DELETE")
            ur.urlopen(req, timeout=60).read()
    except Exception:
        pass


def _emby_size(rel, want, timeout=180):
    """Emby 条目的 Size 与源文件一致才算送扫完成。"""
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout:
        try:
            its = _emby_items(rel)
            for it in its:
                ms = (it.get("MediaSources") or [{}])[0]
                last = int(ms.get("Size") or 0)
                if last == want:
                    return True, last
        except Exception as e:                                  # noqa: BLE001
            last = str(e)[:60]
        time.sleep(6)
    return False, last


def _ledger_size(rel):
    con = sqlite3.connect("file:%s?mode=ro" % TGDB, uri=True, timeout=20)
    try:
        row = con.execute("select size from resource_state where rel=?", (rel,)).fetchone()
        return row[0] if row else None
    finally:
        con.close()


def _rescan_ledger():
    print("  台账重建（resource_state --scan）…", flush=True)
    r = subprocess.run([sys.executable, os.path.join(HERE, "resource_state.py"), "--scan"],
                       capture_output=True, text=True, timeout=1200)
    print("  台账重建 rc=%d %s" % (r.returncode, (r.stdout or "").strip().splitlines()[-1:] or ""),
          flush=True)


def _swap_back(folder, name, old_parts, new_name, new_parts, mime):
    """把 name 上的新片退回 new_name，并把 old_parts 恢复回 name。"""
    try:
        _drop_rows(name)
        _drop_rows(new_name)
        _drop_rows(name + ".dup")       # 旧分片必须先释放，否则 (channel,msg) 唯一约束挡住回滚
        _register(folder, name, old_parts, mime)
        _register(folder, new_name, new_parts, mime)
        _vfs(folder)
        print("  已回滚：旧片恢复原名，新片回到暂存名", flush=True)
    except Exception as e:                                      # noqa: BLE001
        print("  ! 回滚失败（字节都在，按备份手工恢复）：%s" % str(e)[:120], flush=True)


def _upload_slot_for_this_machine():
    """这台机器能用来上传的号（E349）。

    2026-12-04 事故：本脚本默认 `--session-slot 3`，而 3 号归 AWS。甲骨文用
    AWS 的号登录 = 同一个 auth key 两个公网 IP 并发 → Telegram 直接吊销
    （AuthKeyDuplicated），号要人工重登才能救。account3 01:45 就是这么废的，
    20:09 夜王换片又从本机试了一次。

    规则：远程归属槽（runner.env 的 TG_NODE_SLOTS）一律不许在本机登录；
    没指定 REPLACE_SLOT 时用本机池子里实测最快的那个号。
    """
    import tg_common as Y
    env = Y.load_env()
    # 2026-12-10（E452）：`tg_common.load_env()` 只读 pipeline 的 env，**不含**
    # runner.env 里的 TG_NODE_SLOTS —— 于是 remote 恒为空、local 变成 1..5，
    # pt_ingest 会把 qwen 的 3/4/5 当成本机号。一旦哪条租约过期，它就会用
    # qwen 正在跑的 session 在本机登录 → 双 IP 并发 → AuthKeyDuplicated 永久废号。
    # 这里补一条兜底：env 里没有就直接读控制面的 runner.env。
    _slots = str(env.get("TG_NODE_SLOTS", "") or "")
    if not _slots.strip():
        try:
            for _l in open("/opt/embytg-runner/runner.env", encoding="utf-8"):
                _l = _l.strip()
                if _l.startswith("TG_NODE_SLOTS="):
                    _slots = _l.split("=", 1)[1]
                    break
        except OSError:
            pass
    remote = {int(x) for x in _slots.replace('"', " ").replace(",", " ").split()
              if x.isdigit()}
    total = len([k for k in env if k.startswith("TG_SESSION_STRING")])
    local = [s for s in range(1, max(total, 1) + 1) if s not in remote]
    return local, remote


def _lease_keys_for(slot):
    """这个号在 cred_leases 里可能出现的那几个键。

    2026-12-11（E494b）：pc_upload 写租约用的是 `acct:<凭据指纹>`
    （`slot_lease.key_for(cred=…)`），而 `run_one` 写的是 `slot:N`。
    换片选号只查 `slot:N` → 生产 lane 正在用这个号时**看起来空闲**，
    选它、下完片、到上传口才被 `SESSION_LEASED_ELSEWHERE` 打回 rc=9
    （实测 12:52 白下 1.4GB）。所以先按本机 env 的 session 算出同一个 acct 键。
    """
    keys = ["slot:%d" % int(slot)]
    try:
        import slot_lease as SL
        env = {}
        try:
            import tg_common as Y
            env = Y.load_env() or {}
        except Exception:                                      # noqa: BLE001
            env = {}
        ss = str(env.get("TG_SESSION_STRING_%d" % int(slot)) or "")
        if not ss and int(slot) == 1:
            # 本机 slot1 的会话存在**不带后缀**的 TG_SESSION_STRING 里（1 号是基号）。
            # 不补这一条，slot1 的 acct 租约永远看不见 —— 12:52 白下 1.4GB 就是这个洞。
            ss = str(env.get("TG_SESSION_STRING") or "")
        if ss:
            k = SL.key_for(int(slot), SL.cred_of(ss))
            if k and k not in keys:
                keys.append(k)
    except Exception:                                          # noqa: BLE001
        pass
    return keys


def _slot_lease_holder(slot):
    """这台机器上 slot:N 的凭据租约现在在谁手上（None = 可以用）。

    2026-12-11（E493）：`_pick_upload_slot()` 原来只看 tg_pool 的实测吞吐，
    于是挑了「最快」的号 —— 而那个号的 cred_lease 正被生产 pc_upload 持有，
    pc_upload 直接 rc=9 拒绝（`SESSION_LEASED_ELSEWHERE`），换片白跑一趟下载。
    实测 12:48 slot1 被 pc_upload-localhost-545450 占着、12:50 slot2 被
    ...-531018 占着，两条 lane 各跑 18/29 分钟。选号必须先问租约。
    E494b：键必须按凭据指纹查（见 `_lease_keys_for`），否则这条闸门看不见生产锁。
    """
    try:
        import slot_lease as SL
        c = SL.conn()
        try:
            now = time.time()
            for k in _lease_keys_for(slot):
                r = c.execute("select owner, host, expires from cred_leases where key=?",
                              (k,)).fetchone()
                if not r:
                    continue
                owner, host, exp = str(r[0] or ""), str(r[1] or ""), float(r[2] or 0)
                if exp <= now:
                    continue
                m = re.search(r"-(\d+)$", owner)
                pid = int(m.group(1)) if m else 0
                if pid and host in ("", "localhost") and not SL.pid_alive(pid):
                    continue                    # 持有者已死，只是租约没到期
                return "%s@%s" % (owner, host or "?")
            # E5xx：runner 槽位租约现在是 slot:N:<owner>（按 owner 区分机器），
            # 除了按凭据指纹查，还要按 slot LIKE 查，否则生产 lane 的槽位锁看不见。
            for r in c.execute(
                    "select owner, host, expires from cred_leases "
                    "where slot=? and key like 'slot:%'", (int(slot),)).fetchall():
                owner, host, exp = str(r[0] or ""), str(r[1] or ""), float(r[2] or 0)
                if exp <= now:
                    continue
                m = re.search(r"-(\d+)$", owner)
                pid = int(m.group(1)) if m else 0
                if pid and host in ("", "localhost") and not SL.pid_alive(pid):
                    continue
                return "%s@%s" % (owner, host or "?")
        finally:
            c.close()
    except Exception:                                          # noqa: BLE001
        return None
    return None


def _free_slots(local):
    """本地号里租约空闲的那些（顺序保持 local 的原序）。"""
    return [s for s in local if not _slot_lease_holder(s)]


def _pick_upload_slot():
    req = int(os.environ.get("REPLACE_SLOT", "0") or 0)
    local, remote = _upload_slot_for_this_machine()
    if req and req in remote:
        raise SystemExit(
            "REPLACE_SLOT=%d 归远程节点（%s），本机登录会与远程双 IP 并发 → 永久废号；"
            "本机可用：%s（换 REPLACE_SLOT 或到对应节点上跑）"
            % (req, sorted(remote), local or "无"))
    if req:
        holder = _slot_lease_holder(req)
        if holder:
            raise SystemExit("REPLACE_SLOT=%d 的凭据租约正被 %s 持有（上传会被 rc=9 拒绝）"
                             % (req, holder))
        return req
    wait_s = int(os.environ.get("REPLACE_SLOT_WAIT_S", "0") or 0)
    t0 = time.time()
    while True:
        free = _free_slots(local)
        if free:
            best, best_mb = free[0], -1.0
            try:
                sys.path.insert(0, RUNNER)
                import tg_pool as TP
                for r in TP.snapshot():
                    if int(r.get("slot") or 0) in free and float(r.get("mbps") or 0) > best_mb:
                        best, best_mb = int(r["slot"]), float(r.get("mbps") or 0)
            except Exception:                                  # noqa: BLE001
                pass
            return best
        busy = ", ".join("slot%d=%s" % (s, _slot_lease_holder(s)) for s in local)
        if time.time() - t0 >= wait_s:
            raise SystemExit("本机 %s 个号的凭据租约都被生产上传占着（%s）；"
                             "换片需要空闲号：等一轮或用 REPLACE_SLOT_WAIT_S=<秒> 排队"
                             % (local, busy))
        print("  等空闲上传号：%s（已等 %ds）" % (busy, int(time.time() - t0)), flush=True)
        time.sleep(20)


def _finish_staged(a, path, got, t0):
    wait_for_playback_idle()
    import repair_from_tg as R
    import read_verify as RV
    import emby_scan as ES

    meta = R.probe(path)
    print("  校验 %s 秒 / %sx%s / %s" % (meta.get("duration"), meta.get("width"),
                                        meta.get("height"), meta.get("vcodec")), flush=True)
    if not meta.get("duration"):
        raise SystemExit("ffprobe 读不出时长（不继续）")

    folder = a.folder.rstrip("/")
    name = a.name
    rel = folder + "/" + name
    stem, ext = os.path.splitext(name)
    tmp_name = stem + ".repair" + ext
    tmp_rel = folder + "/" + tmp_name
    mime = MIME.get(ext.lower(), "application/octet-stream")

    if _parts_of(tmp_name)[0]:
        raise SystemExit("暂存名已存在（上次残留）：%s" % tmp_name)
    if not _parts_of(name)[0]:
        raise SystemExit("原名下没有分片行，无法安全换片：%s" % rel)

    # ① 暂存名上传（旧片照常可播）
    import tg_common as Y
    uenv = os.environ.copy()
    for _k, _v in Y.load_env().items():
        uenv.setdefault(_k, _v)
    _slot = _pick_upload_slot()
    # 结构闸：把归远程节点的 session 从这个子进程的环境里彻底摘掉。
    # 只靠 --session-slot 是"约定"，env 里还留着 _3.._6，任何一次多会话回退
    # （--session-slot 0）都会本机登录远程号 → 双 IP 废号（E349）。
    _local, _remote = _upload_slot_for_this_machine()
    for _n in _remote:
        uenv.pop("TG_SESSION_STRING_%d" % _n, None)
    # Let pc_upload choose a per-slot chunk size from measured TG throughput.
    # This keeps slow replacement jobs from holding the credential for hours.
    uenv.setdefault("TG_CHUNK_AUTO", "1")
    print("  上传会话 slot=%d（本机可用 %s，远程 %s 已从环境摘除）"
          % (_slot, _local, sorted(_remote)), flush=True)
    cmd = [sys.executable, os.path.join(RUNNER, "pc_upload.py"), path,
           "--name", tmp_name, "--chunk-mib", str(getattr(a, "chunk", 64)),
           "--jobs", str(a.jobs),
           "--session-slot", str(_slot),
           "--store-ch", str(R.STORE_CH)]
    print("  上传（暂存名 %s，%d 并发）…" % (tmp_name[-40:], a.jobs), flush=True)
    r = faststart_upload.run_pc_upload(cmd, path, cwd=RUNNER, capture_output=True, text=True, env=uenv)
    if r.returncode != 0:
        print((r.stdout or "")[-400:], (r.stderr or "")[-300:], flush=True)
        raise SystemExit("上传失败 rc=%d（旧片未动）" % r.returncode)
    man = None
    for line in (r.stdout or "").splitlines():
        if line.startswith("MANIFEST="):
            man = line.split("=", 1)[1].strip()
    if not man or not os.path.exists(man):
        raise SystemExit("没拿到 manifest（旧片未动）")
    with open(man, encoding="utf-8") as f:
        mf = json.load(f)
    tparts = [{"part_no": int(p["part_no"]), "channel_id": int(p.get("channel_id") or R.STORE_CH),
               "message_id": int(p["message_id"]), "plain_size": int(p["plain_size"])}
              for p in mf["parts"]]

    print("  登记暂存名 …", flush=True)
    rg = _register(folder, tmp_name, tparts, mime)
    if rg.returncode not in (0, 3):
        print((rg.stdout or "")[-300:], (rg.stderr or "")[-300:], flush=True)
        _drop_rows(tmp_name)
        raise SystemExit("暂存名登记失败（旧片未动）")
    _vfs(folder)
    if not _wait_mount(tmp_rel, got):
        _drop_rows(tmp_name)
        raise SystemExit("暂存文件挂载不可见（旧片未动）")
    ok, err, ms = RV.verify(tmp_rel)
    print("  暂存读回：%s %s（%d ms）" % ("OK" if ok else "FAIL", err, ms), flush=True)
    if not ok:
        _drop_rows(tmp_name)
        raise SystemExit("暂存文件读不回来（旧片未动）")

    # ② 换名：旧 → .dup，暂存 → 正式名（只换行，不动字节）
    #
    # 2026-12-13 用户口径：「不是换片，是多版本共存」。
    # 这条链路原来是**改旧片名字 + 最后 drop_old 删旧**，本质还是删旧换新。
    # 现在默认走并存：旧片一个字节都不动，新片用 「-HQ」 后缀落库，
    # mtime 回拨到旧片之前让折叠后默认播新高画质（Emby 4.10 同 PUK 组取最早）。
    # 要回到老的「换片」行为：REPLACE_COEXIST=0。
    if os.environ.get("REPLACE_COEXIST", "1") == "1":
        keep_name = stem + "-HQ" + ext
        keep_rel = folder + "/" + keep_name
        if _parts_of(keep_name)[0]:
            _drop_rows(tmp_name)
            raise SystemExit("并存名已存在（上次残留）：%s" % keep_name)
        _drop_rows(tmp_name)
        rk = _register(folder, keep_name, tparts, mime)
        if rk.returncode not in (0, 3):
            _register(folder, tmp_name, tparts, mime)
            raise SystemExit("并存登记失败，新片回到暂存名（旧片未动）")
        _vfs(folder)
        if not _wait_mount(keep_rel, got):
            raise SystemExit("并存文件挂载不可见（旧片未动）：%s" % keep_name)
        # mtime 回拨：折叠后 Default 取同组最早的 DateCreated（=文件 mtime）
        try:
            _bk = int(os.environ.get("COEXIST_MTIME_BACKOFF_S", "3600") or 0)
            _p_old, _p_new = os.path.join(MNT, rel), os.path.join(MNT, keep_rel)
            for _ in range(8):
                if os.path.exists(_p_new):
                    break
                time.sleep(2)
            if _bk > 0 and os.path.exists(_p_old) and os.path.exists(_p_new):
                _tgt = os.stat(_p_old).st_mtime - _bk
                if os.stat(_p_new).st_mtime > _tgt:
                    os.utime(_p_new, (_tgt, _tgt))
                    print("  并存：新片 mtime 回拨到 %d（旧片 %d）"
                          % (_tgt, os.stat(_p_old).st_mtime), flush=True)
        except OSError as e:
            print("  ! 并存 mtime 回拨失败（Default 可能仍是旧片）：%s"
                  % str(e)[:60], flush=True)
        # 侧车 + 读回 + 送扫（对**新**路径做，旧片不动）
        try:
            import nfo_gen as NG
            mm = re.search(r"\{tmdb=(\d+)\}", keep_name)
            tid = int(mm.group(1)) if mm else 0
            NG.fetch_movie({"id": tid, "media": os.path.join(MNT, keep_rel)})
        except Exception as e:                                  # noqa: BLE001
            print("  侧车跳过：%s" % str(e)[:50], flush=True)
        ok2, err2, ms2 = RV.verify(keep_rel)
        print("  并存文件读回：%s %s（%d ms）" % ("OK" if ok2 else "FAIL", err2, ms2), flush=True)
        if not ok2:
            raise SystemExit("并存文件读不回来（旧片未动）：%s" % keep_name)
        sc2 = ES.scan_paths([os.path.join(MNT, keep_rel)])
        print("  送扫：%s" % {k: v for k, v in (sc2 or {}).items()
                              if k in ("Created", "Refreshed", "PathNotFound")}, flush=True)
        _rescan_ledger()
        try:
            os.remove(path)
            print("  本地副本已清理（省 %.2f GB）" % (got / 1e9), flush=True)
        except Exception as e:                                  # noqa: BLE001
            print("  本地副本清理跳过：%s" % str(e)[:40], flush=True)
        print("== 多版本并存完成：%s（旧片保留）==" % keep_name, flush=True)
        return 0

    oparts, ofid = _parts_of(name)
    os.makedirs(BACKUP, exist_ok=True)
    bk = os.path.join(BACKUP, time.strftime("%Y%m%d-%H%M%S") + "-" + name[-40:] + ".json")
    with open(bk, "w", encoding="utf-8") as f:
        json.dump({"rel": rel, "old_parts": oparts, "new_parts": tparts}, f,
                  ensure_ascii=False, indent=1)
    print("  备份 → %s" % bk, flush=True)

    wait_for_playback_idle()
    print("  换名：旧 → %s/%s.dup …" % (HOLD, name[-36:]), flush=True)
    _drop_rows(name)
    rb = _register(HOLD, name + ".dup", oparts, mime)
    if rb.returncode not in (0, 3):
        _drop_rows(name + ".dup")
        _register(folder, name, oparts, mime)
        _vfs(folder)
        raise SystemExit("旧片改名失败，已回滚（新片在暂存名）")
    _vfs(HOLD)
    # 旧文件搬走后，同名电影目录可能被 teldrive 软删（E309）；登记新片前恢复父链
    try:
        _parts_ = folder.strip("/").split("/")
        _r = subprocess.run(PSQL + ["-c", "update files set status='active', deleted_at=null "
                                    "where kind='folder' and status<>'active' and name in (%s) "
                                    "returning name" %
                                    ",".join(_q(x) for x in _parts_)],
                            capture_output=True, text=True)
        if (_r.stdout or "").strip():
            print("  恢复被软删的父目录：%s" % ",".join(
                x.strip() for x in _r.stdout.split() if x.strip())[:80], flush=True)
    except Exception:                                           # noqa: BLE001
        pass
    wait_for_playback_idle()
    _drop_rows(tmp_name)
    rn = _register(folder, name, tparts, mime)
    if rn.returncode not in (0, 3):
        print((rn.stdout or "")[-300:], (rn.stderr or "")[-300:], flush=True)
        _drop_rows(name)
        _drop_rows(name + ".dup")
        _register(folder, name, oparts, mime)
        _register(folder, tmp_name, tparts, mime)
        _vfs(folder)
        raise SystemExit("新片改正式名失败，已回滚（旧片仍在原名）")
    _vfs(folder)
    _emby_delete(tmp_rel)
    if not _wait_mount(rel, got):
        _swap_back(folder, name, oparts, tmp_name, tparts, mime)
        raise SystemExit("正式名挂载不可见，已回滚")

    # ③ 侧车 + 读回 + 送扫
    try:
        import nfo_gen as NG
        mm = re.search(r"\{tmdb=(\d+)\}", name)
        tid = int(mm.group(1)) if mm else 0
        _it, _res = NG.fetch_movie({"id": tid, "media": os.path.join(MNT, rel)})
        print("  侧车：%s" % ("已写 " + os.path.basename((_res or {}).get("nfo") or "")
                             if _res else "缺 TMDB，写最小 NFO"), flush=True)
    except Exception as e:                                      # noqa: BLE001
        print("  侧车跳过：%s" % str(e)[:50], flush=True)

    ok, err, ms = RV.verify(rel)
    print("  正式名读回：%s %s（%d ms）" % ("OK" if ok else "FAIL", err, ms), flush=True)
    if not ok:
        _swap_back(folder, name, oparts, tmp_name, tparts, mime)
        raise SystemExit("正式名读不回来，已回滚（旧片仍在原名）")

    sc = ES.scan_paths([os.path.join(MNT, rel)])
    print("  送扫：%s" % {k: v for k, v in (sc or {}).items()
                          if k in ("Created", "Refreshed", "PathNotFound")}, flush=True)
    _rescan_ledger()

    # ④ 五账闸：缺一项都不删旧
    prob = []
    rows = _psql("select coalesce(sum(fp.plain_size),0), count(*) from files f "
                 "join file_parts fp on fp.file_id=f.id where f.name=%s "
                 "and f.kind='file' and f.status='active'" % _q(name))
    psum, pn = (int(rows[0][0]), int(rows[0][1])) if rows else (0, 0)
    if psum != got or pn == 0:
        prob.append("teldrive 分片 %d 段 %d 字节 != %d" % (pn, psum, got))
    led = _ledger_size(rel)
    if led != got:
        prob.append("台账 size=%s != %d" % (led, got))
    nfo_p = os.path.join(MNT, os.path.splitext(rel)[0] + ".nfo")
    if not os.path.exists(nfo_p):
        prob.append("缺 NFO（C4）")
    eok, esz = _emby_size(rel, got)
    if not eok:
        prob.append("Emby Size=%s != %d" % (esz, got))
    if prob:
        print("  ! 五账未齐，不删旧：%s" % "; ".join(prob), flush=True)
        print("  旧片保留在 %s.dup，新片已在正式名；复核后手工 drop_old 即可", flush=True)
        return 8

    # ⑤ 旧片最终删除（此时新片已入库/读回/送扫/五账齐）
    wait_for_playback_idle()
    dup_rel = HOLD + "/" + name + ".dup"
    print("  五账一致，删除旧片 %s …" % dup_rel[-44:], flush=True)
    d = subprocess.run([sys.executable, os.path.join(HERE, "drop_old.py"),
                        "--path", dup_rel, "--force"], capture_output=True, text=True)
    print("   " + " ".join((d.stdout or "").split())[-160:], flush=True)
    if d.returncode != 0:
        raise SystemExit("drop_old 失败 rc=%d（旧片仍在 .dup）" % d.returncode)

        # ⑥ 级联自愈：drop_old 删旧条目时 Emby 按 base name 级联，会把同名新文件也置 trash
        #   （2026-12-08 芳华/本杰明/谍影重重3 各中一次，8GB 文件静默消失）
        try:
            qn = "'" + name.replace("'", "''") + "'"
            st = subprocess.run(PSQL + ["-c", "select status from files where name=%s "
                                        "order by created_at desc limit 1" % qn],
                                capture_output=True, text=True)
            lines = [x.strip() for x in (st.stdout or "").splitlines() if x.strip()]
            if lines and lines[-1] != "active":
                subprocess.run(PSQL + ["-c", "update files set status='active', deleted_at=null "
                                       "where name=%s" % qn], capture_output=True, text=True)
                print("  级联自愈：%s 曾被软删，已恢复 active" % name[-40:], flush=True)
        except Exception:                                       # noqa: BLE001
            pass

    try:
        os.remove(path)
        print("  本地副本已清理（省 %.2f GB）" % (got / 1e9), flush=True)
        os.rmdir(os.path.dirname(path))
    except Exception as e:                                      # noqa: BLE001
        print("  本地副本清理跳过：%s" % str(e)[:40], flush=True)
    print("== 换片完成：%s ==" % name, flush=True)
    return 0


COEX_SUFFIX = " HQ"
# 「并存已成立」的码率判据，与 C6/`invariant_audit._deliberate_same_tier_coexist`、
# probe_lowq_sources.RATIO 同一个数（三处必须一致，改一处就要改三处）。
COEX_RATIO = 1.3


def _coexist_gate(a):
    """coexist 车道准入 —— 2026-12-11 18:5x 第五问后**不再拦**（旧闸判据是错的）。

    E493 14:2x 的「平台不做文件级多版本」是按 **admin 条目数** 判的，判据本身错了：
      ① admin 视图里同 PUK 确实是 2 行（这是设计，+1 行不是重复卡片）；
      ② **用户作用域 `/Items` 只返回 1 条 = 1 张卡**（隔离实例 viewer 视图实测）；
      ③ 两个条目各自的 `/Items/{id}/PlaybackInfo` 都返回 **2 个 MediaSource**，
         最高码率/最高档排第一。
    机制侧证据：生产库 PUK 实测 `… S01E01 - 2160p.mp4` → `…-001 - 0001`（版本段被剥掉），
    两版本因此同 PUK。详见 ADVANCE.md「2026-12-11 18:5x B1 第五问」。

    所以这里只打一行提示，验收交给 `_finish_coexist` 的 PlaybackInfo 判据
    （`coexist_merged`）。保留 rc 语义：恒 0 = 放行。
    """
    if not getattr(a, "coexist", False):
        return 0
    print("  coexist：同 PUK 合并只在**用户视图**成立（admin +1 行、PlaybackInfo 2 个 "
          "MediaSource）——验收看 PlaybackInfo，不看 admin 条目数。", flush=True)
    return 0


def _norm_rel(p):
    p = (p or "").replace("\\", "/")
    if p.startswith("/mnt/embytg/"):
        p = p[len("/mnt/embytg/"):]
    return "/" + p.strip("/")


def _coexist_low_sibling(rel, db=None):
    """同集降级侧那一份（` 低码`/` 旧`）的 (mbps, tier)；没有返回 None。

    换字节车道的形状：HQ 字节写回**原名**，旧低画质改名带标记。这时 `_rs_quality(rel_old)`
    读到的是 HQ 自己，`旧片×1.3` 会被自己抬高成「1.3×HQ」，判据永远 FAIL（E525 的老九门
    E11 就是这样：17.14 Mbps 的地板 22.28）。基线必须取被显式标记的那份低码。
    标记集合来自 `invariant_audit.COEX_LOW_SUFFIXES`（与 C6 同一真源）。
    """
    import quality_gate as QG
    from invariant_audit import COEX_LOW_SUFFIXES
    stem = os.path.splitext(os.path.basename(rel))[0]
    folder = os.path.dirname(rel)
    try:
        c = sqlite3.connect(db or TGDB, timeout=10)
    except sqlite3.Error:
        return None
    try:
        rows = c.execute("select rel,size,dur_sec,width,height from resource_state "
                         "where rel like ?", (folder + "/" + stem + "%",)).fetchall()
    except sqlite3.Error:
        rows = []
    finally:
        c.close()
    best = None
    for r_rel, size, dur, w, h in rows:
        s2 = os.path.splitext(os.path.basename(r_rel))[0]
        if not s2.startswith(stem):
            continue
        rest = s2[len(stem):]
        if not any(rest.endswith(x) for x in COEX_LOW_SUFFIXES):
            continue
        dur = float(dur or 0)
        m = QG.mbps(int(size or 0), dur) if dur > 0 else 0.0
        if m <= 0:
            continue
        t = QG.tier(int(w or 0), int(h or 0))
        if best is None or m < best[0]:
            best = (m, t)
    return best


def coexist_need_mbps(rel_old, rel_new=None, db=None, baseline_rel=None):
    """并存/换字节验收的**码率底线**：max(该档兜底线, 降级侧 × COEX_RATIO)。

    与 C6 `_deliberate_same_tier_coexist`、`probe_lowq_sources.RATIO` 同一个口径
    （改一处要改三处）。这条底线让判据**与文件名无关** —— 同一条判据同时验收
    「HQ 另起一名」和「同路径换字节」（后者 HQ 住在旧名下，基线取 ` 低码` 那份）。
    返回 (need_mbps, base_mbps, tier)；台账没行时 need 退到兜底线。
    """
    import quality_gate as QG
    base_mbps, tier = _rs_quality(baseline_rel or rel_old, db)
    if not base_mbps and rel_new and rel_new != rel_old:
        base_mbps, tier = _rs_quality(rel_new, db)
    if baseline_rel is None:
        low = _coexist_low_sibling(rel_old, db)
        if low and (not base_mbps or low[0] < base_mbps):
            base_mbps, tier = low
    floor = float(QG.STOCK_MIN_MBPS.get(tier) or 0.0)
    if floor <= 0:
        floor = float(getattr(QG, "STOCK_FLOOR_DEFAULT", 0.8) or 0.8)
    return max(floor, base_mbps * COEX_RATIO), base_mbps, tier


def coexist_merged(rel_old, rel_new, sources, user_items=None,
                   default_path=None, visible_id=None, queried_id=None, min_mbps=None):
    """coexist / 换字节验收的唯一判据（纯函数，单测钉住）。

    2026-12-12 13:xx（E522，生产三条实测）：**判据原来查错了条目**。
    同 PUK 折叠后，`/Items/{新条目id}/PlaybackInfo` 只是把「它自己那条文件」排第一
    ——查谁都返回自己 Default，所以「Default=HQ 成立」是自证（与 M53 同型）。
    用户实际拿到的是 `/Users/{uid}/Items` 返回的**那一条**（numeric id 最小 = 旧条目），
    它的 Default 是旧低画质路径。实测 147992/153217 两条：Default=0.91/1.30Mbps。

    判据（顺序即优先级，前一条不过就不看后面）：
      ① 查的条目必须就是用户可见条目（否则「自证」直接 FAIL）；
      ② 用户作用域 1 条卡、MediaSources ≥2；
      ③ `Type=Default` 那一份的**码率** ≥ min_mbps（给了 min_mbps 时按它判，
         名称不再参与 —— 这样同一条判据既管「HQ 另起一名」也管「同路径换字节」）；
         没给 min_mbps 时退回旧的「默认路径 == rel_new」判据。
    """
    sources = sources or []
    if visible_id is not None and queried_id is not None and str(visible_id) != str(queried_id):
        return False, "自证：查的是条目 %s 而用户看到的是 %s" % (queried_id, visible_id)
    if user_items is not None and user_items != 1:
        return False, "用户视图 %d 条（应 1 张卡）" % user_items
    if len(sources) < 2:
        return False, "MediaSources=%d（<2）" % len(sources)

    dfault = None
    for s in sources:
        if str(s.get("Type") or "").lower() == "default":
            dfault = s
            break
    if dfault is None:
        return False, "拿不到 Type=Default 的源（不判成立）"
    dflt_path = _norm_rel(dfault.get("Path"))
    dflt_mbps = float(dfault.get("Bitrate") or 0) / 1e6
    short = dflt_path.rsplit("/", 1)[-1]

    if min_mbps is not None:
        if dflt_mbps + 1e-9 < float(min_mbps):
            return False, "用户卡片默认 %.2f Mbps（需 ≥%.2f）：%s" % (dflt_mbps, min_mbps, short)
        return True, "1 张卡 / %d 个版本 / 默认 %.2f Mbps ≥ %.2f" % (
            len(sources), dflt_mbps, min_mbps)

    want = {_norm_rel(rel_old), _norm_rel(rel_new)}
    got = {_norm_rel(s.get("Path")) for s in sources}
    if not want <= got:
        return False, "缺版本：%s" % sorted(want - got)
    if dflt_path != _norm_rel(rel_new):
        return False, "用户卡片默认 %s（应为 HQ）" % short
    return True, "1 张卡 / %d 个版本 / 默认=HQ" % len(sources)


def coexist_name(name):
    """同集「高画质并存」的新文件名：在版本段后面加 HQ。

    ⚠ 命名规则本身已被 14:2x + 18:5x 两次实验确认可用：Emby 4.10.2.0 的 PUK 会剥掉
    版本段（`… S01E01 - 2160p` → `…-001 - 0001`），同目录两个版本 → 同 PUK →
    **用户视图 1 张卡**、PlaybackInfo 2 个 MediaSource（高画质排第一）。
    14:2x 的「整条证伪」是按 admin 条目数误判的，见 `_coexist_gate` 的说明。
    命名仍按「版本段后加 HQ」保持档位可读；验收一律走 `coexist_merged`。
    """
    stem, ext = os.path.splitext(name)
    if stem.endswith(COEX_SUFFIX):
        raise SystemExit("名字已带 %s：%s" % (COEX_SUFFIX.strip(), name))
    return stem + COEX_SUFFIX + ext


def _ep_key(name):
    """文件名里的 SxxExx（判「真的是同一集」用，防把文件塞进错集）。"""
    m = re.search(r"[Ss](\d{1,2})[Ee](\d{1,4})", name)
    return (int(m.group(1)), int(m.group(2))) if m else None


def _rs_quality(rel, db=None):
    """台账里这个 rel 的 (mbps, tier)；没有行返回 (0, "")。只读、零请求。"""
    import quality_gate as QG
    try:
        c = sqlite3.connect(db or TGDB, timeout=10)
    except sqlite3.Error:
        return 0.0, ""
    try:
        row = c.execute("select size,dur_sec,width,height from resource_state "
                        "where rel=?", (rel,)).fetchone()
    except sqlite3.Error:
        row = None
    finally:
        c.close()
    if not row:
        return 0.0, ""
    size, dur, w, h = int(row[0] or 0), float(row[1] or 0), int(row[2] or 0), int(row[3] or 0)
    return (QG.mbps(size, dur) if dur else 0.0), QG.tier(w, h)


def _rs_dur(rel, db=None):
    """台账里这个 rel 的时长（秒）；没有行/未探测返回 0。只读、零请求。"""
    try:
        c = sqlite3.connect(db or TGDB, timeout=10)
    except sqlite3.Error:
        return 0.0
    try:
        row = c.execute("select dur_sec from resource_state where rel=?", (rel,)).fetchone()
    except sqlite3.Error:
        row = None
    finally:
        c.close()
    try:
        return float((row or [0])[0] or 0)
    except (TypeError, ValueError):
        return 0.0


def already_coexist(folder, old_name, new_name, db=None):
    """同集 HQ 版已经在库里且达标 → 返回一句说明；否则 None。

    2026-12-12（B1 小批）：`--coexist` 之前只有「新名已存在就 SystemExit」这道闸，
    位置在**下载与上传之后** —— 同一集被再次挑中时会白下 4GB、白占号，
    而且 745 集小批要跨多轮跑，这是必然复发的返工。
    判据与 C6/`_deliberate_same_tier_coexist` 同口径：HQ 码率 ≥ 该档兜底线且
    ≥ 旧片 ×COEX_RATIO，才算「并存已成立」。
    """
    import quality_gate as QG
    f = folder.rstrip("/")
    mbps_new, tier = _rs_quality(f + "/" + new_name, db)
    if mbps_new <= 0:
        return None
    mbps_old, _t = _rs_quality(f + "/" + old_name, db)
    floor = float(QG.STOCK_MIN_MBPS.get(tier) or 0.8)
    need = max(floor, mbps_old * COEX_RATIO)
    if mbps_new >= need and mbps_new > mbps_old:
        return ("已是并存状态：%s %.2f Mbps ≥ max(兜底线 %.1f, 旧片 %.2f×%.1f) —— "
                "零下载、零上传、旧片未动"
                % (new_name, mbps_new, floor, mbps_old, COEX_RATIO))
    return None


def _range_206(rel, timeout=60):
    """从 Emby 拉 1KB，验证客户端能起播（206 + 有字节）。"""
    import urllib.request as ur
    import urllib.parse as up
    b, t = _emby_url()
    q = up.urlencode({"Recursive": "true", "IncludeItemTypes": "Movie,Episode",
                      "Fields": "Path,MediaSources", "Limit": "20",
                      "Path": "/mnt/embytg/" + rel.lstrip("/")})
    try:
        items = json.loads(ur.urlopen("%s/Items?%s&api_key=%s" % (b, q, t),
                                      timeout=timeout).read()).get("Items") or []
    except Exception as e:                                     # noqa: BLE001
        return False, "items:%s" % str(e)[:60]
    for it in items:
        for ms in (it.get("MediaSources") or []):
            if (ms.get("Path") or "") != "/mnt/embytg/" + rel.lstrip("/"):
                continue
            u = "%s/Videos/%s/stream?Static=true&MediaSourceId=%s&api_key=%s" % (
                b, it["Id"], ms.get("Id"), t)
            req = ur.Request(u, headers={"Range": "bytes=0-1023"})
            try:
                with ur.urlopen(req, timeout=timeout) as f:
                    n = len(f.read())
                return True, "206/%d bytes" % n
            except Exception as e:                             # noqa: BLE001
                return False, "stream:%s" % str(e)[:60]
    return False, "no media source for rel"


def _playback_info(item_id):
    """`POST /Items/{id}/PlaybackInfo` —— coexist 验收的唯一证据来源。

    admin 的 `/Items` 列表对同 PUK 返回 2 行（设计如此），只有 PlaybackInfo
    会把该条目的**所有版本**列在 MediaSources 里（高画质/高码率排第一）。
    """
    import urllib.request as ur
    b, t = _emby_url()
    body = json.dumps({"DeviceProfile": {"MaxStreamingBitrate": 120000000}}).encode()
    req = ur.Request("%s/Items/%s/PlaybackInfo?api_key=%s" % (b, item_id, t),
                     data=body, headers={"Content-Type": "application/json"}, method="POST")
    with ur.urlopen(req, timeout=60) as f:
        return json.loads(f.read())


def _finish_coexist(a, path, got, t0):
    """把新片以**另一个版本名**入库，旧片一个字节都不动（低画质不删）。

    与 _finish_staged 的区别：不换名、不删旧、没有 .dup。失败只回滚自己刚写的东西，
    旧文件始终可播 —— 所以这是**可逆**的验证路径。
    """
    wait_for_playback_idle()
    import repair_from_tg as R
    import read_verify as RV
    import emby_scan as ES

    meta = R.probe(path)
    print("  校验 %s 秒 / %sx%s / %s" % (meta.get("duration"), meta.get("width"),
                                        meta.get("height"), meta.get("vcodec")), flush=True)
    if not meta.get("duration"):
        raise SystemExit("ffprobe 读不出时长（不继续）")

    folder = a.folder.rstrip("/")
    old_name = a.name
    new_name = getattr(a, "dst_name", "") or coexist_name(old_name)
    rel_old = folder + "/" + old_name
    rel_new = folder + "/" + new_name
    mime = MIME.get(os.path.splitext(new_name)[1].lower(), "application/octet-stream")

    # 闸 1：老片必须在（否则不是 coexist，是新建）；新名必须不在（否则会覆盖别人的行）
    if not _parts_of(old_name)[0]:
        raise SystemExit("老文件没有分片行：%s" % rel_old)
    if _parts_of(new_name)[0]:
        raise SystemExit("新名已存在（先人工确认）：%s" % rel_new)
    # 闸 2：同一集（SxxExx 一致），防把 E15 的流塞进 E16
    if _ep_key(old_name) != _ep_key(new_name):
        raise SystemExit("新旧名不是同一集：%s vs %s" % (old_name, new_name))

    # ① 上传（直接正式名 —— 新名本来就不存在，没有「旧片被顶掉」的窗口）
    import tg_common as Y
    uenv = os.environ.copy()
    for _k, _v in Y.load_env().items():
        uenv.setdefault(_k, _v)
    _slot = _pick_upload_slot()
    _local, _remote = _upload_slot_for_this_machine()
    for _n in _remote:
        uenv.pop("TG_SESSION_STRING_%d" % _n, None)
    uenv.setdefault("TG_CHUNK_AUTO", "1")
    print("  上传会话 slot=%d（本机 %s，远程 %s 已摘除）" % (_slot, _local, sorted(_remote)),
          flush=True)
    cmd = [sys.executable, os.path.join(RUNNER, "pc_upload.py"), path,
           "--name", new_name, "--chunk-mib", str(getattr(a, "chunk", 64)),
           "--jobs", str(a.jobs), "--session-slot", str(_slot),
           "--store-ch", str(R.STORE_CH)]
    print("  上传（并存名 %s，%d 并发）…" % (new_name[-40:], a.jobs), flush=True)
    r = faststart_upload.run_pc_upload(cmd, path, cwd=RUNNER, capture_output=True, text=True, env=uenv)
    if r.returncode != 0:
        print((r.stdout or "")[-400:], (r.stderr or "")[-300:], flush=True)
        raise SystemExit("上传失败 rc=%d（旧片未动）" % r.returncode)
    man = None
    for line in (r.stdout or "").splitlines():
        if line.startswith("MANIFEST="):
            man = line.split("=", 1)[1].strip()
    if not man or not os.path.exists(man):
        raise SystemExit("没拿到 manifest（旧片未动）")
    with open(man, encoding="utf-8") as f:
        mf = json.load(f)
    tparts = [{"part_no": int(p["part_no"]),
               "channel_id": int(p.get("channel_id") or R.STORE_CH),
               "message_id": int(p["message_id"]),
               "plain_size": int(p["plain_size"])} for p in mf["parts"]]

    wait_for_playback_idle()
    print("  登记并存名 …", flush=True)
    rg = _register(folder, new_name, tparts, mime)
    if rg.returncode not in (0, 3):
        print((rg.stdout or "")[-300:], (rg.stderr or "")[-300:], flush=True)
        _drop_rows(new_name)
        raise SystemExit("并存名登记失败（旧片未动）")
    _vfs(folder)
    if not _wait_mount(rel_new, got):
        _drop_rows(new_name)
        raise SystemExit("并存文件挂载不可见（旧片未动）")
    ok, err, ms = RV.verify(rel_new)
    print("  并存读回：%s %s（%d ms）" % ("OK" if ok else "FAIL", err, ms), flush=True)
    if not ok:
        _drop_rows(new_name)
        raise SystemExit("并存文件读不回来（已撤登记，旧片未动）")

    # ② 侧车：同集同元数据，直接复制旧 NFO（不重刮，避免第二个条目元数据漂移）
    old_base = os.path.splitext(os.path.join(MNT, rel_old))[0]
    new_base = os.path.splitext(os.path.join(MNT, rel_new))[0]
    for suf in (".nfo", "-thumb.jpg", ".srt"):
        if os.path.exists(old_base + suf):
            try:
                shutil.copy2(old_base + suf, new_base + suf)
            except OSError as e:
                print("  侧车复制失败 %s：%s" % (suf, str(e)[:60]), flush=True)

    # ⓪ 折叠键（2026-12-12 B1 第六问，隔离实例 5 组实测）：Emby 首次扫描时
    #    `DateCreated` 取文件 mtime，同 PUK 组里**最早**那条做卡片且它是 `Type=Default`。
    #    HQ 是后落地的，mtime 天然比旧片新 → 折叠后客户端默认播的还是旧低画质。
    #    在**送扫之前**把新片 mtime 回拨到旧片之前，让 HQ 从出生起就是 Default。
    #    只改一个文件的 mtime，字节零改动；`COEXIST_MTIME_BACKOFF_S=0` 可关。
    _bk = int(os.environ.get("COEXIST_MTIME_BACKOFF_S", "3600") or 0)
    if _bk > 0:
        _p_old, _p_new = os.path.join(MNT, rel_old), os.path.join(MNT, rel_new)
        try:
            _t_old = os.stat(_p_old).st_mtime
            _t_new = os.stat(_p_new).st_mtime
            _tgt = _t_old - _bk
            if _t_new > _tgt:
                os.utime(_p_new, (_tgt, _tgt))
                _chk = os.stat(_p_new).st_mtime
                print("  折叠键：新片 mtime %.0f → %.0f（旧片 %.0f，回拨 %ds，回读 %s）"
                      % (_t_new, _tgt, _t_old, _bk,
                         "OK" if abs(_chk - _tgt) < 2 else "未生效 %.0f" % _chk), flush=True)
        except OSError as e:
            print("  ! mtime 回拨失败（继续送扫，Default 可能仍是旧片）：%s"
                  % str(e)[:80], flush=True)

    # ③ 只刷这一条叶子（禁止整季/整剧刷新：MISTAKES E-系列，Series 级 Refresh 会造重复条目）
    sc = ES.scan_paths([os.path.join(MNT, rel_new)])
    print("  送扫：%s" % {k: v for k, v in (sc or {}).items()
                          if k in ("Created", "Refreshed", "PathNotFound")}, flush=True)
    _rescan_ledger()

    # ④ 台账闸（新文件自己那一行）
    led = _ledger_size(rel_new)
    if led != got:
        print("  ! 台账 size=%s != %d" % (led, got), flush=True)
        return 8
    # ⑤ Emby 说话：同 PUK 在**用户视图**合并成 1 张卡，PlaybackInfo 列出 2 个版本。
    # 2026-12-11 18:5x：判据从「两条路径返回同一个 item Id」改成「PlaybackInfo 里两个
    # 版本都在」——admin 视图对同 PUK 本来就 2 行（设计），拿 Id 相等当判据会把好车道判死
    # （E494 端到端回滚就是这么误判的）。见 _coexist_gate 的说明。
    time.sleep(2)
    old_items = _emby_items(rel_old)
    new_items = _emby_items(rel_new)
    print("  Emby：旧路径 %d 行 / 新路径 %d 行（admin 视图，+1 行是设计）"
          % (len(old_items), len(new_items)), flush=True)
    # ⑥ 判据必须站在**用户视图**上看（E522）：同 PUK 折叠后用户只有 1 条卡，
    #    那条的 own source 是 Default；查新条目 id 只会读到「它自己排第一」，属自证。
    vis, vis_err = [], ""
    try:
        vis = _emby_user_items(rel_old) or _emby_user_items(rel_new)
    except Exception as e:                                     # noqa: BLE001
        vis_err = str(e)[:80]
        print("  ! 用户视图查不到：%s" % vis_err, flush=True)
    pb = None
    qid = None
    if vis:
        qid = str(vis[0].get("Id"))
        try:
            pb = _playback_info(qid)
        except Exception as e:                                 # noqa: BLE001
            print("  ! PlaybackInfo 取不到：%s" % str(e)[:80], flush=True)
    dflt = _default_source_path(pb)
    need, old_mbps, tier = coexist_need_mbps(rel_old, rel_new)
    print("  用户可见：id=%s / %d 条 / 默认源=%s（%s，底线 %.2f Mbps=旧片 %.2f×%s）"
          % (qid, len(vis), (dflt or "?").rsplit("/", 1)[-1][-40:], tier or "?",
             need, old_mbps, COEX_RATIO), flush=True)
    ok, why = coexist_merged(rel_old, rel_new, (pb or {}).get("MediaSources") or [],
                             user_items=(len(vis) if vis else None),
                             default_path=dflt, visible_id=qid, queried_id=qid,
                             min_mbps=need)
    print("  合并判据：%s（%s）" % ("OK" if ok else "FAIL", why), flush=True)
    if ok:
        for rel in (rel_old, rel_new):
            ok2, why2 = _range_206(rel)
            print("  起播 %s：%s %s" % (rel.rsplit("/", 1)[-1][-24:],
                                       "OK" if ok2 else "FAIL", why2), flush=True)
        print("== coexist 完成（旧片保留）：%s ==" % new_name, flush=True)
        return 0
    if "自证" not in why and ("需 ≥" in why):
        # 并存成立、但用户卡片默认还在旧片：**不删字节**（低画质不删 + 已花的 4GB 留着，
        # 下一轮「同路径换字节」就地把它翻成 Default），返回专用 rc=11。
        print("  ! 并存已入库但用户默认仍是旧片（%s）：保留新旧两份，不改动，rc=11。" % why,
              flush=True)
        return 11
    print("  ! 未合并（%s）：撤掉新文件，回滚到原状态。" % why, flush=True)
    d = subprocess.run([sys.executable, os.path.join(HERE, "drop_old.py"),
                        "--path", rel_new, "--force"], capture_output=True, text=True)
    print("  回滚：%s" % " ".join((d.stdout or "").split())[-160:], flush=True)
    _rescan_ledger()
    try:
        os.remove(path)
    except OSError:
        pass
    return 10


class _SrcSt:
    """给 gha_next3._source_url / _prime_playback 用的最小源对象。"""

    def __init__(self, label, host, token, ua=""):
        self.label, self.host, self.token, self.ua = label, host, token, ua


def _guard_source(label):
    """从 src_guard 的源表拿 (host, token) —— 生产 token 的唯一真源。

    2026-12-11（E494）：`movie_source_probe._login` 自己拼 X-Emby-Authorization
    （Client="probe"、DeviceId="probe"），对 `auth_via_header` 的源（lite = 用户
    口中的 sntp）恒 401，于是换片路径对「有药的源」永远救不了；而 src_login /
    src_guard 用 Hills UA + 固定 DeviceId 才拿得到 token。两套登录实现必然漂移，
    所以这里改读 src_guard，取不到才退回旧实现。
    """
    try:
        import src_guard as SG
        d = (SG.Guard(verbose=False).sources or {}).get(label) or {}
        if d.get("host") and d.get("token"):
            return d
    except Exception:                                          # noqa: BLE001
        pass
    return {}


def _stream_plan(label, item_id, st):
    """用生产唯一出口拼一个真能取到字节的直链。

    lite 这类源：stream 端点绑播放会话（先 POST PlaybackInfo）且强制 MediaSourceId、
    token 只能放 X-Emby-Authorization 头里 —— 与 gha_next3 的入库路径同一口径，
    这里复用它的 _prime_playback / _source_url，不另写一份。
    返回 (url, curl 附加参数, 是否建了播放会话)。
    """
    import gha_next3 as G3
    msid = psid = ""
    if G3._needs_playback_prime(label):
        msid, psid = G3._prime_playback(st, item_id)
    url = G3._source_url(st, item_id, msid)
    if psid:
        url += "&PlaySessionId=" + psid
    hdr = _auth_header(st.token)
    return url, ["-H", "X-Emby-Authorization: " + hdr], bool(msid)


def _auth_header(token):
    return ('Emby Client="Hills", Device="Windows", DeviceId="hills-embytg", '
            'Version="1.5.1", Token="%s"' % (token or ""))


def _pb_size(st, item_id):
    """PlaybackInfo 自报的 Size/RunTimeTicks（换片的预算/体积闸用；拿不到返回 0）。"""
    import json as _json
    import urllib.request as _ur
    base = (st.host or "").rstrip("/")
    hdr = {"User-Agent": st.ua or SRC_UA, "X-Emby-Authorization": _auth_header(st.token),
           "Content-Type": "application/json"}
    try:
        req = _ur.Request(base + "/Items/%s/PlaybackInfo" % item_id, method="POST",
                          data=b"{}", headers=hdr)
        import ssl
        ctx = ssl._create_unverified_context()                 # noqa: SLF001
        d = _json.loads(_ur.urlopen(req, timeout=25, context=ctx).read())
        ms = (d.get("MediaSources") or [{}])[0]
        return {"size": int(ms.get("Size") or 0),
                "runtime": int(ms.get("RunTimeTicks") or 0) / 1e7,
                "width": 0, "height": 0}
    except Exception:                                          # noqa: BLE001
        return {}


# ---------- 同路径换字节（swap-path，2026-12-12 E528） ----------
# 折叠规则不动、不停容器、不删库行，只做两次 teldrive 元数据改名（零上行零下载）：
#   A(旧低画质) → A" 低码"；B(HQ) → A。于是「卡片是谁」不再重要：旧条目的 Path 没变，
#   它自己的 source 变成 HQ，用户点开即高画质；旧字节仍在库内当第二版本，可回滚。
# 四件套（M62）：文件 / Emby 行 / 台账行 / 判据。后两件由 vfs+targeted scan +
#   resource_state --scan 全量重建完成（不手写影子账）。
SWAP_STATE_DIR = os.path.join(HERE, "state", "swap")
SWAP_LOW_SUFFIX = os.environ.get("COEX_SWAP_LOW_SUFFIX", " 低码")
SWAP_LOW_MARKS = (" 低码", " 旧")
# HQ 侧的两种合法拼写：本车道的 ` HQ`（空格）与 tgpipe 洗版落地的 `-HQ`（连字符）。
# 判据侧同一语义在 invariant_audit.COEX_SUFFIXES —— 这里直接取用，避免两个生产者
# 各写一份（M68 的教训），漂移由 test_e528 的「判据≡生产者」断言钉住。
def _hq_marks():
    import invariant_audit as IA
    return tuple(IA.COEX_SUFFIXES)


SWAP_HQ_MARKS = _hq_marks()


def swap_pair(rel):
    """给同集任一路径，返回 (旧低码 rel, HQ rel, 低码目标 rel)。纯函数。"""
    folder, base = os.path.dirname(rel), os.path.basename(rel)
    stem, ext = os.path.splitext(base)
    for m in SWAP_LOW_MARKS:
        if stem.endswith(m):
            stem = stem[:-len(m)]
            break
    for m in sorted(set(SWAP_HQ_MARKS) | set(_hq_marks()), key=len, reverse=True):
        if stem.endswith(m):
            stem = stem[:-len(m)]
            break
    return (folder + "/" + stem + ext,
            folder + "/" + stem + " HQ" + ext,
            folder + "/" + stem + SWAP_LOW_SUFFIX + ext)


VIDEO_EXT_SWAP = (".mp4", ".mkv", ".ts", ".mov", ".m4v")


def swap_resolve(rel, mnt=None):
    """把「同集的一对」解析成 (A, HQ, LOW)，磁盘优先。

    E540（2026-12-12 19:xx）：tgpipe 洗版件是 `-HQ` 且**常不带集标题**
    （`剑来 S01E09 - 2160p-HQ.mp4` 对 `剑来 S01E09 - 一身拳意 - 2160p.mp4`），
    只按 stem 拼名字会误判「缺文件」。所以：stem 同名可用就用；否则在同一目录按
    SxxExx 找**唯一**的一份未标记兄弟，扩展名必须相同（换名不改容器格式）。
    解析不出唯一一对就原样返回 swap_pair 的结果，由 swap_run 的「缺文件」闸挡住。
    """
    mnt = mnt or MNT
    a, h, low = swap_pair(rel)
    pa, ph = os.path.join(mnt, a), os.path.join(mnt, h)
    if os.path.exists(pa) and os.path.exists(ph):
        return a, h, low
    folder = os.path.dirname(rel)
    key = _ep_key(os.path.basename(rel))
    if not key:
        return a, h, low
    try:
        names = os.listdir(os.path.join(mnt, folder))
    except OSError:
        return a, h, low
    ext = os.path.splitext(a)[1].lower()
    cand = []
    for n in names:
        st, ex = os.path.splitext(n)
        if ex.lower() != ext or _ep_key(n) != key:
            continue
        if st.endswith(SWAP_LOW_MARKS):
            continue
        cand.append(n)
    hq_names = [n for n in cand if os.path.splitext(n)[0].endswith(tuple(SWAP_HQ_MARKS))]
    plain = [n for n in cand if n not in hq_names]
    if len(hq_names) != 1:
        return a, h, low
    hq = folder + "/" + hq_names[0]
    if os.path.exists(pa):
        a2 = a
    elif len(plain) == 1:
        a2 = folder + "/" + plain[0]
    else:
        return a, h, low
    stem = os.path.splitext(a2)[0]
    return a2, hq, stem + SWAP_LOW_SUFFIX + os.path.splitext(a2)[1]


def swap_gate(mbps_old, mbps_hq, tier, ratio=None):
    """换字节准入：HQ 必须「够高」而不是「文件更大」。返回 (ok, why, need)。纯函数。

    与 coexist_need_mbps / C6 / probe_lowq_sources 同一口径（max(兜底线, 旧×1.3)）。
    """
    import quality_gate as QG
    r = COEX_RATIO if ratio is None else float(ratio)
    floor = float(QG.STOCK_MIN_MBPS.get(tier or "") or 0.0)
    if floor <= 0:
        floor = float(getattr(QG, "STOCK_FLOOR_DEFAULT", 0.8) or 0.8)
    need = max(floor, float(mbps_old or 0) * r)
    ok = bool(mbps_hq) and float(mbps_hq) >= need and float(mbps_hq) > float(mbps_old or 0)
    if ok:
        why = "HQ %.2f Mbps ≥ 底线 %.2f（max(兜底 %.1f, 旧 %.2f×%.1f)）" % (
            mbps_hq, need, floor, float(mbps_old or 0), r)
    else:
        why = "HQ %.2f Mbps < 底线 %.2f（旧 %.2f×%.1f，兜底 %.1f）" % (
            mbps_hq, need, float(mbps_old or 0), r, floor)
    return ok, why, need


def preupload_quality_gate(rel, w, h, mbps_new):
    """并存/换字节车道在**上传之前**对实测字节判画质。返回 (ok, why, need)。

    E549（2026-12-13）：候选的「声明质量」可能在施工时已不存在/已过时 —— lite 老 id
    从探针列表里消失，字节却仍是 206。闸门必须立在**实测**上：
      ① 档位不降：实测 dims 的档位（`quality_gate.tier`，E505 后与命名同一把尺）
         不得低于库内那一份；
      ② 码率够高：`swap_gate`（max(该档兜底线, 旧片 × COEX_RATIO)）—— 与
         coexist_need_mbps / C6 / 探针 RATIO 同一个函数、同一个数，不另立口径。
    位置同样重要：必须在 pc_upload 之前，7GB 传完才发现不够高是最贵的位置。
    """
    import quality_gate as QG
    old_mbps, old_tier = _rs_quality(rel)
    if w and h:
        t_new = QG.tier(int(w), int(h))
        if QG.rank_of_dims(int(w), int(h)) < QG.rank_of_label(old_tier):
            return (False, "实测档位 %s < 库内 %s（%dx%d）" % (t_new, old_tier or "?", int(w), int(h)),
                    0.0)
    else:
        # 分辨率读不出时不猜档位：用库内档位判码率（宁严不松），并说明来源。
        t_new = old_tier or "2160p"
    ok, why, need = swap_gate(old_mbps, mbps_new, t_new)
    return ok, why, need


# 同剪辑闸（E541，2026-12-12 20:xx）：码率倍数不能代替「同一版内容」。
# 实测 swap_gate 对剑来 5 组 `-HQ` 放行 4 组，可它们比旧侧长 357–499s（另一版剪辑），
# 一旦换字节，用户默认播的就换了内容。745 批量从源站拿的候选也会带同样问题，
# 所以「时长一致」必须独立成闸：max(120s, 5%)；任一侧不可知 → 不放行。
SWAP_DUR_TOL_S = float(os.environ.get("SWAP_DUR_TOL_S", "120"))
SWAP_DUR_TOL_RATIO = float(os.environ.get("SWAP_DUR_TOL_RATIO", "0.05"))


def swap_dur_gate(dur_old, dur_new, tol_s=None, tol_ratio=None):
    """同剪辑准入：两份时长差必须落在「片头/前情/片尾差异」量级内。返回 (ok, why, tol)。纯函数。

    实测口径（2026-12-12）：已换字节的 3 对差 72–138s（44–52 分钟集，片头/片尾差异）；
    剑来 5 组 `-HQ` 差 357–499s（25 分钟左右集，+24%~33%）是另一版剪辑 ——
    后者换过去就是「卡片时长/内容变了」，属数据错乱，不能拿码率涨了当理由。
    """
    try:
        a, b = float(dur_old or 0), float(dur_new or 0)
    except (TypeError, ValueError):
        return False, "时长不可读（%s / %s）" % (dur_old, dur_new), 0.0
    if a <= 0 or b <= 0:
        return False, "时长不可知（旧 %.0fs / 新 %.0fs）" % (a, b), 0.0
    tol = max(float(SWAP_DUR_TOL_S if tol_s is None else tol_s),
              a * float(SWAP_DUR_TOL_RATIO if tol_ratio is None else tol_ratio))
    d = abs(b - a)
    ok = d <= tol
    why = ("时长 %.1fmin vs %.1fmin（差 %.0fs ≤ 容差 %.0fs）" % (a / 60, b / 60, d, tol)
           if ok else
           "不同剪辑：时长 %.1fmin vs %.1fmin（差 %.0fs > 容差 %.0fs）"
           % (a / 60, b / 60, d, tol))
    return ok, why, tol


def _swap_state_path(rel):
    import hashlib
    h = hashlib.sha1(rel.encode("utf-8")).hexdigest()[:12]
    return os.path.join(SWAP_STATE_DIR, h + ".json")


def _swap_snapshot(old, hq, low):
    st = {"ts": int(time.time()), "old": old, "hq": hq, "low": low,
          "sizes": {}, "emby": {}, "durs": {"old": _rs_dur(old), "hq": _rs_dur(hq)}}
    for k, r in (("old", old), ("hq", hq)):
        try:
            st["sizes"][k] = os.path.getsize(os.path.join(MNT, r))
        except OSError:
            st["sizes"][k] = 0
        try:
            st["emby"][k] = [str(i.get("Id")) for i in _emby_items(r)]
        except Exception:                                       # noqa: BLE001
            st["emby"][k] = []
    os.makedirs(SWAP_STATE_DIR, exist_ok=True)
    p = _swap_state_path(old)
    with open(p, "w", encoding="utf-8") as f:
        json.dump(st, f, ensure_ascii=False, indent=1)
    return st, p


def _swap_renames(old, hq, low):
    wait_for_playback_idle()
    t0 = time.time()
    os.rename(os.path.join(MNT, old), os.path.join(MNT, low))
    os.rename(os.path.join(MNT, hq), os.path.join(MNT, old))
    hb = os.path.splitext(os.path.join(MNT, hq))[0]
    lb = os.path.splitext(os.path.join(MNT, low))[0]
    for suf in (".nfo", "-thumb.jpg", ".srt"):
        if os.path.exists(hb + suf) and not os.path.exists(lb + suf):
            try:
                os.rename(hb + suf, lb + suf)
            except OSError as e:                                # noqa: BLE001
                print("  ! 侧车 %s 迁移失败：%s" % (suf, str(e)[:60]), flush=True)
    print("  两次 rename 完成 %.2fs（teldrive 元数据改名，0 上行 0 下载）"
          % (time.time() - t0), flush=True)


def _swap_clean_ghost(hq):
    """HQ 旧路径在 Emby 会剩一条幽灵（文件已改名）→ 只删库行，文件一个字节不碰。

    铁律（E412）：绝不走 DELETE /Items/{id}（Emby 4.10 会级联软删磁盘文件）；
    clean_ghost_movies 只删 library.db 行，且自带「盘上还在就不删」的闸。
    """
    wait_for_playback_idle()
    p = os.path.join(MNT, hq)
    try:
        r = subprocess.run([sys.executable, os.path.join(HERE, "clean_ghost_movies.py"),
                            "--apply", "--path", p], capture_output=True, text=True, timeout=900)
    except subprocess.TimeoutExpired:
        print("  ! 幽灵清理超时（HQ 路径 %s 仍可能有库行）" % hq.rsplit("/", 1)[-1], flush=True)
        return 1
    lines = [l for l in (r.stdout or "").splitlines() if l.strip()]
    print("  幽灵清理 rc=%d：%s" % (r.returncode, " | ".join(lines[-2:])[:200]), flush=True)
    return r.returncode


def _swap_scan(folder, old, low):
    import emby_scan as ES
    _vfs(folder)
    sc = ES.scan_paths([os.path.join(MNT, old), os.path.join(MNT, low)], timeout=300)
    print("  送扫：%s" % {k: v for k, v in (sc or {}).items()
                          if k in ("Created", "Refreshed", "PathNotFound")}, flush=True)


def _swap_probe_wait(old, want, timeout=None):
    """等 Emby 把旧条目的 MediaInfo 重探成 HQ 字节。

    2026-12-12 E528 实测：TargetedScan 返回 Refreshed 时 library.db 的 Size 已经是 HQ，
    但进程内条目缓存要 1-3 分钟才换过来；读一次就判会假 FAIL（E15 第一次跑就是这样）。
    所以这里按「查 → 不够就 Refresh FullRefresh → 再查」轮询，超时才判失败。
    """
    import emby_scan as ES
    timeout = float(timeout or os.environ.get("SWAP_PROBE_WAIT_S", "600"))
    t0, last, iid, kicked = time.time(), None, None, set()
    while True:
        its = _emby_items(old)
        for it in its:
            iid = str(it.get("Id"))
            for m in it.get("MediaSources") or []:
                last = int(m.get("Size") or 0)
                if last == want:
                    print("  Emby 探测跟上：%s size=%d（%.0fs）" % (iid, last, time.time() - t0),
                          flush=True)
                    return True, last
        for it in its:
            _i = str(it.get("Id"))
            if _i in kicked:
                continue
            kicked.add(_i)
            try:
                ES._req("/Items/%s/Refresh?MetadataRefreshMode=FullRefresh" % _i, "POST")
                print("  触发 FullRefresh：%s" % _i, flush=True)
            except Exception:                                   # noqa: BLE001
                pass
        if time.time() - t0 > timeout:
            return False, last
        time.sleep(6)


def _swap_verify(old, low, want_size, need):
    """只认用户作用域：卡片 Default 必须是 HQ 字节，且两条路径都能 206。"""
    ok = True
    w_ok, got = _swap_probe_wait(old, want_size)
    if not w_ok:
        print("  ! Emby 探测未跟上：旧条目 size=%s（期望 %d）" % (got, want_size), flush=True)
        return False
    vis, qid, pb = [], None, None
    try:
        vis = _emby_user_items(old) or _emby_user_items(low)
    except Exception as e:                                      # noqa: BLE001
        print("  ! 用户视图查不到：%s" % str(e)[:80], flush=True)
        ok = False
    if vis:
        qid = str(vis[0].get("Id"))
        try:
            pb = _playback_info(qid)
        except Exception as e:                                  # noqa: BLE001
            print("  ! PlaybackInfo 取不到：%s" % str(e)[:80], flush=True)
    dflt = _default_source_path(pb)
    srcs = (pb or {}).get("MediaSources") or []
    dflt_ms = next((s for s in srcs if str(s.get("Type") or "").lower() == "default"), {})
    dflt_size = int(dflt_ms.get("Size") or 0)
    print("  用户可见：id=%s / %d 条 / 默认源=%s / 默认体积=%d（期望 %d）/ 码率=%s"
          % (qid, len(vis), (dflt or "?").rsplit("/", 1)[-1][-40:], dflt_size, want_size,
             dflt_ms.get("Bitrate")), flush=True)
    m_ok, why = coexist_merged(old, low, srcs, user_items=(len(vis) if vis else None),
                               default_path=dflt, visible_id=qid, queried_id=qid,
                               min_mbps=need)
    print("  合并判据：%s（%s）" % ("OK" if m_ok else "FAIL", why), flush=True)
    ok = ok and m_ok and dflt_size == want_size
    for rel in (old, low):
        g, w = _range_206(rel)
        print("  起播 %-30s %s %s" % (rel.rsplit("/", 1)[-1][-28:], "OK" if g else "FAIL", w),
              flush=True)
        ok = ok and g
    print("  VERDICT %s" % ("PASS" if ok else "FAIL"), flush=True)
    return ok


def _swap_assert_version(old, low, size_old=None, tag="换字节后"):
    """换字节后的硬验收：C6/dedupe 必须把这对判成「合法多版本」。

    00:4x 的事故形状（ADVANCE「并存活不过 1 小时」）：一集刚并存完，30 分钟后
    `dedupe_episodes` 把旧片当重复删掉。判据（E513/E529/E531/E534）已经认
    ` 低码` 标记，但**施工后没有任何地方当场断言这件事** —— 判据今天对，明天有人
    改判据就又静默回归，而用户看到的只是「又变回低画质」。所以这里直接调 C6 的
    同一函数（不写第二份判据），并顺带查台账：
      · 两行都在 resource_state；` 低码` 行的 size 必须等于换名前 A 的字节数；
      · 宽高都探到（宽高为 0 时判据按「档位不可知」判 dup，换完也保不住）；
      · `classify_identity_group` == "version"。
    """
    import invariant_audit as IA
    con = sqlite3.connect(TGDB, timeout=10)
    try:
        rows = {r: con.execute("select width,height,size,dur_sec from resource_state "
                               "where rel=?", (r,)).fetchone() for r in (old, low)}
    finally:
        con.close()
    ok = True
    for r, row in rows.items():
        if not row:
            print("  ! %s断言：台账缺行 %s" % (tag, r.rsplit("/", 1)[-1][-40:]), flush=True)
            ok = False
    if not ok:
        return False
    if size_old and int(rows[low][2] or 0) != int(size_old):
        print("  ! %s断言：降级副本行 size=%s != 换名前 %s"
              % (tag, rows[low][2], size_old), flush=True)
        ok = False
    paths = [(r,) + tuple(rows[r]) for r in (old, low)]
    verdict = IA.classify_identity_group(paths)
    print("  %s判据：%s（C6/dedupe 同函数；%.2f vs %.2f Mbps）"
          % (tag, verdict, IA._line_mbps(rows[old][2], rows[old][3]),
             IA._line_mbps(rows[low][2], rows[low][3])), flush=True)
    return ok and verdict == "version"


def _swap_load_state(rel):
    """按 rel 取快照（用户给 A / HQ / LOW 任一个都能命中）。"""
    for cand in (rel, swap_pair(rel)[0], swap_pair(rel)[1]):
        p = _swap_state_path(cand)
        if os.path.exists(p):
            try:
                with open(p, encoding="utf-8") as f:
                    return json.load(f), p
            except Exception:                                   # noqa: BLE001
                continue
    return None, None


def swap_run(rel, dry=False):
    """对已并存的一对做同路径换字节；幂等（已换过就只验收）。"""
    if not dry:
        wait_for_playback_idle()
    import quality_gate as QG                                     # noqa: F401
    old, hq, low = swap_resolve(rel)
    pa, pb_, pl = (os.path.join(MNT, r) for r in (old, hq, low))
    folder = os.path.dirname(old)
    print("  swap：\n    A(旧)=%s\n    B(HQ)=%s\n    LOW  =%s"
          % (old.rsplit("/", 1)[-1], hq.rsplit("/", 1)[-1], low.rsplit("/", 1)[-1]),
          flush=True)

    if os.path.exists(pl) and not os.path.exists(pb_) and os.path.getsize(pa) > os.path.getsize(pl):
        print("  已是换字节状态（A=HQ 字节，LOW 在位）→ 只验收", flush=True)
        mbps_old, tier = _rs_quality(low)
        need, _b, _t = coexist_need_mbps(old, low)
        _swap_clean_ghost(hq)
        ok = _swap_verify(old, low, os.path.getsize(pa), need)
        ok = _swap_assert_version(old, low, os.path.getsize(pl)) and ok
        return 0 if ok else 10
    if not (os.path.exists(pa) and os.path.exists(pb_)):
        print("  ⛔ 缺文件：A=%s B=%s（不换）" % (os.path.exists(pa), os.path.exists(pb_)),
              flush=True)
        return 2
    if os.path.exists(pl):
        print("  ⛔ 目标名已存在：%s（不换）" % low, flush=True)
        return 2
    if _ep_key(os.path.basename(old)) != _ep_key(os.path.basename(hq)):
        print("  ⛔ 不是同一集：%s vs %s（不换）" % (old, hq), flush=True)
        return 2

    mbps_old, _t0 = _rs_quality(old)
    mbps_hq, tier = _rs_quality(hq)
    ok, why, need = swap_gate(mbps_old, mbps_hq, tier)
    print("  准入：%s → %s" % (why, "放行" if ok else "拒绝"), flush=True)
    if not ok:
        return 3
    # E541：码率过了还得是同一剪辑；否则默认卡内容变了（时长/剧情与用户看到的不符）。
    dok, dwhy, _dtol = swap_dur_gate(_rs_dur(old), _rs_dur(hq))
    print("  同剪辑：%s → %s" % (dwhy, "放行" if dok else "拒绝"), flush=True)
    if not dok:
        return 13
    sa, sb = os.path.getsize(pa), os.path.getsize(pb_)
    if dry:
        print("  [dry] 将 rename A→LOW / B→A（%.2f GB / %.2f GB）" % (sa / 1e9, sb / 1e9),
              flush=True)
        return 0

    st, sp = _swap_snapshot(old, hq, low)
    print("  快照：%s" % sp, flush=True)
    _swap_renames(old, hq, low)
    _swap_scan(folder, old, low)
    _swap_clean_ghost(hq)

    ok2 = _swap_verify(old, low, sb, need)
    _rescan_ledger()
    led = _ledger_size(old)
    if led != sb:
        print("  ! 台账 size=%s != HQ %d（重建未跟上，见 %s）" % (led, sb, sp), flush=True)
        ok2 = False
    # 施工后当场断言「C6/dedupe 认这对是合法多版本」：不能等 30 分钟后 dedupe
    # 把旧片收走才发现（00:4x 事故）。_ 断言失败同样按 VERDICT FAIL 处理。
    ok2 = _swap_assert_version(old, low, sa) and ok2
    if ok2:
        print("== swap 完成（旧低画质改名 `%s`，仍在库内）：%s =="
              % (SWAP_LOW_SUFFIX.strip(), old.rsplit("/", 1)[-1]), flush=True)
        return 0
    print("  ! 验收失败：回滚用 --swap-rollback --rel \"%s\"（快照 %s）" % (old, sp), flush=True)
    return 10


def swap_rollback(rel, dry=False):
    if not dry:
        wait_for_playback_idle()
    old, hq, low = swap_resolve(rel)
    # 快照里存的是**施工时真实用过的**三个名字：HQ 侧常与 A 不同名
    # （`剑来 S01E09 - 2160p-HQ.mp4` 对 `… - 一身拳意 - 2160p.mp4`），
    # 只按 stem 重推会把 HQ 还原成不存在的名字。
    st, _sp = _swap_load_state(rel)
    if st:
        old = st.get("old") or old
        hq = st.get("hq") or hq
        low = st.get("low") or low
    pa, pb_, pl = (os.path.join(MNT, r) for r in (old, hq, low))
    if not (os.path.exists(pa) and os.path.exists(pl)) or os.path.exists(pb_):
        print("  不在换字节状态（A=%s LOW=%s B=%s），不动作"
              % (os.path.exists(pa), os.path.exists(pl), os.path.exists(pb_)), flush=True)
        return 2
    if dry:
        print("  [dry] 将 rename A→B / LOW→A", flush=True)
        return 0
    wait_for_playback_idle()
    os.rename(pa, pb_)
    os.rename(pl, pa)
    hb = os.path.splitext(os.path.join(MNT, hq))[0]
    lb = os.path.splitext(os.path.join(MNT, low))[0]
    for suf in (".nfo", "-thumb.jpg", ".srt"):
        if os.path.exists(lb + suf) and not os.path.exists(hb + suf):
            try:
                os.rename(lb + suf, hb + suf)
            except OSError:                                     # noqa: BLE001
                pass
    print("  renames 已反向", flush=True)
    _swap_scan(os.path.dirname(old), old, hq)
    _rescan_ledger()
    _swap_assert_version(old, hq, tag="回滚后")   # 回滚后也得是合法多版本，不是 dup
    print("  rollback done：用户可见 %s" % [(i.get("Id"), i.get("Path", "").rsplit("/", 1)[-1])
                                          for i in (lambda: _emby_user_items(old))()],
          flush=True)
    return 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--src", default="", help="源站 label，如 aaa.yusen6.ccwu.cc")
    ap.add_argument("--src-id", default="", help="该源上的 item id")
    ap.add_argument("--rel", required=True, help="要替换的库内路径")
    ap.add_argument("--swap-path", action="store_true",
                    help="（coexist 后）同路径换字节：HQ 写回旧名，旧低画质改名 ` 低码`")
    ap.add_argument("--swap-only", action="store_true",
                    help="不下载不上传：对已并存的一对做同路径换字节（--rel 给任一边）")
    ap.add_argument("--swap-rollback", action="store_true",
                    help="按快照撤销一次同路径换字节（只回滚文件与目录，台账走重建）")
    ap.add_argument("--min-minutes", type=float, default=0,
                    help="新文件最少分钟数（防拿更短的顶替）")
    ap.add_argument("--name", default="", help="上传用的文件名（默认取 rel 的文件名）")
    ap.add_argument("--dry", action="store_true")
    ap.add_argument("--reuse-local", action="store_true",
                    help="本地已有完整副本时跳过源站登录/下载（源站临时不可达时用）")
    ap.add_argument("--jobs", type=int, default=4, help="pc_upload 并发数")
    ap.add_argument("--chunk-mib", type=int, default=64, help="分片 MiB")
    ap.add_argument("--legacy-finish", action="store_true",
                    help="走旧的 repair_from_tg._finish（先删旧再上传，仅排障用）")
    ap.add_argument("--limit-rate", default="",
                    help="curl 限速（如 700k），避免换片把产线带宽吃干")
    ap.add_argument("--coexist", action="store_true",
                    help="高画质并存：新片以另一个版本名入库，旧片不删（剧集假 4K 用）")
    ap.add_argument("--dst-name", default="",
                    help="--coexist 时新文件的文件名（默认旧名版本段后加 HQ）")
    a = ap.parse_args()
    try:
        a.rel = normalize_movie_rel(a.rel)
    except ValueError as exc:
        print("  ⛔ 目标路径拒绝：%s" % exc, flush=True)
        return 16

    _movie_lock_fd = None
    if not a.dry and (a.swap_only or a.swap_rollback):
        _movie_lock_fd = movie_mutation_lock()
        if _movie_lock_fd is not None:
            atexit.register(release_movie_mutation_lock, _movie_lock_fd)
    if not a.dry:
        wait_for_playback_idle()

    # 换字节车道（E528）：不下载不上传，只对已并存的一对做改名 + 验收
    if a.swap_rollback:
        return swap_rollback(a.rel, dry=a.dry)
    if a.swap_only:
        return swap_run(a.rel, dry=a.dry)
    if not (a.src and a.src_id):
        print("  需要 --src/--src-id（或 --swap-only / --swap-rollback）")
        return 2

    # coexist 车道闸（2026-12-11 E493）：Emby 4.10.2.0 不会把「同一集的两个文件」
    # 合并成一个条目两个 MediaSource（隔离实例 8 组命名实测，含官方文档那组
    # `… - 1080p` / `… - 720p`；MergeVersions API 空转）。跑下去只会得到两张
    # 重复卡片 + 一次白下载，所以在下载之前就挡住。
    _rc = _coexist_gate(a)
    if _rc:
        return _rc

    # 2026-12-29（E710）：另一条电影 mutation 正在搬这部片 → 连下载都别开始。
    # 现场：12-29 那轮 死无对证 2.6GB / 好东西 6.2GB 下载校验全过，到登记时才发现
    # 目标已被 movie_root 迁移移走 → rc=15，两笔下载全白费。搬家现在在动手期间
    # 会挂 state/movie_mutation_active/ 的牌子（见 movie_root_migrate_one），
    # 这里在探源/下载之前先问一声；rc=15 那道闸继续当最后防线。
    if not a.dry:
        try:
            import movie_root_migrate_one as _MR
            _blk = _MR.active_movie_mutation(a.rel)
        except Exception:                                      # noqa: BLE001
            _blk = ""
        if _blk:
            print("  ⛔ 这部片正被另一条电影 mutation 搬动（%s），不下载" % str(_blk)[:80],
                  flush=True)
            return 17

    import movie_source_probe as P
    src = next((s for s in P.sources() if s.get("label") == a.src), None)
    if not src:
        print("  找不到源 %s" % a.src)
        return 2
    name = a.name or a.rel.rsplit("/", 1)[-1]
    os.makedirs(WORK, exist_ok=True)
    dst = os.path.join(WORK, name)

    # 2026-12-19（磁盘/清理轮）：`_pick_upload_slot()` 原来只在 `_finish_staged` 里调，
    # 在下载之后 —— 本机 slot1/2 被生产上传占着时，3–6GB 下完才 SystemExit rc=1，
    # 临时片留在 work/replace 没人删（12-17/18/19 三夜：旁观者 3.73G、天才眼镜狗 2.34G、
    # 死无对证 2.64G，日志都停在「校验 X 秒」后）。下载前先问号：没号就不下，0 字节浪费；
    # REPLACE_SLOT_WAIT_S 仍生效（服务里设 900s，等一轮空闲号再下）。
    if not a.dry:
        try:
            _pick_upload_slot()
        except SystemExit as _e:
            print("  ⛔ 无空闲上传号，未下载：%s" % _e, flush=True)
            return 12

    # 并存已成立就别返工（2026-12-12）：同一集被下一轮再次挑中时，
    # 旧闸「新名已存在」在下载/上传之后才响，白下 4GB、白占号。
    if a.coexist:
        _why = already_coexist(a.rel.rsplit("/", 1)[0], name,
                               a.dst_name or coexist_name(name))
        if _why:
            print("  %s" % _why, flush=True)
            if not a.dry:
                return 0
    reuse = bool(a.reuse_local and os.path.exists(dst))
    if reuse:
        print("  复用本地已下载副本：%s（%.2f GB）" % (dst, os.path.getsize(dst) / 1e9))
        t0 = time.time()
        got = os.path.getsize(dst)
    else:
        src_hdr = []
        _gsrc = _guard_source(a.src)
        if _gsrc:
            st = _SrcSt(a.src, _gsrc["host"], _gsrc["token"], SRC_UA)
            url, src_hdr, primed = _stream_plan(a.src, a.src_id, st)
            d = _pb_size(st, a.src_id) or {}
            print("  源入口：src_guard token（%s；直链不带 api_key=%s）" % (
                "PlaybackInfo 会话" if primed else "header",
                "否" if _gsrc else "是"))
            print("  源站详情：%s" % json.dumps({k: d.get(k) for k in
                  ("width", "height", "size")}, ensure_ascii=False))
            base, token = _gsrc["host"], _gsrc["token"]
            if not d.get("size"):
                print("  详情接口没返回体积，改为下载后本地校验")
        else:
            ses = P._login(src)
            if not ses:
                print("  登录 %s 失败" % a.src)
                return 3
            base, token = ses
            d = P.detail_of(src, a.src_id) or {}
            print("  源站详情：%s" % json.dumps({k: d.get(k) for k in
                  ("width", "height", "container", "path")}, ensure_ascii=False))
            if not d:
                print("  详情接口没返回（该源不支持），改为下载后本地校验时长")
            # 2026-12-04：改用 stream 接口。实测 emby.chapanda.site / emby.bangumi.ca 的
            # Download 返回 403「User does not have access to DownloadContent feature」，
            # 而 /Videos/<id>/stream?Static=true 返回 206 正常出字节。
            # 入库路径（tgpipe.pull）本来就走 stream，这里跟它对齐。
            url = "%s/Videos/%s/stream?Static=true&api_key=%s" % (base, a.src_id, token)
        # 下载前必须问预算（换片路径不经过 runner 的 budget_gate）。
        need_gb = float((d or {}).get("size") or 0) / 1e9
        if not a.dry and not _budget_ok(max(need_gb, 0.5)):
            print("  ⛔ 本机出口额度不足（需 %.1f GB），本次不下载；额度 00:00 重置" % max(need_gb, 0.5))
            return 7
        # 2026-12-10：额度够了不代表盘放得下。换片单片 2–24GB，与五路 lane 并发时
        # 必须留出 8GB 系统余量，否则 free 会掉到 4G（teldrive/PG/Emby 同盘）。
        _dok, _free_gb = _disk_ok(need_gb)
        if not a.dry and not _dok:
            print("  ⛔ 磁盘余量 %.1fGB < 需要 %.1fGB（片 %.1fGB×1.2 + %.0fGB 余量），本次不下载；"
                  "等 lane 腾出空间再来" % (_free_gb, max(need_gb, 0.1) * 1.2 + DISK_MARGIN_GB,
                                          max(need_gb, 0.1), DISK_MARGIN_GB))
            return 9
        url = url if _gsrc else "%s/Videos/%s/stream?Static=true&api_key=%s" % (base, a.src_id, token)
        print("  下载 → %s" % dst)
        if a.dry:
            r = subprocess.run(["curl", "-sS", "-I", "-A", SRC_UA] + src_hdr + _proxy_args(a.src) + [url], capture_output=True, text=True)
            print("  [dry] HEAD %s" % (r.stdout.strip().splitlines()[:1] or "无响应"))
            return 0

        t0 = time.time()
        # 2026-12-09：换源下载**没有体积上限**，实测一个 1983 年的片子被拉到 11.4GB
        # （源把整档当流推），把 99G 的盘吃掉一大块。这里按台账记录的体积设硬闸：
        # curl 侧 --max-filesize 只在有 Content-Length 时生效，所以下载完再核一次。
        _cap = 0
        try:
            _cap = int((d or {}).get("size") or 0)
        except Exception:
            _cap = 0
        # E587：进度条一律不打（写满管道会阻塞 curl，见 _run_download）；错误信息仍走 stderr
        cmd = ["curl", "-fL", "-C", "-", "--no-progress-meter", "--retry", "5", "--retry-delay", "5",
               "-A", SRC_UA] + src_hdr + _proxy_args(a.src) + [url, "-o", dst]
        # 2026-12-13：换片下载卡死 80 分钟、7.5GB 白下（守护者们 S01E30），
        # 还占着 slot1 的账号租约 → 整条 lane 一小时零产出。
        # curl 对「连上了但不再给数据」默认不设防，加原生低速退出：
        # 低于 100KB/s 持续 300s 就自己退（rc=28），比外层轮询更早生效。
        try:
            _sl = int(os.environ.get("EMBYTG_REPLACE_SPEED_LIMIT_B", "102400"))
            _stt = int(os.environ.get("EMBYTG_REPLACE_SPEED_TIME_S", "300"))
            cmd += ["--speed-limit", str(_sl), "--speed-time", str(_stt)]
        except (TypeError, ValueError):
            pass
        if _cap > 0:
            cmd += ["--max-filesize", str(int(_cap * 1.2))]
        if a.limit_rate:
            cmd += ["--limit-rate", a.limit_rate]
        cmd.append(url)
        r, _abort = _run_download(cmd, dst, _cap)
        if _abort:
            print("  [x] 下载中止：%s（已删除半片，保护磁盘）" % _abort)
            try:
                os.remove(dst)
            except OSError:
                pass
            return 8
        if _cap > 0 and os.path.exists(dst) and os.path.getsize(dst) > _cap * 1.2:
            _got = os.path.getsize(dst)
            print("  [x] 下载体积异常 %d > 台账 %d（×1.2），删除并放弃这一条" % (_got, _cap))
            try:
                os.remove(dst)
            except Exception:
                pass
            return 8
        if r.returncode != 0:
            # 2026-12-04：部分源（如 ct.cdn.bgp.yt）对**不带 Range** 的整档 GET 返回 413，
            # curl 报 rc=22（HTTP error）。改为固定窗长分段拉取（每段自带 Range → 206）。
            size = int((d or {}).get("size") or 0)
            if not size:
                h = subprocess.run(["curl", "-sSIL", "-A", SRC_UA] + _proxy_args(a.src) + [url], capture_output=True, text=True)
                for line in (h.stdout or "").splitlines():
                    if line.lower().startswith("content-length:"):
                        try:
                            size = int(line.split(":", 1)[1].strip())
                        except ValueError:
                            size = 0
            if r.returncode in (22, 56) and size > 0:
                _dok2, _free2 = _disk_ok(size / 1e9)
                if not _dok2:
                    print("  ⛔ 分段拉取前磁盘余量 %.1fGB 不足（需 %.1fGB），放弃这一条"
                          % (_free2, size / 1e9 * 1.2 + DISK_MARGIN_GB))
                    return 9
                print("  整档 GET 被拒（rc=%d），改分段拉取 size=%.2f GB" % (r.returncode, size / 1e9))
                import chunked_fetch
                if chunked_fetch.fetch(url, dst, size, a.chunk_mib * 1024 * 1024) != 0:
                    print("  分段拉取失败")
                    return 5
            else:
                print("  下载失败 rc=%d %s" % (r.returncode, (r.stderr or "")[-160:]))
                return 5
        got = os.path.getsize(dst)
        print("  下载完成 %.2f GB，用时 %.0f 分" % (got / 1e9, (time.time() - t0) / 60))

    met = subprocess.run(["ffprobe", "-v", "error", "-show_entries",
                          "format=duration:stream=width,height,codec_name",
                          "-of", "json", dst], capture_output=True, text=True)
    try:
        info = json.loads(met.stdout)
        dur = float(info["format"]["duration"])
    except Exception:                                           # noqa: BLE001
        print("  ffprobe 读不出时长（不继续）：%s" % (met.stderr or "")[-120:])
        return 6
    print("  校验：%.1f 分钟（要求 ≥ %.0f）" % (dur / 60, a.min_minutes))
    if dur / 60 < a.min_minutes:
        print("  新文件更短 —— 不换")
        return 7
    # E541：同剪辑闸只对并存/换字节车道（电影换片走 _finish_staged，不受影响）。
    # 放在**上传之前**：5GB 的另一版剪辑传上去才发现默认卡内容变了，代价是白占一条 lane。
    if a.coexist:
        dok, dwhy, _dtol = swap_dur_gate(_rs_dur(a.rel), dur)
        print("  同剪辑：%s → %s" % (dwhy, "放行" if dok else "拒绝"), flush=True)
        if not dok:
            print("  ⛔ 不换（下载件与库内不是同一剪辑），删除临时副本")
            try:
                os.remove(dst)
            except OSError:
                pass
            return 14
        # E549：声明质量可能在施工时已过时（药还在、只是探针列表里没有它）。
        # 闸门立到**实测字节**上，仍在**上传之前**。
        _w = _h = 0
        try:
            for _s in (info.get("streams") or []):
                _sw, _sh = int(_s.get("width") or 0), int(_s.get("height") or 0)
                if _sw and _sh:                     # 取第一条有分辨率的流（音频流宽高为 0）
                    _w, _h = _sw, _sh
                    break
        except (TypeError, ValueError):
            _w = _h = 0
        _mbps_new = got * 8.0 / 1e6 / max(dur, 1.0)
        _qok, _qwhy, _qneed = preupload_quality_gate(a.rel, _w, _h, _mbps_new)
        print("  实测画质：%.2f Mbps%s（需 ≥ %.2f）→ %s"
              % (_mbps_new, (" / %dx%d" % (_w, _h)) if (_w and _h) else "（分辨率未知）",
                 _qneed, "放行" if _qok else "拒绝"), flush=True)
        if not _qok:
            print("  ⛔ 不换（%s），删除临时副本" % _qwhy)
            try:
                os.remove(dst)
            except OSError:
                pass
            return 13

    if not a.dry:
        # 下载和 ffprobe 可能持续很久，进入登记、扫描或换名前再次确认播放空闲。
        wait_for_playback_idle()
        if _movie_lock_fd is None:
            _movie_lock_fd = movie_mutation_lock()
            if _movie_lock_fd is not None:
                atexit.register(release_movie_mutation_lock, _movie_lock_fd)
            # 可能在等待另一条电影 mutation 释放锁期间开始播放，拿锁后重新确认。
            wait_for_playback_idle()
        if not a.coexist and not replace_target_current(a.rel):
            print("  ⛔ 目标已被其它电影 mutation 移走，跳过旧路径换片：%s" % a.rel, flush=True)
            try:
                os.remove(dst)
            except OSError:
                pass
            return 15

    class _A:
        pass

    _A.folder = a.rel.rsplit("/", 1)[0]
    _A.name = name
    _A.jobs = a.jobs
    _A.chunk = a.chunk_mib
    _A.dry = False
    _A.dst_name = a.dst_name

    if a.coexist:
        rc = _finish_coexist(_A, dst, got, t0)
        # E528：并存成立但用户卡片仍是旧片（rc=11）时，就地换成同路径换字节；
        # rc=0 时同样把 HQ 挪回旧名，避免「卡片还在旧条目的低画质」这类折叠不确定性。
        if a.swap_path and rc in (0, 11):
            print("  进入同路径换字节（--swap-path）…", flush=True)
            return swap_run(a.rel)
        return rc

    if a.legacy_finish:
        import repair_from_tg as R
        print("  进入旧收尾流程（先删旧 → 重传）…", flush=True)
        R._finish(_A(), dst, got, t0)
        return 0
    return _finish_staged(_A, dst, got, t0)


if __name__ == "__main__":
    sys.exit(main())

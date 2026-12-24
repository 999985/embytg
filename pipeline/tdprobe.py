#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""tdprobe.py —— 用 teldrive 的 HTTP Range 直读懂「这个文件到底能不能读」，不经过 FUSE。

为什么需要它（E028 的真根因）：
  入库流程是 `register_from_manifest()` → `wait_mount_file()` → `post_ingest.py`（通知 Emby）。
  `wait_mount_file` 只证明「文件出现在 rclone 挂载上」，**不证明读得出来**。
  于是坏文件（TG 侧 chunk 失效/限流）照样被通知给 Emby → Emby 的 ffprobe 去 FUSE 读
  → 读请求永久 pending → ffprobe 进 D 状态 → 连 SIGKILL 都杀不掉 → 容器变僵尸。
  实测过一次：`docker restart/kill/rm -f` 三种全报 "did not receive an exit event"。

  正确的拦截点在「通知 Emby 之前」。teldrive 有原生 Range 端点：
      GET /api/v1/files/{id}/content   Range: bytes=0-1048575
      → 206  Content-Range: bytes 0-1048575/10437185970
  走 HTTP 直连，不经过 FUSE，坏文件会在超时内失败（而不是挂死内核）。

探测策略（对齐 aetrix-emby-portal 的远程探测口径）：
  第一跳：头部 1 MiB（PROBE_HEAD）。8 MiB 反而会触发 ffprobe "File ended prematurely"，别调大。
  第二跳：尾部 2 MiB（PROBE_TAIL），只对 moov 在文件尾的 MP4/MOV 有意义；从 Content-Range
          拿到总大小后才发。两跳都不读整个文件，代价与文件大小无关。

用法（自检 / 批量体检）：
  python3 tdprobe.py --id <file_id>                  # 探一个
  python3 tdprobe.py --rel "TV/.../xxx.mp4"          # 按路径探（先查 id）
  python3 tdprobe.py --sweep --since-hours 48        # 扫最近登记的文件并隔离坏件
"""
import argparse
import json
import os
import re
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
RCLONE_CONF = "/opt/embytg/config/rclone.conf"
TD_BASE = os.environ.get("TD_BASE", "http://127.0.0.1:8080")
PROBE_HEAD = int(os.environ.get("PROBE_HEAD", str(1 * 1024 * 1024)))
PROBE_TAIL = int(os.environ.get("PROBE_TAIL", str(2 * 1024 * 1024)))
PROBE_TIMEOUT = float(os.environ.get("PROBE_TIMEOUT", "25"))
PROBE_RETRIES = int(os.environ.get("PROBE_RETRIES", "2"))


def api_key():
    """从 rclone.conf 读 teldrive 的 api_key（与 rclone 用同一份，避免双份凭证）。"""
    try:
        txt = open(RCLONE_CONF, encoding="utf-8").read()
        m = re.search(r"\[embytg\][^\[]*?api_key\s*=\s*(\S+)", txt, re.S)
        if m:
            return m.group(1).strip()
    except OSError:
        pass
    return os.environ.get("TD_API_KEY", "")


def _req(path, rng, timeout):
    h = {"X-Api-Key": api_key(), "User-Agent": "Mozilla/5.0"}
    if rng:
        h["Range"] = rng
    r = urllib.request.Request(TD_BASE + path, headers=h)
    with urllib.request.urlopen(r, timeout=timeout) as f:
        return f.getcode(), dict(f.headers), f.read(65536)


def _one_range(fid, rng, timeout):
    """返回 (ok, http_code, total_size or None, detail)。"""
    ok, code, total, detail, _body = _one_range_body(fid, rng, timeout)
    return ok, code, total, detail


def _one_range_body(fid, rng, timeout):
    """同 _one_range，但把 body 一起返回（结构体检要用前 64KB 的字节）。"""
    try:
        code, hdrs, body = _req("/api/v1/files/%s/content" % fid, rng, timeout)
    except urllib.error.HTTPError as e:
        return False, e.code, None, "HTTP %s" % e.code, b""
    except Exception as e:                                  # noqa: BLE001
        return False, "ERR", None, "%s: %s" % (type(e).__name__, str(e)[:60]), b""
    cr = hdrs.get("Content-Range") or hdrs.get("content-range") or ""
    total = None
    m = re.search(r"/(\d+)\s*$", cr)
    if m:
        total = int(m.group(1))
    if code not in (200, 206):
        return False, code, total, "unexpected code %s" % code, b""
    if not body:
        return False, code, total, "empty body", b""
    return True, code, total, "range=%s got=%d" % (cr or "-", len(body)), body


MP4_EXT = (".mp4", ".m4v", ".mov")


def mp4_index_status(head, total):
    """走查 mp4 顶层 box，判断索引（moov）是否存在。

    为什么需要（E169）：`probe_file` 只证明「头尾能读出字节」，不证明「容器结构完整」。
    实测 `当星光坠入花海 S01E07`：324 MB 文件、头尾都能读、teldrive 侧 ok=true，
    但顶层 box 是 `ftyp(28) + free(8) + 垃圾 4 字节 + mdat`——moov 索引根本不存在，
    ffprobe 报 `moov atom not found`，Emby 永远拿不到 MediaStreams（stage=emby_nofprobe）。
    这类坏文件重试探测一万次都不会好，只能在通知 Emby 之前就判死并重新下行。

    判据（保守，宁可 unknown 也不误杀）：
      - 命中顶层 moov            → ok
      - box 尺寸非法 / 超出文件尾 → dead（截断的上传就是这样）
      - 走完已知 box 恰好等于文件尾且无 moov → dead（索引缺失）
      - 其它                     → unknown（moov 可能在文件尾的普通 mp4，不做判定）
    """
    off = 0
    n = len(head)
    boxes = []
    while off + 8 <= n:
        size = int.from_bytes(head[off:off + 4], "big")
        typ = head[off + 4:off + 8]
        hdr = 8
        if size == 1:
            if off + 16 > n:
                return "unknown", "truncated_largesize@%d" % off
            size = int.from_bytes(head[off + 8:off + 16], "big")
            hdr = 16
        elif size == 0:
            size = total - off
        if typ == b"moov":
            return "ok", "moov@%d" % off
        if size < hdr or off + size > total:
            return "dead", "bad_box@%d type=%r size=%d total=%d boxes=%s" % (
                off, typ, size, total, boxes[:5])
        boxes.append((typ.decode("latin1", "replace"), size))
        off += size
        if len(boxes) > 64:
            return "unknown", "too_many_boxes"
    if off >= total:
        return "dead", "no_moov_at_eof boxes=%s" % (boxes[:6],)
    return "unknown", "moov_not_in_head boxes=%s" % (boxes[:6],)


def probe_file(fid, size=None, timeout=PROBE_TIMEOUT, retries=PROBE_RETRIES, ext=""):
    """探一个 teldrive 文件能不能读，并对 mp4 家族做容器结构体检。

    返回 (ok, detail_dict)。ext 为空时跳过结构体检（保持旧行为）。"""
    if not fid:
        return False, {"err": "no_file_id"}
    last = ""
    for attempt in range(retries + 1):
        ok, code, total, detail, body = _one_range_body(
            fid, "bytes=0-%d" % (PROBE_HEAD - 1), timeout)
        if ok:
            if ext.lower() in MP4_EXT and body:
                # 2026-12-24：内容其实是 Matroska/WebM（EBML 魔数 1A45DFA3）却被命名成 .mp4 的
                # 文件（实测 12 例，Emby 侧 Container=mkv 能正常播）。把 EBML 头当 ISO-BMFF
                # box 解析会读出 size=0x1a45dfa3=440786851 → 必判 bad_box@0 → dead → 改名 .bad。
                # 扩展名不可信，先看魔数：EBML 一律不做 moov 体检。
                if body[:4] != b"\x1a\x45\xdf\xa3":
                    st, why = mp4_index_status(body, total or size or 0)
                    if st == "dead":
                        return False, {"err": "mp4_index_missing", "why": why,
                                       "total": total, "head": detail,
                                       "attempt": attempt + 1}
            if total and total > PROBE_TAIL:
                ok2, code2, _t2, d2 = _one_range(
                    fid, "bytes=%d-%d" % (total - PROBE_TAIL, total - 1), timeout)
                if not ok2:
                    last = "tail_read_fail(%s)" % d2
                    time.sleep(3 * (attempt + 1))
                    continue
                return True, {"total": total, "head": detail, "tail": d2,
                              "attempt": attempt + 1}
            return True, {"total": total or size, "head": detail, "tail": "skip",
                          "attempt": attempt + 1}
        last = "%s(%s)" % (detail, code)
        if isinstance(code, int) and 400 <= code < 500 and code != 408:
            break                                  # 4xx 重试无意义
        time.sleep(3 * (attempt + 1))
    return False, {"err": last or "unknown"}


STATE_FILE = os.path.join(HERE, "logs", "td_bad_state.json")
# 通过过的文件缓存（fid -> 最近一次探测成功的时间戳）。
# 文件落地后内容不可变，探过一次就没必要每天重读；72h 窗口每天重探全量
# 是 2026-12-04 05:42 那轮被 systemd 1h 超时杀掉的直接原因（1187 个候选只探到 1106）。
# 有这份缓存，夜间任务只探「新落地 + 上次没验过」的文件。
OK_CACHE = os.path.join(HERE, "logs", "td_probe_ok.json")
OK_SAVE_EVERY = int(os.environ.get("TD_PROBE_SAVE_EVERY", "25"))
_OK_CACHE = {}
_OK_DIRTY = 0


def _load_ok():
    try:
        return json.load(open(OK_CACHE, encoding="utf-8"))
    except Exception:                                       # noqa: BLE001
        return {}


def _save_ok(cache):
    try:
        os.makedirs(os.path.dirname(OK_CACHE), exist_ok=True)
        tmp = OK_CACHE + ".tmp"
        json.dump(cache, open(tmp, "w", encoding="utf-8"))
        os.replace(tmp, OK_CACHE)
    except Exception:                                       # noqa: BLE001
        pass


def note_ok(fid, flush_every=None):
    """记一条「通过」并按批落盘；进程被 TERM 时由 handler 再 flush 一次。"""
    global _OK_DIRTY
    _OK_CACHE[str(fid)] = int(time.time())
    _OK_DIRTY += 1
    if _OK_DIRTY >= (flush_every or OK_SAVE_EVERY):
        _save_ok(_OK_CACHE)
        _OK_DIRTY = 0


def failure_kind(detail):
    """探测失败的定性：只有「容器结构确定缺失」才算坏件。

    2026-11-29 根因（`--sweep --quarantine` 把超时当成坏件）：
    `probe_file()` 的 False 有两种含义 ——
      ① `mp4_index_missing` / 截断 box：文件真的坏了，重试一万次也不会好；
      ② `TimeoutError` / `HTTP 5xx` / tail 读失败：**只是这次没测出来**。
    而 TG 后端冷读常态是 30-150 kB/s（PROBE_TIMEOUT=25s、3 次尝试），
    所以 ② 在一轮 1200 个文件的体检里必然出现（实测今日 7 个全是 TimeoutError）。
    旧代码对所有 False 一律计数，连续 2 次就把文件改名 `.bad` —— Emby 里等于
    少一集，且不会自愈。项目口径：读不动只记 unknown，不许判坏
    （docs/ERRORS.md E217「默认信任频道转发的字节」）。

    → 只有确定坏才返回 "dead"；其余一律 "unknown"（不计数、不清零、不隔离）。
    """
    err = str((detail or {}).get("err") or "")
    return "dead" if err.startswith("mp4_index_missing") else "unknown"


def register_failure(fid, detail, src=""):
    """按「连续两次**确定坏**才隔离」维护 td_bad_state，返回 item["quarantined"] 文案。

    unknown：不动计数（既不加也不清）—— 一次超时不该抹掉「已确认坏」的证据，
             也不该累积成「疑似坏」。
    dead   ：计数 +1，第 2 次才改名 `.bad`（改名后从库里摘掉，不可自愈）。
    """
    st = _load_state()
    kind = failure_kind(detail)
    if kind != "dead":
        return "unknown(%s)" % (str((detail or {}).get("err") or "")[:40] or "no_err")
    n = int(st.get(fid, 0)) + 1
    st[fid] = n
    _save_state(st)
    if n < 2:
        return "pending(第 %d 次失败，需连续 2 次)" % n
    if not src:
        return "no_src"
    dst = src + ".bad"
    try:
        if os.path.exists(src):
            os.rename(src, dst)          # rclone 挂载内 = 元数据操作，不搬字节
            st.pop(fid, None)
            _save_state(st)
            return dst
        return "mount_path_missing"
    except Exception as e:               # noqa: BLE001
        return "rename_fail:%s" % str(e)[:50]


def clear_state(fid):
    """读得出来 = 以前那次失败是抖动：计数清零（`成功一次即清零` 原来只在
    `--quarantine` 关闭的分支里实现，生产路径反而永远不清）。"""
    st = _load_state()
    if fid in st:
        st.pop(fid, None)
        _save_state(st)


def _load_state():
    try:
        return json.load(open(STATE_FILE, encoding="utf-8"))
    except Exception:                                       # noqa: BLE001
        return {}


def _save_state(st):
    try:
        os.makedirs(os.path.dirname(STATE_FILE), exist_ok=True)
        tmp = STATE_FILE + ".tmp"
        json.dump(st, open(tmp, "w", encoding="utf-8"))
        os.replace(tmp, STATE_FILE)
    except Exception:                                       # noqa: BLE001
        pass


def find_id_by_rel(rel):
    """按相对路径查 teldrive 的 file id（走 PG，比遍历 API 快）。"""
    import subprocess
    name = rel.rstrip("/").rsplit("/", 1)[-1]
    try:
        out = subprocess.run(
            ["docker", "exec", "teldrive-postgres", "psql", "-U", "teldrive",
             "-d", "teldrive", "-tAc",
             "select id from files where name=%s limit 1" % _q(name)],
            capture_output=True, text=True, timeout=60)
        v = (out.stdout or "").strip()
        return v.splitlines()[0] if v else ""
    except Exception:                                       # noqa: BLE001
        return ""


def _q(s):
    return "'" + str(s).replace("'", "''") + "'"


def playback_active():
    gate = os.path.join(HERE, 'playback_upload_gate.py')
    if not os.path.isfile(gate):
        return False
    try:
        result = subprocess.run([sys.executable, gate, '--json'],
                                capture_output=True, text=True, timeout=10)
        return result.returncode == 75
    except (OSError, subprocess.SubprocessError, ValueError):
        return False


def background_busy():
    if playback_active():
        return 'playback_active'
    try:
        sys.path.insert(0, HERE)
        from prewarm import prewarm_busy
        if prewarm_busy():
            return 'upload_or_scan_busy'
    except Exception:
        return None
    return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--id")
    ap.add_argument("--rel")
    ap.add_argument("--sweep", action="store_true")
    ap.add_argument("--recheck-hours", type=float, default=168,
                    help="通过过的文件多少小时内不再重探（默认 168h）")
    ap.add_argument("--recheck-all", action="store_true",
                    help="忽略 OK 缓存，全量重探（排障用）")
    ap.add_argument("--max-files", type=int, default=900,
                    help="单轮最多探多少个（0=不限），防止再被 TimeoutStartSec 砍在半路")
    ap.add_argument("--since-hours", type=float, default=48)
    ap.add_argument("--min-mb", type=int, default=100,
                    help="只探大于该体积的文件（MB）")
    ap.add_argument("--quarantine", action="store_true",
                    help="把读不出来的文件在同目录改名成 .bad（Emby 不识别该扩展名）")
    ap.add_argument("--head", type=int)
    ap.add_argument("--tail", type=int)
    ap.add_argument("--timeout", type=float)
    a = ap.parse_args()
    global PROBE_HEAD, PROBE_TAIL, PROBE_TIMEOUT
    if a.head:
        PROBE_HEAD = a.head
    if a.tail:
        PROBE_TAIL = a.tail
    if a.timeout:
        PROBE_TIMEOUT = a.timeout

    if a.id:
        ok, d = probe_file(a.id, timeout=a.timeout or PROBE_TIMEOUT)
        print(json.dumps({"id": a.id, "ok": ok, **d}, ensure_ascii=False))
        return 0 if ok else 2

    if a.rel:
        fid = find_id_by_rel(a.rel)
        if not fid:
            print(json.dumps({"rel": a.rel, "ok": None, "err": "file_id_not_found"},
                             ensure_ascii=False))
            return 2
        ok, d = probe_file(fid, timeout=a.timeout or PROBE_TIMEOUT,
                           ext=os.path.splitext(a.rel)[1])
        print(json.dumps({"rel": a.rel, "id": fid, "ok": ok, **d}, ensure_ascii=False))
        return 0 if ok else 2

    if a.sweep:
        import subprocess
        busy_reason = background_busy()
        if busy_reason:
            print('后台读取闸门：%s，延后 teldrive 健康扫描' % busy_reason)
            return 0
        cut = int(time.time() - a.since_hours * 3600)
        # 递归 CTE 拼完整路径（files 表只有 parent_id，没有 path 列）
        # 关键：只输出「目标文件」一行（distinct on id + max lvl），否则递归会把
        # 父目录也带进结果集 —— 探测文件夹 id 必然 4xx，会被误报成坏件。
        sql = ("with recursive targets as ("
               " select id from files where kind='file' and size>%d"
               " and (created_at is null or created_at > to_timestamp(%d))),"
               " up as ("
               " select f.id, f.parent_id, f.name::text as path, 0 as lvl"
               " from files f join targets t on f.id=t.id"
               " union all"
               " select f.id, f.parent_id, f.name||'/'||u.path, u.lvl+1"
               " from files f join up u on f.id=u.parent_id)"
               " select distinct on (u.id) u.id||'|'||u.path"
               " from up u join targets t on t.id=u.id"
               " order by u.id desc, u.lvl desc"
               % (a.min_mb * 1048576, cut))
        out = subprocess.run(
            ["docker", "exec", "teldrive-postgres", "psql", "-U", "teldrive",
             "-d", "teldrive", "-tAc", sql],
            capture_output=True, text=True, timeout=600)
        rows_all = [l for l in (out.stdout or "").strip().splitlines() if "|" in l]
        now = int(time.time())
        recheck_cut = now - int(a.recheck_hours * 3600)
        prune_cut = now - max(int(a.recheck_hours * 2), 720) * 3600
        cache = {k: int(v) for k, v in _load_ok().items() if int(v) >= prune_cut}
        bad_state = _load_state()
        rows, skipped = [], 0
        for line in rows_all:
            fid0 = line.split("|", 1)[0].strip()
            # 上次确认坏的要重探（攒到第 2 次才隔离）；其它已验过的直接跳过
            if (not a.recheck_all and cache.get(fid0, 0) >= recheck_cut
                    and fid0 not in bad_state):
                skipped += 1
                continue
            rows.append(line)
        if a.max_files and len(rows) > a.max_files:
            print("候选 %d 个（>%dMB / 近 %.0f 小时），已验跳过 %d，本轮取前 %d"
                  % (len(rows_all), a.min_mb, a.since_hours, skipped, a.max_files),
                  flush=True)
            rows = rows[:a.max_files]
        else:
            print("候选 %d 个（>%dMB / 近 %.0f 小时），已验跳过 %d"
                  % (len(rows_all), a.min_mb, a.since_hours, skipped), flush=True)
        global _OK_DIRTY
        _OK_CACHE.clear()
        _OK_CACHE.update(cache)
        _OK_DIRTY = 0

        def _flush_ok(*_a):
            global _OK_DIRTY
            if _OK_CACHE:
                _save_ok(_OK_CACHE)
                _OK_DIRTY = 0

        def _on_term(signum, frame):
            _flush_ok()                      # TimeoutStartSec 的 TERM 不再丢进度
            raise SystemExit(0)

        signal.signal(signal.SIGTERM, _on_term)
        bad = []
        for line in rows:
            busy_reason = background_busy()
            if busy_reason:
                print('后台读取闸门：%s，本轮停止 teldrive 健康扫描' % busy_reason)
                break
            fid, rel = line.split("|", 1)
            fid = fid.strip()
            if rel.rstrip("/").rsplit("/", 1)[-1].endswith(".bad"):
                # 已隔离的不要再探：它们必然读不出来（实测 7 个 × ~84s = 每轮白烧 10 分钟）
                continue
            ok, d = probe_file(fid, ext=os.path.splitext(rel)[1])
            tag = "OK " if ok else "BAD"
            print("  %-3s %s" % (tag, rel[:100]), flush=True)
            if ok:
                if a.quarantine:
                    clear_state(fid)
                note_ok(fid)
                continue
            item = {"id": fid, "rel": rel, **d}
            if a.quarantine:
                item["quarantined"] = register_failure(
                    fid, d,
                    src=os.path.join("/opt/embytg/mnt/embytg", rel.lstrip("/")))
                print("       -> %s" % item["quarantined"], flush=True)
            else:
                st = _load_state()
                st.pop(fid, None)
                _save_state(st)
            bad.append(item)
        _flush_ok()
        print("\n扫描 %d 个，坏件 %d 个，已验缓存 %d 条"
              % (len(rows), len(bad), len(_OK_CACHE)))
        if bad:
            p = os.path.join(HERE, "logs", "td_bad_files_%s.json"
                             % time.strftime("%Y%m%d_%H%M%S"))
            os.makedirs(os.path.dirname(p), exist_ok=True)
            json.dump(bad, open(p, "w", encoding="utf-8"),
                      ensure_ascii=False, indent=1)
            print("清单 -> %s" % p)
        return 0
    ap.print_help()
    return 1


if __name__ == "__main__":
    sys.exit(main())

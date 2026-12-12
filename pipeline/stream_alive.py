#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""stream_alive.py —— 候选的「可下载性」廉价判据：Range 0-1023 → 200/206。

为什么需要它（E544，BACKLOG 745 的下一件）
  探针的 `medicine` 只代表**源站元数据里有这个版本**，不代表直链现在能取到字节。
  E541/E542 真跑 4 个样本，3 个死在源侧（lite 老 id 直链 rc=22、分段 0.0%），
  批量每次都是「先下 40–66s 失败、睡 180s 再撞一次」才发现，白占车道。
  本模块把这件事提前成 1 个请求（lite 这类要先建播放会话的源是 2 个）。

判据不另造（M68）
  URL 用 `replace_movie_from_source._stream_plan`（与施工唯一出口同源：
  src_guard 的 token、lite 的 PlaybackInfo 会话、UA=Hills、config/source_proxy.json
  的 socks 代理），这里只负责发一个 `Range: bytes=0-1023` 的 GET 并判结果。

三态，不是布尔（M57 的同型教训：把「没问成」写成「坏了」会把药藏起来）
  True  —— 200/206 且拿到字节，且首字节不是 HTML/JSON 错误页；
  False —— 404/410/416/451，或 200/206 但 0 字节/HTML 错误页：可以记死链；
  None  —— 没 token / 401/403 / 429 / 5xx / 超时 / 连不上：**不许**记死链。

用法:
    python3 stream_alive.py --src lite.cn2gias.uk --src-id 2667255
    python3 stream_alive.py --rel "TV/…/玫瑰丛生 S01E15 - 2160p.mp4" [--cap 3]
"""
import argparse
import json
import os
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

PROBE_BYTES = 1024
MAX_FILESIZE = 1 << 20          # 服务器忽略 Range 时别把整档拖下来（Content-Length > 1MB → curl rc=63）
DEFAULT_TIMEOUT = float(os.environ.get("ALIVE_TIMEOUT") or 30)
_LAST = {}                      # label -> 上次请求时刻（本进程内单源串行，间隔同 src_guard）


def pace(label):
    """同一个源两次 Range 请求之间 ≥ src_guard.MIN_INTERVAL（1.6s）。

    这是**字节请求**（和它要替代的那次下载同类），src_guard.get 只管 JSON 元数据，
    但「单源并发 1、间隔 ≥1.6s」这条规约对源站一视同仁，这里自己守。
    """
    try:
        import src_guard as SG
        gap = float(SG.MIN_INTERVAL)
    except Exception:                                          # noqa: BLE001
        gap = 1.6
    wait = gap - (time.time() - _LAST.get(label, 0.0))
    if wait > 0:
        time.sleep(wait)
    _LAST[label] = time.time()


def _resolve(label):
    """源站入口（host/token）—— 生产唯一真源是 src_guard，取不到返回 {}。"""
    import replace_movie_from_source as R
    return R._guard_source(label)


def _plan(label, item_id, g):
    """→ (url, headers, primed, proxy_args, ua)。与施工侧同一份拼法。"""
    import replace_movie_from_source as R
    st = R._SrcSt(label, g["host"], g["token"], R.SRC_UA)
    url, hdr, primed = R._stream_plan(label, item_id, st)
    return url, hdr, primed, R._proxy_args(label), R.SRC_UA


def magic_of(head):
    """首段字节的容器签名 → 名字。HTML/JSON = 源站回的错误页，不是视频。"""
    b = head or b""
    if not b:
        return "empty"
    if b[:4] == b"\x1aE\xdf\xa3":
        return "mkv"
    if b[4:8] == b"ftyp":
        return "mp4"
    if b[0] == 0x47:
        return "ts"
    if b[:4] == b"RIFF":
        return "avi"
    s = b[:96].lstrip().lower()
    if s.startswith(b"<html") or s.startswith(b"<!doctype") or s.startswith(b"<?xml") \
            or s.startswith(b"{") or s.startswith(b"<body"):
        return "text"
    return "unknown"


def _curl(host_url, timeout, hdr, proxy, ua, runner):
    """发一个 Range GET，返回 (rc, status, nbytes, body_head, secs)。"""
    fd, tmp = tempfile.mkstemp(prefix="embytg_alive_")
    os.close(fd)
    cmd = (["curl", "-sS", "--max-time", "%.0f" % max(1, timeout),
            "-r", "0-%d" % (PROBE_BYTES - 1), "--max-filesize", str(MAX_FILESIZE),
            "-A", ua] + list(hdr) + list(proxy) +
           ["-o", tmp, "-w", "%{http_code} %{size_download}", host_url])
    t0 = time.time()
    try:
        if runner:
            rc, out, _err = runner(cmd)
        else:
            p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout + 15)
            rc, out = p.returncode, p.stdout
        head = b""
        try:
            with open(tmp, "rb") as f:
                head = f.read(PROBE_BYTES)
        except OSError:
            pass
    finally:
        try:
            os.remove(tmp)
        except OSError:
            pass
    try:
        status, nbytes = [int(x) for x in (out or "").strip().split()[:2]]
    except (ValueError, TypeError):
        status, nbytes = 0, len(head)
    return rc, status, nbytes, head, round(time.time() - t0, 1)


def probe(label, item_id, timeout=None, runner=None):
    """单个候选 → {"ok": True/False/None, "status", "bytes", "why", "magic", "secs"}。"""
    timeout = float(timeout or DEFAULT_TIMEOUT)
    out = {"ok": None, "status": 0, "bytes": 0, "why": "", "magic": "", "primed": False,
           "src": str(label or ""), "id": str(item_id or ""), "secs": 0.0}
    if not label or not item_id:
        out["why"] = "no_target"
        return out
    g = _resolve(label) or {}
    if not g.get("host") or not g.get("token"):
        out["why"] = "no_token"                 # 没入口 ≠ 死链：不许记死链
        return out
    try:
        url, hdr, primed, proxy, ua = _plan(label, item_id, g)
    except Exception as e:                       # noqa: BLE001
        out["why"] = "plan:%s" % str(e)[:60]
        return out
    out["primed"] = bool(primed)
    if not runner:                       # 注入 transport（测试）不需要也不该 sleep
        pace(label)
    rc, status, nbytes, head, secs = _curl(url, timeout, hdr, proxy, ua, runner)
    out.update({"status": status, "bytes": nbytes, "secs": secs,
                "magic": magic_of(head), "rc": rc})
    if rc == 63:                                 # 服务器忽略 Range，但确实在出字节
        out.update({"ok": True, "why": "range_ignored"})
    elif status in (200, 206):
        if nbytes <= 0 or not head:
            out.update({"ok": False, "why": "empty_body"})
        elif out["magic"] == "text":
            out.update({"ok": False, "why": "html_or_json"})
        else:
            out.update({"ok": True, "why": "ok"})
    elif status in (404, 410, 416, 451):
        out.update({"ok": False, "why": "http_%d" % status})
    elif status in (401, 403):
        out["why"] = "http_%d(权限/token，不记死链)" % status
    elif status == 429:
        out["why"] = "http_429(限流，不记死链)"
    elif 500 <= status < 600:
        out["why"] = "http_%d(源站故障，不记死链)" % status
    else:
        out["why"] = ("curl_rc%d" % rc) if rc else "no_status"
    return out


def probe_rel(rel, cap=3, inv_path=None):
    """按库存里这一集的候选（码率降序，带 id 的）逐个探，最多 cap 个。"""
    import probe_lowq_sources as P
    inv = P.load_inv(inv_path)
    entry = inv.get(rel) or {}
    cands = [c for c in (entry.get("cands") or []) if c.get("id")]
    cands.sort(key=lambda c: -(c.get("mbps") or 0))
    out = []
    for c in cands[:max(1, int(cap))]:
        out.append(probe(c.get("source"), c.get("id")))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--src")
    ap.add_argument("--src-id")
    ap.add_argument("--rel")
    ap.add_argument("--cap", type=int, default=3)
    ap.add_argument("--timeout", type=float, default=0.0)
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args()
    if a.src and a.src_id:
        r = probe(a.src, a.src_id, timeout=a.timeout or None)
        print(json.dumps(r, ensure_ascii=False))
        return 0 if r.get("ok") is True else (3 if r.get("ok") is False else 2)
    if a.rel:
        rows = probe_rel(a.rel, cap=a.cap)
        for r in rows:
            print("%-6s %-4s %6s %s/%s %s" % (r.get("ok"), r.get("status"),
                                              r.get("bytes"), r.get("src"),
                                              r.get("id"), r.get("why")))
        if not rows:
            print("库存里没有带 id 的候选（先跑 probe_lowq_sources --rel）")
            return 2
        return 0 if any(r.get("ok") is True for r in rows) else 3
    raise SystemExit("give --src --src-id / --rel")


if __name__ == "__main__":
    sys.exit(main())

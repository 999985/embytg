#!/usr/bin/env python3
"""pt_fetch.py —— 财神（cspt.cc）取种：搜 → 挑 → 下 → 等 → 给本地路径。

设计原则（安全第一，用户 2026-12-09「在安全的前提下尽可能用 PT」）
---------------------------------------------------------------
1. **只挑，不猜**：按 做种数 / 体积 / 促销 / 集数 打分，挑不到就返回 None，不硬下。
2. **三道闸**（任一不过就拒绝，不靠人记）：
   · 磁盘：剩余空间必须 ≥ 2× 种子体积（下到一半撑爆盘比不下更糟）；
   · 分享率：下载量 >50GB 且分享率 <0.6 时只允许免费种（站规 >50GB 需 0.4）；
   · 体积：单种 ≤ --max-gb（默认 12GB，本机只剩 38G）。
3. **只加不删**：下载完成即保种，不设 ratio 上限（删种 = 放弃上传量）。
4. 首次下载会 302 到 downloadnotice，必须 POST 表单才给 .torrent（skill 第四步）。

用法
----
    python3 pt_fetch.py --title Banshee --ep S03E05 --dry        # 只看挑中哪个
    python3 pt_fetch.py --title Banshee --ep S03E05 --apply      # 真下
    python3 pt_fetch.py --id 67116 --apply --wait 1800           # 按 id 下整季
    python3 pt_fetch.py --title 遮天 --ep S01E193 --apply --json
"""
import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import time
import urllib.parse

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import pt_search as PS                                          # noqa: E402

CK = "/opt/embytg/config/.cspt_cookies.txt"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"
RPC = "127.0.0.1:9091"
DL_DIR = "/opt/pt"                 # 宿主路径；容器里是 /data
TORRENT_DIR = "/opt/pt/torrents"
BASE = "https://cspt.cc/"


def sh(args, timeout=60):
    r = subprocess.run(args, capture_output=True, text=True, timeout=timeout)
    return r.returncode, (r.stdout or "") + (r.stderr or "")


def cookie():
    try:
        return open(CK, encoding="utf-8").read().strip()
    except Exception:                                          # noqa: BLE001
        return ""


def free_gb(path=DL_DIR):
    st = shutil.disk_usage(path)
    return st.free / (1024 ** 3)


def account():
    """读 usercp：返回 (上传GB, 下载GB, 分享率)。读不到返回 None。"""
    try:
        import cspt_watch as W
        s = W.parse_usercp(W.fetch("usercp.php"))
        return s
    except Exception:                                          # noqa: BLE001
        return None


def gate(row, max_gb, acct=None):
    """返回 (ok, 原因)。三道闸。"""
    if row["gb"] > max_gb:
        return False, "体积 %.2fGB > 上限 %.1fGB" % (row["gb"], max_gb)
    fg = free_gb()
    if fg < row["gb"] * 2:
        return False, "磁盘剩余 %.1fGB < 2×%.2fGB" % (fg, row["gb"])
    if acct:
        dl = acct.get("downloaded") or 0
        ratio = acct.get("ratio") or 0
        if dl > 50 and ratio < 0.6 and not row["free"]:
            return False, "分享率 %.2f 偏低（下载 %.1fGB），只允许免费种" % (ratio, dl)
    return True, ""


def score(row, want_ep=""):
    """挑种排序键：集数精确命中 > 做种多 > 体积小（同档）。"""
    ep_hit = 1 if want_ep and want_ep.upper() in (row["ep"] or "") else 0
    # 免费优先（省分享率），做种多优先（下得动）
    return (ep_hit, 1 if row["free"] else 0, row["seeds"], -row["gb"])


def pick(rows, want_ep="", max_gb=12.0, min_seeds=2, acct=None):
    """从候选里挑一个；挑不到返回 (None, 原因)。"""
    if not rows:
        return None, "搜索无结果"
    cand = []
    why = []
    for r in rows:
        ok, reason = gate(r, max_gb, acct)
        if not ok:
            why.append("%s: %s" % (r["id"], reason))
            continue
        if r["seeds"] < min_seeds:
            why.append("%s: 做种 %d < %d" % (r["id"], r["seeds"], min_seeds))
            continue
        cand.append(r)
    if not cand:
        return None, "全部被闸门拦下（%s）" % "；".join(why[:4])
    cand.sort(key=lambda r: score(r, want_ep), reverse=True)
    best = cand[0]
    if want_ep and best["ep"] and want_ep.upper() not in best["ep"].upper():
        return None, "有候选但都不含 %s（最近的是 %s）" % (want_ep, best["ep"])
    return best, ""


def _torrent_bytes(tid):
    """拿 .torrent 字节。首次下载会被 302 到 downloadnotice，需 POST 表单。"""
    ck = cookie()
    url = BASE + "download.php?id=%s" % tid
    r = subprocess.run(["curl", "-s", "-L", "-c", "/tmp/ptjar.txt", "-b", ck,
                        "-A", UA, "--max-time", "40", "-D", "/tmp/pthdr.txt",
                        "-o", "/tmp/ptbody.bin", url], capture_output=True, text=True)
    hdr = ""
    try:
        hdr = open("/tmp/pthdr.txt", encoding="utf-8", errors="ignore").read()
    except Exception:                                          # noqa: BLE001
        pass
    data = b""
    try:
        data = open("/tmp/ptbody.bin", "rb").read()
    except Exception:                                          # noqa: BLE001
        pass
    # 正常 .torrent 是 bencode，以 d 开头
    if data[:1] == b"d":
        return data, ""
    # 需要确认首次下载通知
    if "downloadnotice" in hdr or b"downloadnotice" in data[:4000] or b"firsttime" in data[:4000]:
        r2 = subprocess.run(["curl", "-s", "-L", "-c", "/tmp/ptjar.txt", "-b", ck,
                             "-A", UA, "--max-time", "40",
                             "-d", "id=%s&type=firsttime&hidenotice=1&submit=提交" % tid,
                             BASE + "downloadnotice.php"],
                            capture_output=True, text=True)
        r3 = subprocess.run(["curl", "-s", "-L", "-c", "/tmp/ptjar.txt", "-b", ck,
                             "-A", UA, "--max-time", "60", "-o", "/tmp/ptbody.bin",
                             "-w", "%{http_code}", url], capture_output=True, text=True)
        try:
            data = open("/tmp/ptbody.bin", "rb").read()
        except Exception:                                      # noqa: BLE001
            data = b""
        if data[:1] != b"d":
            return b"", "确认后仍拿不到 .torrent（http=%s, %d bytes）" % (r3.stdout.strip(), len(data))
        return data, ""
    return b"", "download.php 返回的不是种子（%d bytes）" % len(data)


def _rpc(payload, timeout=25):
    """直连 transmission RPC，返回 arguments（失败抛 RuntimeError）。

    不能只用 `transmission-remote`：它对 `torrent-duplicate` / `invalid or corrupt
    torrent file` 都打印 "responded: success"，看不出真实结果。
    """
    import urllib.request
    import urllib.error
    url = "http://%s/transmission/rpc" % RPC
    req = urllib.request.Request(url, data=json.dumps(payload).encode())
    try:
        r = json.load(urllib.request.urlopen(req, timeout=timeout))
    except urllib.error.HTTPError as e:
        req.add_header("X-Transmission-Session-Id",
                       e.headers.get("X-Transmission-Session-Id") or "")
        r = json.load(urllib.request.urlopen(req, timeout=timeout))
    if r.get("result") != "success":
        raise RuntimeError(r.get("result") or "rpc failed")
    return r.get("arguments") or {}


def add_to_transmission(path, wait_s=0, name_hint="", max_gb=12.0):
    """加种并等完成。返回 (ok, 消息, 本地文件列表)。

    ⚠ 路径必须是**容器内**路径（守护进程在容器里，宿主 /opt/pt 挂成 /data）：
    传宿主的 /opt/pt/xxx 会得到 `invalid or corrupt torrent file`。
    """
    cpath = path.replace(DL_DIR, "/data", 1)
    try:
        a = _rpc({"method": "torrent-add",
                  "arguments": {"filename": cpath, "download-dir": "/data"}})
    except RuntimeError as e:
        return False, "加种失败：%s" % e, []
    t = a.get("torrent-added") or a.get("torrent-duplicate") or {}
    tid = t.get("id")
    dup = "torrent-duplicate" in a
    if not tid:
        return False, "加种无返回 id：%s" % json.dumps(a, ensure_ascii=False)[:120], []
    # 真实体积复核：列表页的体积是「该行标称」，季包/合集的 .torrent 常常
    # 名字写 S01E170、实际是一个整季包。加完立刻读 totalSize，超上限就撤种。
    try:
        g = _rpc({"method": "torrent-get",
                  "arguments": {"ids": [tid], "fields": ["totalSize", "name"]}})
        ts = (g.get("torrents") or [{}])[0]
        real_gb = (ts.get("totalSize") or 0) / 1024 ** 3
        if real_gb > max_gb * 1.05:
            _rpc({"method": "torrent-remove", "arguments": {"ids": [tid], "delete-local-data": False}})
            return False, "真实体积 %.2fGB > 上限 %.1fGB，已撤种" % (real_gb, max_gb), []
    except RuntimeError:
        pass
    if not wait_s:
        return True, "已加种 id=%s%s" % (tid, "（已存在）" if dup else ""), []
    t0 = time.time()
    last = 0.0
    while time.time() - t0 < wait_s:
        try:
            g = _rpc({"method": "torrent-get",
                      "arguments": {"ids": [tid], "fields": ["percentDone", "status",
                                                             "name", "downloadDir"]}})
            ts = g.get("torrents") or []
            if ts:
                last = ts[0]["percentDone"] * 100
                if ts[0]["percentDone"] >= 1.0:
                    name = ts[0].get("name") or name_hint
                    return True, "下载完成 id=%s %.0f%% %s" % (tid, last, name[:60]), \
                        _find_files(name)
        except RuntimeError:
            pass
        time.sleep(15)
    return False, "等待超时（%ds），最后进度 %.0f%%" % (wait_s, last), []


def _find_files(name_hint):
    """只在**这个种自己的目录**里找视频，不扫全盘。

    旧实现带 `or True`，会把 /opt/pt 下别的种的片子一起列出来（实测把
    重生狼王的 E18/E20 当成「本次下载的文件」返回），下游会拿错文件入库。
    """
    if not name_hint:
        return []
    base = os.path.join(DL_DIR, name_hint)
    if not os.path.isdir(base):
        # 单文件种直接落在下载根目录
        for ext in (".mkv", ".mp4", ".ts", ".avi", ".m4v"):
            p = os.path.join(DL_DIR, name_hint + ext)
            if os.path.exists(p):
                return [(p, os.path.getsize(p))]
        return []
    out = []
    for dirpath, _dirs, files in os.walk(base):
        for f in files:
            if f.lower().endswith((".mkv", ".mp4", ".ts", ".avi", ".m4v")):
                p = os.path.join(dirpath, f)
                out.append((p, os.path.getsize(p)))
    out.sort(key=lambda x: -x[1])
    return out[:20]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--title", default="")
    ap.add_argument("--id", default="")
    ap.add_argument("--ep", default="")
    ap.add_argument("--tmdb", type=int, default=0, help="剧集 TMDB id（严格匹配模式）")
    ap.add_argument("--season", type=int, default=0)
    ap.add_argument("--ep-no", type=int, default=0)
    ap.add_argument("--max-gb", type=float, default=12.0)
    ap.add_argument("--min-seeds", type=int, default=2)
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--wait", type=int, default=0, help="等待完成的秒数")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args()

    if not a.title and not a.id:
        ap.error("要给 --title 或 --id")

    acct = account()
    if a.id:
        row = {"id": a.id, "name": "id=%s" % a.id, "gb": 0.0, "seeds": 99,
               "free": True, "ep": "", "promo": []}
        rows = [row]
    elif a.tmdb and a.season and a.ep_no:
        # 严格匹配：原名 + 季集号 + 剧名特征词（pt_match 三重过滤）
        import pt_match as PM
        ranked, why_m, titles = PM.find(a.tmdb, a.season, a.ep_no, a.max_gb,
                                        a.min_seeds, [a.title] if a.title else [])
        rows = ranked
        if not rows:
            print(json.dumps({"ok": False, "why": why_m, "titles": titles},
                             ensure_ascii=False) if a.json
                  else "✘ 严格匹配无果：%s（搜过 %s）" % (why_m, " / ".join(titles)))
            return 1
    else:
        rows = [r for r in PS.search(a.title) if r["name"]]
    best, why = pick(rows, a.ep, a.max_gb, a.min_seeds, acct) if not a.id else (rows[0], "")
    if not best:
        print(json.dumps({"ok": False, "why": why, "candidates": len(rows)},
                         ensure_ascii=False) if a.json else "✘ %s（候选 %d）" % (why, len(rows)))
        return 1
    info = {k: best.get(k) for k in ("id", "name", "gb", "seeds", "promo", "free", "ep", "added")}
    if not a.apply:
        print(json.dumps({"ok": True, "dry": True, "pick": info}, ensure_ascii=False, indent=1)
              if a.json else "挑中 %s  %.2fGB  种%d  %s  %s" % (
                  best["id"], best["gb"], best["seeds"],
                  "+".join(best["promo"]) or "-", best["name"][:70]))
        return 0

    data, err = _torrent_bytes(best["id"])
    if not data:
        print("✘ %s" % err)
        return 1
    os.makedirs(TORRENT_DIR, exist_ok=True)
    tp = os.path.join(TORRENT_DIR, "%s.torrent" % best["id"])
    open(tp, "wb").write(data)
    ok, msg, files = add_to_transmission(tp, a.wait, best["name"], a.max_gb)
    res = {"ok": ok, "msg": msg, "torrent": tp, "pick": info,
           "files": [{"path": p, "gb": round(s / 1024 ** 3, 2)} for p, s in files]}
    print(json.dumps(res, ensure_ascii=False, indent=1) if a.json
          else ("✔ " if ok else "✘ ") + msg)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())

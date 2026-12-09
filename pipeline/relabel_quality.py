#!/usr/bin/env python3
"""relabel_quality.py —— 修正「文件名画质高报」的存量（标 2160p 实为 1080p 等）。

为什么要做：文件名里的画质档位是给人看的，客户端和用户都按它判断「这是不是 4K」。
实测 2442 条高报（大量剧集整季标 2160p 实际全是 1080p），属于假 4K 的另一种形态：
不是码率不够，而是名字说谎。

判定一律用台账里的真实 width/height（`resource_state`），不看名字——名字正是被纠正的对象。
改名走唯一出口 `retitle_tmdb.py`（它负责 teldrive 行、state_key、侧车 NFO、送扫），
本脚本只负责挑对象、算新名字、控节奏。

用法：
    python3 relabel_quality.py --limit 20 --dry-run
    python3 relabel_quality.py --limit 200 --apply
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
DB = os.path.join(HERE, "tg.db")
RETITLE = os.path.join(HERE, "retitle_tmdb.py")
LOG = os.path.join(HERE, "logs", "relabel_quality.log")
RANK = {"2160p": 4, "1080p": 3, "720p": 2, "SD": 1}
NAME_RE = re.compile(r"-\s*(2160p|1080p|720p|SD)(?=[.\s]|$)")


def log(msg):
    line = "%s %s" % (time.strftime("%Y-%m-%d %H:%M:%S"), msg)
    print(line)
    try:
        with open(LOG, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:                                          # noqa: BLE001
        pass


def tier_of(w, h):
    if w >= 3000 or h >= 1800:
        return "2160p"
    if w >= 1700 or h >= 1000:
        return "1080p"
    if w >= 1200 or h >= 700:
        return "720p"
    return "SD"


def _vfs_refresh(reldir):
    """改名后让 teldrive 的 VFS 立刻看到新名字（否则挂载点还是旧名，契约 C1 会掉）。

    E434（2026-12-09）：原来只发 `vfs/refresh`，而且 `recursive` 传的是 bool ——
    实测 rclone 对 bool 直接 500，响应还被吞掉，于是改名后挂载点一直显示旧名；
    Emby 依据旧名入库，契约 C1 立刻报「仅Emby / 缺Emby」各 N 条（乔家的儿女 10 对）。
    正确顺序与参数：先 `vfs/forget` 丢掉整棵目录缓存，再
    `vfs/refresh`（recursive 必须传字符串 "true"），失败要能看见。
    """
    body = json.dumps({"dir": reldir})
    try:
        subprocess.run(["curl", "-sS", "-X", "POST", "http://127.0.0.1:5572/vfs/forget",
                        "-H", "Content-Type: application/json", "-d", body],
                       capture_output=True, timeout=60)
        r = subprocess.run(["curl", "-sS", "-X", "POST", "http://127.0.0.1:5572/vfs/refresh",
                            "-H", "Content-Type: application/json",
                            "-d", json.dumps({"dir": reldir, "recursive": "true"})],
                           capture_output=True, text=True, timeout=120)
        if r.returncode != 0 or '"OK"' not in (r.stdout or ""):
            print("  ⚠ vfs refresh 未确认: %s" % ((r.stdout or r.stderr or "")[:120],))
    except Exception as e:                                      # noqa: BLE001
        print("  ⚠ vfs refresh 异常: %s" % str(e)[:100])


def _err_tail(text, width=200):
    """失败原因要留住那句异常，而不是最后 120 个字符。

    2026-12-09（E435）：04:21/04:22 两条失败在日志里只剩
    `.rel))                  ^^^^^^^^^^^^^^^ sqlite3.OperationalError: database is locked`，
    前面「哪一句 SQL、哪个调用点」全被截掉了，复盘只能重跑。
    """
    lines = [ln.rstrip() for ln in text.splitlines() if ln.strip()]
    for ln in reversed(lines):
        if "Error" in ln or "错误" in ln or "失败" in ln:
            return ln.strip()[:width]
    return (lines[-1].strip()[:width] if lines else "")


def targets(limit):
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=30)
    rows = con.execute(
        "select rel, coalesce(width,0), coalesce(height,0) from resource_state "
        "where coalesce(width,0) > 0 and rel like '%-%'"
    ).fetchall()
    con.close()
    out = []
    for rel, w, h in rows:
        m = NAME_RE.search(rel)
        if not m:
            continue
        named, real = m.group(1), tier_of(w, h)
        if RANK[named] <= RANK[real]:
            continue                       # 只修高报，低报不动（改名不改内容）
        new_rel = rel[:m.start(1)] + real + rel[m.end(1):]
        out.append({"rel": rel, "new_rel": new_rel, "named": named, "real": real})
    out.sort(key=lambda x: RANK[x["named"]] - RANK[x["real"]], reverse=True)
    return out[:limit], len(out)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=50)
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()

    todo, total = targets(a.limit)
    log("=== 高报待修 %d 条（本轮取 %d）===" % (total, len(todo)))
    ok = fail = 0
    for i, x in enumerate(todo, 1):
        log("[%d/%d] %s  标%s→实%s" % (i, len(todo), x["rel"].split("/")[-1][:56],
                                      x["named"], x["real"]))
        if not a.apply:
            continue
        env = dict(os.environ, RETITLE_KEEP_RUNNING="1")
        r = subprocess.run(
            [sys.executable, RETITLE, "--rel", x["rel"],
             "--new-name", x["new_rel"].split("/")[-1], "--apply"],
            capture_output=True, text=True, timeout=900, env=env)
        _vfs_refresh(os.path.dirname(x["new_rel"]))
        # 改名后 Emby 会留着**旧路径**的条目（文件已不存在）→ 每次都多 1 条幽灵条目。
        # 实测 5 条改名 → C1 立刻 24987 vs 台账 24982。这里删掉旧条目；
        # 只在「新文件确实在挂载上」时才删，避免误删。
        if os.path.exists(os.path.join("/opt/embytg/mnt/embytg", x["new_rel"])):
            try:
                import emby_scan as ES
                ES.delete_items_by_path([x["rel"]])
                # 2026-12-09（E435）：删了旧条目却从不送扫新路径 —— 改名后整晚
                # 都「缺 Emby」，要等 embygap（30 分钟）才补齐；contract C1 每轮红。
                # 改名后立刻 TargetedScan 新路径建条目（唯一出口）。
                _r = ES.scan_paths([x["new_rel"]])
                if _r.get("Created") or _r.get("Refreshed"):
                    log("     送扫 %s：Created %d / Refreshed %d"
                        % (os.path.basename(x["new_rel"])[:40],
                           _r.get("Created", 0), _r.get("Refreshed", 0)))
                else:
                    log("     ! 送扫未建条目：%s" % json.dumps(_r, ensure_ascii=False)[:120])
            except Exception as e:                           # noqa: BLE001
                log("   ! 改名后删旧/送扫失败：%s" % str(e)[:80])
        tail = (r.stdout or "").strip().splitlines()[-3:]
        ledger_miss = r.returncode == 0 and "rel 更新 0 行" in (r.stdout or "")
        if ledger_miss:
            # 2026-12-09（E435）：改名成功但台账没跟上 = 磁盘与台账分裂，
            # 必须算失败（以前只留一行 ! 日志，仍计成功 → 永远清零不掉）。
            log("   ✗ 台账没命中（rel 更新 0 行）：磁盘已改名而台账没跟上，C1 会报差异")
            fail += 1
        elif r.returncode == 0 and "登记" in (r.stdout or ""):
            ok += 1
            log("   ✓ %s" % " / ".join(t.strip() for t in tail)[:100])
        else:
            fail += 1
            log("   ✗ rc=%s %s" % (r.returncode, _err_tail(r.stderr or r.stdout or "")))
    log("=== 结束：成功 %d / 失败 %d / 本轮 %d / 待修总量 %d ===" % (ok, fail, len(todo), total))
    return 0 if fail == 0 else 1


if __name__ == "__main__":
    sys.exit(main())

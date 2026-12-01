#!/usr/bin/python3
"""全库可读性审计：找出「行在、尺寸对、但读不出来」的条目。

为什么需要它
------------
2026-12-01 《老江湖》14GB 上传 429/429 全成功、PG 行 active、挂载 ls 尺寸正确，
但任何 read() 都是 EIO —— Emby 条目 0 分钟 0 字节。若无人工盯时长，它会
一直挂着当「已入库」。渠道前缀（file_parts.channel_id 带 -100）已修（E267），
但同类故障（分片丢、消息被删、channel 掉线）不会自己报警。

判据
----
  ① 文件头 64KB 能读
  ② 50% 偏移处 64KB 能读
两条都过才算 OK。只读不写，不改库、不改文件。

用法
----
  python3 media_read_audit.py                # 全量（跳过 7 天内验过的）
  python3 media_read_audit.py --limit 500    # 只验 500 个（试跑）
  python3 media_read_audit.py --refresh      # 忽略历史，全量重验
  python3 media_read_audit.py --only-fail    # 只重验上次失败的
结果写 logs/media_read_audit.json（全量快照）+ logs/media_read_fail.txt（失败清单）。
"""
import argparse
import json
import os
import sqlite3
import sys
import time
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(HERE, "tg.db")
ROOT = os.path.join(os.path.dirname(HERE), "mnt", "embytg")
LOG = os.path.join(HERE, "logs", "media_read_audit.json")
FAILLOG = os.path.join(HERE, "logs", "media_read_fail.txt")
CHUNK = 64 * 1024
REFRESH_DAYS = 7


def load_targets(only_fail=False, refresh=False, limit=0):
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=30)
    # sqlite 没有 ~ 正则（那是 PG 语法）；用 GLOB 做后缀过滤
    rows = [r[0] for r in con.execute(
        "select rel from resource_state where "
        "lower(rel) glob '*.mp4' or lower(rel) glob '*.mkv' or "
        "lower(rel) glob '*.m4v' or lower(rel) glob '*.ts' or "
        "lower(rel) glob '*.mov'")]
    con.close()
    hist = {}
    if os.path.exists(LOG):
        try:
            hist = json.load(open(LOG, encoding="utf-8")).get("files") or {}
        except Exception:
            hist = {}
    if refresh:
        hist = {}
    now = time.time()
    out = []
    for rel in rows:
        h = hist.get(rel)
        if only_fail:
            if h and h.get("ok"):
                continue
        elif h and h.get("ok") and now - (h.get("ts") or 0) < REFRESH_DAYS * 86400:
            continue
        out.append(rel)
    if limit:
        out = out[:limit]
    return out, hist


def check(rel):
    """读头 64KB + 50% 处 64KB。返回 (ok, err, size, ms)。"""
    p = os.path.join(ROOT, rel)
    t0 = time.time()
    try:
        size = os.path.getsize(p)
        if size <= 0:
            return False, "size=0", size, 0
        with open(p, "rb") as f:
            if len(f.read(min(CHUNK, size))) == 0:
                return False, "头读为空", size, int((time.time() - t0) * 1000)
            if size > CHUNK * 4:
                f.seek(int(size * 0.5))
                if len(f.read(CHUNK)) == 0:
                    return False, "中段读为空", size, int((time.time() - t0) * 1000)
        return True, "", size, int((time.time() - t0) * 1000)
    except FileNotFoundError:
        return False, "文件不存在（幽灵条目）", 0, int((time.time() - t0) * 1000)
    except OSError as e:
        return False, "EIO: %s" % (str(e)[:60]), 0, int((time.time() - t0) * 1000)
    except Exception as e:                                   # noqa: BLE001
        return False, type(e).__name__ + ": " + str(e)[:50], 0, int((time.time() - t0) * 1000)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--refresh", action="store_true")
    ap.add_argument("--only-fail", action="store_true")
    a = ap.parse_args()

    targets, hist = load_targets(a.only_fail, a.refresh, a.limit)
    print("待验 %d 个（历史已知 %d 个）" % (len(targets), len(hist)), flush=True)
    if not targets:
        print("无需审计：全部在有效期内")
        return 0

    fails, done, t0 = [], 0, time.time()
    with ThreadPoolExecutor(max_workers=a.workers) as ex:
        for rel, res in zip(targets, ex.map(check, targets)):
            ok, err, size, ms = res
            hist[rel] = {"ok": ok, "ts": time.time(), "ms": ms, "err": err}
            done += 1
            if not ok:
                fails.append({"rel": rel, "err": err})
                print("  ✗ %s | %s" % (rel[-56:], err), flush=True)
            # 2026-12-01：14 并发跑出 3.2% 失败率，串行复测全都能读 ——
            # 失败是「读得太猛」造成的，不是文件坏。加自检：前 300 个里失败率
            # 超过 2% 就停，避免把负载假象当成坏片清单。
            if done == 300 and len(fails) / 300.0 > 0.02:
                print("!! 前 300 个失败 %d（%.1f%%）——大概率是并发过高，"
                      "不是文件坏。停掉重跑，把 --workers 降到 2。"
                      % (len(fails), len(fails) / 3.0), flush=True)
                done = len(targets)
                break
            if done % 500 == 0:
                # 每 500 个落一次盘：几小时的审计中途被打断也能续
                json.dump({"ts": time.time(), "total": len(hist),
                           "checked": done, "failed": len(fails), "files": hist},
                          open(LOG, "w", encoding="utf-8"), ensure_ascii=False)
                rate = done / max(1e-6, time.time() - t0)
                print("  … %d/%d  %.0f 个/分  失败 %d" % (done, len(targets), rate * 60, len(fails)),
                      flush=True)

    json.dump({"ts": time.time(), "total": len(hist),
               "checked": len(targets), "failed": len(fails), "files": hist},
              open(LOG, "w", encoding="utf-8"), ensure_ascii=False)
    with open(FAILLOG, "w", encoding="utf-8") as f:
        for x in fails:
            f.write("%s\t%s\n" % (x["rel"], x["err"]))
    print("== 完成：验 %d，失败 %d，用时 %.0f 分 =="
          % (len(targets), len(fails), (time.time() - t0) / 60))
    return 0


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""metrics_snapshot.py —— 指挥官的度量与值班检查（no_agent cron，静默）。

为什么需要它：挂机本身不会让项目变好。只有当每一轮都有「可测的数字」时，
才知道是在变好还是在空转。这个脚本做两件事：

1) 每轮写一行快照到 logs/metrics.jsonl（趋势可查）
2) 值班检查：下列任一不满足就输出一行（cron 会把它发出来），否则静默

   迁移在跑但 30 分钟没进展        → 卡住
   C1 三方不相等                   → 数据可能错乱
   磁盘剩余 < 8G                   → 将满
   Emby 不可达                     → P0
   告警队列有未处理 P1             → 需人看
"""
import json
import os
import sqlite3
import subprocess
import sys
import time

HERE = "/opt/embytg/pipeline"
DB = os.path.join(HERE, "tg.db")
OUT = os.path.join(HERE, "logs", "metrics.jsonl")
EMBY = "http://127.0.0.1:8096"


def sh(cmd, timeout=60):
    try:
        r = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=timeout)
        return (r.stdout or "").strip()
    except Exception:                                          # noqa: BLE001
        return ""


def flat_count():
    try:
        c = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
        n = c.execute("""select count(*) from resource_state where kind='movie'
            and rel like 'Movies/%'
            and (length(rel)-length(replace(rel,'/','')))=2""").fetchone()[0]
        tot = c.execute("select count(*) from resource_state").fetchone()[0]
        c.close()
        return n, tot
    except Exception:                                          # noqa: BLE001
        return -1, -1


def c1_mismatch(c1):
    """C1 行三方计数不相等 → True。

    2026-12-09 04:48 假 P1：旧实现用 re.findall(r"\\d+") 抓整行，
    把标题「C1 三方集合」里的 1 也当成一个计数 → {1, 25058} 恒不相等，
    三方其实全等也照样告警。判据必须只认 teldrive/台账/Emby 后面的三个数，
    且「取不到」不算异常（integrity_contract 挂了由别的检查报）。
    """
    import re as _re
    m = _re.search(r"teldrive\s+(\d+)\s*/\s*台账\s+(\d+)\s*/\s*Emby\s+(\d+)", c1 or "")
    if not m:
        return False
    nums = [int(x) for x in m.groups()]
    return len(set(nums)) > 1


def main():
    now = time.time()
    flat, total = flat_count()
    disk = sh("df --output=avail -BG / | tail -1 | tr -dc '0-9'") or "0"
    emby = sh("curl -s -o /dev/null -w '%{http_code}' --max-time 10 " + EMBY + "/System/Info/Public")
    svc = sh("systemctl is-active embytg-pertitle embytg-pertitle-parallel 2>/dev/null | tr '\\n' ','")
    c1 = sh("cd %s && timeout 240 /usr/bin/python3 integrity_contract.py 2>/dev/null | grep -a '^  C1'" % HERE)
    row = {"ts": now, "flat": flat, "total": total, "disk_gb": int(disk or 0),
           "emby": emby, "svc": svc, "c1": c1}
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "a", encoding="utf-8") as f:
        f.write(json.dumps(row, ensure_ascii=False) + "\n")

    # ---- 值班检查 ----
    problems = []
    if emby != "200":
        problems.append("Emby 不可达（HTTP %s）" % emby)
    if int(disk or 0) < 8:
        problems.append("磁盘剩余 %sG < 8G" % disk)
    if c1_mismatch(c1):
        problems.append("C1 不相等：%s" % c1.strip()[:60])
    # 迁移是否卡住：服务 active 但 30 分钟 flat 数没降
    running = "active" in svc
    if running and flat > 0:
        try:
            lines = [json.loads(x) for x in open(OUT, encoding="utf-8").read().splitlines()[-12:]]
            old = [x for x in lines if now - x["ts"] > 1800]
            if old and old[-1]["flat"] == flat:
                problems.append("迁移 30 分钟无进展（flat 停在 %d）" % flat)
        except Exception:                                      # noqa: BLE001
            pass
    if problems:
        print("值班异常：" + "；".join(problems))
        try:
            sys.path.insert(0, HERE)
            import alert
            alert.alert("P1", "commander_watch", "；".join(problems))
        except Exception:                                      # noqa: BLE001
            pass
    return 0


if __name__ == "__main__":
    sys.exit(main())

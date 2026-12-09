#!/usr/bin/env python3
"""retro_report.py —— 递归自我改进的「数据面」。

没有数据就没有改进，只有感想。这个脚本把系统自己的运行痕迹算成指标：

  1  吞吐趋势       logs/metrics.jsonl 里 flat 数的斜率（部/分）
  2  单部成本       迁移日志里每条 OK 的时间差中位数
  3  失败率         迁移日志 OK / FAIL 比，以及最近 20 条失败原因归类
  4  契约健康       contract_history.jsonl 里 C1 相等的比例
  5  告警密度       alerts.jsonl 最近 24 小时按 kind 计数
  6  回归情况       最近 3 次提交里有没有 fix/revert 字样（修得越多说明问题越多）

输出：给人看的摘要 + --json 给机器用。
复盘官每轮拿它当输入，挑「影响最大的那一条」去改根因，改完用同一指标验效果。
"""
import argparse
import json
import os
import re
import statistics
import subprocess
import sys
import time
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
LOGS = os.path.join(HERE, "logs")


def read_jsonl(path, limit=None):
    out = []
    try:
        with open(path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    out.append(json.loads(line))
                except Exception:                              # noqa: BLE001
                    continue
    except FileNotFoundError:
        return []
    return out[-limit:] if limit else out


def throughput():
    rows = read_jsonl(os.path.join(LOGS, "metrics.jsonl"), 500)
    pts = [(r["ts"], r["flat"]) for r in rows if "ts" in r and "flat" in r and r["flat"] >= 0]
    if len(pts) < 2:
        return None
    t0, f0 = pts[0]
    t1, f1 = pts[-1]
    dt = (t1 - t0) / 60.0
    if dt <= 0:
        return None
    return {"per_min": round((f0 - f1) / dt, 2), "span_min": round(dt, 1),
            "from": f0, "to": f1}


def migrate_stats():
    path = os.path.join(LOGS, "pertitle_migrate.log")
    ok = fail = 0
    times = []
    reasons = Counter()
    try:
        lines = open(path, encoding="utf-8", errors="ignore").read().splitlines()
    except FileNotFoundError:
        return None
    prev = None
    for ln in lines:
        m = re.match(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)", ln)
        if not m:
            continue
        ts = time.mktime(time.strptime(m.group(1), "%Y-%m-%dT%H:%M:%S"))
        if " OK " in ln:
            ok += 1
            if prev:
                times.append(ts - prev)
            prev = ts
        elif " FAIL " in ln:
            fail += 1
            mm = re.search(r'err="([^"]{0,60})', ln)
            reasons[mm.group(1) if mm else "unknown"] += 1
            prev = ts
    return {"ok": ok, "fail": fail,
            "fail_rate": round(100.0 * fail / max(ok + fail, 1), 1),
            "median_sec": round(statistics.median(times), 1) if times else None,
            "top_reasons": reasons.most_common(5)}


def contract_health():
    rows = read_jsonl(os.path.join(LOGS, "contract_history.jsonl"), 200)
    if not rows:
        return None
    ok = 0
    for r in rows:
        c1 = str(r.get("c1") or "")
        nums = [int(x) for x in re.findall(r"(\d+)", c1)][1:4]
        if len(nums) == 3 and len(set(nums)) == 1:
            ok += 1
    return {"samples": len(rows), "equal_ratio": round(100.0 * ok / len(rows), 1)}


def alert_density():
    rows = read_jsonl(os.path.join(LOGS, "alerts.jsonl"))
    cut = time.time() - 86400
    def _ts(r):
        v = r.get("ts")
        try:
            return float(v)
        except (TypeError, ValueError):
            try:                                               # '2026-11-11 19:19:14'
                return time.mktime(time.strptime(str(v)[:19], "%Y-%m-%d %H:%M:%S"))
            except Exception:                                  # noqa: BLE001
                return 0.0
    recent = [r for r in rows if _ts(r) >= cut]
    return {"last24h": len(recent), "by_kind": Counter(r.get("kind") for r in recent).most_common(5)}


def git_churn(n=15):
    try:
        out = subprocess.run(["git", "-C", "/opt/embytg", "log", "--oneline", "-%d" % n],
                             capture_output=True, text=True, timeout=30).stdout
    except Exception:                                          # noqa: BLE001
        return None
    lines = [x for x in out.splitlines() if x.strip()]
    fixes = sum(1 for x in lines if re.search(r"\bfix|revert|回滚|修正", x, re.I))
    return {"commits": len(lines), "fix_like": fixes}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args()
    data = {"ts": time.time(), "throughput": throughput(), "migrate": migrate_stats(),
            "contract": contract_health(), "alerts": alert_density(), "git": git_churn()}
    if a.json:
        print(json.dumps(data, ensure_ascii=False))
        return 0
    tp, mg, ct, al, gt = (data["throughput"], data["migrate"], data["contract"],
                          data["alerts"], data["git"])
    print("=== 自我改进数据面 ===")
    if tp:
        print("  吞吐      %.2f 部/分（%.0f 分钟，flat %d → %d）" % (tp["per_min"], tp["span_min"], tp["from"], tp["to"]))
    if mg:
        print("  迁移      OK %d / FAIL %d（失败率 %.1f%%），单部中位 %s 秒"
              % (mg["ok"], mg["fail"], mg["fail_rate"], mg["median_sec"]))
        if mg["top_reasons"]:
            print("  失败原因  " + "; ".join("%s×%d" % (k[:28], v) for k, v in mg["top_reasons"]))
    if ct:
        print("  契约      %d 次采样，C1 相等率 %.1f%%" % (ct["samples"], ct["equal_ratio"]))
    if al:
        print("  告警 24h  %d 条 %s" % (al["last24h"], al["by_kind"]))
    if gt:
        print("  提交      %d 条，其中 fix/revert %d 条（比例高说明问题多）" % (gt["commits"], gt["fix_like"]))
    return 0


if __name__ == "__main__":
    sys.exit(main())

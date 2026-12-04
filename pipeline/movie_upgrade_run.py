#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""movie_upgrade_run.py —— 把「低于画质兜底线的电影」按计划换成更好的版本。

背景（2026-12-04）：`movie_upgrade.py` 只出计划，没有人执行，8 部 720p/SD 一直躺着。
现在有明确目标：**打造最好的 Emby 私服**（画质优先），所以把执行这一环补上。

做法：
  1. 现生成/读取计划（movie_upgrade.py --floor-bad）
  2. 对 verdict=建议换 的条目，逐部调 `replace_movie_from_source.py`
     （唯一换片入口：它会下载→ffprobe 校验→上传→登记→读回→送扫→删旧）
  3. 状态写 logs/movie_upgrade_state.json，做过的不重复做

用法：
  python3 movie_upgrade_run.py --limit 2            # 本次做 2 部
  python3 movie_upgrade_run.py --limit 8 --dry      # 只演练
  python3 movie_upgrade_run.py --plan-only          # 只刷新计划
"""
import argparse
import json
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
PLAN = os.path.join(HERE, "logs", "movie_upgrade_plan.json")
STATE = os.path.join(HERE, "logs", "movie_upgrade_state.json")


def load_state():
    try:
        return json.load(open(STATE, encoding="utf-8"))
    except Exception:                                          # noqa: BLE001
        return {}


def save_state(st):
    with open(STATE, "w", encoding="utf-8") as f:
        json.dump(st, f, ensure_ascii=False, indent=1)


def build_plan():
    r = subprocess.run([sys.executable, os.path.join(HERE, "movie_upgrade.py"),
                        "--floor-bad", "--limit", "40", "--json", PLAN],
                       capture_output=True, text=True, timeout=1800)
    if r.returncode != 0:
        print("  计划生成失败: %s" % (r.stderr or r.stdout)[-200:])
        return []
    try:
        d = json.load(open(PLAN, encoding="utf-8"))
    except Exception:                                          # noqa: BLE001
        return []
    return d.get("items") or []


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=2)
    ap.add_argument("--dry", action="store_true")
    ap.add_argument("--plan-only", action="store_true")
    a = ap.parse_args()

    items = build_plan()
    # 体积闸：候选比现有文件大很多时，磁盘（/opt 约 20G 可用）会不够。
    # 12GB 是当前可用空间的安全上限；超出的记下来，等扩容或换机再做。
    MAX_GB = float(os.environ.get("MOVIE_UPGRADE_MAX_GB", "12"))
    for x in items:
        p0 = x.get("pick") or {}
        if p0.get("size") and p0["size"] / 1e9 > MAX_GB:
            x["verdict"] = "候选超规格跳过"
            x["note"] = "候选 %.1fGB > 上限 %.0fGB（磁盘可用约 20G）" % (p0["size"] / 1e9, MAX_GB)
    todo = [x for x in items if (x.get("pick") or {}).get("id")
            and ("换" in str(x.get("verdict") or "") or "升级" in str(x.get("verdict") or ""))]
    print("  计划 %d 条，建议换 %d 条" % (len(items), len(todo)))
    if a.plan_only:
        for x in todo[:10]:
            p = x.get("pick") or {}
            print("   %-24s %s→%s  %s/%s" % ((x.get("title") or "")[:24],
                                            x.get("verdict"), p.get("tier"),
                                            p.get("source"), p.get("id")))
        return 0

    st = load_state()
    done = 0
    for x in todo:
        if done >= a.limit:
            break
        rel = x.get("rel") or ""
        p = x.get("pick") or {}
        if st.get(rel, {}).get("status") == "done":
            continue
        print("  == %s" % (x.get("title") or rel)[:50])
        cmd = [sys.executable, os.path.join(HERE, "replace_movie_from_source.py"),
               "--src", str(p.get("source")), "--src-id", str(p.get("id")),
               "--rel", rel]
        if a.dry:
            cmd.append("--dry")
        t0 = time.time()
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=14400)
        ok = r.returncode == 0
        st[rel] = {"status": "done" if ok else "failed", "ts": int(time.time()),
                   "src": p.get("source"), "id": p.get("id"),
                   "tail": (r.stdout or r.stderr or "")[-300:]}
        save_state(st)
        print("     %s  %.0fs  %s" % ("✓" if ok else "✗", time.time() - t0,
                                      (r.stdout or r.stderr or "")[-120:].replace("\n", " ")))
        done += 1
        time.sleep(5)
    print("  本轮完成 %d 部" % done)
    return 0


if __name__ == "__main__":
    sys.exit(main())

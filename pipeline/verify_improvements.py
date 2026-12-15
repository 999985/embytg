#!/usr/bin/env python3
"""verify_improvements.py —— 让「改过的每一处」可复验（自我改进闭环的验证面）

## 为什么需要它（递归自我改进缺的那一环）

`self_audit.py` 找问题、`improve_guard.py` 只看四个全局烟雾信号（py_compile /
cron_lint / converged / 集数 -5），**没有任何东西回头检查「上次修的那个具体判据有没有长回去」**。
于是同一类 bug 反复出现：E112「分支存在 ≠ 功能存在」命中三次、E223/E368/E369 是同一个
「探针间隔 > FAIL_WINDOW」的形状、retitle 删旧条目静默失败一周没人发现。

判据一旦只写在 commit message 里，它就不可执行 —— 下一个人（或下一轮自省）只能靠记忆。
本脚本把每条改进登记成**一条可执行的检查**，每天重跑：

    improve_registry.jsonl   ← 只有唯一出口能追加（--register）
    每行：{id, ts, commit, claim, check, expect, expect_absent, timeout}

三档结论，语义不同，不许合并：
  · PASS      现在仍成立
  · FAIL      现在不成立（回归；--feed 会把它塞回 .self_backlog.json 并标 P1）
  · TIMEOUT   检查自己跑不完（这是**检查坏了**，不是被检对象坏了 → 同样要人看）

递归的部分：同一 id 曾经 PASS 过、现在 FAIL → `recurring`（长回去的根因没修干净）；
连续 3 轮 FAIL → `stalled`（登记了但没人修），两者都在报告里单独点名，不许当普通失败淹掉。

## 登记纪律（写检查的人必读，血换的）

1. 登记完**立刻空跑一次** `--only <id>`。第一次结果是 FAIL 时，先怀疑检查本身：
   2026-12-09 首版把「E197 探测失败不算命中」写成数 `probe_unavailable` 字符串（实际 2 次，
   真实现是 `probe_failed()` 五处调用 + 定义）→ 生产代码没问题，是检查写错了。
2. **检查与判据要同形**：判据是「函数被调用」就数调用点，别数某个分支的返回值字符串；
   判据是「行为」就别用 grep 静态形状代替（能跑行为的尽量跑行为）。
3. 假 FAIL 比没检查更坏（E143 告警疲劳同一课）：它会让人去改没坏的东西。
   发现自己登记错了 → 用 `--register` 重写同 id（后写覆盖先写），并在 `note` 里记下原因。
4. 检查要 CWD 无关地写死相对路径（脚本统一在 pipeline/ 下跑），且必须带 `timeout`。

## 用法

    python3 verify_improvements.py                 # 跑全部，rc=0 全过 / 1 有失败
    python3 verify_improvements.py --list          # 只列登记表
    python3 verify_improvements.py --json          # 机器可读
    python3 verify_improvements.py --feed          # 失败项并进 .self_backlog.json
    cat entry.json | python3 verify_improvements.py --register   # 追加一条

环境变量：IMPROVE_REGISTRY / IMPROVE_LOG / IMPROVE_BACKLOG 可覆盖（测试与演示用）。
"""
import argparse
import json
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
REGISTRY = os.getenv("IMPROVE_REGISTRY") or os.path.join(HERE, "improve_registry.jsonl")
LOG = os.getenv("IMPROVE_LOG") or os.path.join(HERE, "logs", "improve_verify.jsonl")
BACKLOG = os.getenv("IMPROVE_BACKLOG") or os.path.join(HERE, ".self_backlog.json")
RECUR_WINDOW = 30 * 86400          # 30 天内有 PASS 记录才算「曾经好过」
STALL_RUNS = 3                     # 连续失败几轮算「登记了没人修」

REQUIRED = ("id", "claim", "check", "expect")


def load_registry():
    """同 id 后写的覆盖先写的（登记表是 append-only，`--register` 也用来改判定）。"""
    out = {}
    if not os.path.exists(REGISTRY):
        return out
    with open(REGISTRY, encoding="utf-8") as f:
        for ln in f:
            ln = ln.strip()
            if not ln:
                continue
            try:
                e = json.loads(ln)
            except json.JSONDecodeError:
                continue
            if e.get("id"):
                out[e["id"]] = e
    return out


def run_one(e, cwd=HERE):
    t0 = time.time()
    try:
        p = subprocess.run(e["check"], shell=True, cwd=cwd, capture_output=True,
                           text=True, timeout=int(e.get("timeout") or 120))
        out, err, rc = p.stdout or "", p.stderr or "", p.returncode
        verdict = "PASS" if e["expect"] in out else "FAIL"
        if verdict == "PASS" and e.get("expect_absent") and e["expect_absent"] in out:
            verdict = "FAIL"
        # rc 只用来区分「检查自己炸了」，不参与判定：很多检查是 grep/短路写法，rc 天然非 0
        if rc != 0 and verdict == "PASS" and not out.strip():
            verdict = "FAIL"
    except subprocess.TimeoutExpired:
        out, err, rc, verdict = "", "", -1, "TIMEOUT"
    return {"id": e["id"], "verdict": verdict, "rc": rc, "ms": int((time.time() - t0) * 1000),
            "tail": ((out or err).strip().splitlines() or [""])[-1][:160]}


def history():
    """{id: {"passes": [ts...], "consec_fail": n, "runs": n}}，从日志尾部统计。"""
    hist = {}
    if not os.path.exists(LOG):
        return hist
    with open(LOG, encoding="utf-8", errors="ignore") as f:
        for ln in f:
            try:
                r = json.loads(ln)
            except json.JSONDecodeError:
                continue
            h = hist.setdefault(r.get("id"), {"passes": [], "consec_fail": 0, "runs": 0})
            h["runs"] += 1
            if r.get("verdict") == "PASS":
                h["passes"].append(float(r.get("ts") or 0))
                h["consec_fail"] = 0
            elif r.get("verdict") in ("FAIL", "TIMEOUT"):
                h["consec_fail"] += 1
    return hist


def classify(res, hist, now=None):
    """给失败分语义：新失败 / recurring（曾经好过）/ stalled（连续三轮没人修）。"""
    now = now or time.time()
    h = hist.get(res["id"]) or {}
    if res["verdict"] == "PASS":
        return "ok"
    recent_pass = any(now - ts < RECUR_WINDOW for ts in (h.get("passes") or []))
    if recent_pass:
        return "recurring"
    if int(h.get("consec_fail") or 0) + 1 >= STALL_RUNS:
        return "stalled"
    return "new"


def feed_backlog(results):
    """失败项并进 .self_backlog.json 的 `improvements` 段（按 id 去重，保留最近一次）。"""
    try:
        with open(BACKLOG, encoding="utf-8") as f:
            d = json.load(f)
    except Exception:                                          # noqa: BLE001
        d = {}
    cur = {x.get("id"): x for x in (d.get("improvements") or [])}
    for r in results:
        if r["verdict"] == "PASS":
            cur.pop(r["id"], None)
            continue
        cur[r["id"]] = {
            "id": r["id"], "prio": "P1" if r["class"] in ("recurring", "stalled") else "P2",
            "kind": "improvement_regression",
            "why": "%s（%s）：%s" % (r["class"], r["verdict"], r["tail"][:120]),
            "how": "修好后跑 `python3 verify_improvements.py --only %s` 必须 PASS；"
                   "判定不再成立就改登记表（--register）" % r["id"],
            "check": r["check"], "ts": time.strftime("%F %T"),
        }
    d["improvements"] = sorted(cur.values(), key=lambda x: (x.get("prio"), x.get("id")))
    d["improvements_ts"] = time.strftime("%F %T")
    tmp = BACKLOG + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(d, f, ensure_ascii=False, indent=1)
    os.replace(tmp, BACKLOG)
    return len([r for r in results if r["verdict"] != "PASS"])


def register(obj):
    for k in REQUIRED:
        if not obj.get(k):
            raise SystemExit("登记项缺少字段 %s" % k)
    obj.setdefault("ts", time.strftime("%F %T"))
    os.makedirs(os.path.dirname(REGISTRY) or ".", exist_ok=True)
    with open(REGISTRY, "a", encoding="utf-8") as f:
        f.write(json.dumps(obj, ensure_ascii=False) + "\n")
    return obj["id"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--list", action="store_true")
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--feed", action="store_true", help="失败项写进 .self_backlog.json")
    ap.add_argument("--only", default="", help="只跑这个 id（逗号分隔可多个）")
    ap.add_argument("--quiet", action="store_true",
                    help="全过时零输出（watchdog 静默契约）；有失败仍完整打印")
    ap.add_argument("--register", action="store_true", help="从 stdin 读一条 JSON 追加登记")
    a = ap.parse_args()

    if a.register:
        raw = sys.stdin.read().strip()
        if not raw:
            raise SystemExit("--register 需要从 stdin 读一条 JSON")
        print("registered: %s" % register(json.loads(raw)))
        return 0

    reg = load_registry()
    if a.list or not reg:
        for k, e in sorted(reg.items()):
            print("%-34s %s" % (k, (e.get("claim") or "")[:80]))
        if not reg:
            print("（登记表为空：%s）" % REGISTRY)
        return 0

    ids = [x.strip() for x in a.only.split(",") if x.strip()]
    todo = [reg[i] for i in ids] if ids else [reg[k] for k in sorted(reg)]
    hist = history()
    results = []
    for e in todo:
        r = run_one(e)
        r["class"] = classify(r, hist)
        r["claim"] = e.get("claim") or ""
        r["check"] = e.get("check") or ""
        results.append(r)

    os.makedirs(os.path.dirname(LOG), exist_ok=True)
    now = time.time()
    with open(LOG, "a", encoding="utf-8") as f:
        for r in results:
            f.write(json.dumps({"ts": now, "id": r["id"], "verdict": r["verdict"],
                                "class": r["class"], "ms": r["ms"], "rc": r["rc"]},
                               ensure_ascii=False) + "\n")

    bad = [r for r in results if r["verdict"] != "PASS"]
    # E635：--feed 必须在「全过」时也调用 feed_backlog。它内部对 PASS 项 cur.pop()，
    # 否则一个已自愈的假红（如 E631 检查误抢生产锁超时）会作为 P1 永久钉在
    # .self_backlog.json 里、每天 self_audit 反复报「回归」，告警疲劳。
    if a.feed:
        feed_backlog(results)
    if a.json:
        print(json.dumps({"ts": time.strftime("%F %T"), "total": len(results),
                          "failed": len(bad), "results": results},
                         ensure_ascii=False, indent=1))
    elif bad or not a.quiet:
        for r in results:
            print("%-6s %-34s %-9s %s" % (r["verdict"], r["id"], r["class"], r["tail"]))
        print("# %d 项 / 失败 %d%s" % (len(results), len(bad),
                                       "（已写入 %s）" % os.path.basename(BACKLOG) if a.feed and bad else ""))
    return 0 if not bad else 1


if __name__ == "__main__":
    sys.exit(main())

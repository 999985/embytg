#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""swap_batch.py —— 745 集假 4K 的小批队列：选集 → 探源 → 换片 → 同路径换字节 → 当场断言。

为什么需要它（BACKLOG 745 的「下一件」）：
`replace_movie_from_source.py --coexist --swap-path` 一次只做一集，`--src-id` 要人
从探针输出里抄；批量时抄错一次就是白下 4GB 再被闸门拒收。本脚本把四步串成一条，
并且**每剧只取一集**、每批 3–5 集、批末必跑体检。

全部走既有唯一出口（不新造轮子，M7）：
  · 判据：`invariant_audit.collect()` 的 A2_fake4k（含 E537 的 ` 低码` 豁免）——
    换过字节的降级副本不会再被当成候选；
  · 探源：`probe_lowq_sources.py --rel`（只读，1.6s 间隔由 src_guard 保证）；
  · 施工：`replace_movie_from_source.py --coexist --swap-path`（唯一出口，rc 语义不变）；
  · 体检：`dedupe_episodes --dry-run --min-age 0`（可删必须 0）+ `integrity_contract.py` PASS。

用法:
  python3 swap_batch.py --plan --limit 5        # 零请求：只列候选
  python3 swap_batch.py --probe-only --limit 1  # 只探源，不下载（看有没有药）
  python3 swap_batch.py --apply --limit 3       # 小批施工（抢 ops_lock，hold=proc）
"""
import argparse
import json
import os
import re
import sqlite3
import subprocess
import sys
import time

HERE = (os.environ.get("SWAP_BATCH_HOME")            # 测试钩子：指向 pipeline/ 跑真库
        or os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, HERE)

import invariant_audit as IA          # noqa: E402  判据真源（A2 + E537 豁免）
import ops_lock                       # noqa: E402  单写者

TGDB = os.path.join(HERE, "tg.db")
PROBE = os.path.join(HERE, "probe_lowq_sources.py")
REPLACE = os.path.join(HERE, "replace_movie_from_source.py")
DEDUPE = os.path.join(HERE, "dedupe_episodes.py")
CONTRACT = os.path.join(HERE, "integrity_contract.py")
PROBE_OUT = os.environ.get("LOWQ_PROBE_OUT") or os.path.join(HERE, "logs", "lowq_probe.json")
LOG = os.environ.get("SWAP_BATCH_LOG") or os.path.join(HERE, "logs", "swap_batch.log")
STATE = os.environ.get("SWAP_BATCH_STATE") or os.path.join(
    HERE, "state", "swap_batch_result_%s.json" % time.strftime("%Y%m%d_%H%M"))

# 与 probe_lowq_sources / coexist_need_mbps 同一个比例（换字节闸门的「够高」口径）。
RATIO = 1.3


def log(msg):
    line = "[%s] %s" % (time.strftime("%H:%M:%S"), msg)
    print(line, flush=True)
    try:
        os.makedirs(os.path.dirname(LOG), exist_ok=True)
        with open(LOG, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except OSError:
        pass


def a2_episodes():
    """A2_fake4k 里的剧集（含 E537 豁免口径），按码率升序 → [(mbps, rel), …]。

    不自己写判据：直接用 invariant_audit.collect() 的 bad 集合（norm_key 形式），
    再按 rel 归一后取交集 —— 已换过字节的 ` 低码` 副本因此不会出现在候选里。
    """
    bad, _landed = IA.collect()
    keys = bad.get("A2_fake4k") or set()
    if not keys:
        return []
    con = sqlite3.connect("file:%s?mode=ro" % TGDB, uri=True, timeout=30)
    try:
        rows = con.execute(
            "select rel, coalesce(size,0), coalesce(dur_sec,0), coalesce(kind,'') "
            "from resource_state where rel like 'TV/%'").fetchall()
    finally:
        con.close()
    out = []
    for rel, size, dur, kind in rows:
        if kind != "episode" or not size or not dur:
            continue
        if IA.norm_key(rel) not in keys:
            continue
        out.append((size * 8 / 1e6 / max(dur, 1), rel))
    out.sort()
    return out


def series_of(rel):
    return rel.split("/")[2] if rel.count("/") >= 3 else rel


def pick(cands, limit, per_series=1):
    """按码率最差优先取候选，每剧最多 per_series 集（不同剧 = 不同目录）。"""
    seen, out = {}, []
    for mbps, rel in cands:
        s = series_of(rel)
        if seen.get(s, 0) >= per_series:
            continue
        seen[s] = seen.get(s, 0) + 1
        out.append({"mbps": round(mbps, 2), "rel": rel, "series": s})
        if len(out) >= max(1, int(limit)):
            break
    return out


def probe(rel, cur_mbps=0.0, timeout=1500):
    """跑唯一探针出口，返回该集的候选（含源站 item id）。零写入、零下载。"""
    env = dict(os.environ)
    env["LOWQ_PROBE_OUT"] = PROBE_OUT
    t0 = time.time()
    r = subprocess.run([sys.executable, PROBE, "--rel", rel,
                        "--cur-mbps", "%.3f" % float(cur_mbps or 0)],
                       capture_output=True, text=True, timeout=timeout, env=env)
    if r.returncode != 0:
        log("  探源失败 rc=%d：%s" % (r.returncode, (r.stderr or r.stdout or "")[-160:]))
        return None
    try:
        with open(PROBE_OUT, encoding="utf-8") as f:
            d = json.load(f)
        rec = (d.get("probes") or [{}])[0]
    except (OSError, ValueError, IndexError) as e:
        log("  探源结果读不出：%s" % e)
        return None
    rec["_secs"] = round(time.time() - t0, 1)
    return rec


def best_with_id(rec, rel):
    """从探针结果里挑「有 id 且过闸」的最佳候选（没有 id 的候选施工不了，跳过）。

    闸门用 `replace_movie_from_source` 的纯函数（swap_gate / swap_dur_gate），
    不在这里写第二份判据（M68）：码率过闸但**不是同一剪辑**的候选必须在下载前就丢掉，
    否则白下 4GB 再被 rc=13 拒（E541 实测剑来 5 组就是这种）。
    """
    job = rec.get("job") or {}
    cur = float(job.get("mbps") or 0)
    tier = job.get("tier") or "2160p"
    ep_rel = job.get("rel") or rel
    import replace_movie_from_source as R          # 纯闸门函数：同一把尺（M68）
    cands = [c for c in (rec.get("cands") or []) if c.get("id")]
    if not cands:
        return None, "无 id（探针未记录 src_id）"
    cands.sort(key=lambda c: -(c.get("mbps") or 0))
    why = "无候选过闸"
    dur_old = _dur_of(ep_rel)
    for c in cands:
        ok, w, _need = R.swap_gate(cur, c.get("mbps") or 0, tier)
        if not ok:
            why = w
            continue
        dur_new = float(c.get("dur_s") or 0)
        if dur_new > 0:
            dok, dwhy, _tol = R.swap_dur_gate(dur_old, dur_new)
            if not dok:
                why = dwhy
                continue
            return c, w
        # 源站列集没带 RunTimeTicks（实测 lite 只有 bitrate）→ 探针拿不到时长，
        # 不在这里猜：放行并把「时长未知」带出去，由施工侧的同一把闸（rc=13）判。
        return c, w + "（时长未取到，交施工侧同剪辑闸）"
    return None, why


def _rel_mbps(rel):
    """台账里的实测码率（--rel 调试时别拿 0 当现值，否则闸门只看兜底线）。"""
    try:
        con = sqlite3.connect("file:%s?mode=ro" % TGDB, uri=True, timeout=15)
        row = con.execute("select coalesce(size,0),coalesce(dur_sec,0) from resource_state "
                          "where rel=?", (rel,)).fetchone()
        con.close()
        if row and row[1]:
            return row[0] * 8 / 1e6 / max(row[1], 1)
    except sqlite3.Error:
        pass
    return 0.0


def _dur_of(rel):
    try:
        con = sqlite3.connect("file:%s?mode=ro" % TGDB, uri=True, timeout=15)
        row = con.execute("select coalesce(dur_sec,0) from resource_state where rel=?",
                          (rel,)).fetchone()
        con.close()
        return float(row[0]) if row else 0.0
    except sqlite3.Error:
        return 0.0


def run_episode(rel, cand, jobs=4, timeout=7200):
    """调唯一施工出口：coexist + 同路径换字节。返回 (rc, tail)。"""
    cmd = [sys.executable, REPLACE, "--src", cand["source"], "--src-id", str(cand["id"]),
           "--rel", rel, "--coexist", "--swap-path", "--jobs", str(jobs)]
    t0 = time.time()
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        tail = "\n".join([l for l in (r.stdout or "").splitlines() if l.strip()][-4:])
        log("  施工 rc=%d 用时 %.0fs" % (r.returncode, time.time() - t0))
        return r.returncode, tail
    except subprocess.TimeoutExpired:
        log("  施工超时 %.0fs" % (time.time() - t0))
        return 124, "timeout"


def dedupe_deletable(stdout):
    """从 dedupe_episodes 的输出里取「可删 N 个真重复」；取不到返回 -1（不当作 0）。"""
    m = re.search(r"可删\s*(\d+)\s*个真重复", stdout or "")
    return int(m.group(1)) if m else -1


def post_assert():
    """批末体检：dedupe 可删必须 0，契约必须 PASS。返回 (ok, detail)。"""
    ok, detail = True, []
    try:
        r = subprocess.run([sys.executable, DEDUPE, "--dry-run", "--min-age", "0"],
                           capture_output=True, text=True, timeout=1800)
        nd = dedupe_deletable(r.stdout)
        detail.append("dedupe 可删=%s" % (nd if nd >= 0 else "未取到"))
        if nd != 0:
            ok = False
    except subprocess.TimeoutExpired:
        detail.append("dedupe 超时")
        ok = False
    try:
        r = subprocess.run([sys.executable, CONTRACT], capture_output=True, text=True, timeout=1800)
        passed = "=== PASS ===" in (r.stdout or "")
        c6 = re.search(r"C6 无重复.*", r.stdout or "")
        detail.append("contract %s%s" % ("PASS" if passed else "FAIL",
                                         ("（%s）" % c6.group(0).strip()) if c6 else ""))
        if not passed:
            ok = False
    except subprocess.TimeoutExpired:
        detail.append("contract 超时")
        ok = False
    return ok, "；".join(detail)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=3, help="本批几集（默认 3，小批先用 1）")
    ap.add_argument("--per-series", type=int, default=1, help="同一部剧每批最多几集")
    ap.add_argument("--plan", action="store_true", help="零请求：只列候选")
    ap.add_argument("--probe-only", action="store_true", help="只探源（不下载不施工）")
    ap.add_argument("--apply", action="store_true", help="真施工（抢 ops_lock）")
    ap.add_argument("--jobs", type=int, default=4, help="pc_upload 并发（默认 4）")
    ap.add_argument("--rel", default="", help="只做这一集（调试用）")
    a = ap.parse_args()

    if a.rel:
        cands = [(_rel_mbps(a.rel), a.rel)]
    else:
        cands = a2_episodes()
    if not cands:
        log("A2 候选 0 条（判据同 invariant_audit A2_fake4k）")
        return 0
    picked = pick(cands, a.limit, a.per_series)
    log("A2 剧集候选 %d 条 → 本批 %d 集（每剧 ≤%d）" % (len(cands), len(picked), a.per_series))
    for p in picked:
        log("  候选 %.2f Mbps  %s" % (p["mbps"], p["rel"]))
    if a.plan:
        print(json.dumps({"candidates": picked, "total": len(cands)}, ensure_ascii=False, indent=1))
        return 0

    owner = "swap-batch-%d" % os.getpid()
    if a.apply:
        rc = ops_lock.wait_for(owner, "745 假 4K 小批换字节（%d 集）" % len(picked),
                               ttl=7200, timeout=900, interval=20, hold="proc")
        if rc != 0:
            log("ops_lock 抢不到（别的任务在写生产）→ 本批不动")
            return 21

    results, fails = [], 0
    try:
        for p in picked:
            rel = p["rel"]
            log("== %s" % rel)
            rec = probe(rel, p.get("mbps") or 0)
            if not rec:
                results.append({"rel": rel, "rc": "probe_fail"})
                fails += 1
            else:
                log("  探源 %.1fs verdict=%s n_cands=%d"
                    % (rec.get("_secs") or 0, rec.get("verdict"), len(rec.get("cands") or [])))
                cand, why = best_with_id(rec, rel)
                if not cand:
                    log("  无药（%s）→ 跳过，不改任何东西" % why)
                    results.append({"rel": rel, "rc": "no_medicine", "why": why})
                    continue
                log("  选源 %s id=%s %.2f Mbps %s"
                    % (cand.get("source"), cand.get("id"), cand.get("mbps") or 0,
                       ("%.0fs" % (cand.get("dur_s") or 0)) if cand.get("dur_s") else "时长未知"))
                if a.probe_only:
                    results.append({"rel": rel, "rc": "probe_ok", "src": cand.get("source"),
                                    "id": cand.get("id"), "mbps": cand.get("mbps")})
                    continue
                rc, tail = run_episode(rel, cand, jobs=a.jobs)
                results.append({"rel": rel, "rc": rc, "src": cand.get("source"),
                                "id": cand.get("id"), "tail": tail})
                if rc != 0:
                    fails += 1
                if fails >= 2:
                    log("连续 %d 集失败 → 停批（先看 rc 再谈下一批）" % fails)
                    break
    finally:
        if a.apply:
            ops_lock.release(owner)

    if not (a.probe_only or a.plan) and any(r.get("rc") == 0 for r in results):
        ok, detail = post_assert()
        log("批末体检：%s → %s" % ("OK" if ok else "RED", detail))
    else:
        ok, detail = True, "未施工，跳过批末体检"

    payload = {"ts": int(time.time()), "limit": a.limit, "apply": bool(a.apply),
               "results": results, "post": detail, "post_ok": ok}
    try:
        os.makedirs(os.path.dirname(STATE), exist_ok=True)
        with open(STATE, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=1)
        log("结果写 %s" % STATE)
    except OSError as e:
        log("结果写不出：%s" % e)
    return 0 if (ok and fails == 0) else (20 if not ok else 10)


if __name__ == "__main__":
    sys.exit(main())

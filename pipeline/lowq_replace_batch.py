#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""lowq_replace_batch.py —— 把「低于兜底线」的电影逐部换源。

用户 2026-12-08：「记忆大师 其他 emby 都有啊 为什么不把这 33 部替换完」

流程（全部走既有唯一出口，不新造轮子）：
  1. 从 resource_state 算出低码率电影（口径与覆盖看板 view=low 完全一致）
  2. movie_source_probe.py --rel 探测各源，拿候选（含 size/dur/mbps/tier/codec）
  3. 选片规则：mbps ≥ max(兜底线×1.3, 现值×1.5)，在合格候选里取**体积最小**的
     （质量达标就行，不为多出来的码率多传几十 GB）
  4. replace_movie_from_source.py --src --src-id --rel --min-minutes 执行换片
     （它内部完成 上传→旧片改名 .dup→NFO→送扫→台账→drop_old）

用法：
  python3 lowq_replace_batch.py --limit 1            # 先试一部
  python3 lowq_replace_batch.py --all                # 全部 33 部
  python3 lowq_replace_batch.py --all --dry          # 只探测不换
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
LOG = os.path.join(HERE, "logs", "lowq_replace.log")
OUT = os.path.join(HERE, "logs", "lowq_replace_result_%s.json" % time.strftime("%Y%m%d_%H%M"))
FLOOR = {"2160p": 2.0, "1080p": 0.8, "720p": 0.4}


def tier_of(w, h):
    w, h = w or 0, h or 0
    if w >= 3000 or h >= 1800:
        return "2160p"
    if w >= 1700 or h >= 1000:
        return "1080p"
    if w >= 1200 or h >= 700:
        return "720p"
    return "SD"


def low_movies():
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=30)
    rows = con.execute("select rel,size,dur_sec,width,height from resource_state "
                       "where rel like 'Movies/%'").fetchall()
    con.close()
    out = []
    for rel, size, dur, w, h in rows:
        if not dur:
            continue
        mbps = (size * 8 / 1e6) / dur
        t = tier_of(w, h)
        if mbps < FLOOR.get(t, 0.4):
            out.append({"rel": rel, "mbps": round(mbps, 2), "tier": t,
                        "floor": FLOOR.get(t, 0.4), "gb": round(size / 1e9, 2)})
    out.sort(key=lambda x: x["mbps"] - x["floor"])
    return out


def log(msg):
    line = "%s %s" % (time.strftime("%H:%M:%S"), msg)
    print(line, flush=True)
    os.makedirs(os.path.dirname(LOG), exist_ok=True)
    with open(LOG, "a", encoding="utf-8") as f:
        f.write(line + "\n")


def probe(rel):
    tmp = "/tmp/lowq_probe_%d.json" % abs(hash(rel))
    r = subprocess.run([sys.executable, os.path.join(HERE, "movie_source_probe.py"),
                        "--rel", rel, "--json", tmp],
                       cwd=HERE, capture_output=True, text=True, timeout=1800)
    if not os.path.exists(tmp):
        return None, (r.stdout or r.stderr or "")[-160:]
    try:
        d = json.load(open(tmp, encoding="utf-8"))
    except Exception:                                          # noqa: BLE001
        return None, "json 解析失败"
    it = (d.get("items") or [{}])[0]
    cands = it.get("better") or []
    if not cands:
        return None, "无更好候选"
    return cands, "候选 %d" % len(cands)


def _base_token():
    import src_login
    d = json.load(open(os.path.join(HERE, "config/sources.json"), encoding="utf-8"))
    ss = d if isinstance(d, list) else d.get("sources", [])
    cache = {}
    def get(label):
        if label in cache:
            return cache[label]
        src = next((x for x in ss if x.get("label") == label), None)
        if not src:
            return None
        for u in src.get("urls") or []:
            try:
                tok = src_login.login(u, src.get("user"), src.get("pw"))
                if tok:
                    cache[label] = (u.rstrip("/"), tok)
                    return cache[label]
            except Exception:                                  # noqa: BLE001
                continue
        cache[label] = None
        return None
    return get


_get_src = _base_token()


def verify(c):
    """真去拉 2KB：源站里大量 smartstrm 死链，元数据能查、下载 404。"""
    ses = _get_src(c["source"])
    if not ses:
        return False, "登录失败"
    base, tok = ses
    url = "%s/Videos/%s/stream?Static=true&api_key=%s" % (base, c["id"], tok)
    r = subprocess.run(["curl", "-sSL", "-o", "/dev/null", "-w", "%{http_code} %{size_download}",
                        "-r", "0-2048", "--max-time", "40", url],
                       capture_output=True, text=True)
    parts = (r.stdout or "").split()
    if len(parts) == 2 and parts[0] in ("200", "206") and int(parts[1]) > 0:
        return True, "ok"
    return False, (r.stdout or r.stderr or "")[:40]


def pick(cands, cur_mbps, floor, cur_tier, max_gb=30.0):
    """质量达标（≥max(兜底×1.3, 现值×1.5)）→ 体积 ≤12GB → 优先 2160p → 体积小的优先。
    当前是假 4K（2160p 但码率低于兜底）时，允许换成真 1080p 高码率。"""
    need = max(floor * 1.3, cur_mbps * 1.5)
    ok = [c for c in cands if (c.get("mbps") or 0) >= need
          and 0 < (c.get("size") or 0) <= max_gb * 1e9]
    if not ok:
        return None
    # 2026-12-08：**先看体积，再看档位。**
    # 上传是瓶颈（实测 slot 1.9–2.6MB/s，15GB 要 2 小时且会僵死），
    # 而"够用的画质"只需要 ≥max(兜底×1.3, 现值×1.5)。同档位里挑最小的，
    # 只有体积相近（差 20% 内）才用更高档位决胜。
    ok.sort(key=lambda c: (c.get("size") or 0))
    small = ok[0].get("size") or 0
    near = [c for c in ok if (c.get("size") or 0) <= small * 1.2]
    rank = {"2160p": 3, "1080p": 2, "720p": 1, "SD": 0}
    near.sort(key=lambda c: -rank.get(c.get("tier"), 0))
    return near


def _psql(sql):
    r = subprocess.run(["docker", "exec", "-i", "teldrive-postgres", "psql", "-U", "teldrive",
                        "-d", "teldrive", "-Atq", "-c", sql], capture_output=True, text=True)
    return (r.stdout or "").strip()


def heal_cascade(rel):
    """换片后 Emby 删旧条目会按 base name 级联软删同名新文件（E309 同款）。
    这里回读一次，发现 trashed 立刻恢复。"""
    base = os.path.basename(rel)
    q = "'" + base.replace("'", "''") + "'"
    st = _psql("select status from files where name=%s order by created_at desc limit 1" % q)
    if st == "active":
        return True, "active"
    if not st:
        return False, "行不存在"
    _psql("update files set status='active', deleted_at=null where name=%s" % q)
    folder = os.path.dirname(rel)
    subprocess.run(["rclone", "rc", "vfs/forget", "--config", "/opt/embytg/config/rclone.conf",
                    "dir=" + folder], capture_output=True)
    subprocess.run(["rclone", "rc", "vfs/refresh", "--config", "/opt/embytg/config/rclone.conf",
                    "dir=" + folder, "recursive=true"], capture_output=True)
    return True, "已恢复（曾被级联软删）"



def budget_left():
    """本机出口还剩多少 GB（唯一判定入口 ingest_quota.left_gb → budget_gate）。

    2026-12-08（E425）：本脚本自己只有「单次运行 --max-gb」的局部预算，
    从不问机器日额度 —— 18:02 本机出口已 354.5/309GB 时它还在拉 15GB 的片。
    取不到闸门返回 None（不拦，和 budget_unknown 口径一致）。
    """
    try:
        import ingest_quota
        return float(ingest_quota.left_gb())
    except Exception:                                          # noqa: BLE001
        return None

def replace(rel, cand):
    minutes = max(1, int((cand.get("dur_sec") or 0) / 60) - 3)
    cmd = [sys.executable, os.path.join(HERE, "replace_movie_from_source.py"),
           "--src", cand["source"], "--src-id", str(cand["id"]),
           "--rel", rel, "--min-minutes", str(minutes)]
    log("  换片 %s ← %s/%s %.2fMbps %dGB" % (
        os.path.basename(rel)[:46], cand["source"], cand["id"],
        cand.get("mbps") or 0, int((cand.get("size") or 0) / 1e9)))
    t0 = time.time()
    r = subprocess.run(cmd, cwd=HERE, capture_output=True, text=True, timeout=21600)
    tail = (r.stdout or "").strip().splitlines()[-3:]
    ok = r.returncode == 0 and any("完成" in x or "OK" in x for x in tail)
    log("  %s rc=%d %.1fmin %s" % ("OK" if ok else "FAIL", r.returncode,
                                   (time.time() - t0) / 60, " / ".join(tail)[:120]))
    return ok, r.returncode, tail


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--all", action="store_true")
    ap.add_argument("--dry", action="store_true")
    ap.add_argument("--only", help="只处理标题包含该串的电影")
    ap.add_argument("--max-gb", type=float, default=120.0, help="单次运行最多上传多少 GB")
    a = ap.parse_args()

    items = low_movies()
    if a.only:
        items = [x for x in items if a.only in x["rel"]]
    if a.limit:
        items = items[:a.limit]
    log("=== 低于兜底线电影 %d 部开始%s ===" % (len(items), "（dry）" if a.dry else ""))

    results = []
    budget = a.max_gb
    used = 0.0
    for n, it in enumerate(items, 1):
        left = budget_left()
        if left is not None and left < 0.5:
            log("[%d/%d] 本机出口额度已耗尽（余 %.1fGB），本轮停止，余下 %d 部留到明天"
                % (n, len(items), left, len(items) - n + 1))
            for rest in items[n - 1:]:
                results.append({**rest, "status": "deferred", "why": "budget"})
            break
        if used >= budget:
            log("[%d/%d] 本轮额度已用 %.0fGB，剩余留到下一轮" % (n, len(items), used))
            results.append({**it, "status": "deferred"})
            continue
        rel = it["rel"]
        log("[%d/%d] %s  现 %.2f Mbps（兜底 %.1f）" % (n, len(items),
                                                    os.path.basename(rel)[:48],
                                                    it["mbps"], it["floor"]))
        cands, why = probe(rel)
        if not cands:
            log("  跳过：%s" % why)
            results.append({**it, "status": "no_candidate", "why": why})
            continue
        ordered = pick(cands, it["mbps"], it["floor"], it["tier"])
        if not ordered:
            log("  跳过：候选都不达标（%s）" % ", ".join(
                "%s %.2f" % (c.get("tier"), c.get("mbps") or 0) for c in cands[:4]))
            results.append({**it, "status": "no_better", "cands": len(cands)})
            continue
        best, bad = None, []
        for c in ordered[:4]:
            okdl, why = verify(c)
            if okdl:
                best = c
                break
            bad.append("%s/%s:%s" % (c["source"].split(".")[0], c["id"], why))
            log("  候选不可用 %s/%s（%s），试下一个" % (c["source"], c["id"], why))
        if not best:
            log("  跳过：候选全部拉不动 %s" % " ".join(bad)[:100])
            results.append({**it, "status": "dead_links", "bad": bad})
            continue
        if a.dry:
            log("  dry：会选 %s/%s %.2f Mbps %dGB" % (
                best["source"], best["id"], best.get("mbps") or 0,
                int((best.get("size") or 0) / 1e9)))
            results.append({**it, "status": "dry", "pick": best})
            continue
        need_gb = (best.get("size") or 0) / 1e9
        left = budget_left()
        if left is not None and need_gb > 0 and left < need_gb:
            log("  跳过：本机出口额度不足（余 %.1fGB < 需 %.1fGB）" % (left, need_gb))
            results.append({**it, "status": "deferred", "why": "budget"})
            continue
        used += (best.get("size") or 0) / 1e9
        ok, rc, tail = replace(rel, best)
        if ok:
            fixed, why = heal_cascade(rel)
            log("  复核：%s %s" % (os.path.basename(rel)[:36], why))
            if not fixed:
                ok = False
        results.append({**it, "status": "done" if ok else "fail", "rc": rc,
                        "pick": {"source": best["source"], "id": best["id"],
                                 "mbps": best.get("mbps"), "gb": round((best.get("size") or 0) / 1e9, 2)},
                        "tail": tail})
        os.makedirs(os.path.dirname(OUT), exist_ok=True)
        json.dump(results, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)

    if any(r["status"] == "done" for r in results) and not a.dry:
        log("重建台账（resource_state --scan）…")
        subprocess.run([sys.executable, os.path.join(HERE, "resource_state.py"), "--scan"],
                       cwd=HERE, timeout=3600)
        log("台账已重建")

    ok_n = sum(1 for r in results if r["status"] == "done")
    log("=== 结束：成功 %d / 共 %d ===" % (ok_n, len(results)))
    json.dump(results, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()

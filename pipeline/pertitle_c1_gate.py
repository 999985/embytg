#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""pertitle_c1_gate.py —— 并行迁移收尾的 C1 闸门（只读）

为什么不是「全局 C1 必须三数相等」：
  2026-12-09 实测，全局 C1 在迁移前就不相等 —— 差额 100% 在 TV 侧
  （《乔家的儿女》2160p/720p 洗版：Emby 已是 2160p、台账还是 720p），
  与电影迁移无关。拿全局数字当闸门只会把别人的在途洗版算成迁移的错。

闸门（迁移能影响的全部范围）：
  1. Movies/ 下三方集合必须完全相等
     （only_td / only_led / only_emby / missing_emby 全为 0）；
  2. 全局 only_td / only_led 只作参考、不判负 —— TV 侧的洗版/上传由别的 lane
     负责，它们的在途差异与电影迁移无关，拿它当闸门只会产生假 P1。
     （2026-12-09 实测：全局 only_led=3 / missing=4 全部在 TV/，电影侧 0。）
  3. TV 侧数字与基线对比，只报 delta，涨了写进输出供人看。

用法：python3 pertitle_c1_gate.py [--json] [--baseline FILE]
退出码 0=通过，1=不通过，2=取数失败。
"""
import argparse
import json
import os
import sqlite3
import sys
import time
import urllib.parse
import urllib.request

sys.path.insert(0, "/opt/embytg/pipeline")
import integrity_contract as IC                                  # noqa: E402

DB = "/opt/embytg/pipeline/tg.db"


def judge(res):
    """闸门判据（纯函数）：只判迁移的作用域 Movies/。

    2026-12-09 04:54 假 P1：上一版要求「全局三数相等」，把 TV 侧洗版/改名的
    在途差异（only_led=3 / missing=4，全在 TV/）算成电影迁移的错，刚通过的
    批次被整批判失败。判据必须是：迁移能影响的 Movie 四方差集全为 0；
    TV 侧只随基线报 delta，不判负。
    """
    m = res.get("movie") or {}
    return all(int(m.get(k) or 0) == 0
               for k in ("only_td", "only_led", "only_emby", "missing_emby"))


# 在途搬家配对与契约共用同一实现（integrity_contract.pair_moves）：
# 两边判据一旦分叉，就会出现「闸门放行、daily_ops 却红」的分裂。
pair_moves = IC.pair_moves

CLEANUP_PENDING = os.path.join("/opt/embytg/pipeline", "state", "movie_cleanup_pending.jsonl")


def cleanup_pending_paths():
    """Return queued movie paths whose current Emby item matches all fields.

    The migration keeps the old Emby row until the reviewed library-db cleanup
    worker runs. Only an exact item id, path and TMDB match can be exempted from
    the movie C1 gate. Any lookup failure leaves the path in the real diff.
    """
    if not os.path.exists(CLEANUP_PENDING):
        return set()
    pending = []
    try:
        with open(CLEANUP_PENDING, encoding="utf-8") as fh:
            for line in fh:
                try:
                    row = json.loads(line)
                except json.JSONDecodeError:
                    continue
                item_id = str(row.get("item_id") or "")
                path = IC.norm(str(row.get("path") or ""))
                tmdb = str(row.get("tmdb") or "")
                if item_id and path.startswith("Movies/") and tmdb.isdigit():
                    pending.append((item_id, path, tmdb))
    except OSError:
        return set()
    if not pending:
        return set()
    try:
        import embytg_conf as C
        base = (C.cfg("emby_url", "http://127.0.0.1:8096") or "http://127.0.0.1:8096").rstrip("/")
        token = C.cfg("emby_api_key") or C.cfg("emby_token") or ""
    except Exception:
        return set()
    matched = set()
    # 2026-12-29：原来对「每条 pending × 每个用户」逐个 GET
    # /Users/{uid}/Items/{id} —— 1308 条 × 2 用户 = 2616 次请求，且这些
    # item_id 早已被删（404），Emby 日志被刷 6.6 万行「Error processing
    # request」，日报又把这堆行算进「转码失败相关」。Path/ProviderIds 与用户
    # 无关：去重后按块批量 /Items?Ids=a,b,c 取，一次拿回整批。
    seen = {}
    for item_id, path, tmdb in pending:
        seen[item_id] = (path, tmdb)
    ids = list(seen.keys())
    CHUNK = 100
    for i in range(0, len(ids), CHUNK):
        part = ids[i:i + CHUNK]
        try:
            params = urllib.parse.urlencode({"Ids": ",".join(part),
                                             "Fields": "Path,ProviderIds"})
            url = "%s/Items?%s&api_key=%s" % (base, params, urllib.parse.quote(token))
            req = urllib.request.Request(url, headers={"X-Emby-Token": token})
            with urllib.request.urlopen(req, timeout=30) as fh:
                data = json.loads(fh.read().decode())
        except Exception:
            continue
        for item in (data.get("Items") or []):
            iid = str(item.get("Id") or "")
            if iid not in seen:
                continue
            path, tmdb = seen[iid]
            got_path = IC.norm(str(item.get("Path") or ""))
            got_tmdb = str((item.get("ProviderIds") or {}).get("Tmdb") or "")
            if got_path == path and got_tmdb == tmdb:
                matched.add(path)
    return matched


def compute():
    td, newcomer = IC.teldrive_video_paths()
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=30)
    led = {r[0] for r in con.execute("select rel from resource_state")}
    fresh = {r[0] for r in con.execute(
        "select rel from resource_state where coalesce(landed_at,0) > ?",
        (time.time() - 7200,))}
    con.close()
    eb = {IC.norm(p) for p in IC.emby_paths()}
    claims = IC.claim_rels()

    only_td = (td - led) - newcomer
    only_led = led - td
    only_emby = ((eb - led) - td) - claims
    missing = (led - eb) - fresh

    def split(s):
        mv = {p for p in s if p.startswith("Movies/")}
        tv = {p for p in s if p.startswith("TV/")}
        other = s - mv - tv
        return mv, tv, other

    m_td, t_td, o_td = split(only_td)
    m_led, t_led, o_led = split(only_led)
    m_eb, t_eb, o_eb = split(only_emby)
    m_mi, t_mi, o_mi = split(missing)

    # 在途搬家（同 basename 成对出现）不算差：td↔led 是「teldrive 已搬、台账未改」，
    # missing↔emby 是「台账已改、Emby 未刷」。真实损坏只会在配对后单侧残留。
    m_td, m_led, n_pair1 = pair_moves(m_td, m_led)
    m_mi, m_eb, n_pair2 = pair_moves(m_mi, m_eb)
    cleanup_pending = m_eb & cleanup_pending_paths()
    m_eb -= cleanup_pending

    res = {
        "ts": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "counts": {"teldrive": len(td), "ledger": len(led), "emby": len(eb)},
        "movie": {"only_td": len(m_td), "only_led": len(m_led),
                  "only_emby": len(m_eb), "missing_emby": len(m_mi),
                  "inflight_pairs": n_pair1 + n_pair2,
                  "cleanup_pending": len(cleanup_pending),
                  "samples": {"only_td": sorted(m_td)[:10],
                              "only_led": sorted(m_led)[:10],
                              "only_emby": sorted(m_eb)[:10],
                              "cleanup_pending": sorted(cleanup_pending)[:10],
                              "missing_emby": sorted(m_mi)[:10]}},
        "tv": {"only_td": len(t_td), "only_led": len(t_led),
               "only_emby": len(t_eb), "missing_emby": len(t_mi),
               "samples": {"only_emby": sorted(t_eb)[:10],
                           "missing_emby": sorted(t_mi)[:10]}},
        "other": {"only_td": len(o_td), "only_led": len(o_led),
                  "only_emby": len(o_eb), "missing_emby": len(o_mi)},
        "global": {"only_td": len(only_td), "only_led": len(only_led),
                   "only_emby": len(only_emby), "missing_emby": len(missing)},
    }
    res["pass"] = bool(judge(res))
    return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--baseline", default="")
    a = ap.parse_args()
    try:
        res = compute()
    except Exception as e:                                        # noqa: BLE001
        print("C1 闸门取数失败: %s" % str(e)[:300], file=sys.stderr)
        return 2

    # 单部搬家的收尾窗口（删旧 Emby → 扫新路径）只有几秒，首采可能正好撞进去。
    # 电影侧少量残差可能与 Emby 扫描或账目采样同时发生。最多等 60s
    # 复采一次，第二次仍严格按四方差集判定，不吞真正差异。
    def _left(r):
        return sum(int(r["movie"].get(k) or 0)
                   for k in ("only_td", "only_led", "only_emby", "missing_emby"))
    if not res["pass"] and _left(res) <= 10:
        time.sleep(60)
        try:
            res2 = compute()
            res2["retried"] = True
            res = res2
        except Exception as e:                                    # noqa: BLE001
            print("C1 闸门复采失败（保留首采）: %s" % str(e)[:200], file=sys.stderr)
    if a.baseline:
        try:
            b = json.load(open(a.baseline, encoding="utf-8"))
            res["baseline_tv"] = b.get("tv")
            res["tv_delta"] = {
                k: res["tv"][k] - (b.get("tv") or {}).get(k, 0)
                for k in ("only_td", "only_led", "only_emby", "missing_emby")}
        except Exception as e:                                    # noqa: BLE001
            res["baseline_error"] = str(e)[:120]
    if a.json:
        print(json.dumps(res, ensure_ascii=False, indent=1))
    else:
        c = res["counts"]
        print("C1 三方：teldrive %d / 台账 %d / Emby %d" % (c["teldrive"], c["ledger"], c["emby"]))
        for scope in ("movie", "tv", "other"):
            d = res[scope]
            print("  %-6s only_td=%d only_led=%d only_emby=%d missing=%d"
                  % (scope, d["only_td"], d["only_led"], d["only_emby"], d["missing_emby"]))
        print("结论：%s" % ("PASS" if res["pass"] else "FAIL"))
        if not res["pass"]:
            for k, v in res["movie"]["samples"].items():
                for p in v[:5]:
                    print("  ! Movies %s: %s" % (k, p))
    return 0 if res["pass"] else 1


if __name__ == "__main__":
    sys.exit(main())

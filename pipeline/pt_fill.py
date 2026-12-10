#!/usr/bin/env python3
"""pt_fill.py —— 用 PT 补缺口：拿 fill 队列里「HTTP 源补不到」的集，去财神找单集种。

为什么挂在 fill 队列上而不是 new
------------------------------
new 队列是**剧级**的（一条=一部剧 + 一个源），具体取哪一集由车道内部算；
fill 队列是**集级**的（`series + season + missing[]`），正好是 PT 能直接对上的粒度。
所以 PT 先接 fill：那里每一条都是「已知缺哪几集」。

默认 **dry**：只打印「哪集在 PT 有、体积/做种/画质如何」，不下载不入库。
`--apply` 才真跑 pt_fetch → pt_ingest。

安全闸（与 pt_fetch 同口径，另加两道全局的）
------------------------------------------
· 单种 ≤ --max-gb（默认 12GB，本机磁盘 ~37G）
· 磁盘剩余 ≥ 2× 体积
· 分享率低时只允许免费种
· **出口额度**：ingest_quota.py --check，额度不够直接停（不靠人记）
· 每轮最多 --limit 集（默认 3），下完一集立刻入库，失败就跳过继续

用法
----
    python3 pt_fill.py                       # dry：看看 PT 能补哪些
    python3 pt_fill.py --limit 5 --apply     # 真补，最多 5 集
    python3 pt_fill.py --series 遮天 --apply
"""
import argparse
import json
import os
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import pt_match as PM                                           # noqa: E402
import pt_reject as PRJ                                         # noqa: E402

QUEUE = os.path.join(HERE, ".gha_queue_fill.json")


def quota_ok(need_gb):
    """出口额度是否够。

    这里**不用** `ingest_quota --check`：那个还会看 `ingest_enabled`
    （「HTTP 拉片交给 runner」的开关），而 PT 是 runner 拿不到的源（BitTorrent），
    按预算放行才合理。真正要挡的是额度烧穿。
    """
    import ingest_quota as Q
    left = Q.left_gb()
    return left >= need_gb, "剩 %.1fGB / 需 %.2fGB" % (left, need_gb)


def http_has_better(tmdb, series, season, ep):
    """HTTP 源有没有更好的版本（有就别用 PT 的低码率凑数）。"""
    try:
        import src_guard as SG
        import source_pull as SP
        cands = SP.resolve_candidates(SG.Guard(), series, int(season), int(ep),
                                      max_hosts=6, tmdb=int(tmdb), stats={})
        best = max(((c["quality"].get("bitrate") or 0) for c in cands), default=0) / 1e6
        return best, len(cands)
    except Exception as e:                                     # noqa: BLE001
        return 0.0, 0


def load_items(series=None, limit_series=0):
    try:
        d = json.load(open(QUEUE, encoding="utf-8"))
    except Exception:                                          # noqa: BLE001
        return []
    items = d.get("items") or []
    if series:
        items = [x for x in items if series in (x.get("series") or "")]
    return items[:limit_series] if limit_series else items


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--series", default="")
    ap.add_argument("--limit", type=int, default=3, help="本轮最多补几集")
    ap.add_argument("--limit-series", type=int, default=40, help="最多看几部剧")
    ap.add_argument("--max-gb", type=float, default=12.0)
    ap.add_argument("--min-seeds", type=int, default=2)
    ap.add_argument("--min-gb", type=float, default=0.1,
                    help="最小体积（默认 0.1GB）：实测有 40MB 的「集」，多半是片段/花絮")
    ap.add_argument("--last-resort", action="store_true",
                    help="PT 候选低于地板线时，先查 HTTP 源有没有更好的；确认没有才收（用户 2026-12-10 口径）")
    ap.add_argument("--allow-multi", action="store_true",
                    help="允许入库多集包（E03-E04 这种）。默认拒绝：一个文件装两集，"
                         "按单集命名会把两集塞进一个槽位，宁可等 HTTP 源")
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args()

    items = load_items(a.series, a.limit_series)
    if not items:
        print("fill 队列为空（或没有匹配的剧）")
        return 0

    picked, skipped = [], []
    for it in items:
        tmdb = it.get("tmdb") or 0
        season = it.get("season")
        miss = it.get("missing") or []
        if not tmdb or not season or not miss:
            continue
        for ep in miss[:3]:
            try:
                ranked, why, titles = PM.find(int(tmdb), int(season), int(ep),
                                              a.max_gb, a.min_seeds,
                                              [it.get("series")] if it.get("series") else [])
            except Exception as e:                             # noqa: BLE001
                skipped.append((it.get("series"), ep, "匹配异常：%s" % str(e)[:60]))
                continue
            ranked = [r for r in ranked if r["gb"] >= a.min_gb]
            if ranked:
                alive = [r for r in ranked if not PRJ.denied(r["id"])]
                if not alive:
                    # 同一个种不会因为再下一次就合格（码率/片长是文件属性）
                    skipped.append((it.get("series"), ep,
                                    "PT 已知拒绝（%s）" % (PRJ.reason_of(ranked[0]["id"]) or "已记")))
                    continue
                ranked = alive
            if not ranked:
                skipped.append((it.get("series"), ep, "PT 无（%s）" % why))
                continue
            # 多集包默认不要：`S01E03-E04` 一个文件里是两集，按单集命名入库会
            # 让 S01E04 永久缺失且内容错位。单集种优先，其次才轮到多集包。
            singles = [r for r in ranked if r.get("single")]
            if singles:
                best = singles[0]
            elif a.allow_multi:
                best = ranked[0]
            else:
                skipped.append((it.get("series"), ep,
                                "只有多集包 %s（默认不收，--allow-multi 可开）"
                                % ranked[0].get("name", "")[:40]))
                continue
            picked.append({"series": it.get("series"), "tmdb": tmdb, "season": season,
                           "ep": ep, "torrent": best})
            if len(picked) >= a.limit:
                break
        if len(picked) >= a.limit:
            break

    if a.json:
        print(json.dumps({"picked": [{"series": p["series"], "ep": p["ep"],
                                      "torrent": {k: p["torrent"][k] for k in
                                                  ("id", "name", "gb", "seeds", "free")}}
                                     for p in picked],
                          "skipped": [{"series": s[0], "ep": s[1], "why": s[2]}
                                      for s in skipped[:20]]},
                         ensure_ascii=False, indent=1))
    else:
        print("== PT 可补 %d 集（看了 %d 部剧）" % (len(picked), len(items)))
        for p in picked:
            t = p["torrent"]
            print("   %-14s S%02dE%02d  %6.2fGB 种%3d %s %s" % (
                (p["series"] or "")[:12], p["season"], p["ep"], t["gb"], t["seeds"],
                "+".join(t["promo"]) or "-", t["name"][:48]))
        if skipped:
            print("   跳过 %d 条（前 3）：%s" % (len(skipped), skipped[:3]))

    if not a.apply or not picked:
        return 0

    done = 0
    for p in picked:
        t = p["torrent"]
        okq, qmsg = quota_ok(t["gb"])
        if not okq:
            print("⛔ 出口额度不够，停止：%s" % qmsg)
            break
        print("→ 取种 %s %.2fGB" % (t["id"], t["gb"]), flush=True)
        r = subprocess.run([sys.executable, os.path.join(HERE, "pt_fetch.py"),
                            "--id", str(t["id"]), "--apply", "--wait", "900", "--json"],
                           capture_output=True, text=True)
        try:
            res = json.loads((r.stdout or "").strip().splitlines()[-1])
        except Exception:                                      # noqa: BLE001
            print("   取种失败：%s" % (r.stdout or r.stderr)[-160:])
            continue
        files = res.get("files") or []
        if not files:
            print("   没拿到文件")
            continue
        src = max(files, key=lambda f: f["gb"])["path"]
        name = _lib_name(p, os.path.basename(src))
        # 目标目录：从台账里找该剧的 Season 目录（不猜路径）
        rel = _series_folder(p["tmdb"], p["season"])
        if not rel:
            print("   台账里没有这部剧的目录，跳过")
            continue
        args = [sys.executable, os.path.join(HERE, "pt_ingest.py"),
                "--file", src, "--folder", rel, "--name", name, "--apply"]
        rr = subprocess.run(args, capture_output=True, text=True)
        out = (rr.stdout or rr.stderr)
        # 低于地板线被拒：用户口径「所有服也没有替代就可以放进去」。
        # 先查 HTTP 源有没有更好的；确实没有，才用 --allow-below-floor 放行。
        if rr.returncode != 0 and "低于 FLOOR" in out and a.last_resort:
            best, n = http_has_better(p["tmdb"], p["series"], p["season"], p["ep"])
            if best > 0:
                print("   PT 版低于地板线，但 HTTP 有 %.2f Mbps（%d 个候选）→ 等 HTTP 源"
                      % (best, n))
            else:
                print("   PT 版低于地板线，HTTP 源也没有候选 → 按无替代放行")
                rr = subprocess.run(args + ["--allow-below-floor"], capture_output=True, text=True)
                out = (rr.stdout or rr.stderr)
        if rr.returncode != 0:
            _tail = (out or "").strip().splitlines()
            _tail = _tail[-1] if _tail else ""
            if _deterministic_reject(_tail):
                # 同一个种重下不会变合格 → 记进拒绝名单，下一轮 dry 就不再列它
                PRJ.mark(t["id"], _tail, series=p.get("series"), season=p.get("season"),
                         ep=p.get("ep"), gb=t.get("gb"))
                print("   ↳ 记入 PT 拒绝名单（%s），以后不再下载" % t["id"])
        print("   " + out.strip().splitlines()[-1][:120])
        if rr.returncode == 0:
            done += 1
    print("== 完成 %d 集 ==" % done)
    return 0


def _deterministic_reject(msg):
    """这些拒绝是文件属性（码率/片长/没有视频流），重下也不会变。"""
    return any(k in (msg or "") for k in
               ("低于地板线", "低于 FLOOR", "片长", "没有视频流", "不是视频"))


def _lib_name(p, src_name):
    """源站文件名 → 库内文件名：`剧名 SxxExx - 画质.ext`。

    不能直接拿场景名入库：`[玫瑰丛生].About.Love.2026.S01E17...mkv` 不以剧名开头，
    naming_audit 的 T_name_mismatch 会把每补一集都记成一条新增违例（脏数据从入口进）。
    画质词取自种子名，pt_ingest 会按 ffprobe 实测分辨率再校正一次。
    """
    import tgpipe as TG
    q = TG.parse_quality(0, 0, src_name) or "SD"
    ext = os.path.splitext(src_name)[1].lower() or ".mp4"
    return "%s S%02dE%02d - %s%s" % (p["series"], int(p["season"]), int(p["ep"]), q, ext)


def _series_folder(tmdb, season):
    """从台账找该剧的 Season 目录（唯一真源，不猜路径）。"""
    import sqlite3
    c = sqlite3.connect("file:%s/tg.db?mode=ro" % HERE, uri=True)
    try:
        rows = list(c.execute(
            "select rel from resource_state where rel like ? and rel like ? limit 1",
            ("%%{tmdb=%s}%%" % tmdb, "%%/Season %02d/%%" % int(season))))
        if not rows:
            return ""
        return os.path.dirname(rows[0][0])
    finally:
        c.close()


if __name__ == "__main__":
    sys.exit(main())

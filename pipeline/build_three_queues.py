#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Build the three GHA lanes from existing tg.db state.

This is a planner only: it never calls a source server and never writes media.
It deliberately reuses the project's existing state:
  * resource_state: real probed width/height for upgrade decisions
  * .autoingest_queue.json: confirmed missing episodes in existing series
  * todb_video: whole-series candidates for the new-series lane
"""
import argparse
import datetime
import json
import os
import re
import sqlite3
import sys

HERE = "/opt/embytg/pipeline"
DB = os.path.join(HERE, "tg.db")
FILL_IN = os.path.join(HERE, ".autoingest_queue.json")
OUT_NEW = os.path.join(HERE, ".gha_queue_new.json")
OUT_FILL = os.path.join(HERE, ".gha_queue_fill.json")
OUT_UPGRADE = os.path.join(HERE, ".gha_queue_upgrade.json")
SE = re.compile(r"[Ss](\d{1,2})[Ee](\d{1,4})")
ANCHOR = re.compile(r"\{tmdb=(\d+)\}", re.I)
YEAR = re.compile(r"\((\d{4})\)")


def norm_title(s):
    s = ANCHOR.sub("", s or "")
    s = YEAR.sub("", s)
    s = re.sub(r"\s*第[一二三四五六七八九十0-9]+季\s*$", "", s)
    return re.sub(r"[\s\-_·:：!！?？.,，'\"“”‘’（）()\[\]【】]+", "", s).lower()


def load_json(path, default):
    try:
        return json.load(open(path, encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return default


def write_json(path, obj):
    """写队列文件。**空写保护**（2026-12-13）：无 env 直接跑 `--lane upgrade`
    会把 2000 条队列写成 0 条（实测），下一个 tick 就一行不干。
    旧文件非空、新内容为空、且没有显式声明「就是要清空」时，拒绝覆盖。"""
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)
    os.chmod(tmp, 0o600)
    try:
        items = (obj or {}).get("items") if isinstance(obj, dict) else None
        if isinstance(items, list) and not items and os.path.exists(path):
            try:
                old = json.load(open(path, encoding="utf-8")).get("items") or []
            except Exception:                              # noqa: BLE001
                old = []
            if old and os.environ.get("QUEUE_ALLOW_EMPTY_WRITE") != "1":
                print("  ! %s 本轮生成 0 条，旧文件有 %d 条 → 拒绝覆盖"
                      "（要清空置 QUEUE_ALLOW_EMPTY_WRITE=1）"
                      % (os.path.basename(path), len(old)), file=sys.stderr, flush=True)
                try:
                    os.remove(tmp)
                except OSError:
                    pass
                return len(old)
    except Exception:                                      # noqa: BLE001
        pass
    os.replace(tmp, path)
    try:
        return len((json.load(open(path, encoding="utf-8")) or {}).get("items") or [])
    except Exception:                                      # noqa: BLE001
        return len(items or [])


def _ep_rank(ep):
    """同一集多份文件时「哪份算当前版本」：画质档优先，其次实测码率。

    E537：台账里同身份多 rel（并存 ` HQ` / 换字节的降级副本 ` 低码` / 洗版 `-HQ`）
    的先后由 SQL 返回顺序决定，不排序就会让低码副本冒充当前版本。
    """
    dur = float(ep.get("dur") or 0)
    size = float(ep.get("size") or 0)
    mbps = size * 8 / 1e6 / dur if dur and size else 0.0
    return (int(ep.get("rank") or 0), mbps)


def quality_of(width, height, rel):
    """宽高 → (档位, rank)。**唯一口径** = `quality_gate.tier_canon`（E548/E555）。

    这里以前是第六份手抄表（1440p 用 `h>=1400 or w>=2400`，且缺 E535 的
    5:4 低行数带 → 1280x1024 在队列里算 1080p、在库里算 720p）：同一部片
    「队列认为该升」与「审计认为已达标」互相作证，洗版永远不出计划。
    现在只有「宽高都缺」才退回文件名兜底，其余一律委托 canon。
    """
    import sys

    if HERE not in sys.path:
        sys.path.insert(0, HERE)
    import quality_gate as QG

    w, h = int(width or 0), int(height or 0)
    if w or h:
        t = QG.tier_canon(w, h)
        return t, QG.RANK[t]
    low = (rel or "").lower()
    if "2160p" in low or "4k" in low:
        return "2160p", 4
    if "1080p" in low:
        return "1080p", 2
    if "720p" in low:
        return "720p", 1
    return "sd", 0


def classify_new_lib(countrys, languages):
    cs = {str(x).upper() for x in (countrys or [])}
    ls = " ".join(str(x) for x in (languages or []))
    if cs & {"HK", "TW"}:
        return "港台剧"
    if cs & {"JP", "KR"} or "日本語" in ls or "한국" in ls:
        return "日韩剧"
    if cs & {"US", "GB", "FR", "DE", "CA", "AU", "ES", "IT"}:
        return "欧美剧"
    return "国产剧"


def load_fill():
    data = load_json(FILL_IN, {})
    items = []
    for x in data.get("items") or []:
        item = dict(x)
        item["lane"] = "fill"
        item["missing"] = sorted({int(e) for e in (x.get("missing") or [])})
        if item["missing"]:
            items.append(item)
    return items


def load_upgrade(limit):
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=30)
    con.row_factory = sqlite3.Row
    rows = con.execute(
        "select tmdb, lib, title, rel, width, height, size, coalesce(dur_sec,0) as dur "
        "from resource_state "
        "where kind='episode' and tmdb is not null and rel is not null"
    ).fetchall()
    con.close()
    series = {}
    for r in rows:
        m = SE.search(r["rel"] or "")
        if not m:
            continue
        sm = re.search(r"/Season\s*(\d+)", r["rel"] or "", re.I)
        season = int(sm.group(1)) if sm else int(m.group(1))
        ep = int(m.group(2))
        q, rank = quality_of(r["width"], r["height"], r["rel"])
        key = int(r["tmdb"])
        s = series.setdefault(key, {
            "lane": "upgrade", "tmdb": key,
            "lib": (r["lib"] or "").split("/")[-1],
            "dir": r["title"], "series": (r["title"] or "").split(" (")[0],
            "eps": {},
        })
        _prev = s["eps"].get((season, ep))
        _cand = {
            "quality": q, "rank": rank, "rel": r["rel"],
            "size": int(r["size"] or 0),
            "dur": float(r["dur"] or 0),
        }
        # E537（2026-12-12 18:1x）：同一集现在可能有**多份文件**（并存 ` HQ` /
        # 换字节的降级副本 ` 低码` / 洗版 `-HQ`）。旧写法是 dict 直接赋值 =
        # 「台账查询顺序谁最后谁赢」，实测 `… S01E15 - 2160p 低码.mp4`（0.91Mbps）
        # 就把 3.42Mbps 的主版本挤掉 —— 队列于是把一个**已经换好字节**的集
        # 又排进 upgrade（白烧 ≈50 分钟产能 / 集），`current_rel` 还指错文件。
        # 判据：画质档优先，其次码率（与 episode_rank / C6 的口径一致）。
        if _prev is not None and _ep_rank(_prev) >= _ep_rank(_cand):
            continue
        s["eps"][(season, ep)] = _cand
    # 2026-11-19：低码率集（标着 2160p 但实测只有 1-2 Mbps）原来永远进不了 upgrade
    # 队列 —— 判据只看 rank>=4 就跳过。这里把它们注入，标记 reason=low_bitrate。
    # 默认关闭（UPGRADE_LOWQ=1 开启），因为下游还要配合「同画质更高码率」替换逻辑。
    #
    # 2026-12-04：两处修正（都在 UPGRADE_LOWQ=1 下才生效）：
    #   ① 键必须带季号。.lowq_library.json 有 rel，按 (剧, 季, 集) 精确匹配；
    #      旧代码只按 (剧, 集)，一部剧多季时会把 S02E05 也当成低码率
    #      （实测多注入 26 集），给普通集白开同档位替换的口子。
    #   ② 只注入「现在仍然低码率」的集：改写过的集已换成大文件，
    #      再按静态清单注入只会每轮白搜一次源站。判据用资源台账的实测体积/时长。
    lowq, lowq_any = set(), set()
    if os.environ.get("UPGRADE_LOWQ") == "1":
        # 2026-12-06：静态清单 .lowq_library.json 是一次性扫描的快照（mtime 12-04），
        # 之后新落地的低码率集只会进 logs/lowq_repair_queue.json（audit_bitrate_backfill
        # 记账时排队），旧代码从不读它 —— 实测 12 条待修里 7 条永远进不了 upgrade：
        # 720p 的被 PER_SERIES 每剧 3 条挤掉、已是 2160p 的按 rank>=4 直接跳过。
        # 现在两个来源取并集，待修队列（state=pending*）是动态真源。
        def _feed_lowq(rows):
            for x in rows:
                if not isinstance(x, dict):
                    continue
                _s = (x.get("series") or "").strip()
                try:
                    _e = int(x.get("ep") or 0)
                except (TypeError, ValueError):
                    continue
                if not _s or not _e:
                    continue
                _sm = re.search(r"/Season\s*(\d+)/", x.get("rel") or "", re.I)
                if _sm:
                    lowq.add((_s, int(_sm.group(1)), _e))
                else:
                    lowq_any.add((_s, _e))
        try:
            _feed_lowq(json.load(open(os.path.join(HERE, ".lowq_library.json"),
                                     encoding="utf-8")))
        except Exception:                                  # noqa: BLE001
            pass
        try:
            _pending = [v for v in (json.load(open(
                os.path.join(HERE, "logs", "lowq_repair_queue.json"),
                encoding="utf-8")) or {}).values()
                if str((v or {}).get("state") or "").startswith("pending")]
            _feed_lowq(_pending)
        except Exception:                                  # noqa: BLE001
            pass
    try:
        import quality_gate as _QG
        _LOWQ_STOCK = _QG.STOCK_MIN_MBPS.get("2160p", 2.0)
    except Exception:                                      # noqa: BLE001
        _LOWQ_STOCK = 2.0
    _veto_skip = 0
    candidates = []
    for sid, s in series.items():
        eps = s.pop("eps")
        qmax = max((v["rank"] for v in eps.values()), default=0)
        for (season, ep), v in sorted(eps.items()):
            _name = s["series"].strip()
            _hit = ((_name, season, ep) in lowq) or ((_name, ep) in lowq_any)
            _mbps = (float(v.get("size") or 0) * 8 / float(v["dur"]) / 1e6
                     if v.get("dur") and v.get("size") else 0.0)
            _is_lowq = bool(_hit and (_mbps <= 0 or _mbps < _LOWQ_STOCK))
            if v["rank"] >= 4 and not _is_lowq:
                continue
            # 2026-12-08：假 4K 持久拒绝 —— 命中过的集不再反复搜源（TTL 30 天）
            try:
                import veto as _VETO
                if _VETO.denied(s.get("tmdb"), season, ep):
                    _veto_skip += 1
                    continue
            except Exception:
                pass
            candidates.append({
                **s,
                "season": season,
                "ep": ep,
                "current_quality": v["quality"],
                "current_rel": v["rel"],
                "current_size": v.get("size") or 0,
                "target_quality": "2160p",
                "reason": "low_bitrate" if _is_lowq else "resolution",
                # 低码率集排最前：它们是「标 4K 却糊」的最差存量，
                # 而且每部剧 PER_SERIES 只放 3 条 —— 排在 resolution 后面
                # 就永远挤不进队列（实测 740 条只有 179 条进得去）。
                "priority": (0 if _is_lowq else (2 if qmax < 4 else 1),
                             v["rank"], -season, -ep),
            })
    # 2026-12-09：定点洗版名单 config/upgrade_pin.json（[{"tmdb":N,"series":"名"}]）。
    # 背景：86-不存在的战区- 23 集全是真 1080p（2.35–5.12Mbps），过不了 <2.0 的
    # low_bitrate 闸；而 resolution 路径每部剧只给 PER_SERIES=3 个名额，排序又在
    # 所有 low_bitrate 之后，整部剧永远进不了 upgrade 队列，用户看到的就是
    # 「同一部剧 4 集 8Mbps、19 集 2.5Mbps」。名单里的剧强制排最前、不占
    # PER_SERIES 名额，并按 low_bitrate 处理（放行同档位 ≥1.3× 码率替换，
    # 才能收 bangumi 的 1080p 8.11Mbps 版而不是只看 2160p）。
    # 加一部剧只需往 JSON 里加一条，不用改代码。
    _pins = load_json(os.path.join(os.path.dirname(HERE), "config", "upgrade_pin.json"), [])
    _pin_tmdb = {int(x.get("tmdb") or 0) for x in _pins
                 if isinstance(x, dict) and x.get("tmdb")}
    _pin_names = {str(x.get("series")) for x in _pins if isinstance(x, dict) and x.get("series")}
    _pinned = [x for x in candidates
               if int(x.get("tmdb") or 0) in _pin_tmdb or x["series"] in _pin_names]
    for x in _pinned:
        x["_pinned"] = True
        x["reason"] = "low_bitrate"
        x["priority"] = (-1,) + tuple(x["priority"][1:])
    candidates.sort(key=lambda x: (x["priority"], x["tmdb"], x["season"], x["ep"]))
    # 2026-11-19：原来直接 candidates[:limit]，把「整部剧都没有 2160p」的剧（priority=2）
    # 整部挤掉 —— 航海王 1180 集一条都进不了 upgrade 队列。
    # 现在每部剧先取 PER_SERIES 条，再回填剩下的名额，长剧至少能进得来。
    PER_SERIES = int(os.environ.get("UPGRADE_PER_SERIES", "3"))
    picked, seen, rest = [], {}, []
    for x in candidates:
        k = (x["tmdb"], x["season"])
        n = seen.get(k, 0)
        if (x.get("_pinned") or n < PER_SERIES) and len(picked) < limit:
            picked.append(x)
            seen[k] = n + 1
        else:
            rest.append(x)
    for x in rest:
        if len(picked) >= limit:
            break
        picked.append(x)
    for x in picked:
        x.pop("priority", None)
        x.pop("_pinned", None)
    return picked


def load_new(limit, current_year):
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=30)
    con.row_factory = sqlite3.Row
    existing = set()
    for r in con.execute("select title from resource_state where kind='episode' and title is not null group by title"):
        existing.add(norm_title(r["title"]))
    rows = con.execute(
        "select video_id,title,origin_title,year,countrys,languages from todb_video "
        "where video_type='tv' and coalesce(find_state,'unsearched')='unsearched' "
        "and year is not null and year>=2018 and year<=? "
        "order by year desc, video_id desc limit ?",
        (current_year, max(limit * 8, limit)),
    ).fetchall()
    con.close()
    out = []
    for r in rows:
        if norm_title(r["title"]) in existing:
            continue
        try:
            countrys = json.loads(r["countrys"] or "[]")
            languages = json.loads(r["languages"] or "[]")
        except Exception:  # noqa: BLE001
            countrys, languages = [], []
        out.append({
            "lane": "new",
            "video_id": int(r["video_id"]),
            "series": r["title"],
            "origin_title": r["origin_title"],
            "year": int(r["year"]),
            "lib": classify_new_lib(countrys, languages),
            "tmdb": None,
            "target_quality": "auto",
        })
        if len(out) >= limit:
            break
    return out


def main():
    ap = argparse.ArgumentParser()
    # 2026-11-14（E091）：`--lane new` / `--lane all` 会**毁掉** new 队列。
    # 这里生成的 new 条目来自 todb_video 表，只有 series/tmdb/video_id，
    # 没有 source_label —— runner 认不出源站，整条跳过（NOJOB reason=no_job）。
    # 实测：500 条里 500 条缺 source_label，队列看着有货，lane 一条也领不到。
    # new 队列唯一正确的生产者是 build_new_queue_from_sources.py（带源站标签）。
    ap.add_argument("--lane", choices=("new", "fill", "upgrade"),
                    default="fill",
                    help="fill/upgrade 由本脚本生成；new 必须用 "
                         "build_new_queue_from_sources.py（要带 source_label）")
    ap.add_argument("--new-limit", type=int, default=500)
    ap.add_argument("--upgrade-limit", type=int, default=2000)
    a = ap.parse_args()
    now = datetime.datetime.now().astimezone()
    meta = {"generated_at": now.isoformat(timespec="seconds"), "source": DB}
    result = {}
    if a.lane == "new":
        # 硬拦：这条路径产出的条目 runner 用不了，运行了只会把好队列覆盖成残废。
        cur = 0
        try:
            cur = len(json.load(open(OUT_NEW, encoding="utf-8")).get("items") or [])
        except Exception:                                  # noqa: BLE001
            pass
        raise SystemExit(
            "拒绝生成 new 队列：本脚本产出的条目缺少 source_label，"
            "runner 无法领活。当前 new 队列 %d 条保持不动。\n"
            "请用：python3 build_new_queue_from_sources.py --limit 3000 --apply" % cur)
    if a.lane in ("all", "fill"):
        fill = load_fill()
        write_json(OUT_FILL, {**meta, "lane": "fill", "items": fill})
        result["fill"] = len(fill)
        result["fill_path"] = OUT_FILL
    if a.lane in ("all", "upgrade"):
        # 2026-12-09 用户政策：**入库一次到位，不再跑后期洗版**。
        # 原话：「我希望的入库是一次就拿到满意的就行，不能太低不需要强行最高，
        #         不要后面还得 upgrade」。
        # 依据：入库侧已经有 FLOOR 闸（best_pick.FLOOR：2160p≥3.0 / 1080p≥1.5 / 720p≥0.6，
        # 低于它的候选在 pick 阶段就被丢弃并记 quality_floor），所以"进来的都是达标的"；
        # 存量里低于标准的按既定红线「低画质不删」留着，不再花产能去换。
        # 临时恢复洗版：UPGRADE_LANE=1。
        if os.environ.get("UPGRADE_LANE", "0") == "1":
            upgrade = load_upgrade(a.upgrade_limit)
            _note = "开启（2026-12-12 政策）：库内优先——升级画质先于新增；旧低画质不删，新版 -HQ 并存"
        else:
            upgrade = []
            _note = ("政策关闭（2026-12-09）：入库一次到位，不做后期洗版；"
                     "UPGRADE_LANE=1 可恢复")
        _up_written = write_json(OUT_UPGRADE, {**meta, "lane": "upgrade", "items": upgrade,
                                 "note": _note})
        result["upgrade"] = len(upgrade)
        result["upgrade_path"] = OUT_UPGRADE
        if isinstance(_up_written, int) and _up_written != len(upgrade):
            result["upgrade"] = _up_written
            result["upgrade_kept_prev"] = True
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()

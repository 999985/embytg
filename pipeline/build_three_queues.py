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
from contextlib import closing
from pathlib import Path
import json
import os
import re
import sqlite3
import sys
import time
import lane_queue

HERE = "/opt/embytg/pipeline"
DB = os.path.join(HERE, "tg.db")
FILL_IN = os.path.join(HERE, ".autoingest_queue.json")
OUT_NEW = os.path.join(HERE, ".gha_queue_new.json")
OUT_FILL = os.path.join(HERE, ".gha_queue_fill.json")
OUT_UPGRADE = os.path.join(HERE, ".gha_queue_upgrade.json")
# E591：待修队列/低码清单的路径提成模块常量 —— 测试要能重定向，
# 否则单测一跑就往生产 logs/lowq_repair_queue.json 上写（E584 同类事故）。
REPAIR_QUEUE = os.path.join(HERE, "logs", "lowq_repair_queue.json")
LOWQ_LIB = os.path.join(HERE, ".lowq_library.json")
A2_VETO_AUDIT = os.path.join(HERE, "state", "a2_veto_audit.json")
SE = re.compile(r"[Ss](\d{1,2})[Ee](\d{1,4})")
ANCHOR = re.compile(r"\{tmdb=(\d+)\}", re.I)
YEAR = re.compile(r"\((\d{4})\)")


def _series_norm(s):
    """剧名归一：去掉 ` (年份)` 与 ` {tmdb=N}`。

    E591：待修队列的两个写入方存的格式不同（quality_watch 存纯剧名，
    audit_bitrate_backfill 存目录名），不归一化就没法与台账的剧名对上。
    """
    s = re.sub(r"\{tmdb=\d+\}", "", str(s or ""), flags=re.I)
    s = re.sub(r"\(\s*\d{4}\s*\)", "", s)
    return s.strip()


def _a2_floor():
    """假 4K 线（2160p 且码率低于这条线 = A2）。

    E593（2026-12-14）：**达标线只许从 quality_gate.STOCK_MIN_MBPS 取**（E592 契约）。
    以前 build_three_queues 完全不知道这条线，A2 只能靠 `.lowq_library.json`
    这份 12-04 的一次性快照 + 人喂的 lowq_repair_queue 才能进队列 ——
    快照之后落地的假 4K 对 upgrade 车道**不存在**（实测 A2=748、队列只覆盖 226）。
    """
    import quality_gate as qg
    return float(qg.STOCK_MIN_MBPS["2160p"])


def _std_mbps(tier):
    """本档位的「标准档码率」（best_pick.STD 单一真源；缺档位退回 FLOOR）。

    E591：待修队列由 quality_watch 按 STD 喂，消费侧必须用同一张表 ——
    一刀切 2.0（STOCK_MIN_MBPS['2160p']）会把 2160p 9.5–11.5Mbps 的债判成「没问题」。
    """
    t = str(tier or "").strip().lower()
    try:
        import best_pick as bp
        if t in bp.STD:
            return float(bp.STD[t])
        if t in bp.FLOOR:
            return float(bp.FLOOR[t])
    except Exception:                                      # noqa: BLE001
        pass
    return {"2160p": 11.6, "1080p": 4.5, "720p": 2.0, "sd": 0.8}.get(t, 99.0)


def norm_title(s):
    s = ANCHOR.sub("", s or "")
    s = YEAR.sub("", s)
    s = re.sub(r"\s*第[一二三四五六七八九十0-9]+季\s*$", "", s)
    return re.sub(r"[\s\-_·:：!！?？.,，'\"“”‘’（）()\[\]【】]+", "", s).lower()


def load_json(path, default):
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:  # noqa: BLE001
        return default


def write_json(path, obj):
    """写队列文件。**空写保护**（2026-12-13）：无 env 直接跑 `--lane upgrade`
    会把 2000 条队列写成 0 条（实测），下一个 tick 就一行不干。
    旧文件非空、新内容为空、且没有显式声明「就是要清空」时，拒绝覆盖。"""
    with lane_queue.queue_lock():
        if path == OUT_FILL:
            latest_input = load_json(FILL_IN, {})
            fresh = load_fill(latest_input)
            current = load_json(OUT_FILL, {})
            fresh_keys = {(str(item.get("tmdb") or ""),
                          int(item.get("season") or 0)) for item in fresh}
            concurrent = [item for item in current.get("items") or []
                          if (str(item.get("tmdb") or ""),
                              int(item.get("season") or 0)) not in fresh_keys]
            obj = {**obj, "items": fresh + concurrent}
        items = (obj or {}).get("items") if isinstance(obj, dict) else None
        if isinstance(items, list) and not items and os.path.exists(path):
            old = load_json(path, {}).get("items") or []
            if old and os.environ.get("QUEUE_ALLOW_EMPTY_WRITE") != "1":
                print("  ! %s 本轮生成 0 条，旧文件有 %d 条 → 拒绝覆盖"
                      "（要清空置 QUEUE_ALLOW_EMPTY_WRITE=1）"
                      % (os.path.basename(path), len(old)), file=sys.stderr, flush=True)
                return len(old)
        lane_queue.write_queue(path, obj)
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
    from fix_quality_labels import tagged_quality

    w, h = int(width or 0), int(height or 0)
    if w or h:
        t = QG.tier_canon(w, h)
        return t, QG.RANK[t]
    low = (rel or "").lower()
    label = "2160p" if "4k" in low else tagged_quality(low)
    tier = label if label in QG.RANK else "sd"
    return tier, QG.RANK[tier]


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


def fill_source_hint(item):
    """Attach a source index hint when a catalog knows this TMDB."""
    try:
        import source_index as _SI
        import source_policy as _SP
        mapping, _cov = _SI.index()
        entries = mapping.get(str(item.get('tmdb') or '')) or {}
        priority = {}
        try:
            priority = json.load(open(os.path.join(HERE, 'config', 'source_priority.json'), encoding='utf-8')) or {}
        except Exception:
            pass
        # 源索引只给“可能存在”的正向提示；选择时还要看最近预算/失败冷却。
        # budget 的 label 历史上有冒号/下划线两种写法，统一按两种键读取，
        # 避免 nhk.wemby.top:1234 被误判成没有健康记录。
        budget = {}
        try:
            with open(os.path.join(HERE, '.gha_src_budget.json'), encoding='utf-8') as fh:
                budget = (json.load(fh) or {}).get('sources') or {}
        except Exception:
            budget = {}
        def _budget_for(label):
            keys = [str(label)]
            if ':' in str(label): keys.append(str(label).replace(':', '_'))
            if '_' in str(label): keys.append(str(label).replace('_', ':'))
            for k in keys:
                if isinstance(budget.get(k), dict):
                    return budget[k]
            return {}
        now = time.time()
        choices = []
        for label, entry in entries.items():
            if not _SP.allows(label, 'fill') or _SP.get(label).get('queue_eligible') is False:
                continue
            sid = entry[0] if isinstance(entry, list) else entry
            if not sid:
                continue
            rec = _budget_for(label)
            if now < float(rec.get('cooldown_until') or 0) or now < float(rec.get('download_cooldown_until') or 0):
                continue
            raw_score = priority.get(label, 0)
            if not isinstance(raw_score, (int, float)):
                raw_score = 0
            day = float(rec.get('day') or 0)
            ok = float(rec.get('ok') or 0)
            success = ok / day if day > 0 else 0.0
            choices.append((_SP.tier_rank(label), -success, -float(raw_score), str(label), str(sid)))
        if choices:
            _tier, _success, _score, label, sid = sorted(choices)[0]
            item['source_label'] = label
            item['source_series_id'] = sid
    except Exception:
        pass
    return item


def load_fill(data=None):
    if data is None:
        data = load_json(FILL_IN, {})
    items = []
    for x in data.get("items") or []:
        item = dict(x)
        item["lane"] = "fill"
        item["missing"] = sorted({int(e) for e in (x.get("missing") or [])})
        if item["missing"]:
            items.append(fill_source_hint(item))
    # 2026-12-14 用户口径「最新优先」：新剧先、新季先、缺得多的季先。
    # 以前按 .autoingest_queue.json 的原始顺序（大致是建库顺序），正在播的剧
    # 会排在几百部老剧后面。
    def _year(x):
        """年份：优先显式字段，其次从目录名「剧名 (2020) {tmdb=…}」里取。

        实测 fill 队列条目**没有 year 字段**（只有 dir/series/season/missing），
        直接读 year 全是 0 → 排序退化、只剩「季」这一维，「新剧优先」等于没做。
        """
        v = x.get("year")
        if v not in (None, "") and str(v).isdigit():
            return int(v)
        m = re.search(r"\((\d{4})\)", str(x.get("dir") or ""))
        return int(m.group(1)) if m else 0

    items.sort(key=lambda x: (-_year(x),
                              -(int(x.get("season") or 0)
                                if str(x.get("season") or "").isdigit() else 0),
                              -len(x["missing"])))
    return items


def verified_creations():
    ledger = Path(DB).parent / '.landings' / 'events.sqlite3'
    if not ledger.is_file():
        return set()
    try:
        with closing(sqlite3.connect(ledger.resolve().as_uri() + '?mode=ro', uri=True, timeout=1)) as database:
            rows = database.execute('''SELECT json_extract(payload, '$.rel'), json_extract(payload, '$.size'),
                json_extract(payload, '$.tmdb'), json_extract(payload, '$.season'), json_extract(payload, '$.ep')
                FROM events WHERE stage='verified' AND json_extract(payload, '$.registration')='created' ''')
            return {tuple(map(str, row)) for row in rows if None not in row}
    except sqlite3.Error as error:
        print('upgrade attribution unavailable', error, file=sys.stderr)
        return set()


def debt_priority(item, created):
    if item['reason'] != 'low_bitrate' or item.get('_pinned') or not item['mbps']:
        return 0
    identity = tuple(str(item[field]) for field in ('current_rel', 'current_size', 'tmdb', 'season', 'ep'))
    return -1 if identity in created else 0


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
            # E591：带上实测高（待修条目回写 done 时要用它反推档位）
            "h": int(r["height"] or 0), "w": int(r["width"] or 0),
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
                # E591：audit_bitrate_backfill 写队列时 series 取的是目录名
                # （`太平年 (2026) {tmdb=279446}`），quality_watch 写的是纯剧名。
                # 不归一化 → 这批条目对 injection 完全不存在（18 条实测）。
                _s = _series_norm(x.get("series") or "")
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
            with open(LOWQ_LIB, encoding="utf-8") as fh:
                _feed_lowq(json.load(fh))
        except Exception:                                  # noqa: BLE001
            pass
        try:
            with open(REPAIR_QUEUE, encoding="utf-8") as fh:
                _pending = [v for v in (json.load(fh) or {}).values()
                    if str((v or {}).get("state") or "").startswith("pending")]
            _feed_lowq(_pending)
        except Exception:                                  # noqa: BLE001
            pass
    # E591（2026-12-14）：**「待修」判据必须与喂队列那边同一个口径**。
    # 现场：quality_watch 按标准档（best_pick.STD：2160p 11.6 / 1080p 4.5 / 720p 2.0）
    # 把「低于标准档」的集写进 logs/lowq_repair_queue.json；这里却用一刀切
    # STOCK_MIN_MBPS['2160p']=2.0 判 low_bitrate，于是 2160p 9.5–11.5Mbps 的集
    # `_is_lowq=False` → rank>=4 直接 continue，**喂进去的债永远进不了 upgrade 队列**。
    # 实测 186 条待修里 137 条从未进过队列（黄金瞳 S01E06/07 = 3.2–3.5GB/2715s ≈ 9.5–10.4Mbps
    # 一条都没有），最长待修 256h。现在统一走 _std_mbps（best_pick.STD 单一真源），
    # 没有标准档的档位（1440p）按 best_pick 的既定语义退回 FLOOR 兜底。
    _veto_skip = 0
    vetoed_a2 = []
    candidates = []
    _cur_mbps = {}
    for sid, s in series.items():
        eps = s.pop("eps")
        qmax = max((v["rank"] for v in eps.values()), default=0)
        for (season, ep), v in sorted(eps.items()):
            _name = _series_norm(s["series"])
            _hit = ((_name, season, ep) in lowq) or ((_name, ep) in lowq_any)
            _mbps = (float(v.get("size") or 0) * 8 / float(v["dur"]) / 1e6
                     if v.get("dur") and v.get("size") else 0.0)
            # E591：判据用**本档位**标准档（与 quality_watch 同一真源），不再一刀切 2.0。
            # E593（2026-12-14）：**A2 假 4K 由台账现算，不再依赖名单。**
            # 现场：invariant_audit 判 A2=748，队列只覆盖 226，差额 522 集全在
            # 「不在 lowq 名单里」——.lowq_library.json 是 12-04 的快照，之后落地的
            # 假 4K 只有被人/巡检写进 lowq_repair_queue.json 才进得来。判据的三列
            # （quality/size/dur）本来就在台账里，名单只是它的过期副本。
            # 代价：每轮重建多算一次除法；收益：红线存量债不会再隐形。
            _fake4k = bool(str(v.get("quality") or "").strip().lower() == "2160p"
                           and _mbps > 0 and _mbps < _a2_floor())
            _is_lowq = bool(_fake4k
                            or (_hit and (_mbps <= 0 or _mbps < _std_mbps(v["quality"]))))
            _ck = (_name, int(season), int(ep))
            _prev_best = _cur_mbps.get(_ck)
            if _prev_best is None or _mbps > _prev_best[0]:
                _cur_mbps[_ck] = (_mbps, int(v.get("h") or 0), int(v.get("w") or 0))
            if v["rank"] >= 4 and not _is_lowq:
                continue
            # 2026-12-08：假 4K 持久拒绝 —— 命中过的集不再反复搜源（TTL 30 天）
            try:
                import veto as _VETO
                if _VETO.denied(s.get("tmdb"), season, ep):
                    _veto_skip += 1
                    if _fake4k:
                        _rec = _VETO.record(s.get("tmdb"), season, ep) or {}
                        _info = _rec.get("info") if isinstance(_rec, dict) else {}
                        vetoed_a2.append({
                            "tmdb": int(s.get("tmdb") or 0),
                            "series": s.get("series"),
                            "season": int(season),
                            "ep": int(ep),
                            "current_rel": v.get("rel"),
                            "current_mbps": round(_mbps, 4),
                            "veto_ts": _rec.get("ts"),
                            "veto_info": _info or {},
                        })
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
                # E591：priority 里**不再**带 (season, ep) —— 那会让「同剧第 4 集以后」
                # 永远输给固定几集（每轮重建结果相同 = 确定性饿死）。集号只作最后兜底，
                # 同优先级内按「最差的先洗」+ 每轮轮换种子排。
                # E597（2026-12-14）：A2 必须是**独立优先级类**，不能只靠
                # reason=low_bitrate。旧写法 priority=(0, rank) 把画质档当第二
                # 关键字 —— 所有 1080p/720p 低码率（rank 2/3）永远排在 A2
                # （rank 4）前面。生产实测：队列前 245 条 0 条 A2，735 条 A2
                # 全在 245–1012 的连续块里；A2 是红线，却排在 200+ 条锦上添花
                # 之后，日成单再多也修不到它（E596「待修集 748 不动」的真因）。
                # 类序：-1 = A2，0 = 其它 low_bitrate，1/2 = resolution。
                "priority": (-1 if _fake4k else
                             (0 if _is_lowq else (2 if qmax < 4 else 1)), v["rank"]),
                "mbps": round(_mbps, 2),
                # E593：A2 标记要带到选取阶段 —— 它必须**不受 PER_SERIES 限制**。
                # 实测：修好判据后队列里 low_bitrate 仍只有 496 条、足迹 30 集只进 3 集，
                # 因为第一趟按「每剧每季 3 条」就填满了 2000 个名额，回填那一步永远轮不到。
                "a2": _fake4k,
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
        # E597：pin 必须比 A2 还前（类序 -2），否则 -1 的 A2 会插到 pin 前面。
        x["priority"] = (-2,) + tuple(x["priority"][1:])
    # E591：同优先级内「最差的先洗」（码率低的先），再按每 2 小时轮换的种子打散，
    # 保证同一部剧里第 4 集以后也能轮到（旧写法每轮结果完全一致 → 确定性饿死）。
    _seed = int(time.time() // 7200)

    def _rot(x):
        return (hash((int(x.get("tmdb") or 0), int(x.get("season") or 0),
                      int(x.get("ep") or 0), _seed)) & 0xFFFF)

    # 轮换放在码率之前：同优先级内先按每轮种子打散，再「最差的先洗」。
    # 若码率在前，同剧各集码率各不相同 → 每轮排序完全一致，第 4 集以后照样饿死
    # （实测 49 条一直进不去）。
    created = verified_creations()
    candidates.sort(key=lambda x: (x["priority"], debt_priority(x, created), _rot(x),
                                   round(float(x.get("mbps") or 0.0), 2),
                                   x["tmdb"], x["season"], x["ep"]))
    # 2026-11-19：原来直接 candidates[:limit]，把「整部剧都没有 2160p」的剧（priority=2）
    # 整部挤掉 —— 航海王 1180 集一条都进不了 upgrade 队列。
    # 现在每部剧先取 PER_SERIES 条，再回填剩下的名额，长剧至少能进得来。
    PER_SERIES = int(os.environ.get("UPGRADE_PER_SERIES", "3"))
    picked, seen, rest = [], {}, []
    for x in candidates:
        k = (x["tmdb"], x["season"])
        n = seen.get(k, 0)
        if (x.get("_pinned") or x.get("a2") or n < PER_SERIES) and len(picked) < limit:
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
        x.pop("a2", None)
    _sweep_repair_done(_cur_mbps)
    if os.path.abspath(DB) == os.path.join(HERE, "tg.db"):
        try:
            os.makedirs(os.path.dirname(A2_VETO_AUDIT), exist_ok=True)
            tmp = A2_VETO_AUDIT + ".tmp"
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump({"generated_at": datetime.datetime.now().astimezone().isoformat(timespec="seconds"),
                           "count": len(vetoed_a2), "items": vetoed_a2}, fh, ensure_ascii=False, indent=1)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, A2_VETO_AUDIT)
        except OSError:
            pass
    return picked


def _sweep_repair_done(cur_mbps=None, path=None):
    """把**已经修好**的待修条目回写成 state=done。

    E591（2026-12-14）：lowq_repair_queue.json 以前只增不减 —— 全仓只有三处写
    `state="pending"`，没有任何一处写 done。后果有两层：
      ① 台账撒谎：186 条待修里 3 条早就是达标片了，仍算「欠账」；
      ② 判据清不掉：quality_watch 的 P2（「这批将来都要 upgrade」）按同一批条目
         反复报警，人看到的是永远在涨的债。
    这里在每次重建 upgrade 队列时顺手对账：条目对应集**当前最好版本**已达标准档
    → done（带 done_at / done_mbps），不再参与 injection。
    只看「最好那份」——多版本同存时旧低码文件仍然在库（红线：低画质不删）。
    """
    path = path or REPAIR_QUEUE
    try:
        with open(path, encoding="utf-8") as fh:
            q = json.load(fh)
    except Exception:                                      # noqa: BLE001
        return 0
    if not isinstance(q, dict) or not q:
        return 0
    if cur_mbps is None:
        return 0
    changed = 0
    now = int(time.time())
    for v in q.values():
        if not isinstance(v, dict):
            continue
        if not str(v.get("state") or "").startswith("pending"):
            continue
        try:
            k = (_series_norm(v.get("series")), int(v.get("season") or 0),
                 int(v.get("ep") or 0))
        except (TypeError, ValueError):
            continue
        cur = cur_mbps.get(k)
        if cur is None:
            continue
        if isinstance(cur, (tuple, list)):
            mbps, height = float(cur[0]), int(cur[1] or 0)
        else:
            mbps, height = float(cur), 0
        tier = str(v.get("tier") or "").strip().lower()
        if tier not in ("2160p", "1440p", "1080p", "720p", "sd"):
            # 老条目没存 tier（audit_bitrate_backfill 写的那批 18 条）：
            # 用**实测高**反推档位（与 quality_watch 的 _tier 同口径）；推不出就跳过，
            # 宁可不动，不许误标 done。
            from quality_gate import tier_canon
            width = cur[2] if height and len(cur) > 2 else 0
            tier = tier_canon(width or height, height) if height else ''
        import best_pick as bp       # E592：标准档唯一真源（模块内既有写法，见 _std_mbps）
        std = bp.STD.get(tier)
        if std is None:
            continue
        if mbps >= std:
            v["state"] = "done"
            v["done_at"] = now
            v["done_mbps"] = round(mbps, 2)
            v["done_by"] = "queue_rebuild"
            changed += 1
    if changed:
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(q, fh, ensure_ascii=False, indent=1)
        os.chmod(tmp, 0o600)
        os.replace(tmp, path)
        print("  repair_queue: %d 条已修好 → done" % changed, file=sys.stderr, flush=True)
    return changed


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

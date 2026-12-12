#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""channel_fill.py —— 补集先问频道（零上行、画质通常更高）

用户口径（2026-12-13）：「首收即最优 > 后洗」。

数据支撑：近 7 天通过源站下载入库的剧集里，2160p 只有 19% 到标准档、1080p 32%，
七成多只是"刚过存量地板"——这正是 1000+ 集升级欠账的来源。而频道转存进来的
（遮天/凡人）实测 8-18 Mbps，且**零出口流量**。所以补集的顺序应当是：

    频道存档命中 → 转发即入库（0 egress）
    频道没有     → 才去源站下（有 egress，画质还未必更好）

实测命中率：fill 队列前 8 部里 3 部能在频道里找到（黑吃黑/紧急呼救/万物生灵）。

用法::
    python3 channel_fill.py --limit 20            # 只看命中（dry）
    python3 channel_fill.py --limit 20 --apply    # 命中就追加进待上片队列
    python3 channel_fill.py --series 黑吃黑 --apply
"""
import argparse
import asyncio
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import tgpipe as T  # noqa: E402  唯一出口：CHANNELS / parse_episode / norm_title / 会话
import tgstore as GS  # noqa: E402

QUEUE = os.path.join(HERE, ".gha_queue_fill.json")


def fill_targets(limit, only=""):
    data = json.load(open(QUEUE, encoding="utf-8")) if os.path.exists(QUEUE) else {}
    out = []
    for it in data.get("items") or []:
        if only and only not in (it.get("series") or ""):
            continue
        miss = sorted({int(e) for e in (it.get("missing") or [])})
        if miss:
            out.append((it, int(it.get("season") or 1), miss))
        if len(out) >= limit:
            break
    return out


def allowed_channels():
    """与定时器同一份白名单（TGPIPE_CHANNELS），默认排除 luolimeimei。

    2026-12-13 实测：不排除它时，黑吃黑/紧急呼救的命中全来自 luolimeimei
    —— 那个频道 4K 只有 1.0-1.3Mbps（假 4K），apply 全被画质闸拦掉，
    等于白扫一遍。频道白名单必须和系统任务的 TGPIPE_CHANNELS 一致。
    """
    raw = (os.environ.get("TGPIPE_CHANNELS") or "").strip()
    allow = {x.strip() for x in raw.split(",") if x.strip()} if raw else None
    out = []
    for uname, prio, style in T.CHANNELS:
        if allow is not None:
            if uname in allow:
                out.append((uname, prio, style))
        elif uname != "luolimeimei":
            out.append((uname, prio, style))
    return out


async def search_series(c, name, cap_limit=120):
    """在 CHANNELS 里找这部剧的发帖，返回 {(season, ep): payload}。

    2026-12-13 实测事故：只按集号匹配 → 补「黑吃黑 S03E05」时把频道里的
    《黑吃黑第四季》第五集当成了目标，落了一条 S04E05（等于给已有集白加一版）。
    季号必须一起比：fill 目标是 (season, missing_eps)，匹配也得是二元组。
    """
    nt = T.norm_title(name)
    found = {}
    for uname, prio, style in allowed_channels():
        try:
            ent = await c.get_entity(uname)
        except Exception:                                   # noqa: BLE001
            continue
        try:
            async for msg in c.iter_messages(ent, search=name, limit=cap_limit):
                cap = (msg.message or "").strip()
                if not msg.document or not cap:
                    continue
                head = cap.split("\n")[0]
                if nt not in T.norm_title(head):
                    continue
                ep = T.parse_episode(cap)
                if not ep:
                    continue
                n = int(ep.get("ep_start") or 0)
                s = int(ep.get("season") or 1)
                if n and (s, n) not in found:
                    f = msg.document
                    dur = 0
                    try:
                        for a in (f.attributes or []):
                            if getattr(a, "duration", None):
                                dur = int(a.duration)
                    except Exception:                       # noqa: BLE001
                        pass
                    found[(s, n)] = {
                        "ch": uname, "prio": prio, "msg": msg.id,
                        "size": int(getattr(f, "size", 0) or 0),
                        "w": 0, "h": 0, "dur": dur,
                        "qual": ep.get("qual") or "", "cap": head[:400],
                        "kind": "tv", "title": ep.get("title") or name,
                        "season": s, "episode": n,
                    }
        except Exception:                                   # noqa: BLE001
            continue
    return found


def pick_hits(found, season, miss):
    """从频道命中里挑出「这一季 + 确实缺的那几集」。纯函数，便于回归。

    2026-12-13 事故：不判季号 → 补 S03E05 时把频道里的 S04E05 落了。
    """
    want = set(int(e) for e in (miss or []))
    return {k: v for k, v in (found or {}).items()
            if int(k[0]) == int(season) and int(k[1]) in want}


async def main_async(a):
    from telethon import TelegramClient
    from telethon.sessions import StringSession

    sess = open(T.SESS).read().strip()
    c = TelegramClient(StringSession(sess), T.API_ID, T.API_HASH)
    await c.connect()
    try:
        targets = fill_targets(a.limit, a.series)
        print("# 待补 %d 部（fill 队列）" % len(targets), flush=True)
        total_hit = total_ep = 0
        batch = []
        for it, season, miss in targets:
            found = await search_series(c, it.get("series") or "")
            hit = pick_hits(found, season, miss)
            total_ep += len(miss)
            if hit:
                total_hit += len(hit)
                print("  %-16s S%02d 缺 %2d 集 → 频道命中 %2d 集 %s"
                      % ((it.get("series") or "")[:16], season, len(miss), len(hit),
                         [e for (_s, e) in sorted(hit)][:8]), flush=True)
                for k in sorted(hit):
                    batch.append(hit[k])
            else:
                print("  %-16s S%02d 缺 %2d 集 → 频道无（留给源站）"
                      % ((it.get("series") or "")[:16], season, len(miss)), flush=True)
        print("# 命中 %d 集 / 待补 %d 集" % (total_hit, total_ep), flush=True)
        if not a.apply or not batch:
            return 0
        n = GS.append_pending([{"payload": b} for b in batch])
        print("# 已追加 %d 条到待上片队列（接下来 apply --from-queue 会转发+登记）" % n)
        return 0
    finally:
        await c.disconnect()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=20)
    ap.add_argument("--series", default="")
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args()
    return asyncio.run(main_async(a))


if __name__ == "__main__":
    sys.exit(main())

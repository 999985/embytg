"""在 TG 里找某部片的完整版（按片名搜，列出候选：频道/消息/大小/时长）。

用法：python3 find_in_tg.py --title 空枪 [--channel yingji] [--channel -1004413117262]
不带 --channel 时默认搜 @yingji + 我们三个存储频道。
"""
import argparse
import asyncio
import os
import sys

DEFAULT_CH = ["yingji", -1004413117262, -1004399400532, -1004302394874]


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--title", required=True)
    ap.add_argument("--channel", action="append", default=[])
    ap.add_argument("--limit", type=int, default=8)
    a = ap.parse_args()
    chs = a.channel or DEFAULT_CH

    from telethon import TelegramClient
    from telethon.sessions import StringSession
    async with TelegramClient(StringSession(os.environ["TG_SESSION_STRING"]),
                              int(os.environ.get("TG_API_ID") or 0),
                              os.environ.get("TG_API_HASH")) as c:
        for ch in chs:
            try:
                ent = await c.get_entity(ch)
            except Exception as e:                                # noqa: BLE001
                print("  %s：进不去（%s）" % (ch, str(e)[:40]))
                continue
            title = getattr(ent, "title", str(ch))
            hits = []
            try:
                async for m in c.iter_messages(ent, search=a.title, limit=a.limit):
                    if not m.file:
                        continue
                    dur = 0
                    for attr in getattr(m.file, "attributes", []) or []:
                        if getattr(attr, "duration", None):
                            dur = attr.duration
                    hits.append((m.id, round((m.file.size or 0) / 1e9, 2),
                                 round(dur / 60.0, 1) if dur else 0,
                                 (getattr(m.file, "name", "") or "")[:40],
                                 getattr(m, "date", None)))
            except Exception as e:                                # noqa: BLE001
                print("  %s：搜索失败 %s" % (title, str(e)[:40]))
                continue
            print("  === %s：%d 条" % (title, len(hits)))
            for mid, gb, mins, name, dt in hits:
                print("     msg %-8d %6.2fGB %6.1f 分钟  %s" % (mid, gb, mins, name))
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))

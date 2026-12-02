"""给「源频道」建大小索引，供自动修补用。

为什么要按大小索引：字节的**大小**是唯一不会变的标识。片名会被改（@yingji 里
所有文件都叫「更多电影Telegram 影集 @yingji.mp4」），路径会变，但同一份文件
的 size 一定相同。有了 size→消息 的索引，"哪部片没字节了"就能 O(1) 找到替身。

用法：python3 index_sources.py --channel yingji [--channel 别的频道] [--limit N]
输出：logs/source_index.json   {"channels": {"yingji": {"<size>": [msg_id, name]}}}
"""
import argparse
import asyncio
import json
import os
import sys
import time

OUT = "/opt/embytg/pipeline/logs/source_index.json"


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--channel", action="append", required=True)
    ap.add_argument("--limit", type=int, default=0, help="最多扫多少条（0=全部）")
    a = ap.parse_args()

    from telethon import TelegramClient
    from telethon.sessions import StringSession
    from telethon.tl.types import InputMessagesFilterDocument

    db = {"at": "", "channels": {}}
    if os.path.exists(OUT):
        try:
            db = json.load(open(OUT, encoding="utf-8"))
        except Exception:                                        # noqa: BLE001
            pass

    async with TelegramClient(StringSession(os.environ["TG_SESSION_STRING"]),
                              int(os.environ.get("TG_API_ID") or 0),
                              os.environ.get("TG_API_HASH")) as c:
        for name in a.channel:
            ent = await c.get_entity(name)
            idx, n = {}, 0
            # 不要用 InputMessagesFilterDocument：视频消息不算 document
            # （实测 @yingji 1204 条全被过滤掉，索引 0 个）。直接全量遍历。
            async for m in c.iter_messages(ent, limit=a.limit or None):
                n += 1
                if not m.file:
                    continue
                size = int(m.file.size or 0)
                if size <= 0:
                    continue
                # 同一 size 只留第一条
                # 视频消息的 file.name 经常是 None（@yingji 全叫「更多电影…」但有些就是空）
                idx.setdefault(str(size), [m.id, (getattr(m.file, "name", "") or "")[:60]])
                if n % 2000 == 0:
                    print("    %s 已扫 %d 条，索引 %d" % (name, n, len(idx)), flush=True)
            db["channels"][name] = idx
            print("  %s：扫 %d 条，索引 %d 个大小" % (name, n, len(idx)), flush=True)
    db["at"] = time.strftime("%F %T")
    json.dump(db, open(OUT, "w", encoding="utf-8"), ensure_ascii=False)
    print("  → %s" % OUT)
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))

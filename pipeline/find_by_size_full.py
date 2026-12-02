"""全频道按大小反查那 6 部片的字节是否还在（不在原 id 附近时用这个）。

用户直觉：可能不是字节没了，是名字/映射有差异。上一轮在缺失 id 前后
±400 范围内按文件大小找，全部没找到。这一轮扫全频道文档消息，
一次性把 6 个目标大小都查一遍：
  找到   → 字节还在，只是 id 错了（可修：重新登记指向正确的消息）
  找不到 → 字节确实不在这个频道里（删除/转移）
"""
import asyncio
import os
import sys

TG_CH = -1004413117262

SIZES = {
    2159874854: "低弧慢球",
    2765967278: "宇宙巨人：希曼崛起",
    1740819969: "寒战1994",
    3201285503: "无敌浩克",
    1544801663: "暗影伊莉丝",
    2861655693: "末路讨债人",
}


async def main():
    from telethon import TelegramClient
    from telethon.sessions import StringSession
    from telethon.tl.types import InputMessagesFilterDocument
    hits = {s: [] for s in SIZES}
    n = 0
    async with TelegramClient(StringSession(os.environ["TG_SESSION_STRING"]),
                              int(os.environ.get("TG_API_ID") or 0),
                              os.environ.get("TG_API_HASH")) as c:
        async for m in c.iter_messages(TG_CH, filter=InputMessagesFilterDocument, limit=None):
            n += 1
            if m.file and int(m.file.size or 0) in SIZES:
                hits[int(m.file.size)].append((m.id, getattr(m.file, "name", "")[:40]))
            if n % 20000 == 0:
                print("    扫过 %d 条，命中 %d" % (n, sum(len(v) for v in hits.values())), flush=True)
    print("  共扫 %d 条文档消息" % n)
    for size, name in SIZES.items():
        h = hits[size]
        print("  %-14s size=%-12d → %s" % (name, size, h if h else "全频道无此大小"))
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))

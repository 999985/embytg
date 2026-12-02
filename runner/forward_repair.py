"""秒转修补：把 @yingji 的文件**服务端转发**进我们的存储频道，再改 file_parts 指向新消息。

零上行 —— 不下载、不上传，Telegram 自己搬字节。
前提：源频道没开「禁止转发」（noforwards）；开了会抛 ChatForwardsRestrictedError。

用法：python3 forward_repair.py --src-chat yingji --src-msg 945 --name "无敌浩克 (2008) {tmdb=1724} - 720p.mp4" [--apply]
"""
import argparse
import asyncio
import os
import subprocess
import sys

STORE_CH = -1004413117262
PSQL = ["docker", "exec", "-i", "teldrive-postgres", "psql", "-U", "teldrive", "-d", "teldrive", "-Atq"]


def psql(sql):
    return subprocess.run(PSQL + ["-c", sql], capture_output=True, text=True).stdout.strip()


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--src-chat", required=True)
    ap.add_argument("--src-msg", type=int, required=True)
    ap.add_argument("--name", required=True)
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args()

    from telethon import TelegramClient
    from telethon.sessions import StringSession

    want = int(psql("select size from files where status='active' and name='%s'" % a.name) or 0)
    if not want:
        print("  台账里没有这个文件：%s" % a.name)
        return 1
    print("  目标 %s（%d 字节）" % (a.name[:40], want))

    async with TelegramClient(StringSession(os.environ["TG_SESSION_STRING"]),
                              int(os.environ.get("TG_API_ID") or 0),
                              os.environ.get("TG_API_HASH")) as c:
        src = await c.get_entity(a.src_chat)
        msg = (await c.get_messages(src, ids=[a.src_msg]))[0]
        if not msg or not msg.file:
            print("  源消息不存在")
            return 2
        size = int(msg.file.size or 0)
        if size != want:
            print("  大小不符：源 %d / 台账 %d —— 不是同一份字节，停" % (size, want))
            return 3
        print("  源消息 %d / %.2f GB，开始服务端转发…" % (a.src_msg, size / 1e9))
        if not a.apply:
            print("  [dry] 只检查，不转发")
            return 0
        try:
            out = await c.forward_messages(STORE_CH, msg)
        except Exception as e:                                        # noqa: BLE001
            print("  转发失败：%s" % str(e)[:120])
            return 4
        new_id = out.id if not isinstance(out, list) else out[0].id
        print("  已转发，新消息 id = %d" % new_id)
        # 复核新消息确实在频道里、大小一致
        chk = (await c.get_messages(STORE_CH, ids=[new_id]))[0]
        got = int(chk.file.size or 0) if chk and chk.file else 0
        if got != want:
            print("  新消息大小不符（%d != %d），不改库" % (got, want))
            return 5

    # 改库：只动这一条文件的 parts 指向；不删行、不改名
    upd = ("update file_parts set channel_id=%d, message_id=%d "
           "where file_id=(select id from files where status='active' and name='%s')"
           % (abs(STORE_CH) % 10000000000, new_id, a.name))
    print("  改指向：%s" % psql(upd + " returning part_no, message_id"))
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))

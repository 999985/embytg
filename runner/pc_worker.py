#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""pc_worker.py — 单进程上传"一个区段"为一条 TG 文档(单连接)。
由 pc_upload_mp.py 调度；独立进程 => 独立 msg_id, 多进程可叠加带宽。
成功时 stdout 打印: MSG=<message_id>
"""
import argparse, asyncio, ctypes, os, signal, sys, time
from urllib.parse import urlparse

# 父进程(pc_upload)被 kill/timeout 时，worker 必须一起退出；否则会留下
# 孤儿进程继续占带宽和内存，下一次 attempt 再起 4 个 worker 就会翻倍。
try:
    _parent_pid = os.getppid()
    ctypes.CDLL("libc.so.6", use_errno=True).prctl(
        1, signal.SIGKILL, 0, 0, 0)  # PR_SET_PDEATHSIG
    if os.getppid() != _parent_pid:
        os._exit(137)
except Exception:
    pass

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.tl import functions
from telethon.tl.functions.channels import GetChannelsRequest
from telethon.tl.types import (InputChannel, InputPeerChannel, InputFileBig,
                               DocumentAttributeFilename)
from telethon.errors import FloodWaitError, RPCError, ChatAdminRequiredError
try:                                    # E347：新构造器解析失败时的兜底
    from telethon.errors.common import TypeNotFoundError
except Exception:                       # noqa: BLE001
    class TypeNotFoundError(Exception):  # 老版本没有这个类
        pass

def required_env(name):
    value = os.getenv(name, "").strip()
    if not value:
        raise SystemExit("缺少环境变量: %s" % name)
    return value


API_ID = int(required_env("TG_API_ID"))
API_HASH = required_env("TG_API_HASH")
SESS_FILE = os.getenv("TG_SESSION_FILE", "").strip()
SESSION_STRING = os.getenv("TG_SESSION_STRING", "").strip()
STORE_CH = int(required_env("TG_STORE_CH").split(",")[0].strip())


def _proxy_from_env():
    raw = os.getenv("TG_PROXY", "").strip()
    if not raw:
        return None
    u = urlparse(raw)
    if u.scheme not in ("http", "https", "socks5", "socks5h"):
        raise RuntimeError("TG_PROXY 只支持 http/socks5: %s" % raw)
    d = dict(proxy_type="http" if u.scheme.startswith("http") else "socks5",
             addr=u.hostname, port=u.port, rdns=True)
    if u.username:
        d["username"] = u.username
        d["password"] = u.password or ""
    return d


PROXY = _proxy_from_env()
if PROXY is None and not SESSION_STRING:
    # 本机旧行为：默认走 7897；GitHub Actions 用 TG_SESSION_STRING 时默认直连。
    PROXY = dict(proxy_type="http", addr="127.0.0.1", port=7897, rdns=True)
MTPART = 512 * 1024
MAX_FLOOD_WAIT = int(os.getenv("TG_MAX_FLOOD_WAIT", "300"))
# 单个 RPC 的硬超时：坏连接不会自己报错，会把整条上传流水线挂住。
# 超时按“失败”处理并重试，而不是无限等待。
REQ_TIMEOUT = int(os.getenv("TG_PART_RPC_TIMEOUT", "90"))
SEND_TIMEOUT = int(os.getenv("TG_SEND_RPC_TIMEOUT", "300"))
# 单个区段（默认 128MiB）的总时限；超过就失败，交给 pc_upload 重试。
CHUNK_DEADLINE = int(os.getenv("TG_CHUNK_DEADLINE", "2400"))


async def _save(client, fid, idx, pc, data, tries=6):
    for a in range(1, tries + 1):
        try:
            await asyncio.wait_for(
                client(functions.upload.SaveBigFilePartRequest(
                    fid, idx, pc, data)),
                timeout=REQ_TIMEOUT)
            return
        except asyncio.TimeoutError:
            print("part %d RPC 超时 %ss，重试 %d/%d" % (
                idx, REQ_TIMEOUT, a, tries), file=sys.stderr, flush=True)
            await asyncio.sleep(2)
        except FloodWaitError as e:
            if e.seconds > MAX_FLOOD_WAIT:
                raise RuntimeError("part %d FloodWait %ss 超过上限 %ss" % (
                    idx, e.seconds, MAX_FLOOD_WAIT))
            await asyncio.sleep(e.seconds + 3)
        except (RPCError, OSError):
            await asyncio.sleep(2)
    raise RuntimeError("part %d 失败" % idx)


async def _recover_sent(client, peer, name, size, window_sec=1800, limit=40):
    """E347：send_file 的响应解析不了时，回查频道确认这条是否其实已经落地。

    判据必须严：**同名 + 同大小 + 时间窗内**。只用来救「已经发出去了」的情况，
    绝不为了凑成功放过没落地的东西 —— 找不到就返回 None，让上层如实失败。
    """
    import datetime
    try:
        from telethon.tl.functions.messages import GetHistoryRequest
        res = await asyncio.wait_for(client(GetHistoryRequest(
            peer=peer, offset_id=0, offset_date=None, add_offset=0,
            limit=limit, max_id=0, min_id=0, hash=0)), timeout=60)
    except Exception as e:                                # noqa: BLE001
        print("  回查失败: %s" % repr(e)[:80], file=sys.stderr, flush=True)
        return None
    now = datetime.datetime.now(datetime.timezone.utc)
    for m in (res.messages or []):
        doc = getattr(m, "document", None)
        if not doc or int(getattr(doc, "size", -1)) != int(size):
            continue
        fn = ""
        for a in getattr(doc, "attributes", []) or []:
            if isinstance(a, DocumentAttributeFilename):
                fn = a.file_name
        if fn != name:
            continue
        d = getattr(m, "date", None)
        if d is not None:
            try:
                age = (now - d.replace(tzinfo=d.tzinfo or datetime.timezone.utc)).total_seconds()
                if age > window_sec:
                    continue
            except Exception:                             # noqa: BLE001
                pass
        print("  响应解析失败但频道已有同名同大小消息 msg=%d，按成功记账" % m.id,
              file=sys.stderr, flush=True)
        return m.id
    return None


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--src", required=True)
    ap.add_argument("--offset", type=int, required=True)
    ap.add_argument("--length", type=int, required=True)
    ap.add_argument("--name", required=True)      # 该区段文档名
    a = ap.parse_args()

    if SESSION_STRING:
        session_str = SESSION_STRING
    elif SESS_FILE:
        session_str = open(SESS_FILE).read().strip()
    else:
        raise SystemExit("缺少 TG_SESSION_STRING 或 TG_SESSION_FILE")
    c = TelegramClient(StringSession(session_str), API_ID, API_HASH,
                       proxy=PROXY, connection_retries=4, timeout=180,
                       # E207：telethon 默认把客户端级重试耗尽后的真实异常吞成
                       # `ValueError: Request was unsuccessful N time(s)`，
                       # 11-24→11-25 的 42 次 ZERO_PROGRESS 因此查了两天只能靠猜。
                       # 打开它，upload.log 里留下 RpcCallFail/TimedOut/FloodWait 的类型。
                       raise_last_call_error=True)
    await c.connect()
    # E208（2026-11-25）：并发上传时 res.chats 会空。
    # pc_upload 起多个 worker 共用一个 session 时，GetChannelsRequest 并发
    # 会撞 FloodWait/内部错误，返回的 chats 为空 → res.chats[0] 直接
    # IndexError，上层只看到「worker 未返回 MSG」。实测 jobs=2/4 必崩、
    # jobs=1 正常，就是这条。改成重试 + 兜底 get_entity + 明确报错。
    ch = None
    for _i in range(5):
        try:
            res = await c(GetChannelsRequest([InputChannel(STORE_CH, 0)]))
            if getattr(res, "chats", None):
                ch = res.chats[0]
                break
        except Exception as _e:                              # noqa: BLE001
            print("  [store-ch] 第 %d 次解析异常: %s" % (_i + 1, type(_e).__name__), flush=True)
        if ch is None:
            try:
                ent = await c.get_entity(STORE_CH)
                if ent is not None:
                    ch = ent
                    break
            except Exception:                                # noqa: BLE001
                pass
        await asyncio.sleep(2 + 2 * _i)
    if ch is None:
        raise SystemExit("存储频道解析失败: %s（GetChannels 返回空且 get_entity 也失败）" % STORE_CH)
    peer = InputPeerChannel(ch.id, ch.access_hash)

    pc = (a.length + MTPART - 1) // MTPART
    fid = int.from_bytes(os.urandom(8), "big", signed=True)
    f = open(a.src, "rb")
    started = time.monotonic()
    try:
        for pi in range(pc):
            if time.monotonic() - started > CHUNK_DEADLINE:
                raise RuntimeError("区段 %s 超过总时限 %ss" % (a.name, CHUNK_DEADLINE))
            f.seek(a.offset + pi * MTPART)
            data = f.read(MTPART)
            await _save(c, fid, pi, pc, data)
    finally:
        f.close()

    inf = InputFileBig(fid, pc, a.name)
    for a2 in range(1, 6):
        try:
            msg = await asyncio.wait_for(
                c.send_file(peer, inf, force_document=True,
                            attributes=[DocumentAttributeFilename(a.name)]),
                timeout=SEND_TIMEOUT)
            print("MSG=%d" % msg.id, flush=True)
            break
        except asyncio.TimeoutError:
            print("send 超时 %ss，重试 %d" % (SEND_TIMEOUT, a2),
                  file=sys.stderr, flush=True)
            await asyncio.sleep(3)
        except FloodWaitError as e:
            if e.seconds > MAX_FLOOD_WAIT:
                raise RuntimeError("send FloodWait %ss 超过上限 %ss" % (
                    e.seconds, MAX_FLOOD_WAIT))
            await asyncio.sleep(e.seconds + 3)
        except TypeNotFoundError as _e:
            # 2026-12-04（E347）：Telegram 用了比 telethon 1.46 更新的构造器时，
            # send_file 的**响应**解析不了，但消息通常已经落到频道里。
            # 盲目重试 = 同一区段再传一份（频道里两份字节、台账只认一份）。
            # 所以不重试，先回查频道：同名同大小且在最近 30 分钟内 → 认这条。
            _mid = await _recover_sent(c, peer, a.name, a.length)
            if _mid:
                print("MSG=%d" % _mid, flush=True)
                break
            raise RuntimeError("send 响应无法解析且频道里查不到落地消息（TLObject 未知构造器）")
        except ChatAdminRequiredError:
            # 2026-12-03：这是**权限**问题，重试 5 次只浪费 15 秒并把真因
            # 埋进通用的「send 失败」里（AWS 上 53 次 ZERO_PROGRESS 就是这么来的：
            # lane5/lane6 的新号只是 emby/emby-2 的普通成员）。立即抛出并带上频道。
            raise RuntimeError("NO_ADMIN 频道 %s 无发言权限（ChatAdminRequired），"
                               "换频道或给该号授权" % peer.channel_id)
        except (RPCError, OSError) as e:
            print("send retry %d: %s" % (a2, repr(e)[:60]), file=sys.stderr, flush=True)
            await asyncio.sleep(3)
    else:
        raise RuntimeError("send 失败 channel=%s 重试 %d 次仍未落地"
                           % (peer.channel_id, 5))
    try:
        await asyncio.wait_for(c.disconnect(), timeout=15)
    except Exception:
        pass


if __name__ == "__main__":
    asyncio.run(main())

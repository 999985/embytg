"""从频道消息里按文件大小反查回丢失的 teldrive 分片行，并重新登记。

背景：2026-12-01 我改「虚高画质标签」时，先删旧行再登记新行（file_parts 有
(channel_id,message_id) 唯一约束，两行不能共用同一批分片），登记失败导致
3 部片子只剩消息、没了行。字节还在频道里，按已知文件大小扫一遍就能找回来。

用法：recover_by_size.py <rel> [<rel> ...]  —— 只打印候选，登记需 --apply
"""
import json
import os
import subprocess
import sys

sys.path.insert(0, "/opt/embytg/pipeline")
import read_verify as RV  # noqa: E402

TG_CH = -1004413117262
PIPE = "/opt/embytg/pipeline"


def ledger_size(rel):
    import sqlite3
    con = sqlite3.connect("file:%s/tg.db?mode=ro" % PIPE, uri=True, timeout=20)
    r = con.execute("select size from resource_state where rel=?", (rel,)).fetchone()
    con.close()
    return int(r[0]) if r else 0


async def scan(sizes):
    from telethon import TelegramClient
    from telethon.sessions import StringSession
    from telethon.tl.types import InputMessagesFilterDocument
    sess = os.environ["TG_SESSION_STRING"]
    found = {}
    async with TelegramClient(StringSession(sess), int(os.environ.get("TG_API_ID") or 0),
                              os.environ.get("TG_API_HASH")) as c:
        n = 0
        async for m in c.iter_messages(TG_CH, filter=InputMessagesFilterDocument, limit=None):
            n += 1
            if m.file and m.file.size in sizes:
                found.setdefault(m.file.size, []).append((m.id, getattr(m.file, "name", "")))
            if n % 5000 == 0:
                print("    扫了 %d 条，命中 %d" % (n, sum(len(v) for v in found.values())), flush=True)
    print("  共扫 %d 条" % n, flush=True)
    return found


def main():
    import asyncio
    rels = [a for a in sys.argv[1:] if not a.startswith("--")]
    apply = "--apply" in sys.argv
    want = {}
    for rel in rels:
        want[ledger_size(rel)] = rel
    print("  目标 %d 个大小" % len(want), flush=True)
    found = asyncio.run(scan(set(want)))
    ok = 0
    for size, rel in want.items():
        cands = found.get(size) or []
        print("  %.2f GB → 候选 %d 个 %s" % (size / 1e9, len(cands), [c[0] for c in cands][:3]), flush=True)
        if len(cands) != 1:
            print("    跳过：候选不唯一或没找到", flush=True)
            continue
        mid, name = cands[0]
        folder, base = rel.rsplit("/", 1)
        man = {"name": base, "src": "", "total_size": size, "channel_id": 4413117262,
               "chunk_bytes": 0, "mime_type": "video/mp4", "done": True,
               "parts": [{"part_no": 1, "channel_id": 4413117262,
                          "message_id": mid, "plain_size": size}]}
        print("    用 msg=%s 登记 %s" % (mid, base[-40:]), flush=True)
        if not apply:
            continue
        r = subprocess.run([sys.executable, os.path.join(PIPE, "pc_register.py"),
                            "--folders", folder],
                           input=json.dumps(man, ensure_ascii=False),
                           capture_output=True, text=True)
        if r.returncode == 0:
            ok += 1
            print("    ✓ 登记成功", flush=True)
            v = RV.verify(rel)
            print("    读回：%s %s" % ("OK" if v[0] else "FAIL", v[1]), flush=True)
        else:
            print("    ✗ 失败 %s" % ((r.stdout or "") + (r.stderr or ""))[-120:], flush=True)
    print("== 恢复 %d 部 ==" % ok)


if __name__ == "__main__":
    main()

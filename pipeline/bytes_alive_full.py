"""全库「字节还在不在」审计（按频道分组，这是关键）。

踩过的坑：库里有三个存储频道（4413117262 / 4399400532 / 4302394874），
拿一个频道的会话去查另一个频道的消息号，全部返回 None —— 会把好文件
判成"字节已删"（第一版就错在这里，6100 条里报 364 条缺失，全是假阳性）。

做法：
  1. file_parts 按 channel_id 分组取 message_id
  2. 每个频道分别批量查存在性
  3. 缺失映射回文件，输出 logs/bytes_alive_full.json
"""
import asyncio
import json
import os
import subprocess
import sys
import time
from collections import Counter, defaultdict

OUT = "/opt/embytg/pipeline/logs/bytes_alive_full.json"


def load_parts():
    sql = """
        select fp.channel_id, fp.message_id, f.name, f.size
        from file_parts fp join files f on f.id = fp.file_id
        where f.status = 'active' and f.kind = 'file'
    """
    r = subprocess.run(["docker", "exec", "-i", "teldrive-postgres", "psql", "-U", "teldrive",
                        "-d", "teldrive", "-Atq", "-F", "\t", "-c", sql],
                       capture_output=True, text=True)
    msg2file, sizes, per_ch = defaultdict(list), {}, defaultdict(set)
    for line in (r.stdout or "").splitlines():
        p = line.split("\t")
        if len(p) != 4 or not p[1].isdigit() or not p[0].lstrip("-").isdigit():
            continue
        ch, mid, name, size = int(p[0]), int(p[1]), p[2], int(p[3] or 0)
        msg2file[mid].append(name)
        sizes[name] = size
        per_ch[ch].add(mid)
    return msg2file, sizes, {k: sorted(v) for k, v in per_ch.items()}


async def main():
    from telethon import TelegramClient
    from telethon.sessions import StringSession
    msg2file, sizes, per_ch = load_parts()
    print("  频道 %d 个：%s" % (len(per_ch), {k: len(v) for k, v in per_ch.items()}), flush=True)
    missing = []
    t0 = time.time()
    async with TelegramClient(StringSession(os.environ["TG_SESSION_STRING"]),
                              int(os.environ.get("TG_API_ID") or 0),
                              os.environ.get("TG_API_HASH")) as c:
        for ch, ch_ids in per_ch.items():
            print("  === 频道 %s：%d 条 ===" % (ch, len(ch_ids)), flush=True)
            for i in range(0, len(ch_ids), 100):
                chunk = ch_ids[i:i + 100]
                ms = None
                for attempt in range(3):
                    try:
                        ms = await c.get_messages(int("-100%d" % ch) if not str(ch).startswith("-")
                                                  else ch, ids=chunk)
                        break
                    except Exception as e:                          # noqa: BLE001
                        if attempt == 2:
                            print("    ! 批次 %d 失败：%s" % (i, str(e)[:50]), flush=True)
                        await asyncio.sleep(3)
                if ms is None:
                    continue
                for mid, m in zip(chunk, ms):
                    if m is None:
                        missing.append((ch, mid))
                if (i // 100) % 20 == 0:
                    print("    … %d/%d 缺 %d（%.0fs）"
                          % (min(i + 100, len(ch_ids)), len(ch_ids), len(missing),
                             time.time() - t0), flush=True)
    dead = {}
    for _ch, mid in missing:
        for name in msg2file[mid]:
            dead.setdefault(name, []).append(mid)
    bands = Counter((mid // 500) * 500 for _c, mid in missing)
    res = {
        "checked_messages": sum(len(v) for v in per_ch.values()),
        "missing_messages": len(missing),
        "missing_pct": round(100.0 * len(missing) / max(1, sum(len(v) for v in per_ch.values())), 2),
        "dead_files": len(dead),
        "dead_bytes_gb": round(sum(sizes.get(n, 0) for n in dead) / 1e9, 1),
        "id_bands": {str(k): v for k, v in sorted(bands.items())},
        "sample": [{"rel": n, "size": sizes.get(n, 0), "missing_msgs": v}
                   for n, v in sorted(dead.items(), key=lambda x: -sizes.get(x[0], 0))[:40]],
        "at": time.strftime("%F %T"),
    }
    json.dump(res, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print("  缺失消息 %d / %d = %.2f%%"
          % (len(missing), res["checked_messages"], res["missing_pct"]))
    print("  受影响文件 %d 个，约 %.1f GB" % (len(dead), res["dead_bytes_gb"]))
    print("  缺失按 id 段：%s" % dict(sorted(bands.items())))
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))

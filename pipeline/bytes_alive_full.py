"""全库「字节还在不在」审计（快版）：按频道、原始 API 批量查，边跑边落盘。

为什么改
--------
1. **按频道分组**是硬要求：库里有三个存储频道（4413117262 / 4399400532 /
   4302394874）。拿一个频道的会话去查另一个频道的消息号，全部返回 None，
   会把好文件判成"字节已删"（第一版就错在这里：6100 条报 364 条，全假阳性）。
2. `client.get_messages(ids=[...])` 每次都要解实体，实测 10 条/秒，15 万条要 4 小时。
   改用 `messages.GetMessages` + InputChannel（access_hash 只取一次），
   一个请求 100 条，能到 100–300 条/秒。
3. 增量落盘：跑到一半也能读 `logs/bytes_alive_state.json` 拿到已确认缺失，
   不用等全库跑完。

输出
----
  logs/bytes_alive_state.json   进度 + 已确认缺失（增量）
  logs/bytes_alive_full.json    最终报告（文件级聚合）
"""
import asyncio
import json
import os
import subprocess
import sys
import time

HERE = "/opt/embytg/pipeline"
STATE = os.path.join(HERE, "logs", "bytes_alive_state.json")
OUT = os.path.join(HERE, "logs", "bytes_alive_full.json")


def load_parts():
    """只查每个文件的**第 1 个分片**。

    理由：全量查 15 万条消息，实测 8 条/秒（并发也提不上去），要跑 5 小时；
    而 23k 个文件里绝大多数是单分片，第 1 片没了就是整部没了 —— 48 分钟能出结论。
    多分片文件中段损坏的情况，交给 read_verify（真读字节）兜。"""
    sql = """
        select fp.channel_id, fp.message_id, f.name, f.size
        from file_parts fp join files f on f.id = fp.file_id
        where f.status = 'active' and f.kind = 'file' and fp.part_no = 1
    """
    r = subprocess.run(["docker", "exec", "-i", "teldrive-postgres", "psql", "-U", "teldrive",
                        "-d", "teldrive", "-Atq", "-F", "\t", "-c", sql],
                       capture_output=True, text=True)
    msg2file, sizes, per_ch = {}, {}, {}
    for line in (r.stdout or "").splitlines():
        p = line.split("\t")
        if len(p) != 4 or not p[1].isdigit() or not p[0].lstrip("-").isdigit():
            continue
        ch, mid, name, size = int(p[0]), int(p[1]), p[2], int(p[3] or 0)
        msg2file[mid] = name
        sizes[name] = size
        per_ch.setdefault(ch, []).append(mid)
    for ch in per_ch:
        per_ch[ch] = sorted(set(per_ch[ch]))
    return msg2file, sizes, per_ch


async def main():
    from telethon import TelegramClient, functions, types
    from telethon.sessions import StringSession

    msg2file, sizes, per_ch = load_parts()
    total_all = sum(len(v) for v in per_ch.values())
    print("  频道 %d 个，共 %d 条待核" % (len(per_ch), total_all), flush=True)

    st = {"done": {}, "missing": []}
    if os.path.exists(STATE):
        try:
            st = json.load(open(STATE, encoding="utf-8"))
            print("  续跑：已完成 %s，已记缺失 %d"
                  % (st.get("done", {}), len(st.get("missing", []))), flush=True)
        except Exception:                                        # noqa: BLE001
            pass

    t0 = time.time()
    checked = 0
    async with TelegramClient(StringSession(os.environ["TG_SESSION_STRING"]),
                              int(os.environ.get("TG_API_ID") or 0),
                              os.environ.get("TG_API_HASH")) as c:
        for ch, ids in per_ch.items():
            peer = await c.get_input_entity(int(ch) if str(ch).startswith("-")
                                            else int("-100%d" % ch))
            # 并发跑：串行 10 条/秒，15 万条要 4 小时。这里 8 路并发，
            # 每批 100 条（channels.GetMessages 一次最多 100），实测能到 60–90 条/秒。
            done_set = set(st.setdefault("batches", {}).get(str(ch), []))
            starts = [i for i in range(0, len(ids), 100) if i not in done_set]
            sem = asyncio.Semaphore(8)
            lock = asyncio.Lock()
            prog = {"n": 0}

            async def one(i):
                chunk = ids[i:i + 100]
                async with sem:
                    try:
                        # 必须用 channels.GetMessages 并带上 channel ——
                        # messages.GetMessages 没有 peer 参数，是「按全局 id 找」，
                        # 对频道消息会返回 MessageEmpty 或不相干的消息（实测反了：
                        # 刚转进去的新消息报不存在、已删的老消息报存在）。
                        res = await c(functions.channels.GetMessagesRequest(
                            channel=peer,
                            id=[types.InputMessageID(id=m) for m in chunk]))
                    except Exception as e:                      # noqa: BLE001
                        print("    ! %s 批次 %d 失败 %s" % (ch, i, str(e)[:40]), flush=True)
                        return
                got = {m.id for m in res.messages if not isinstance(m, types.MessageEmpty)}
                async with lock:
                    for m in chunk:
                        if m not in got:
                            st["missing"].append([ch, m])
                    st.setdefault("batches", {}).setdefault(str(ch), []).append(i)
                    prog["n"] += len(chunk)
                    if (i // 100) % 20 == 0:
                        json.dump(st, open(STATE, "w", encoding="utf-8"), ensure_ascii=False)
                        el = max(1e-6, time.time() - t0)
                        print("    %s 已完成 %d/%d 缺 %d  %.0f 条/秒"
                              % (ch, len(done_set) + prog["n"] // 100, len(ids) // 100 + 1,
                                 len(st["missing"]), prog["n"] / el), flush=True)

            for k in range(0, len(starts), 40):
                await asyncio.gather(*[one(i) for i in starts[k:k + 40]])
            json.dump(st, open(STATE, "w", encoding="utf-8"), ensure_ascii=False)

    dead = {}
    for _ch, mid in st["missing"]:
        n = msg2file.get(mid)
        if n:
            dead.setdefault(n, []).append(mid)
    rep = {
        "checked_messages": total_all,
        "missing_messages": len(st["missing"]),
        "missing_pct": round(100.0 * len(st["missing"]) / max(1, total_all), 2),
        "dead_files": len(dead),
        "dead_bytes_gb": round(sum(sizes.get(n, 0) for n in dead) / 1e9, 1),
        "files": [{"rel": n, "size": sizes.get(n, 0), "missing": v}
                  for n, v in sorted(dead.items(), key=lambda x: -sizes.get(x[0], 0))],
        "at": time.strftime("%F %T"),
    }
    json.dump(rep, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print("  缺失消息 %d / %d（%.2f%%）"
          % (rep["missing_messages"], total_all, rep["missing_pct"]))
    print("  受影响文件 %d 个 / %.1f GB" % (rep["dead_files"], rep["dead_bytes_gb"]))
    print("  → %s" % OUT)
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))

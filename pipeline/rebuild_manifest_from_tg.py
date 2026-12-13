#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""rebuild_manifest_from_tg.py —— 「分片全在 TG、manifest 缺实测画质」的清单补全。

## 为什么需要它（2026-12-13 E568 现场）

`from_keep`（本地已有整集字节、job 无 source_url）在 E568 之前短路返回，跳过 ffprobe：
13/13 段全传完，gha_upload 才因 job 缺 actual_width/height/quality 退出 → 字节在 TG、
登记没发生（熔城 S01E09 2160p 1.70GB 就是这么白传的）。
gha_orphan_finish 的判据第一条就是 `actual_width/height > 0`（缺一不动，设计正确），
于是这种孤儿既不能登记、也不能被下一次 claim 复用（resume 会造稀疏文件、ffprobe 必失败）。

## 做法（只用清单里已有的 message_id，不碰源站、不删任何消息）

1. 按 parts 逐条下载（bot/user session 均可，默认读 runner.env 的 TG_SESSION_STRING）；
2. 校验总字节与 `src_md5_full`（清单自带，缺则跳过 md5 只比大小）；
3. ffprobe 实测宽高/时长，**画质闸不通过就不回填**（把问题暴露出来，不做假登记）；
4. 回填 `actual_width/height/quality/duration` 到 manifest（原子 mv）；
5. `--apply` 时调 `gha_orphan_finish.py --apply`（它自己会做 9 道判据 + 回滚）。

## E569（2026-12-13 15:2x）：串行下载 + 全程持锁 = 两处浪费

实测现场：13 个 129MiB 分片串行拉，**一个分片 7 分钟**（0.31MB/s，整单 ≈ 92 分钟），
而 e568_rebuild.sh 从第一秒就 `ops_lock wait` 一直持到结束 —— 期间 autofix_watch
`lock_busy 900s` 白等一轮（白名单自愈停摆），A22 的老毛病换了个脚本复发。

改两件：
  · **分片并行 + 断点续传**：每个 part 落到 `<dst>.parts/p0001`，已完成（尺寸对）的直接复用；
    单 TelegramClient 上 `asyncio.gather` 并发 N 路（默认 4，`REBUILD_PARTS_PARALLEL` 可覆盖）。
    并发是**一个 client 的多个请求**，不做多 client —— 同一 auth key 多连接才有
    AuthKeyDuplicated 风险。
  · **锁只管写入那一段**：下载是只读的，不持 ops_lock；只有 ffprobe 回填 + orphan_finish
    这一小段（秒级）拿锁。同清单并发由 `<parts>/.lock` 的 flock 挡（不同清单互不影响）。

用法：
  python3 rebuild_manifest_from_tg.py --manifest /opt/embytg-runner/_manifests.slot1/X.json [--apply]
"""
import argparse
import asyncio
import fcntl
import hashlib
import json
import os
import subprocess
import sys

RUNNER = os.environ.get("EMBYTG_RUNNER", "/opt/embytg-runner")
WORK = os.path.join(RUNNER, "work", "rebuild-manifest")
LOCK = "/opt/embytg/pipeline/ops_lock.py"
sys.path.insert(0, RUNNER)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

PARTS_PARALLEL = max(1, int(os.environ.get("REBUILD_PARTS_PARALLEL", "4") or 4))
READ_CHUNK = 8 << 20


def read_env(path):
    d = {}
    for line in open(path, encoding="utf-8", errors="ignore"):
        if "=" in line and not line.startswith("#"):
            k, v = line.split("=", 1)
            d[k.strip()] = v.strip().strip('"').strip("'")
    return d


def tg_id(cid):
    cid = int(cid)
    return cid if str(cid).startswith("-100") else int("-100%d" % cid)


def part_dir(dst):
    return dst + ".parts"


def part_path(dst, no):
    return os.path.join(part_dir(dst), "p%04d" % int(no))


def _part_done(dst, p):
    fp = part_path(dst, p["part_no"])
    try:
        return os.path.getsize(fp) == int(p["plain_size"])
    except OSError:
        return False


async def fetch_parts(mani, e, dst, workers):
    """并行拉缺的分片。已完整的 part 直接复用（断点续传）。"""
    from telethon import TelegramClient
    from telethon.sessions import StringSession

    parts = sorted(mani["parts"], key=lambda x: x["part_no"])
    todo = [p for p in parts if not _part_done(dst, p)]
    done = len(parts) - len(todo)
    print("PARTS 已完成 %d/%d，本轮拉 %d（并发 %d）"
          % (done, len(parts), len(todo), workers), flush=True)
    if not todo:
        return
    sem = asyncio.Semaphore(workers)
    ents = {}

    async def entity(c, cid):
        if cid in ents:
            return ents[cid]
        try:
            ent = await c.get_entity(tg_id(cid))
        except Exception:                                     # noqa: BLE001
            ent = None
            async for d in c.iter_dialogs():
                if getattr(d.entity, "id", None) == cid:
                    ent = d.entity
                    break
        if ent is None:
            raise SystemExit("找不到频道 %s" % cid)
        ents[cid] = ent
        return ent

    async with TelegramClient(StringSession(e["TG_SESSION_STRING"]),
                              int(e["TG_API_ID"]), e["TG_API_HASH"]) as c:
        async def one(p):
            async with sem:
                cid = int(p["channel_id"])
                ent = await entity(c, cid)
                msg = await c.get_messages(ent, ids=p["message_id"])
                if not msg or not msg.document:
                    raise SystemExit("part %s 消息不可读" % p["part_no"])
                fp = part_path(dst, p["part_no"])
                tmp = fp + ".tmp"
                # download_media 直接流到磁盘（不把 129MiB 塞进内存，4 路也不爆）
                await c.download_media(msg, file=tmp)
                got = os.path.getsize(tmp)
                if got != int(p["plain_size"]):
                    os.remove(tmp)
                    raise SystemExit("part %s 尺寸 %d != %d"
                                     % (p["part_no"], got, int(p["plain_size"])))
                os.replace(tmp, fp)
                print("  part %s/%s %d bytes" % (p["part_no"], len(parts), got), flush=True)

        await asyncio.gather(*[one(p) for p in todo])


def assemble(mani, dst):
    """按 part_no 顺序拼回整文件，边拼边算 md5；校验通过才原子换名。"""
    h = hashlib.md5()
    total = 0
    tmp = dst + ".tmp"
    with open(tmp, "wb") as w:
        for p in sorted(mani["parts"], key=lambda x: x["part_no"]):
            fp = part_path(dst, p["part_no"])
            try:
                got = os.path.getsize(fp)
            except OSError:
                raise SystemExit("缺分片 part %s" % p["part_no"])
            if got != int(p["plain_size"]):
                raise SystemExit("part %s 尺寸 %d != %d" % (p["part_no"], got, int(p["plain_size"])))
            with open(fp, "rb") as r:
                while True:
                    b = r.read(READ_CHUNK)
                    if not b:
                        break
                    w.write(b)
                    h.update(b)
                    total += len(b)
    if total != int(mani["total_size"]):
        os.remove(tmp)
        raise SystemExit("总字节 %d != %d" % (total, int(mani["total_size"])))
    want = str(mani.get("src_md5_full") or "")
    if want and h.hexdigest() != want:
        os.remove(tmp)
        raise SystemExit("md5 %s != %s" % (h.hexdigest(), want))
    os.replace(tmp, dst)
    print("REBUILD_OK %s (%d bytes, md5 %s)" % (dst, total, h.hexdigest()), flush=True)
    return h.hexdigest()


def take_lock(owner, why, timeout):
    # `--hold proc`：取锁的就是干活的本进程（不是「一次 shell 取锁、后面几次调用干活」），
    # 所以进程没了 = 活没人干了，下一个写者立刻可回收，不必等满 TTL。
    # 2026-12-13 实测：旧 wrapper 用默认 session 持锁、被 systemctl stop 后，锁在
    # 死 pid 上钉了 30 分钟（status 里 pid 已不存在仍 holder_alive=true），
    # daily_ops-tests 白等、autofix_watch lock_busy —— A17 想堵的就是这个。
    return subprocess.run([sys.executable, LOCK, "wait", "--owner", owner,
                           "--why", why, "--timeout", str(timeout), "--hold", "proc"],
                          text=True).returncode == 0


def release_lock(owner):
    subprocess.run([sys.executable, LOCK, "release", "--owner", owner],
                   text=True, capture_output=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--manifest", required=True)
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--env", default=os.path.join(RUNNER, "runner.env"))
    ap.add_argument("--parallel", type=int, default=PARTS_PARALLEL)
    ap.add_argument("--owner", default="rebuild-manifest")
    ap.add_argument("--lock-timeout", type=int, default=600)
    a = ap.parse_args()
    mani = json.load(open(a.manifest, encoding="utf-8"))
    if not mani.get("parts") or not mani.get("total_size"):
        raise SystemExit("清单里没有分片/总字节，不是这种孤儿")
    os.makedirs(WORK, exist_ok=True)
    dst = os.path.join(WORK, mani["name"])
    os.makedirs(part_dir(dst), exist_ok=True)

    # 同清单并发保护（flock 跟着进程走，崩了自动释放）；不同清单互不影响。
    lf = open(os.path.join(part_dir(dst), ".lock"), "w")
    try:
        fcntl.flock(lf, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        raise SystemExit("另一个同清单回拉正在跑（%s 被占用）" % part_dir(dst))

    import gha_download as G
    if not (os.path.exists(dst) and os.path.getsize(dst) == int(mani["total_size"])):
        asyncio.run(fetch_parts(mani, read_env(a.env), dst, max(1, a.parallel)))
        assemble(mani, dst)
    probe = G.probe_media(dst)
    mbps = os.path.getsize(dst) * 8.0 / max(float(probe["duration"] or 0), 0.001) / 1e6
    print("PROBE %dx%d %s %.2fMbps %.0fs"
          % (probe["width"], probe["height"], probe["quality"], mbps, probe["duration"]))
    if probe["quality"] == "2160p" and mbps < 2.0:
        raise SystemExit("假 4K：2160p 实测 %.2fMbps，拒绝回填（字节留在 TG，等人判）" % mbps)
    # 写入只有这一小段：回填 manifest + orphan_finish。下载不持锁。
    got_lock = take_lock(a.owner, "apply rebuild manifest %s" % mani["name"][:40],
                         a.lock_timeout)
    if not got_lock:
        raise SystemExit("ops_lock 等 %ds 没拿到，manifest 未回填（下次重跑即可）" % a.lock_timeout)
    try:
        mani.update({"src": dst,
                     "actual_width": int(probe["width"]),
                     "actual_height": int(probe["height"]),
                     "actual_quality": probe["quality"],
                     "actual_duration": float(probe.get("duration") or 0)})
        tmp = a.manifest + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(mani, f, ensure_ascii=False, indent=1)
        os.replace(tmp, a.manifest)
        print("MERGED %s actual=%dx%d %s" % (a.manifest, mani["actual_width"],
                                             mani["actual_height"], mani["actual_quality"]))
        if not a.apply:
            return 0
        r = subprocess.run([sys.executable,
                            "/opt/embytg/pipeline/gha_orphan_finish.py",
                            "--apply", "--max", "3"], text=True)
        print("ORPHAN_FINISH rc=%d" % r.returncode)
        return r.returncode
    finally:
        release_lock(a.owner)


if __name__ == "__main__":
    raise SystemExit(main())

"""从 TG 下载分段的同一部片 → 无损拼接 → 换掉库里的半片。

为什么这么做（2026-12-02 用户提示）：空枪完整版在源站是 30.8GB，太大；
但 TG 某个频道里存的是**按时间切好的两段**（总 7GB），拼起来正好 160 分钟。
下载量只有源站的 1/4，而且 `-c copy` 拼接不重编码，画质不损失。

用法：
  python3 concat_from_tg.py --chat -1001305510420 --msg 2055 --msg 2056 \
      --rel "Movies/犯罪片/空枪 (2026)/空枪 (2026) - 2160p.mkv" \
      --min-minutes 150 [--dry]
"""
import argparse
import asyncio
import json
import os
import subprocess
import sys
import time

HERE = "/opt/embytg/pipeline"
RUNNER = "/opt/embytg-runner"
WORK = os.path.join(RUNNER, "work", "replace")
sys.path.insert(0, HERE)
sys.path.insert(0, RUNNER)


async def fetch(chat, msgs, work):
    from telethon import TelegramClient
    from telethon.sessions import StringSession
    os.makedirs(work, exist_ok=True)
    paths = []
    async with TelegramClient(StringSession(os.environ["TG_SESSION_STRING"]),
                              int(os.environ.get("TG_API_ID") or 0),
                              os.environ.get("TG_API_HASH")) as c:
        # 频道可能不在实体缓存里（get_entity 按 id 解析会失败），
        # 退一格：遍历会话列表按 id 命中，用它的 entity（自带 access_hash）。
        try:
            ent = await c.get_entity(chat)
        except Exception:                                        # noqa: BLE001
            target = int(chat) if str(chat).lstrip("-").isdigit() else None
            ent = None
            async for d in c.iter_dialogs():
                if target is not None and getattr(d, "id", None) == target:
                    ent = d.entity
                    break
            if ent is None:
                raise SystemExit("找不到频道 %s" % chat)
        for i, mid in enumerate(msgs, 1):
            m = (await c.get_messages(ent, ids=[mid]))[0]
            if not m or not m.file:
                raise SystemExit("消息 %d 不存在或不是文件" % mid)
            dst = os.path.join(work, "part%d%s" % (i, os.path.splitext(getattr(m.file, "name", "") or ".mp4")[1]))
            size = int(m.file.size or 0)
            if os.path.exists(dst) and os.path.getsize(dst) == size:
                print("  part%d 已存在（%.2f GB），跳过" % (i, size / 1e9), flush=True)
                paths.append(dst)
                continue
            print("  下载 part%d：%.2f GB" % (i, size / 1e9), flush=True)
            t0 = time.time()
            last = [0, t0]

            def prog(cur, tot, _i=i):
                now = time.time()
                if now - last[1] >= 20:
                    print("    part%d %5.1f%%  %.2f MB/s" % (
                        _i, 100.0 * cur / max(1, tot), (cur - last[0]) / (now - last[1]) / 1e6),
                        flush=True)
                    last[0], last[1] = cur, now

            await c.download_media(m, file=dst, progress_callback=prog)
            print("    part%d 完成 %.2f GB，%.0f 分" % (i, os.path.getsize(dst) / 1e9,
                                                     (time.time() - t0) / 60), flush=True)
            paths.append(dst)
    return paths


def concat(paths, out):
    lst = out + ".txt"
    with open(lst, "w", encoding="utf-8") as f:
        for p in paths:
            f.write("file '%s'\n" % p.replace("'", "'\\''"))
    r = subprocess.run(["ffmpeg", "-v", "error", "-f", "concat", "-safe", "0",
                        "-i", lst, "-c", "copy", out, "-y"], capture_output=True, text=True)
    if r.returncode != 0:
        raise SystemExit("拼接失败：%s" % (r.stderr or "")[-200:])
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--chat", required=True)
    ap.add_argument("--msg", type=int, action="append", required=True)
    ap.add_argument("--rel", required=True)
    ap.add_argument("--name", default="")
    ap.add_argument("--min-minutes", type=float, default=0)
    ap.add_argument("--dry", action="store_true")
    a = ap.parse_args()

    name = a.name or a.rel.rsplit("/", 1)[-1]
    work = os.path.join(WORK, "seg_" + str(abs(hash(name)) % 100000))
    if a.dry:
        print("  [dry] 将下载 %d 段并拼接到 %s" % (len(a.msg), os.path.join(work, name)))
        return 0

    paths = asyncio.run(fetch(a.chat, a.msg, work))
    for p in paths:
        print("  分段：%s  %.2f GB" % (os.path.basename(p), os.path.getsize(p) / 1e9))
    out = os.path.join(WORK, name)
    print("  拼接（-c copy，不重编码）…", flush=True)
    concat(paths, out)
    got = os.path.getsize(out)
    r = subprocess.run(["ffprobe", "-v", "error", "-show_entries", "format=duration",
                        "-of", "csv=p=0", out], capture_output=True, text=True)
    try:
        dur = float((r.stdout or "0").strip())
    except ValueError:
        dur = 0
    print("  拼接完成 %.2f GB / %.1f 分钟" % (got / 1e9, dur / 60))
    if a.min_minutes and dur / 60 < a.min_minutes:
        raise SystemExit("拼接后只有 %.1f 分钟，少于要求 %.0f —— 不换" % (dur / 60, a.min_minutes))

    import repair_from_tg as R

    class _A:
        pass

    _A.folder = a.rel.rsplit("/", 1)[0]
    _A.name = name
    _A.jobs = 4
    _A.dry = False
    print("  进入收尾流程（删旧 → 重传 → 登记 → 侧车 → 读回 → 送扫）…")
    R._finish(_A, out, got, time.time())
    # 分段缓存清理
    for p in paths:
        try:
            os.remove(p)
        except OSError:
            pass
    return 0


if __name__ == "__main__":
    sys.exit(main())

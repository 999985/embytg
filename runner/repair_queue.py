import os
import subprocess
import sqlite3
import sys
import time

sys.path.insert(0, "/opt/embytg/pipeline")
DB = "/opt/embytg/pipeline/tg.db"
RUNNER = "/opt/embytg-runner"
LOG = os.path.join(RUNNER, "work", "repair-queue.log")


def targets():
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
    rows = [r[0] for r in con.execute(
        "select path from read_verify where fail_at>ok_at order by fail_at desc")]
    con.close()
    out = []
    for rel in rows:
        # 只修视频。read_verify 里可能残留 .nfo/-poster.jpg 的验证记录
        # （手工验过侧车时写进去的），照单全收会把海报当电影「修复」一遍
        # —— 实测真的发生过：让子弹飞 -1080p-poster.jpg 被重传了一次。
        if not rel.lower().endswith((".mp4", ".mkv", ".ts", ".mov", ".m4v")):
            continue
        folder, name = rel.rsplit("/", 1)
        out.append((folder, name))
    return out


def repaired_ok(rel):
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
    try:
        r = con.execute("select ok_at, fail_at from read_verify where path=?", (rel,)).fetchone()
    finally:
        con.close()
    return bool(r and (r[0] or 0) > (r[1] or 0))


BLACK = os.path.join(RUNNER, "work", "repair-unrecoverable.txt")


RETRY_DAYS = 30


def blacklist():
    """不可恢复清单 → 需要跳过的名字集合。

    2026-12-01：原来一次判定就永久拉黑。但「消息取不到」可能是当时的临时故障
    （FloodWait/连接抖动），也可能事后从备份恢复。所以每条带日期，
    超过 RETRY_DAYS 天的重新给一次机会。老格式（只有名字）按「很久以前」处理。
    """
    if not os.path.exists(BLACK):
        return set()
    import time as _t
    now = _t.time()
    skip = set()
    for line in open(BLACK, encoding="utf-8"):
        line = line.strip()
        if not line:
            continue
        name, _, when = line.partition("\t")
        age_days = 1e9
        if when[:10].count("-") == 2:
            try:
                age_days = (now - _t.mktime(_t.strptime(when[:10], "%Y-%m-%d"))) / 86400.0
            except Exception:                                  # noqa: BLE001
                age_days = 1e9
        if age_days < RETRY_DAYS:
            skip.add(name)
    return skip


def main():
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=0, help="本次最多修几部（定时任务用）")
    a = ap.parse_args()

    todo = targets()
    bl = blacklist()
    todo = [(f, n) for f, n in todo if n not in bl]
    if a.limit:
        todo = todo[:a.limit]
    print("队列 %d 部（已排除不可恢复 %d 个）" % (len(todo), len(bl)), flush=True)
    for folder, name in todo:
        rel = folder + "/" + name
        if repaired_ok(rel):
            print("  跳过（已修好）：%s" % name, flush=True)
            continue
        print("\n=== %s ===" % name, flush=True)
        t0 = time.time()
        env = dict(os.environ)
        cmd = [os.path.join(RUNNER, "venv", "bin", "python"),
               os.path.join(RUNNER, "repair_from_tg.py"),
               "--name", name, "--folder", folder]
        r = subprocess.run(cmd, cwd=RUNNER, capture_output=True, text=True, env=env)
        tail = (r.stdout or "")[-600:]
        print(tail, flush=True)
        if r.returncode == 40:
            # 分片消息已被删：没有字节来源，记进黑名单，别再每轮重试
            print("  × 消息已删，无法自救 → 记入不可恢复清单", flush=True)
            with open(BLACK, "a", encoding="utf-8") as f:
                f.write("%s\t%s\n" % (name, time.strftime("%Y-%m-%d")))
        elif r.returncode != 0:
            print("  !! 失败 rc=%d：%s" % (r.returncode, (r.stderr or "")[-200:]), flush=True)
        else:
            print("  ✓ 用时 %.0f 分" % ((time.time() - t0) / 60), flush=True)
        with open(LOG, "a", encoding="utf-8") as f:
            f.write("%s\t%s\trc=%d\n" % (time.strftime("%F %T"), name, r.returncode))


if __name__ == "__main__":
    main()

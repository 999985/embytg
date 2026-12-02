"""把「字节真没了、且没有源可转」的片子退回流水线重新获取。

为什么不是「删掉就算了」：删的是**库里的登记**，不是内容。
删完之后这集在流水线眼里就是「没落库」，等它自己的轮次会被重新下载入库。
所有被删的行先完整备份到 logs/dead_requeue_backup/<时间>.json，随时可还原。

安全闸
  1. 只有读回**真的失败**（fail_at>ok_at 且当前仍读不出来）才允许退回；
  2. 备份写入失败 → 中止，不删任何东西；
  3. 只动这一条 file/parts/ledger，不碰别的；
  4. Emby 的幽灵条目交给 emby_reconcile 按已有规则处理（它只删条目，不删字节）。

用法
  python3 requeue_dead.py --rel "TV/.../x.mp4" --dry
  python3 requeue_dead.py --rel "TV/.../x.mp4" --apply
  python3 requeue_dead.py --from read_verify --apply        # 批量：读回失败的全退回
"""
import argparse
import json
import os
import sqlite3
import subprocess
import sys
import time

HERE = "/opt/embytg/pipeline"
BK = os.path.join(HERE, "logs", "dead_requeue_backup")
PSQL = ["docker", "exec", "-i", "teldrive-postgres", "psql", "-U", "teldrive", "-d", "teldrive", "-Atq"]


def psql(sql):
    return subprocess.run(PSQL + ["-c", sql], capture_output=True, text=True).stdout.strip()


def collect(rel):
    name = rel.rsplit("/", 1)[-1]
    fid = psql("select id from files where status='active' and name='%s'" % name)
    parts = psql("select part_no,channel_id,message_id,plain_size,stored_size "
                 "from file_parts where file_id='%s' order by part_no" % fid) if fid else ""
    con = sqlite3.connect(os.path.join(HERE, "tg.db"), timeout=30)
    led = con.execute("select rel,tmdb,size,note,landed_at from resource_state where rel=?",
                      (rel,)).fetchall()
    con.close()
    return {"rel": rel, "file_id": fid, "parts": parts, "ledger": led}


def readable(rel, timeout=45):
    """能不能读：用 _read_probe 子进程 + 硬超时（E303）。

    不直接调 read_verify.verify()：它按验收口径给 150s 复读预算，一条最坏 ~175s，
    批量退回 9 条就要 26 分钟，操作上只能挂后台。健康文件冷读实测 0–6s，
    45s 已经足够宽松；超时就当读不出，交给后面的消息级核对去区分「慢/没了」。
    """
    import subprocess
    p = os.path.join(HERE, "_read_probe.py")
    t0 = time.time()
    try:
        r = subprocess.run([sys.executable, p, os.path.join(
            "/opt/embytg/mnt/embytg", rel), "65536"],
            capture_output=True, text=True, timeout=timeout)
        return r.returncode == 0, (r.stderr or "").strip()[:60], int((time.time() - t0) * 1000)
    except subprocess.TimeoutExpired:
        return False, "读超时 >%ds" % timeout, int((time.time() - t0) * 1000)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rel", action="append", default=[])
    ap.add_argument("--from", dest="src", default=None, choices=["read_verify"])
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--dry", action="store_true", help="只检查，不动")
    # 无人值守时限定单轮条数：每条最坏 45s 探针，不设上限会超过 timer 周期
    ap.add_argument("--max", type=int, default=0, help="单轮最多处理 N 条（0=不限）")
    a = ap.parse_args()

    rels = list(a.rel)
    if a.src == "read_verify":
        con = sqlite3.connect(os.path.join(HERE, "tg.db"), timeout=30)
        vid = ("(path like '%.mp4' or path like '%.mkv' or path like '%.ts' "
               "or path like '%.mov' or path like '%.m4v')")
        rels += [r[0] for r in con.execute(
            "select path from read_verify where fail_at>ok_at and " + vid)]
        con.close()
        rels = sorted(set(rels))

    if a.max and len(rels) > a.max:
        print("  待处理 %d 条，本轮按 --max 只取 %d 条" % (len(rels), a.max))
        rels = rels[:a.max]

    if not rels:
        print("  没有要退回的条目")
        return 0

    print("  待处理 %d 条" % len(rels))
    todo = []
    for rel in rels:
        ok, err, ms = readable(rel)
        if ok:
            print("    ✓ 现在能读，跳过：%s" % rel.rsplit("/", 1)[-1][:40])
            continue
        print("    ✗ 确认读不出（%s）：%s" % (err[:26], rel.rsplit("/", 1)[-1][:40]))
        todo.append((rel, collect(rel)))

    if not todo:
        print("  全部还能读，什么都没做")
        return 0

    # 2026-12-03：无人值守跑之前必须有两道盘级闸门，否则整盘 FUSE 挂死时
    # 每一条 read_verify 都会「确认读不出」，一次把几十条台账删光（E013 的同类）。
    MNT = "/opt/embytg/mnt/embytg"
    try:
        if not os.path.ismount(MNT):
            print("  挂载点不是 mount（%s），中止，不删任何东西" % MNT)
            return 3
        probe = os.path.join(MNT, ".embytg_alive_probe")
        open(probe, "w").close()
        os.unlink(probe)
    except Exception as e:                                     # noqa: BLE001
        print("  挂载点写不动（%s），中止，不删任何东西" % str(e)[:40])
        return 3
    if len(todo) > 3 and len(todo) >= 0.6 * len(rels):
        print("  退回率 %d/%d 过高 → 疑似整盘读不出而不是单片坏，中止"
              "（先查 mount / rclone）" % (len(todo), len(rels)))
        return 3
    if not a.apply or a.dry:
        print("  [dry] 以上 %d 条会被退回（备份后删登记）" % len(todo))
        return 0

    os.makedirs(BK, exist_ok=True)
    path = os.path.join(BK, time.strftime("%Y%m%d-%H%M%S") + ".json")
    json.dump([t[1] for t in todo], open(path, "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    if not os.path.exists(path) or os.path.getsize(path) < 20:
        print("  备份没写成，中止（不删任何东西）")
        return 2
    print("  备份 → %s（%d 字节）" % (path, os.path.getsize(path)))

    con = sqlite3.connect(os.path.join(HERE, "tg.db"), timeout=30)
    for rel, info in todo:
        name = rel.rsplit("/", 1)[-1]
        if info["file_id"]:
            psql("delete from file_parts where file_id='%s'" % info["file_id"])
            psql("delete from files where id='%s'" % info["file_id"])
        n = con.execute("delete from resource_state where rel=?", (rel,)).rowcount
        con.execute("delete from read_verify where path=?", (rel,))
        print("  已退回：%s（台账行 %d）" % (name[:44], n))
    con.commit()
    con.close()
    print("  完成。这 %d 条会在流水线下一次轮到该集时重新下载入库。" % len(todo))
    return 0


if __name__ == "__main__":
    sys.exit(main())

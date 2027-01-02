#!/usr/bin/env python3
"""磁盘自动瘦身（2026-12-29 用户要求：定时/定量自动删垃圾）。

只碰「可再生/已过期」的东西，不碰活数据：
  1. Emby 轮转日志：embyserver-*.txt / hardware_detection-*.txt 超过 2 天删；总量 >500M 再按最旧删到 500M 内
  2. runner/_keep：>7 天删；总量 >3G 按最旧删到 3G 内（硬链接，删目录项不影响已入库文件）
  3. .src_search_cache.db：ep_cache 24h TTL 过期行删除 + freelist>20000 页时 VACUUM
  4. backup/ 散落快照：slot*-keep-handoff-* >3 天；tg.db.pre_daily_* 只留最新 1 份；
     emby_db/library.db.* 只留最新 1 份；emby-upgrade-*/emby-image-switch-* >7 天；
     其余 tg.db.pre_* >3 天
  5. pipeline/backups：movie_root_one_* 只留最新 1 个；movie_root_multi_* >2 天
  6. /www/backup/panel：只留最新 2 个 zip
  7. journal：>80M 时 vacuum 到 40M
  8. 周日：docker image prune -a（只删未被容器使用的镜像）
  9. 每月 1 号：/root/.hermes/state.db VACUUM + wal_checkpoint(TRUNCATE)

用法: disk_autotrim.py [--apply]   （不带 --apply 只打印将要做什么）
"""
import os
import subprocess
import sys
import time

APPLY = "--apply" in sys.argv
NOW = time.time()
DAY = 86400
BACKUP_BASE = os.environ.get("DISK_AUTOTRIM_BACKUP_BASE") or "/opt/embytg/backup"
SRC_CACHE = os.environ.get("DISK_AUTOTRIM_SRC_CACHE") or "/opt/embytg/pipeline/.src_search_cache.db"
LOG = []


def log(msg):
    LOG.append(msg)
    print(msg, flush=True)


def mtime(p):
    try:
        return os.path.getmtime(p)
    except OSError:
        return 0


def dir_size(p):
    t = 0
    for r, _d, files in os.walk(p):
        for x in files:
            try:
                t += os.lstat(os.path.join(r, x)).st_blocks * 512
            except OSError:
                pass
    return t


def rm(path):
    if not APPLY:
        log("DRY rm %s" % path)
        return 0
    size = os.lstat(path).st_blocks * 512 if os.path.isfile(path) else dir_size(path)
    try:
        if os.path.isdir(path) and not os.path.islink(path):
            import shutil
            shutil.rmtree(path)
        else:
            os.unlink(path)
        log("rm %s (%.1fM)" % (path, size / 2 ** 20))
        return size
    except OSError as e:
        log("rm FAIL %s: %s" % (path, e))
        return 0


# 1. Emby 轮转日志
def emby_logs():
    d = "/var/lib/docker/volumes/embytg_embydata/_data/logs"
    if not os.path.isdir(d):
        return
    files = [os.path.join(d, f) for f in os.listdir(d)
             if f.startswith("embyserver-") or f.startswith("hardware_detection-")]
    for p in files:
        if NOW - mtime(p) > 2 * DAY:
            rm(p)
    files = [p for p in files if os.path.exists(p)]
    total = sum(os.path.getsize(p) for p in files)
    if total > 500 * 2 ** 20:
        for p in sorted(files, key=mtime):
            if total <= 500 * 2 ** 20:
                break
            total -= os.path.getsize(p)
            rm(p)


# 2. runner/_keep → 统一走 keep_cleanup.py（唯一策略：TTL 72h / 上限 16GiB）
def keep_prune():
    """2027-01-02：这里原先自带「7 天 + 3GiB 硬上限」策略，与 keep_cleanup.py（ensure_lanes 每轮
    以 TG_KEEP_TTL_H=72 / TG_KEEP_CAP_GB=16 调用）冲突：_keep 一过 3GiB，04:40 就按最旧删掉
    还能续传（<72h）的文件 → 下一单只能回源重下，白烧源站配额。改为直接调唯一出口。"""
    tool = "/opt/embytg-runner/keep_cleanup.py"
    if not os.path.exists(tool):
        log("keep_cleanup SKIP: %s 不存在" % tool)
        return
    env = dict(os.environ)
    env.setdefault("TG_KEEP_TTL_H", "72")
    env.setdefault("TG_KEEP_CAP_GB", "16")
    cmd = [sys.executable, tool] + ([] if APPLY else ["--dry"])
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=600, env=env)
        lines = [x for x in (r.stdout or "").splitlines() if x.strip()]
        log("keep_cleanup: %s" % (lines[-1][:240] if lines else "no output"))
        if r.returncode != 0:
            log("keep_cleanup FAIL rc=%d %s" % (r.returncode, (r.stderr or "")[:200]))
    except Exception as e:  # noqa: BLE001
        log("keep_cleanup FAIL: %s" % e)


# 3. src_search_cache
def src_search_cache():
    import sqlite3
    p = SRC_CACHE
    if not os.path.exists(p):
        return
    try:
        con = sqlite3.connect(p, timeout=30)
        if not APPLY:
            # 2027-01-02：原来 dry 也 delete+commit（干跑会真删缓存行），改成只统计
            n = con.execute("select count(*) from ep_cache where ts < ?", (NOW - 24 * 3600,)).fetchone()[0]
            free = con.execute("pragma freelist_count").fetchone()[0]
            log("DRY src_search_cache would delete=%d free=%d" % (n, free))
            con.close()
            return
        n = con.execute("delete from ep_cache where ts < ?", (NOW - 24 * 3600,)).rowcount
        con.commit()
        free = con.execute("pragma freelist_count").fetchone()[0]
        if free > 20000:
            con.execute("vacuum")
            log("vacuum .src_search_cache.db (deleted=%d free=%d)" % (n, free))
        else:
            log("src_search_cache deleted=%d free=%d" % (n, free))
        con.close()
    except Exception as e:  # noqa: BLE001
        log("src_search_cache FAIL: %s" % e)


# 4. /opt/embytg/backup 散落快照
def backup_stray(base=None):
    base = base or BACKUP_BASE
    if not os.path.isdir(base):
        return
    for n in os.listdir(base):
        p = os.path.join(base, n)
        age = NOW - mtime(p)
        if n.startswith("slot") and "keep-handoff" in n and age > 3 * DAY:
            rm(p)
        elif n.startswith("emby-upgrade-") or n.startswith("emby-image-switch-"):
            if age > 7 * DAY:
                rm(p)
        elif n.startswith("tg.db.pre_") and not n.startswith("tg.db.pre_daily_"):
            if age > 3 * DAY:
                rm(p)
        elif n.startswith("tg.db.pre_daily_"):
            pass  # 单独按「只留最新 1 份」处理
    # 2027-01-02：原为 key=mtime（裸文件名按 cwd 解析 → 全部 OSError→0），顺序变成目录序，
    # 04:40 把当天最新快照删了、留下最旧的。改为按绝对路径取 mtime。
    dailies = sorted([n for n in os.listdir(base) if n.startswith("tg.db.pre_daily_")],
                     key=lambda n: mtime(os.path.join(base, n)))
    for n in dailies[:-1]:
        rm(os.path.join(base, n))
    dbdir = os.path.join(base, "emby_db")
    if os.path.isdir(dbdir):
        libs = sorted([os.path.join(dbdir, f) for f in os.listdir(dbdir) if f.startswith("library.db")], key=mtime)
        for p in libs[:-1]:
            rm(p)


# 5. pipeline/backups
def pipeline_backups():
    base = "/opt/embytg/pipeline/backups"
    if not os.path.isdir(base):
        return
    # 每部片一个 16K~800M 的 pre-edit 快照，12-24 起已堆 1800+ 个；留最新 3 个 + 12h 内的
    ones = sorted([n for n in os.listdir(base) if n.startswith("movie_root_one_")],
                  key=lambda n: mtime(os.path.join(base, n)))
    keep = set(ones[-3:])
    for n in ones[:-3]:
        p = os.path.join(base, n)
        if n in keep:
            continue
        if NOW - mtime(p) > 12 * 3600:
            rm(p)
    for n in os.listdir(base):
        if n.startswith("movie_root_multi_"):
            p = os.path.join(base, n)
            if NOW - mtime(p) > 2 * DAY:
                rm(p)
    # movie_root_preflight_* 同样每次一片，留最新 5 个 + 12h 内
    pf = sorted([n for n in os.listdir(base) if n.startswith("movie_root_preflight_")],
                key=lambda n: mtime(os.path.join(base, n)))
    for n in pf[:-5]:
        p = os.path.join(base, n)
        if NOW - mtime(p) > 12 * 3600:
            rm(p)


# 6. 宝塔面板备份
def panel_backups():
    d = "/www/backup/panel"
    if not os.path.isdir(d):
        return
    zips = sorted([os.path.join(d, f) for f in os.listdir(d) if f.endswith(".zip")], key=mtime)
    for p in zips[:-2]:
        rm(p)


# 7. journal
def journal():
    try:
        out = subprocess.run(["journalctl", "--disk-usage"], capture_output=True, text=True, timeout=30).stdout
        import re
        m = re.search(r"take up ([0-9.]+)([MG])", out)
        if m:
            mb = float(m.group(1)) * (1024 if m.group(2) == "G" else 1)
            if mb > 80 and APPLY:
                subprocess.run(["journalctl", "--vacuum-size=40M"], capture_output=True, timeout=120)
                log("journal vacuumed from %.0fM" % mb)
            elif mb > 80:
                log("DRY journal vacuum from %.0fM" % mb)
    except Exception as e:  # noqa: BLE001
        log("journal FAIL: %s" % e)


# 8. 周日 docker image prune
def docker_prune():
    if time.localtime().tm_wday != 6:
        return
    if APPLY:
        r = subprocess.run(["docker", "image", "prune", "-a", "-f"], capture_output=True, text=True, timeout=300)
        log("docker image prune: %s" % r.stdout.strip().splitlines()[-1:])
    else:
        log("DRY docker image prune -a -f")


# 9. 每月 1 号 Hermes state.db
def hermes_state():
    if time.localtime().tm_mday != 1:
        return
    import sqlite3
    p = "/root/.hermes/state.db"
    if not os.path.exists(p):
        return
    try:
        con = sqlite3.connect(p, timeout=8)
        if APPLY:
            con.execute("vacuum")
            con.execute("pragma wal_checkpoint(TRUNCATE)")
            log("hermes state.db vacuum ok")
        else:
            log("DRY hermes state.db vacuum")
        con.close()
    except Exception as e:  # noqa: BLE001
        log("hermes state.db FAIL: %s" % e)


def main():
    before = os.statvfs("/")
    free0 = before.f_bavail * before.f_frsize
    emby_logs()
    keep_prune()
    src_search_cache()
    backup_stray()
    pipeline_backups()
    panel_backups()
    journal()
    docker_prune()
    hermes_state()
    after = os.statvfs("/")
    free1 = after.f_bavail * after.f_frsize
    log("disk free %.1fG -> %.1fG (freed %.2fG) apply=%s"
        % (free0 / 2 ** 30, free1 / 2 ** 30, (free1 - free0) / 2 ** 30, APPLY))


if __name__ == "__main__":
    main()

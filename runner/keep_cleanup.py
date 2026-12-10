#!/usr/bin/env python3
"""_keep 源文件缓存清理（E157）+ work 暂存区落地后自动回收（E273）。

背景一：上传失败（pc_worker 900s 超时）会把已下好的整集留在 _keep 等下一单复用，
      省掉整集重下的源站配额。但缓存必须有界，否则 8GB/集的残件几天就吃满磁盘。
规则一：① TTL（默认 24h）过期即删；② 总容量超过上限（默认 16GiB，且不超过
      「当前余量 − 保留线 20GB」）时从最旧删起。

背景二（2026-12-01 实测）：`work/<run>/media|.cache/` 里的暂存片在**上传成功、
      teldrive 已登记之后没人删**。老江湖 14.37GB、罪恶救赎 5.03GB 两单就吃掉
      19GB，磁盘从 29GB 掉到 15GB（85%）。run_one.sh 只清自己的 media.slotN，
      人工发起的 repair 单（movie-repair-*）走的是另一条路径，没有清理。
规则二：扫 `work/*/media`、`work/*/cache`，**以 teldrive files 表（name+size 完全
      相等）为唯一判据**——已经落库的副本删掉；没落库的一律不动（可能还要续传）。
      30 分钟内修改过的文件跳过，避免与正在跑的登记竞争。
用法：python3 keep_cleanup.py [--dry]
"""
import os
import sys
import time

BASE = os.path.dirname(os.path.abspath(__file__))
KEEP = os.getenv("TG_KEEP_DIR", os.path.join(BASE, "_keep"))


def landed_index():
    """teldrive files 表里已登记的视频 → {(name, size)}；查不到就返回 None（宁可不删）。"""
    import subprocess
    sql = ("select name,size from files where kind='file' and size>100000000 "
           "and deleted_at is null")
    try:
        r = subprocess.run(["docker", "exec", "teldrive-postgres", "psql", "-U", "teldrive",
                            "-d", "teldrive", "-Atq", "-F", "\x01", "-c", sql],
                           capture_output=True, text=True, timeout=90)
    except Exception as exc:                                        # noqa: BLE001
        print("work_sweep: 查 teldrive 失败，本轮跳过：%s" % exc)
        return None
    if r.returncode != 0:
        print("work_sweep: teldrive 查询失败，本轮跳过：%s" % (r.stderr or "")[:120])
        return None
    idx = set()
    for line in r.stdout.splitlines():
        if not line.strip():
            continue
        try:
            name, size = line.rsplit("\x01", 1)
            idx.add((name.strip(), int(size)))
        except ValueError:
            continue
    return idx


def _sweep_file(p, label, name, st, idx, dry, min_age_s, now):
    """删掉「teldrive 已登记同名同尺寸」的暂存副本；返回 (freed, left) 的增量。"""
    if st.st_size <= 100000000:
        return 0.0, 0.0
    if now - st.st_mtime < min_age_s or (name, st.st_size) not in idx:
        return 0.0, float(st.st_size)
    if dry:
        print("work_sweep[dry]: 已落库 %s %s (%.2f GB)"
              % (label, name, st.st_size / 1e9))
        return float(st.st_size), 0.0
    try:
        os.remove(p)
    except OSError as exc:
        print("work_sweep: 删除失败 %s: %s" % (name, exc))
        return 0.0, float(st.st_size)
    print("work_sweep: 已落库 %s %s (%.2f GB)" % (label, name, st.st_size / 1e9))
    return float(st.st_size), 0.0


def sweep_work_staging(dry, min_age_s=1800):
    """回收 work/<run>/{media,.cache} 与 work/<run>/<片> 里「已登记同名同尺寸」的暂存片。

    E474（2026-12-11）：还有第三类暂存 —— 单片/换片路径直接写 `work/<slug>/<片名>`
    （毒液 2160p 1.98GB、喜羊羊 E56 274MB），没有 media|.cache 这一层。
    原判据只扫两层结构 → 这两个文件 21h/12h 没人收，白占 2.2GB，磁盘从 36GB 掉到 22GB
    时它俩还在。直接落 run 根的文件没有「写完即登记」的时序（可能一整部电影在根目录
    躺到上传结束），所以冷却线比 media|.cache 长（默认 6h）。
    """
    base = os.path.join(BASE, "work")
    if not os.path.isdir(base):
        return 0.0
    idx = landed_index()
    if idx is None:
        return 0.0
    now = time.time()
    direct_age = max(float(os.getenv("TG_WORK_DIRECT_MIN_AGE_H", "6")) * 3600, min_age_s)
    freed = left = 0.0
    for run in sorted(os.listdir(base)):
        # ① 老结构：work/<run>/media|.cache/*
        for sub in ("media", ".cache", "cache"):
            d = os.path.join(base, run, sub)
            if not os.path.isdir(d):
                continue
            for name in os.listdir(d):
                p = os.path.join(d, name)
                try:
                    st = os.stat(p)
                except OSError:
                    continue
                if not os.path.isfile(p):
                    continue
                f, l = _sweep_file(p, "%s/%s" % (run, sub), name, st, idx,
                                   dry, min_age_s, now)
                freed += f
                left += l
        # ② 新结构（E474）：work/<slug>/<片名> 直接落大文件
        d = os.path.join(base, run)
        if not os.path.isdir(d):
            continue
        for name in os.listdir(d):
            p = os.path.join(d, name)
            try:
                st = os.stat(p)
            except OSError:
                continue
            if not os.path.isfile(p):
                continue
            f, l = _sweep_file(p, run, name, st, idx, dry, direct_age, now)
            freed += f
            left += l
    print("work_sweep%s: 回收 %.2f GB，未落库/在跑 %.2f GB"
          % ("[dry]" if dry else "", freed / 1e9, left / 1e9))
    return freed


def main(argv):
    dry = "--dry" in argv
    sweep_work_staging(dry)
    if not os.path.isdir(KEEP):
        print("keep_cleanup: 无 _keep 目录，跳过")
        return 0
    ttl_h = float(os.getenv("TG_KEEP_TTL_H", "24"))
    cap_gb = float(os.getenv("TG_KEEP_CAP_GB", "16"))
    cap_b = cap_gb * 1e9
    now = time.time()

    items = []
    for name in os.listdir(KEEP):
        path = os.path.join(KEEP, name)
        if not os.path.isfile(path):
            continue
        try:
            st = os.stat(path)
        except OSError:
            continue
        items.append({"path": path, "name": name, "mtime": st.st_mtime, "size": st.st_size})

    kept, dropped = [], []
    for it in items:
        if now - it["mtime"] > ttl_h * 3600:
            dropped.append(("ttl", it))
        else:
            kept.append(it)

    total = sum(it["size"] for it in kept)
    # 硬上限归硬上限，但**绝不能把磁盘余量吃到告警线以内**（disk_warn=20GB）。
    # 反过来也不能定得太紧：上限 8GiB 时，一个 6.8GB 的 2160p 会把刚存的那份自己删掉
    # （2026-11-16 23:35 实测踩到）。所以实际额度 = min(硬上限, 现有余量 - 保留线)。
    try:
        vfs = os.statvfs(BASE)
        free_b = vfs.f_bavail * vfs.f_frsize
    except OSError:
        free_b = 0
    reserve_b = float(os.getenv("TG_KEEP_RESERVE_GB", "20")) * 1e9
    cap_b = min(cap_b, max(0.0, free_b + total - reserve_b))
    for it in sorted(kept, key=lambda x: x["mtime"]):
        if total <= cap_b:
            break
        dropped.append(("cap", it))
        total -= it["size"]

    freed = 0
    gone = []
    for why, it in dropped:
        if dry:
            print("keep_cleanup[dry]: %s %s (%.2f GB)" % (why, it["name"], it["size"] / 1e9))
        else:
            try:
                os.remove(it["path"])
                freed += it["size"]
                gone.append(it)
                print("keep_cleanup: %s %s (%.2f GB)" % (why, it["name"], it["size"] / 1e9))
            except OSError as exc:
                print("keep_cleanup: 删除失败 %s: %s" % (it["name"], exc))
                total += it["size"]
    if dry:
        # 干跑时说「将删除」而不是「删除 0 个」——后者会让人以为没有候选（2026-11-18 修）。
        print("keep_cleanup[dry]: 将删除 %d 个 / 可释放 %.2f GB / 保留 %d 个 %.2f GB（上限 %.1f GB, TTL %.0fh）"
              % (len(dropped), sum(it["size"] for _, it in dropped) / 1e9,
                 len(kept) - len([1 for w, _ in dropped if w == "cap"]), total / 1e9,
                 cap_b / 1e9, ttl_h))
        return 0
    print("keep_cleanup: 删除 %d 个 / 释放 %.2f GB / 保留 %d 个 %.2f GB（上限 %.1f GB, TTL %.0fh）"
          % (len(gone), freed / 1e9, len(kept) - len(gone), total / 1e9, cap_b / 1e9, ttl_h))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

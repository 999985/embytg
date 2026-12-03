#!/usr/bin/python3
"""读回失败条目的「现在到底还能不能读」分类器（daily_ops / integrity_contract 共用）。

为什么需要
----------
`read_verify` 的失败记录会挂 6 小时不重试（坏文件每条要 25–60s，见 read_verify.py
的冷却注释）。但 FUSE 挂死是**瞬时**的：2026-12-02 十二国记 S01E01 在 05:39 记录
「读超时 >25s」，06:47 我手工读 1KB 立刻成功。如果报表只按台账记账，这条要红一整天，
真正坏的片子就淹在这种假红里。

判据
----
失败条目在 `read_verify` 里留着 fail_at，但「现在能不能读」只有实测才知道。
这里用 _read_probe.py（子进程硬超时，头/中/尾各 64KB）探一次：
  能读 → 瞬时失败（报表单列，不算坏片）
  读不出 / 探针超时 / 超过本轮探针上限 → 待处理（报表染红，等人管）
每次探针最长 timeout 秒，且在子进程里跑，不会把调用方卡死。

用法
  python3 rv_liveness.py "<rel>" ["<rel>" ...]   # 人工排查
  from rv_liveness import split                   # split(paths) -> (alive, dead)
"""
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.join(os.path.dirname(HERE), "mnt", "embytg")
PROBE = os.path.join(HERE, "_read_probe.py")
CHUNK = 64 * 1024
TIMEOUT = int(os.environ.get("RV_LIVENESS_TIMEOUT", "90"))
# 重试档：超时/EIO 时用更小的 chunk、更长的等待再判一次。上限 150s 是硬约束 ——
# 一次误判的代价是 P1 假红（要人看），一次重试的代价只是多等两分半（服务超时 1800s）。
RETRY_TIMEOUT = int(os.environ.get("RV_LIVENESS_RETRY_TIMEOUT", "150"))
# 90s 不是拍脑袋：_read_probe 要读头/中/尾 3 个点，每次 seek 触发 rclone 取
# 32Mi 的 vfs-read-chunk，TG 后端冷读实测 ~25s/点 → 3 点物理下限 ~75s。
# 30s 那档把「慢但能读」判成坏片的能力，2026-12-02 已实际发生 4 次。
# 一轮最多探这么多条：每条最坏 TIMEOUT 秒，保住 daily_ops 的整体时长。
MAX_PROBE = int(os.environ.get("RV_LIVENESS_MAX", "8"))


def probe(rel, timeout=None, chunk=CHUNK):
    """探一条。返回 (是否可读, 原因)。

    2026-12-03：一次超时/一次 EIO 就判死是**不足以定性**的。实测两个早上
    （12-02、12-03 都是 06:1x）integrity C5 各报 2 条「读不出的视频」，随后
    read_verify 在 20 分钟一轮的重试里全部转绿 —— 探针本身的两个物理下限
    就贴着 90s：头/中/尾 3 点冷读各 ~25s（75s），只要挂载刚重启或早上
    prewarm 抢读，90s 一定被吃满；FUSE 在缓存重建时也会瞬时给 EIO。
    所以：超时或 EIO → 等 RETRY_WAIT 秒，用 1/4 chunk、2 倍超时再探一次，
    以第二次为准。真坏的片子两次都过不去，不会因此被放过。
    """
    p = os.path.join(ROOT, rel)
    ok, err = _probe_once(p, timeout or TIMEOUT, chunk)
    if ok:
        return True, err
    hard = ("EIO" in err or "Input/output" in err or "超时" in err
            or "Timeout" in err or "Errno 5" in err or "errno 5" in err)
    if not hard:
        return False, err
    time.sleep(float(os.environ.get("RV_LIVENESS_RETRY_WAIT", "15")))
    ok2, err2 = _probe_once(p, min((timeout or TIMEOUT) * 2, RETRY_TIMEOUT),
                            max(8192, chunk // 4))
    if ok2:
        return True, "重试可读（首次：%s）" % err
    # 2026-12-03：第三次判据 —— 尾部能读就不算坏片。
    # 实例：一生所爱 (2026) 16.8GB，头读 2MB 要 >70s（TG 冷读 + 挂载重建），
    # 3 点探针在 150s 内必死；但尾部 2MB 4.7s 就读完。这类是「慢」不是「坏」。
    # 大文件（>=4GB）再给一次只看尾部的机会，超时放宽到 300s。
    try:
        size = os.path.getsize(p)
    except OSError:
        size = 0
    if size >= 4 * 1024 ** 3:
        ok3, err3 = _tail_read(p, size,
                              int(os.environ.get("RV_LIVENESS_TAIL_TIMEOUT", "300")))
        if ok3:
            return True, "尾部可读（慢文件，首次：%s）" % err
        return False, "尾部也读不出：%s（首次：%s）" % (err3, err)
    return False, "重试仍失败：%s（首次：%s）" % (err2, err)


def _tail_read(path, size, timeout):
    """只读最后 256KB。返回 (ok, err)。大文件冷读头/中会超时，尾部通常快得多。"""
    code = (
        "import sys\n"
        "p=sys.argv[1]; sz=int(sys.argv[2])\n"
        "f=open(p,'rb')\n"
        "f.seek(max(0, sz-262144))\n"
        "d=f.read(262144)\n"
        "print('TAIL=%d' % len(d))\n"
    )
    try:
        r = subprocess.run([sys.executable, "-c", code, path, str(size)],
                           capture_output=True, text=True, timeout=timeout)
        return r.returncode == 0 and "TAIL=" in (r.stdout or ""), \
            (r.stderr or r.stdout or "").strip()[:80]
    except subprocess.TimeoutExpired:
        return False, "尾部读超时 >%ds" % timeout
    except Exception as e:                                        # noqa: BLE001
        return False, "%s: %s" % (type(e).__name__, str(e)[:40])


def _probe_once(path, timeout, chunk):
    """单次探测，不重试。"""
    try:
        r = subprocess.run([sys.executable, PROBE, path, str(chunk)],
                           capture_output=True, text=True, timeout=timeout)
        return r.returncode == 0, (r.stderr or "").strip()[:120]
    except subprocess.TimeoutExpired:
        return False, "探针超时 >%ds" % timeout
    except Exception as e:                                     # noqa: BLE001
        return False, "%s: %s" % (type(e).__name__, str(e)[:40])


def split(paths, limit=None, timeout=None):
    """把失败清单分成 (现在能读的, 现在读不出的)。超过上限的按读不出处理。

    并发探测：每条最坏 TIMEOUT 秒，串行 8 条 = 240s，足以把 integrity_contract
    的 600s 预算吃光（2026-12-02 天天在 daily_ops 里「运行失败」，其实是超时）。
    探针是独立子进程，并发 3 路即可把最坏耗时压到 ~90s，且不比 prewarm 的 4 路更凶。
    """
    limit = MAX_PROBE if limit is None else limit
    paths = list(paths)
    head = paths[:limit]
    if not head:
        return [], [(rel, "未探（超过本轮 %d 条上限）" % limit) for rel in paths]
    alive, dead = [], []
    try:
        from concurrent.futures import ThreadPoolExecutor
        workers = max(1, min(int(os.environ.get("RV_LIVENESS_CONC", "3")), len(head)))
        with ThreadPoolExecutor(max_workers=workers) as ex:
            results = list(ex.map(lambda r: (r, probe(r, timeout)), head))
    except Exception:                                          # noqa: BLE001
        results = [(r, probe(r, timeout)) for r in head]
    for rel, (ok, err) in results:
        (alive if ok else dead).append((rel, "可读" if ok else err))
    for rel in paths[limit:]:
        dead.append((rel, "未探（超过本轮 %d 条上限）" % limit))
    return alive, dead


def main():
    rels = sys.argv[1:]
    if not rels:
        print(__doc__)
        return 2
    for rel in rels:
        print("探针\t%s" % rel, file=sys.stderr)
    alive, dead = split(rels)
    for rel, why in alive:
        print("可读\t%s" % rel)
    for rel, why in dead:
        print("读不出(%s)\t%s" % (why, rel))
    return 0 if not dead else 1


if __name__ == "__main__":
    sys.exit(main())

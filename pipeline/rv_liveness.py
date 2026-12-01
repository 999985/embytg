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

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.join(os.path.dirname(HERE), "mnt", "embytg")
PROBE = os.path.join(HERE, "_read_probe.py")
CHUNK = 64 * 1024
TIMEOUT = int(os.environ.get("RV_LIVENESS_TIMEOUT", "30"))
# 一轮最多探这么多条：每条最坏 TIMEOUT 秒，保住 daily_ops 的整体时长。
MAX_PROBE = int(os.environ.get("RV_LIVENESS_MAX", "8"))


def probe(rel, timeout=None, chunk=CHUNK):
    """探一条。返回 (是否可读, 原因)。"""
    p = os.path.join(ROOT, rel)
    try:
        r = subprocess.run([sys.executable, PROBE, p, str(chunk)],
                           capture_output=True, text=True, timeout=timeout or TIMEOUT)
        return r.returncode == 0, (r.stderr or "").strip()[:60]
    except subprocess.TimeoutExpired:
        return False, "探针超时 >%ds" % (timeout or TIMEOUT)
    except Exception as e:                                     # noqa: BLE001
        return False, "%s: %s" % (type(e).__name__, str(e)[:40])


def split(paths, limit=None, timeout=None):
    """把失败清单分成 (现在能读的, 现在读不出的)。超过上限的按读不出处理。"""
    limit = MAX_PROBE if limit is None else limit
    paths = list(paths)
    alive, dead = [], []
    for rel in paths[:limit]:
        ok, err = probe(rel, timeout)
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

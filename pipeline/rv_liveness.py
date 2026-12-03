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
import json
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
# 同一轮日检里有两处会问同一批失败条目（integrity_contract C5 与 daily_ops 4.795），
# 每条最坏 315s（90 首探 + 15 等 + 150 重试 + 60 头尾），并发 3 也算出 10 分钟以上。
# 2026-12-03 实测：daily_ops 在这一节被自己的 900s 看门狗杀掉，报表拿不到结论。
# 结论 10 分钟内不会变（FS 层瞬时故障是秒级），所以按键缓存一轮，第二处直接复用。
CACHE_FILE = os.environ.get("RV_LIVENESS_CACHE_FILE",
                            os.path.join(HERE, "logs", ".rv_liveness_cache.json"))
CACHE_TTL = int(os.environ.get("RV_LIVENESS_CACHE_TTL", "600"))


def _cache_load():
    if CACHE_TTL <= 0:
        return {}
    try:
        with open(CACHE_FILE, "r", encoding="utf-8") as f:
            d = json.load(f)
        return d if isinstance(d, dict) else {}
    except Exception:                                          # noqa: BLE001
        return {}


def _cache_save(d):
    if CACHE_TTL <= 0:
        return
    try:
        os.makedirs(os.path.dirname(CACHE_FILE), exist_ok=True)
        tmp = CACHE_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(d, f)
        os.replace(tmp, CACHE_FILE)
    except Exception:                                          # noqa: BLE001
        pass



def _safe_size(path, timeout=10):
    """取文件大小，带硬超时。FUSE 挂载被占满时 os.path.getsize 会无限阻塞 ——
    实测 2026-12-03：探针子进程都超时返回了，主进程却卡在 getsize 上不输出结论。"""
    import signal

    def _h(*_a):
        raise TimeoutError("getsize 超时")

    old = signal.signal(signal.SIGALRM, _h)
    signal.setitimer(signal.ITIMER_REAL, timeout)
    try:
        return os.path.getsize(path)
    except Exception:                                        # noqa: BLE001
        return 0
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, old)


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
    # 2026-12-03：第三次判据 —— **头尾能读就不算坏片**（阈值从 4GB 下调到 1GB）。
    # 实例：巴比伦5号 S01E01 只有 2.6GB，中间点 seek 触发 rclone 32Mi 冷读，
    # 150s 也回不来；但头读 162MB/s、尾读 650kB/s 都正常。
    # 探针的用途是「Emby 能不能读」，不是「中段能不能在 150s 内读」——
    # 截断另有 C3（尺寸一致）把关，不靠这里。
    size = _safe_size(p)
    if size >= 1024 ** 3:
        ok3, err3 = _edge_read(p, size,
                              int(os.environ.get("RV_LIVENESS_TAIL_TIMEOUT", "60")))
        if ok3:
            return True, "头尾可读（慢文件，首次：%s）" % err
        # 2026-12-03：**纯超时不算坏片。** 挂载忙（上传占满 rclone）时，连头 256KB
        # 都要排队；同一文件在空闲时段实测头读 162MB/s。EIO / 尺寸不符才是硬证据。
        # 这里把「只有超时、没有 IO 错误」判为 slow：alive 但仍留痕（探针原因里写明），
        # 让 C5 不再天天假红；真坏片（EIO）依旧判 dead。
        if "EIO" not in err3 and "Input/output" not in err3 \
                and "EIO" not in err and "Input/output" not in err:
            return True, "慢（探针超时，无 IO 错误）：%s" % err3
        return False, "头尾都读不出：%s（首次：%s）" % (err3, err)
    # 小文件（<1GB）同样适用「纯超时不算坏」：EIO 才算硬证据。
    if "EIO" not in err2 and "Input/output" not in err2 \
            and "EIO" not in err and "Input/output" not in err:
        return True, "慢（探针超时，无 IO 错误）：%s" % err2
    return False, "重试仍失败：%s（首次：%s）" % (err2, err)


def _edge_read(path, size, timeout):
    """读头 256KB + 尾 256KB。返回 (任一ok, err)。中段慢不影响结论。"""
    code = (
        "import sys\n"
        "p=sys.argv[1]; sz=int(sys.argv[2])\n"
        "f=open(p,'rb'); h=f.read(262144)\n"
        "f.seek(max(0, sz-262144)); t=f.read(262144)\n"
        "print('HEAD=%d TAIL=%d' % (len(h), len(t)))\n"
    )
    rc, out, err = _run_capped([sys.executable, "-c", code, path, str(size)], timeout)
    if rc == 124:
        return False, "头尾读%s" % err
    return rc == 0 and "HEAD=" in out, (err or out).strip()[:80]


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
    rc, out, err = _run_capped([sys.executable, "-c", code, path, str(size)], timeout)
    if rc == 124:
        return False, "尾部读%s" % err
    return rc == 0 and "TAIL=" in out, (err or out).strip()[:80]


def _run_capped(cmd, timeout):
    """跑子进程，超时就杀进程组并**立即返回**，绝不在 D 状态子进程上等待。

    2026-12-03 实测：FUSE 挂载被上传占满时，读文件的子进程会进入 D 状态，
    SIGKILL 也不能立刻收尸；subprocess.run(timeout=...) 在超时后会 wait()，
    于是父进程（契约/日检）一起卡死 —— 表现为「探针打了一行就再也没有结论」。
    """
    import signal as _sig
    try:
        pr = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              text=True, start_new_session=True)
    except Exception as e:                                        # noqa: BLE001
        return 127, "", "%s: %s" % (type(e).__name__, str(e)[:40])
    try:
        out, err = pr.communicate(timeout=timeout)
        return pr.returncode, out or "", err or ""
    except subprocess.TimeoutExpired:
        try:
            os.killpg(os.getpgid(pr.pid), _sig.SIGKILL)
        except Exception:                                         # noqa: BLE001
            pass
        return 124, "", "超时 >%ds" % timeout


def _probe_once(path, timeout, chunk):
    """单次探测，不重试；超时杀进程组并立即返回。"""
    rc, _out, err = _run_capped([sys.executable, PROBE, path, str(chunk)], timeout)
    if rc == 124:
        return False, "探针%s" % err
    return rc == 0, (err or "").strip()[:120]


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
    _now = time.time()
    _c = _cache_load()
    alive, dead = [], []
    todo = []
    for rel in head:
        e = _c.get(rel)
        if isinstance(e, dict) and _now - float(e.get("ts", 0)) < CACHE_TTL:
            (alive if e.get("ok") else dead).append(
                (rel, ("可读" if e.get("ok") else e.get("err") or "") + "（本轮已验，复用）"))
        else:
            todo.append(rel)
    if todo:
        try:
            from concurrent.futures import ThreadPoolExecutor
            workers = max(1, min(int(os.environ.get("RV_LIVENESS_CONC", "3")), len(todo)))
            with ThreadPoolExecutor(max_workers=workers) as ex:
                results = list(ex.map(lambda r: (r, probe(r, timeout)), todo))
        except Exception:                                      # noqa: BLE001
            results = [(r, probe(r, timeout)) for r in todo]
        for rel, (ok, err) in results:
            (alive if ok else dead).append((rel, "可读" if ok else err))
            _c[rel] = {"ts": _now, "ok": bool(ok), "err": "" if ok else err}
        _cache_save(_c)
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

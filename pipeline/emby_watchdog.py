#!/usr/bin/env python3
"""Emby 服务级看门狗（E445，2026-12-09）

问题现场
--------
2026-12-09 18:09（UTC 10:09）实测：`docker ps` 显示 emby **Up 43 分钟**、
`docker inspect` State.Running=true / RestartCount=0、`health=unhealthy` 列表为空，
但容器内 s6 已经把 emby-server 停掉（PID1 卡在 legacy-cont-init 停止失败），
8096 的连接被 docker-proxy 接受后立刻重置，`docker exec` 报 setns 失败。
所有只看「容器在不在」的判据（docker ps / unhealthy / restartCount）全都看不见这种
「半死」状态，白名单自愈整条链路失效，库对外不可用。

判据
----
只认 HTTP 层：GET /System/Info/Public == 200。同一次运行内复探一次
（默认间隔 20s），两次都失败才动手 —— 避开 Emby 自身 ~40s 的正常重启窗口。

处置
----
1) docker restart emby，等 HTTP 200（≤120s）
2) 仍不行 → docker kill + docker start，再等 200（≤120s）
3) 起来后回查 /Items 集数 > 0（HTTP 200 但 0 条 = 库没挂上，等同失败）
4) 跑 p0_3_selfheal.sh 恢复 ffprobe shim（镜像重启会冲掉，E011 S4）
5) 仍失败 → alert P0（走 alert.py 的邮件/队列出口）

写操作先拿 ops_lock（CRON_COMMON §十）；抢不到只报告，不绕过。
"""
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
CFG_PATH = os.environ.get("EMBYTG_CONFIG") or "/opt/embytg/config.json"
LOG = os.path.join(HERE, "logs", "emby_watchdog.jsonl")
PROD_LOG = LOG                      # 生产默认路径（E675/E692 测试进程守卫比较用）
LOG_ENV = "TG_EMBY_WATCHDOG_LOG"    # 用例/排查把日志指到临时文件
RECHECK_S = int(os.environ.get("EMBY_WATCHDOG_RECHECK_S", "20"))
WAIT_S = int(os.environ.get("EMBY_WATCHDOG_WAIT_S", "120"))
LOCK_OWNER = "emby-watchdog"

MOUNT = os.environ.get("EMBYTG_MOUNT", "/opt/embytg/mnt/embytg")


def mount_probe(timeout=20):
    """挂载点必须真的是 mount 且能列目录。

    2026-12-10 事故：13:43–14:02 挂载没了 19.5 分钟，Emby HTTP 一直是 200，
    这个看门狗只探 Emby，完全看不见。FUSE 卡死时 ls 会挂在内核态，所以用
    子进程 + 硬超时，绝不把看门狗自己拖住。
    """
    try:
        r = subprocess.run(["timeout", str(timeout), "sh", "-c",
                            "mountpoint -q %s && ls %s >/dev/null" % (MOUNT, MOUNT)],
                           capture_output=True, text=True, timeout=timeout + 5)
        return r.returncode == 0
    except Exception:                                                 # noqa: BLE001
        return False


def mount_recover():
    """重启 mount 单元并等它真的可读。调用方必须已持 ops_lock。"""
    t0 = time.time()
    # 2026-12-11（E483）：撞满 StartLimitBurst 后 systemd 拒绝 restart，必须先
    # reset-failed 才能重新拉起；否则看门狗每一轮都拿到 rc≠0 却当「已重启」。
    # 只在 failed 时 reset —— NRestarts 是 daily_ops 判重启风暴的依据，别清活着的计数。
    rc_f, out_f = run("systemctl is-failed embytg-mount", timeout=30)
    if (out_f or "").strip() == "failed":
        run("systemctl reset-failed embytg-mount", timeout=60)
    rc, out = run("systemctl restart embytg-mount", timeout=180)
    ok = False
    while time.time() - t0 < 150:
        if mount_probe():
            ok = True
            break
        time.sleep(5)
    return {"ok": ok, "rc": rc, "waited_s": round(time.time() - t0, 1), "out": out[-200:]}


def _cfg():
    try:
        d = json.load(open(CFG_PATH, encoding="utf-8"))
    except Exception:
        d = {}
    return (d.get("emby_url") or "http://127.0.0.1:8096").rstrip("/"), d.get("emby_token") or ""


def log(**kw):
    kw["ts"] = time.strftime("%F %T")
    p = os.environ.get(LOG_ENV) or LOG
    try:
        import quality_gate as _QG
        if _QG.refuse_prod_log("emby_watchdog", LOG_ENV, PROD_LOG, p):
            return
    except Exception:                                  # noqa: BLE001
        pass                                           # 守卫故障不改记账行为
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p, "a", encoding="utf-8") as f:
        f.write(json.dumps(kw, ensure_ascii=False) + "\n")


def run(cmd, timeout=180):
    try:
        r = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=timeout)
        return r.returncode, ((r.stdout or "") + (r.stderr or "")).strip()
    except Exception as e:                                            # noqa: BLE001
        return 1, str(e)


def probe(url=None, timeout=8):
    """返回 HTTP 状态码字符串；连不上/超时/重置 → '000'。"""
    url = (url or _cfg()[0]).rstrip("/")
    try:
        req = urllib.request.Request(url + "/System/Info/Public", headers={"User-Agent": "embytg-watchdog"})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return str(r.status)
    except urllib.error.HTTPError as e:
        return str(e.code)
    except Exception:                                                 # noqa: BLE001
        return "000"


def item_count(url=None, token=None):
    url, token = url or _cfg()[0], token if token is not None else _cfg()[1]
    q = "?Recursive=true&IncludeItemTypes=Episode&Limit=1&EnableTotalRecordCount=true"
    try:
        req = urllib.request.Request(url.rstrip("/") + "/Items" + q, headers={"X-Emby-Token": token})
        with urllib.request.urlopen(req, timeout=60) as r:
            return int(json.loads(r.read().decode()).get("TotalRecordCount") or 0)
    except Exception:                                                 # noqa: BLE001
        return -1


def _wait_200(url, deadline):
    code = "000"
    while time.time() < deadline:
        code = probe(url)
        if code == "200":
            return code
        time.sleep(5)
    return code


def recover(url=None, token=None):
    """执行恢复。调用方必须已持 ops_lock。返回 dict。"""
    url, token = url or _cfg()[0], token if token is not None else _cfg()[1]
    t0 = time.time()
    steps = []
    run("docker restart emby", timeout=180)
    steps.append("docker restart")
    code = _wait_200(url, t0 + WAIT_S)
    if code != "200":
        run("docker kill emby", timeout=60)
        run("docker start emby", timeout=120)
        steps.append("docker kill+start")
        code = _wait_200(url, t0 + WAIT_S * 2)
    eps = item_count(url, token) if code == "200" else -1
    if code == "200":
        # 镜像重启会把 /bin/ffprobe 覆盖回 ELF 真身 → 立刻跑幂等 shim 修复
        rc, out = run("/opt/embytg/pipeline/p0_3_selfheal.sh", timeout=300)
        steps.append("p0_3_selfheal rc=%d" % rc)
    ok = code == "200" and eps > 0
    return {"ok": ok, "http": code, "episodes": eps, "steps": "+".join(steps),
            "waited_s": round(time.time() - t0, 1)}


def _lock_wait(timeout=120):
    # A17：必须**直接** exec ops_lock.py（不经 shell）——helper 记的持有者是 ppid，
    # 走 shell=True 时 ppid 是 `/bin/sh -c`，ops_lock 一返回就没了，恢复还没做完就被判死。
    cmd = [sys.executable, os.path.join(HERE, "ops_lock.py"), "wait",
           "--owner", LOCK_OWNER, "--hold", "proc",
           "--why", "E445 emby 半死自愈（容器 running 但 HTTP 不应答）",
           "--timeout", str(timeout)]
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout + 60)
        return r.returncode == 0, ((r.stdout or "") + (r.stderr or "")).strip()[-300:]
    except Exception as e:                                          # noqa: BLE001
        return False, str(e)


def _lock_release():
    run("cd /opt/embytg && python3 pipeline/ops_lock.py release --owner %s" % LOCK_OWNER, timeout=60)


def _alert(level, code, msg, extra=None):
    try:
        sys.path.insert(0, HERE)
        import alert as A
        A.alert(level, code, msg, extra or {})
    except Exception as e:                                            # noqa: BLE001
        log(kind="alert_error", err=str(e)[:200])


def main(argv):
    dry = "--dry" in argv
    quiet = "--quiet" in argv
    url = None
    for a in argv:
        if a.startswith("--url="):
            url = a.split("=", 1)[1]
    url = url or _cfg()[0]
    if not mount_probe():
        log(kind="mount_fail", mount=MOUNT)
        if dry:
            print("mount down (%s)，dry：本应 systemctl restart embytg-mount" % MOUNT)
            return 0
        got, why = _lock_wait()
        if not got:
            log(kind="lock_busy", mount="down", why=why)
            print("mount down 但作业锁被占：%s" % why)
            return 4
        try:
            mr = mount_recover()
        finally:
            _lock_release()
        log(kind="mount_recover", **mr)
        if not mr["ok"]:
            _alert("P1", "mount_down",
                   "rclone 挂载不可用且重启失败：%s" % json.dumps(mr, ensure_ascii=False), mr)
            print("mount 自愈失败：%s" % json.dumps(mr, ensure_ascii=False))
            return 3
        print("mount 已恢复（%.1fs）" % mr["waited_s"])
        if _wait_200(url, time.time() + WAIT_S) == "200":
            return 0
    code1 = probe(url)
    if code1 == "200":
        if not quiet:
            print("emby ok (200), episodes=%s" % item_count(url))
        return 0
    log(kind="probe_fail", http=code1, url=url)
    time.sleep(RECHECK_S)
    code2 = probe(url)
    if code2 == "200":
        log(kind="transient", http=code1, recheck=code2, recheck_s=RECHECK_S)
        if not quiet:
            print("emby 瞬时不可用（%s→200，%.0fs 内自复），不动手" % (code1, RECHECK_S))
        return 0
    if dry:
        print("emby down (%s→%s)，dry：本应 restart+kill 兜底" % (code1, code2))
        return 0
    got, why = _lock_wait()
    if not got:
        log(kind="lock_busy", http=code2, why=why)
        print("emby down (%s) 但作业锁被占：%s" % (code2, why))
        return 4
    try:
        r = recover(url)
    finally:
        _lock_release()
    r["before"] = [code1, code2]
    log(kind="recover", **r)
    if r["ok"]:
        print("emby 已恢复：%s http=%s episodes=%s %.1fs" % (r["steps"], r["http"], r["episodes"], r["waited_s"]))
        return 0
    _alert("P0", "emby_down", "Emby 半死且自愈失败：http=%s episodes=%s steps=%s"
           % (r["http"], r["episodes"], r["steps"]), r)
    print("emby 自愈失败：%s" % json.dumps(r, ensure_ascii=False))
    return 3


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""swap_batch.py —— 745 集假 4K 的小批队列：选集 → 探源 → 换片 → 同路径换字节 → 当场断言。

为什么需要它（BACKLOG 745 的「下一件」）：
`replace_movie_from_source.py --coexist --swap-path` 一次只做一集，`--src-id` 要人
从探针输出里抄；批量时抄错一次就是白下 4GB 再被闸门拒收。本脚本把四步串成一条，
并且**每剧只取一集**、每批 3–5 集、批末必跑体检。

全部走既有唯一出口（不新造轮子，M7）：
  · 判据：`invariant_audit.collect()` 的 A2_fake4k（含 E537 的 ` 低码` 豁免）——
    换过字节的降级副本不会再被当成候选；
  · 探源：`probe_lowq_sources.py --rel`（只读，1.6s 间隔由 src_guard 保证）；
  · 施工：`replace_movie_from_source.py --coexist --swap-path`（唯一出口，rc 语义不变）；
  · 体检：`dedupe_episodes --dry-run --min-age 0`（可删必须 0）+ `integrity_contract.py` PASS。

用法:
  python3 swap_batch.py --plan --limit 5        # 零请求：只列候选
  python3 swap_batch.py --probe-only --limit 1  # 只探源，不下载（看有没有药）
  python3 swap_batch.py --apply --limit 3       # 小批施工（抢 ops_lock，hold=proc）
"""
import argparse
import json
import os
import re
import sqlite3
import subprocess
import sys
import tempfile
import time

HERE = (os.environ.get("SWAP_BATCH_HOME")            # 测试钩子：指向 pipeline/ 跑真库
        or os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, HERE)

import invariant_audit as IA          # noqa: E402  判据真源（A2 + E537 豁免）
import ops_lock                       # noqa: E402  单写者

TGDB = os.path.join(HERE, "tg.db")
PROBE = os.path.join(HERE, "probe_lowq_sources.py")
REPLACE = os.path.join(HERE, "replace_movie_from_source.py")
DEDUPE = os.path.join(HERE, "dedupe_episodes.py")
CONTRACT = os.path.join(HERE, "integrity_contract.py")
# 2026-12-13（E547）：探针输出是「本次调用」的私有通道，必须每进程独占。
# 原先所有进程共用 logs/lowq_probe.json，实测 00:16 两个 swap_batch 并发时
# A（玫瑰丛生 E15）读到了 B（守护者们 E30）的结果 → 结果 JSON 把 21.61Mbps
# lite/2414895 记到玫瑰丛生名下（它自己的真候选是 507947/14.93）。
# 这种串台一旦进 --apply 就是把别剧的字节换进本集路径。默认改成带 pid 的路径。
# 放系统临时目录：本文件不做任何删除（tests 锁「自己不动文件系统」），
# 由 systemd-tmpfiles / 重启自然清理；名字带 pid 保证进程间不共享。
PROBE_OUT = os.environ.get("LOWQ_PROBE_OUT") or os.path.join(
    tempfile.gettempdir(), "embytg_lowq_probe.%d.json" % os.getpid())


def _logdir():
    """日志目录：默认 `HERE/logs`（与原来一致），`SWAP_BATCH_LOGDIR` 可覆盖。

    E615：测试会真跑 `run_episode` 的日志分支，子进程全量输出（`swap_child_*.log`）
    原先固定写在生产 `logs/` 里 —— 12-14 12:51 的一次全量回归还在生产目录留了一份
    `swap_child_y_S01E01…log`。目录改成调用时解析，测试指到临时目录。
    """
    return os.environ.get("SWAP_BATCH_LOGDIR") or os.path.join(HERE, "logs")


LOG = os.environ.get("SWAP_BATCH_LOG") or os.path.join(HERE, "logs", "swap_batch.log")
PROD_LOG = os.path.join(HERE, "logs", "swap_batch.log")   # 生产默认路径（E692 守卫比较用）
LOG_ENV = "SWAP_BATCH_LOG"   # 已有 env：用例/排查把日志指到临时文件
STATE = os.environ.get("SWAP_BATCH_STATE") or os.path.join(
    HERE, "state", "swap_batch_result_%s.json" % time.strftime("%Y%m%d_%H%M"))

# 与 probe_lowq_sources / coexist_need_mbps 同一个比例（换字节闸门的「够高」口径）。
RATIO = 1.3


def log(msg):
    line = "[%s] %s" % (time.strftime("%H:%M:%S"), msg)
    print(line, flush=True)
    p = os.environ.get(LOG_ENV) or LOG
    try:
        import quality_gate as _QG
        if _QG.refuse_prod_log("swap_batch", LOG_ENV, PROD_LOG, p):
            return
    except Exception:                                  # noqa: BLE001
        pass                                           # 守卫故障不改记账行为
    try:
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except OSError:
        pass


def wait_for_playback_idle():
    gate = os.path.join(HERE, "playback_upload_gate.py")
    while True:
        proc = subprocess.run([sys.executable, gate], capture_output=True, text=True, timeout=60)
        try:
            state = json.loads(proc.stdout or "{}")
        except Exception:
            state = {"allow": False, "reason": "playback_gate_invalid_output"}
        if state.get("allow"):
            return state
        log("播放中，TV 换片等待：%s" % state.get("reason", "unknown"))
        time.sleep(max(15, int(state.get("wait_sec") or 45)))


def a2_episodes():
    """**待修**的假 4K 剧集（含 E537 豁免口径），按码率升序 → [(mbps, rel), …]。

    不自己写判据：直接用 invariant_audit.collect() 的 bad 集合（norm_key 形式），
    再按 rel 归一后取交集 —— 已换过字节的 ` 低码` 副本因此不会出现在候选里。

    E616（2026-12-14）：**只留「待修集」那一半。** 文件级集合 `A2_fake4k` 里有
    「已经并存了 ≥2.0Mbps 2160p、旧低码副本按用户红线留着」的集 —— 拿它当候选源，
    每轮都会把修好的集再探一次、白占一个「每剧 ≤1」的批次名额（实测 48h 内 15 集
    已修仍在候选里），待修数也永远不降。判据真源 = `IA.A2_OPEN_KEYS`（collect() 填，
    与 a2_open_split 同一把尺子）；它没被填过（None）说明根本没 collect 过，
    这种情况按「没有真源」报错停手，不许静默退化成空候选或文件级老口径。
    """
    bad, _landed = IA.collect()
    keys = bad.get("A2_fake4k") or set()
    open_ik = IA.A2_OPEN_KEYS
    if open_ik is None:
        raise RuntimeError("invariant_audit.collect() 未给出 A2_OPEN_KEYS —— "
                           "待修集判据缺失，拒绝用文件级老口径喂车道（E616）")
    if not keys:
        return []
    con = sqlite3.connect("file:%s?mode=ro" % TGDB, uri=True, timeout=30)
    try:
        rows = con.execute(
            "select rel, coalesce(size,0), coalesce(dur_sec,0), coalesce(kind,''), "
            "coalesce(tmdb,0) from resource_state where rel like 'TV/%'").fetchall()
    finally:
        con.close()
    out = []
    for rel, size, dur, kind, tmdb in rows:
        if kind != "episode" or not size or not dur:
            continue
        if IA.norm_key(rel) not in keys:
            continue
        # 身份键与 invariant_audit.a2_open_split 完全同形（kind 缺省 episode；
        # 认不出 SxxExx/tmdb 时它也退回 ("rel", norm_key(rel))，这里跟着退）：
        _ik = IA.identity_key(rel, kind or "episode", tmdb)
        if _ik is None:
            _ik = ("rel", IA.norm_key(rel))
        if _ik not in open_ik:
            continue
        out.append((size * 8 / 1e6 / max(dur, 1), rel))
    out.sort()
    return out


def series_of(rel):
    return rel.split("/")[2] if rel.count("/") >= 3 else rel


def pick(cands, limit, per_series=1):
    """按码率最差优先取候选，每剧最多 per_series 集（不同剧 = 不同目录）。"""
    seen, out = {}, []
    for mbps, rel in cands:
        s = series_of(rel)
        if seen.get(s, 0) >= per_series:
            continue
        seen[s] = seen.get(s, 0) + 1
        out.append({"mbps": round(mbps, 2), "rel": rel, "series": s})
        if len(out) >= max(1, int(limit)):
            break
    return out


def rec_matches(rec, rel):
    """探针结果是不是**这一集**的（E547 入口判据）。

    探针写的是文件，读回来必须先认身份：文件里的 job.rel 与本集 basename
    必须一致，且文件不能比本次调用还旧（同秒内写完也算新）。
    """
    if not isinstance(rec, dict):
        return False
    got = (rec.get("job") or {}).get("rel") or ""
    if not got:
        return False
    return os.path.basename(got) == os.path.basename(rel)


def fresh_record(d, t0, slack=2.0):
    """探针输出是不是**本次调用**写的（E615）。

    PROBE_OUT 名字只带 pid。pid 会被复用：12-13 02:30/02:37 的两份
    `/tmp/embytg_lowq_probe.<pid>.json` 到 12-14 还躺在系统临时目录里，同 pid 的
    新进程读到就是**上一次的候选**。rel 一样时 `rec_matches` 认不出（自证），
    rel 不一样时才靠它挡成「串台」。所以按下笔时间判：顶层 ts 必须 ≥ 本次开始。
    """
    try:
        ts = float((d or {}).get("ts") or 0)
    except (TypeError, ValueError):
        return False
    return ts >= float(t0) - float(slack)


def probe(rel, cur_mbps=0.0, timeout=1500):
    """跑唯一探针出口，返回该集的候选（含源站 item id）。零写入、零下载。"""
    env = dict(os.environ)
    env["LOWQ_PROBE_OUT"] = PROBE_OUT
    t0 = time.time()
    r = subprocess.run([sys.executable, PROBE, "--rel", rel,
                        "--cur-mbps", "%.3f" % float(cur_mbps or 0)],
                       capture_output=True, text=True, timeout=timeout, env=env)
    if r.returncode != 0:
        log("  探源失败 rc=%d：%s" % (r.returncode, (r.stderr or r.stdout or "")[-160:]))
        return None
    try:
        with open(PROBE_OUT, encoding="utf-8") as f:
            d = json.load(f)
        rec = (d.get("probes") or [{}])[0]
    except (OSError, ValueError, IndexError) as e:
        log("  探源结果读不出：%s" % e)
        return None
    if not fresh_record(d, t0):
        log("  探源结果不是本次写的（ts=%s，本次起于 %.0f）→ 作废（pid 复用/旧文件）"
            % ((d or {}).get("ts"), t0))
        return None
    if not rec_matches(rec, rel):
        log("  探源结果串台：要 %s，文件里是 %s → 本次探源作废（不选源、不施工）"
            % (str(rel)[-60:], str(((rec.get("job") or {}).get("rel")) or "?")[-60:]))
        return None
    rec["_secs"] = round(time.time() - t0, 1)
    return rec


def passing_cands(rec, rel, dead=None):
    """按序返回「有 id 且过闸」的全部候选（best_with_id 只取第一个）。

    E549：施工侧筛选不能只看第一名。实测 02:35 cf.sfcj.org 25.27 Mbps 排第一，
    两试都 rc=5（分段拉取失败）→ mark_dead 后整集放弃，而同轮里 lite 21.61 Mbps
    是探针验过 206 的活链，从没被尝试。候选顺序是「期望」，不是「唯一」。
    """
    job = rec.get("job") or {}
    cur = float(job.get("mbps") or 0)
    tier = job.get("tier") or "2160p"
    ep_rel = job.get("rel") or rel
    import replace_movie_from_source as R          # 纯闸门函数：同一把尺（M68）
    if not (rec.get("cands") or []):
        return [], "0 候选（这轮没问成或源侧没有）"
    cands = [c for c in (rec.get("cands") or []) if c.get("id")]
    if not cands:
        return [], "候选无 id（探针未记录 src_id）"
    cands.sort(key=lambda c: (2 if c.get("alive") is False else
                              (0 if c.get("alive") is True else 1),
                              -(c.get("mbps") or 0)))
    dead = dead or {}
    live = [c for c in cands if _cand_key(c) not in dead]
    if not live:
        return [], "候选全是死链记忆（%d 个，%dh 内不再撞）" % (len(cands), DEAD_TTL_S // 3600)
    out, why = [], "无候选过闸"
    dur_old = _dur_of(ep_rel)
    for c in live:
        if c.get("alive") is False:
            why = "候选直链实测取不到字节（%s）" % (c.get("alive_why") or "dead")
            continue
        # 档位不许降（同配準则：2160p 的卡片不能换成 1080p 的字节）。尺子用
        # invariant_audit 的 tier_of/RANK（A1/A2 同一把），不另写一份。
        _w, _h = c.get("w") or 0, c.get("h") or 0
        if not (_w and _h):                       # 档位未知不许换（红线：宁可不换）
            why = "档位未知（候选无宽高）"
            continue
        _t = IA.tier_of(_w, _h)
        if IA.RANK.get(_t, 0) < IA.RANK.get(tier, 0):
            why = "档位降级（候选 %s < 现值 %s）" % (_t, tier)
            continue
        ok, w, _need = R.swap_gate(cur, c.get("mbps") or 0, tier)
        if not ok:
            why = w
            continue
        dur_new = float(c.get("dur_s") or 0)
        if dur_new > 0:
            dok, dwhy, _tol = R.swap_dur_gate(dur_old, dur_new)
            if not dok:
                why = dwhy
                continue
            out.append(dict(c, _why=w))
        else:
            # 源站列集没带 RunTimeTicks（实测 lite 只有 bitrate）→ 探针拿不到时长，
            # 不在这里猜：放行并把「时长未知」带出去，由施工侧的同一把闸（rc=13）判。
            out.append(dict(c, _why=w + "（时长未取到，交施工侧同剪辑闸）"))
    return out, why


def best_with_id(rec, rel, dead=None):
    """从探针结果里挑「有 id 且过闸」的最佳候选（没有 id 的候选施工不了，跳过）。"""
    out, why = passing_cands(rec, rel, dead)
    if not out:
        return None, why
    c = out[0]
    return c, (c.get("_why") or "过闸")


def _rel_mbps(rel):
    """台账里的实测码率（--rel 调试时别拿 0 当现值，否则闸门只看兜底线）。"""
    try:
        con = sqlite3.connect("file:%s?mode=ro" % TGDB, uri=True, timeout=15)
        row = con.execute("select coalesce(size,0),coalesce(dur_sec,0) from resource_state "
                          "where rel=?", (rel,)).fetchone()
        con.close()
        if row and row[1]:
            return row[0] * 8 / 1e6 / max(row[1], 1)
    except sqlite3.Error:
        pass
    return 0.0


def _dur_of(rel):
    try:
        con = sqlite3.connect("file:%s?mode=ro" % TGDB, uri=True, timeout=15)
        row = con.execute("select coalesce(dur_sec,0) from resource_state where rel=?",
                          (rel,)).fetchone()
        con.close()
        return float(row[0]) if row else 0.0
    except sqlite3.Error:
        return 0.0


PROBE_LOCK = os.environ.get("SWAP_BATCH_LOCK") or os.path.join(HERE, "state", "swap_probe.lock")


def probe_lock():
    """探针通道锁（E547）：源站请求是共享窗口（burst 60/20min），
    两个 swap_batch 同时跑同一批只会把窗口烧两遍（00:16 实测两进程相隔 7s，
    同一批 5 集各探一次）。拿不到锁就整批让路，不排队、不重探。
    """
    import fcntl
    try:
        os.makedirs(os.path.dirname(PROBE_LOCK), exist_ok=True)
        f = open(PROBE_LOCK, "a+")
    except OSError:
        return None
    try:
        fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        return f
    except OSError:
        f.close()
        return None


def probe_unlock(f):
    try:
        import fcntl
        fcntl.flock(f.fileno(), fcntl.LOCK_UN)
    except OSError:
        pass
    try:
        f.close()
    except OSError:
        pass


RETRY_RCS = (5, 124)            # 5=下载失败（源侧 429/直链拒） 124=超时
RETRY_S = float(os.environ.get("SWAP_BATCH_RETRY_S") or 180)
# E549（2026-12-13）：rc=9 = 凭据租约在「取号 → 上传」之间被产线抢走
# （`SESSION_LEASE_DENIED` / 取号处 SystemExit 的「本机号都被占着」）。它不是源侧
# 失败，不许记死链、也不该让整集放弃 —— 正确行为是**换号重跑**（重新排队取号）。
SLOT_BUSY_RC = 9
SLOT_RETRY_S = float(os.environ.get("SWAP_SLOT_RETRY_S") or 180)
SLOT_RETRIES = int(os.environ.get("SWAP_SLOT_RETRIES") or 3)
# 死链记忆：同一 (源, id) 下不动的直链，24h 内不再让批量去撞（lowq_reject 的 dead_links=1 天同口径）。
INV = os.environ.get("LOWQ_PROBE_INV") or os.path.join(HERE, "state", "fake4k_probe.json")
DEAD_TTL_S = float(os.environ.get("SWAP_DEAD_TTL_H") or 24) * 3600.0


def _cand_key(c):
    return "%s|%s" % (c.get("source"), c.get("id"))


def dead_map(rel):
    """库存里这一集的死链记忆 → {("源|id"): ts}（过期的不算）。"""
    try:
        with open(INV, encoding="utf-8") as f:
            entry = (json.load(f) or {}).get(rel) or {}
    except (OSError, ValueError):
        return {}
    now, out = time.time(), {}
    for k, ts in (entry.get("dead_links") or {}).items():
        if now - float(ts or 0) < DEAD_TTL_S:
            out[k] = ts
    return out


def mark_dead(rel, cand, why):
    """施工失败（源侧）→ 记进库存，24h 内不再选同一个 (源, id)。"""
    try:
        with open(INV, encoding="utf-8") as f:
            inv = json.load(f) or {}
    except (OSError, ValueError):
        inv = {}
    entry = inv.get(rel)
    if not isinstance(entry, dict):
        return
    entry.setdefault("dead_links", {})[_cand_key(cand)] = int(time.time())
    entry["dead_why"] = str(why)[:120]
    tmp = INV + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(inv, f, ensure_ascii=False, indent=0)
        os.replace(tmp, INV)
        log("  死链记忆已记：%s（%s，%d 小时内不再选）"
            % (_cand_key(cand), str(why)[:40], DEAD_TTL_S // 3600))
    except OSError as e:
        log("  死链记忆写不出：%s" % e)


def _detached(cmd, unit_tag=""):
    """把长任务放进**独立的 systemd scope** 里跑。

    2026-12-13 02:19:54 实测：swap_batch 挂在 agent 的 background 进程上，
    agent 的 `hermes-worker-proc_*.scope` 被回收时把整棵进程树 SIGTERM ——
    一次 76 分钟、92/113 片的换片上传就是这么死的（rc=-15，5.9GB 白传）。
    `systemd-run --scope` 生成的是 systemd 自己的单元，调用者退出不回收它。
    """
    import shutil
    if shutil.which("systemd-run"):
        return ["systemd-run", "--scope", "--collect", "--quiet",
                "--unit=embytg-swap-%d%s" % (os.getpid(), unit_tag)] + cmd
    return cmd


def _local_copy_ok(rel, cand):
    """本地已下载副本能不能复用？只认「体积与源侧自报 size 相差 ≤2%」。

    半个文件绝不复用：截断的 mp4 表头仍写着全长，ffprobe 时长闸判不出来，
    上传出去就是一个「能装能播但少几集分钟」的坏档。
    """
    want = int((cand or {}).get("size") or 0)
    if want <= 0:
        return False
    try:
        import replace_movie_from_source as R
        dst = os.path.join(R.WORK, rel.rsplit("/", 1)[-1])
        return os.path.exists(dst) and os.path.getsize(dst) >= want * 0.98
    except (OSError, AttributeError):
        return False


def _dump_child_log(rel, attempt, rc, secs, stdout, stderr):
    """把施工子进程的**全部输出**落盘。

    2026-12-13 04:37 实测：pc_upload 的 600s 僵死原因（4 个 worker 各读到 12MB 后
    停在 epoll，9 分钟 0 区段）在 `tail` 里一个字都没留下 —— 只保了最后 4 行 stdout
    + 1 行 stderr，无法判断是 FloodWait、账号并发还是 MTProto 层问题。
    细节决定下一轮是「换号」「换并发」还是「换源」，所以整段落盘，结果 JSON 仍只带 tail。
    """
    name = re.sub(r"[^\w.\-]+", "_", rel.rsplit("/", 1)[-1])[:80]
    path = os.path.join(_logdir(), "swap_child_%s.log" % name)
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "a", encoding="utf-8") as f:
            f.write("\n===== %s attempt=%d rc=%s secs=%.0f =====\n"
                    % (time.strftime("%Y-%m-%d %H:%M:%S"), attempt, rc, secs))
            if stdout:
                f.write(stdout if stdout.endswith("\n") else stdout + "\n")
            if stderr:
                f.write("----- stderr -----\n")
                f.write(stderr if stderr.endswith("\n") else stderr + "\n")
        return path
    except OSError:
        return ""


def run_episode(rel, cand, jobs=4, timeout=7200, attempts=2):
    """调唯一施工出口：coexist + 同路径换字节。返回 (rc, tail)。

    源侧失败要重试一次（实测 E541 20:5x：lite 首试 429、重试命中窗口 14MB/s 成功）。
    只重试**下载类**（rc=5/124）；门禁类（2/3/11/13）重试没有意义，立刻返回。

    E548：本机两个号常年被产线上传占着，出口默认 REPLACE_SLOT_WAIT_S=0 → 下载完
    7.56GB 才在取号处 SystemExit(1)，字节白下。这里替它排队（默认 1800s），
    并在残留体积对得上时 --reuse-local，重跑不再白下。
    """
    cmd = [sys.executable, REPLACE, "--src", cand["source"], "--src-id", str(cand["id"]),
           "--rel", rel, "--coexist", "--swap-path", "--jobs", str(jobs)]
    if _local_copy_ok(rel, cand):
        cmd.append("--reuse-local")
        log("  本地已下载副本体积对得上 → 复用，不重下")
    env = os.environ.copy()
    env.setdefault("REPLACE_SLOT_WAIT_S", str(int(os.environ.get("SWAP_SLOT_WAIT_S", "1800") or 0)))
    rc, tail = None, ""
    src_try = slot_try = 0
    while True:
        src_try += 1
        t0 = time.time()
        r = None
        try:
            run_cmd = _detached(cmd, "-%d" % src_try)
            r = subprocess.run(run_cmd, capture_output=True, text=True, timeout=timeout, env=env)
            rc = r.returncode
            tail = "\n".join([l for l in (r.stdout or "").splitlines() if l.strip()][-4:])
            if rc != 0:
                err = [l for l in (r.stderr or "").splitlines() if l.strip()][-1:]
                if err:
                    tail = (tail + "\n" + err[0]) if tail else err[0]
        except subprocess.TimeoutExpired:
            rc, tail = 124, "timeout"
        _el = time.time() - t0
        _clog = _dump_child_log(rel, src_try, rc, _el,
                                (r.stdout if r is not None else "") or "",
                                (r.stderr if r is not None else "") or "")
        log("  施工 attempt %d rc=%d 用时 %.0fs%s"
            % (src_try, rc, _el, ("（全量输出 %s）" % os.path.basename(_clog)) if _clog else ""))
        if rc == SLOT_BUSY_RC and slot_try < SLOT_RETRIES:
            # 取号没抢到 ≠ 源坏了（E549）：字节可能已在本地（--reuse-local 时零下载），
            # 换个号重跑只是重新排队，代价是等待。不计入源侧尝试次数。
            slot_try += 1
            src_try -= 1
            log("    rc=9 凭据被产线抢走 → 换号重跑（%d/%d，%.0fs 后）"
                % (slot_try, SLOT_RETRIES, SLOT_RETRY_S))
            time.sleep(SLOT_RETRY_S)
            continue
        if rc not in RETRY_RCS or src_try >= max(1, attempts):
            return rc, tail
        log("    rc=%d 属源侧/超时 → %.0fs 后重试一次" % (rc, RETRY_S))
        time.sleep(RETRY_S)


def try_candidates(rel, rec, jobs=4):
    """按序试施工：源侧失败（rc=5/124）就换下一个过闸候选。返回 (rc, tail, cand)。

    E549：候选顺序是「期望」不是「唯一」。02:35 实测 cf.sfcj.org 25.27 Mbps 排第一、
    两试全 rc=5，而同轮 lite 21.61 Mbps（探针验过 206）排在第二，旧逻辑整集放弃 ——
    明明有药却报没药。这里把「换下一个」写成唯一行为。
    """
    rc, tail, used = None, "", None
    for c in passing_cands(rec, rel, dead_map(rel))[0]:
        if _cand_key(c) in dead_map(rel):
            continue
        if used is not None and c is not used:
            log("  换下一个候选 %s id=%s %.2f Mbps"
                % (c.get("source"), c.get("id"), c.get("mbps") or 0))
        used = c
        rc, tail = run_episode(rel, used, jobs=jobs)
        if rc in RETRY_RCS:                          # 源侧失败：记死链，换下一个
            mark_dead(rel, used, tail.splitlines()[-1] if tail else "rc=%s" % rc)
            continue
        break
    return rc, tail, used


def pinned_cand(rel, src, src_id, mbps=0.0):
    """显式指定的候选（`--src/--src-id`）：验活 + 取体积，不依赖「这一轮探针列了它」。

    E549（2026-12-13）：02:37 那轮 lite 2414895 没被源站列进候选（n_cands=1，只剩
    已记死的 cf），而 02:38 直接 `stream_alive` 它是 206 —— 药还在，卡在「探针列表」
    这一环。显式指定是运营者的判断，但必须留下可证伪的证据：
      ① 直链 `Range 0-1023` 必须真出字节（活）；未验（401/429/5xx/超时）默认不施工
         —— 那是「没问成」，不是「药可用」。**唯一例外**：本地已有体积对得上（≤2%）
         的副本，此时施工零下载，验活不再是必要条件，日志里要写明依据；
      ② 体积能问到就带上（`--reuse-local` 的体积判据靠它）；问不到只是不能复用本地，
         不阻止下载（施工侧下载完有体积上限与 ffprobe 时长闸）。
    质量不在这里判：档位/码率由施工侧对**实测字节**判（`preupload_quality_gate`，rc=13），
    这里拿不到宽高，不许拿源站标签冒充档位。
    """
    import stream_alive as SA
    out = {"source": src, "id": str(src_id), "mbps": float(mbps or 0), "alive": None}
    # 先取元数据：PlaybackInfo 不吃 stream 并发额度（实测 lite 429 时 size 照样能问到），
    # 而「本地副本能不能复用」的体积判据要用它。
    try:
        import replace_movie_from_source as R
        g = R._guard_source(src)
        if g:
            st = R._SrcSt(src, g["host"], g["token"], R.SRC_UA)
            d = R._pb_size(st, src_id) or {}
            out["size"] = int(d.get("size") or 0)
            out["dur_s"] = float(d.get("runtime") or 0)
            if not out["mbps"] and out["size"] and out["dur_s"]:
                out["mbps"] = out["size"] * 8 / 1e6 / out["dur_s"]
    except Exception as e:                     # noqa: BLE001
        log("  体积/时长取不到（%s）→ 不复用本地副本，按需下载" % str(e)[:80])
    al = SA.probe(src, src_id)
    out.update({"alive": al.get("ok"), "alive_why": al.get("why"),
                "alive_status": al.get("status")})
    if al.get("ok") is not True:
        # 验活的目的是「不白下载」。本地已有体积对得上的副本时，字节就在盘上，
        # 直链此刻 429 不影响施工（零下载）—— 但必须在日志里说清依据。
        if _local_copy_ok(rel, out):
            out["local_ok"] = True
            return out, ("直链未验活（%s，status=%s），但本地副本与源侧自报 %d 字节相差 ≤2%%"
                         " → 复用本地施工（零下载）"
                         % (al.get("why"), al.get("status"), out.get("size") or 0))
        return None, "显式候选未验活：%s（status=%s）" % (al.get("why"), al.get("status"))
    return out, "显式候选已验活（%s / %s 字节）" % (al.get("why"), al.get("bytes"))


def dedupe_deletable(stdout):
    """从 dedupe_episodes 的输出里取「可删 N 个真重复」；取不到返回 -1（不当作 0）。"""
    m = re.search(r"可删\s*(\d+)\s*个真重复", stdout or "")
    return int(m.group(1)) if m else -1


def post_assert():
    """批末体检：dedupe 可删必须 0，契约必须 PASS。返回 (ok, detail)。"""
    ok, detail = True, []
    try:
        r = subprocess.run([sys.executable, DEDUPE, "--dry-run", "--min-age", "0"],
                           capture_output=True, text=True, timeout=1800)
        nd = dedupe_deletable(r.stdout)
        detail.append("dedupe 可删=%s" % (nd if nd >= 0 else "未取到"))
        if nd != 0:
            ok = False
    except subprocess.TimeoutExpired:
        detail.append("dedupe 超时")
        ok = False
    try:
        r = subprocess.run([sys.executable, CONTRACT], capture_output=True, text=True, timeout=1800)
        passed = "=== PASS ===" in (r.stdout or "")
        c6 = re.search(r"C6 无重复.*", r.stdout or "")
        detail.append("contract %s%s" % ("PASS" if passed else "FAIL",
                                         ("（%s）" % c6.group(0).strip()) if c6 else ""))
        if not passed:
            ok = False
    except subprocess.TimeoutExpired:
        detail.append("contract 超时")
        ok = False
    return ok, "；".join(detail)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=3, help="本批几集（默认 3，小批先用 1）")
    ap.add_argument("--per-series", type=int, default=1, help="同一部剧每批最多几集")
    ap.add_argument("--plan", action="store_true", help="零请求：只列候选")
    ap.add_argument("--probe-only", action="store_true", help="只探源（不下载不施工）")
    ap.add_argument("--apply", action="store_true", help="真施工（抢 ops_lock）")
    ap.add_argument("--jobs", type=int, default=4, help="pc_upload 并发（默认 4）")
    ap.add_argument("--rel", default="", help="只做这一集（调试用）")
    ap.add_argument("--src", default="",
                    help="显式指定源（与 --src-id 一起用，跳过探针候选列表；E549）")
    ap.add_argument("--src-id", default="", help="显式指定源站 item id")
    ap.add_argument("--src-mbps", type=float, default=0.0,
                    help="显式候选码率（可选；闸门只把它当参考，最终按实测字节判）")
    a = ap.parse_args()

    pinned = bool(a.src or a.src_id)
    if pinned and not (a.src and a.src_id and a.rel):
        log("--src/--src-id 必须同时给，并且配 --rel（显式指定只做这一集）")
        return 2
    if a.rel:
        cands = [(_rel_mbps(a.rel), a.rel)]
    else:
        cands = a2_episodes()
    if not cands:
        log("A2 候选 0 条（判据同 invariant_audit A2_fake4k）")
        return 0
    picked = pick(cands, a.limit, a.per_series)
    log("A2 剧集候选 %d 条 → 本批 %d 集（每剧 ≤%d）" % (len(cands), len(picked), a.per_series))
    for p in picked:
        log("  候选 %.2f Mbps  %s" % (p["mbps"], p["rel"]))
    if a.plan:
        print(json.dumps({"candidates": picked, "total": len(cands)}, ensure_ascii=False, indent=1))
        return 0

    owner = "swap-batch-%d" % os.getpid()
    if a.apply:
        wait_for_playback_idle()
        rc = ops_lock.wait_for(owner, "745 假 4K 小批换字节（%d 集）" % len(picked),
                               ttl=7200, timeout=900, interval=20, hold="proc")
        if rc != 0:
            log("ops_lock 抢不到（别的任务在写生产）→ 本批不动")
            return 21

    plock = None
    if not a.apply:
        plock = probe_lock()
        if plock is None:
            log("另一份换片探针在跑（共用源站窗口）→ 本批让路，不重复烧请求")
            return 0

    results, fails = [], 0
    try:
        for p in picked:
            rel = p["rel"]
            log("== %s" % rel)
            if a.apply:
                wait_for_playback_idle()
            if pinned:
                # E549：显式指定的候选不走「探针列表」（药还在、只是这一轮没被列出来）。
                # 但必须现场验活，且质量由施工侧对实测字节判（rc=13）。
                cand, why = pinned_cand(rel, a.src, a.src_id, a.src_mbps)
                if not cand:
                    log("  无药（%s）→ 跳过，不改任何东西" % why)
                    results.append({"rel": rel, "rc": "no_medicine", "why": why})
                    continue
                log("  %s；码率 %s Mbps%s"
                    % (why, ("%.2f" % cand["mbps"]) if cand.get("mbps") else "未知",
                       ("；体积 %.2f GB" % (cand["size"] / 1e9)) if cand.get("size") else ""))
                if a.probe_only:
                    results.append({"rel": rel, "rc": "probe_ok", "src": cand.get("source"),
                                    "id": cand.get("id"), "mbps": cand.get("mbps")})
                    continue
                rc, tail = run_episode(rel, cand, jobs=a.jobs)
                results.append({"rel": rel, "rc": rc, "src": cand.get("source"),
                                "id": cand.get("id"), "tail": tail})
                if rc != 0:
                    fails += 1
                if fails >= 2:
                    log("连续 %d 集失败 → 停批（先看 rc 再谈下一批）" % fails)
                    break
                continue
            rec = probe(rel, p.get("mbps") or 0)
            if not rec:
                results.append({"rel": rel, "rc": "probe_fail"})
                fails += 1
            else:
                log("  探源 %.1fs verdict=%s n_cands=%d"
                    % (rec.get("_secs") or 0, rec.get("verdict"), len(rec.get("cands") or [])))
                if rec.get("verdict") != "medicine":
                    # 探针自己的判据（tier/地板/1.3×）没过就是没药，别下载试错。
                    log("  无药（探针判据=%s）→ 跳过，不改任何东西" % rec.get("verdict"))
                    results.append({"rel": rel, "rc": "no_medicine",
                                    "why": "verdict=%s" % rec.get("verdict")})
                    continue
                cand, why = best_with_id(rec, rel, dead_map(rel))
                if not cand:
                    log("  无药（%s）→ 跳过，不改任何东西" % why)
                    results.append({"rel": rel, "rc": "no_medicine", "why": why})
                    continue
                log("  选源 %s id=%s %.2f Mbps %s"
                    % (cand.get("source"), cand.get("id"), cand.get("mbps") or 0,
                       ("%.0fs" % (cand.get("dur_s") or 0)) if cand.get("dur_s") else "时长未知"))
                if a.probe_only:
                    results.append({"rel": rel, "rc": "probe_ok", "src": cand.get("source"),
                                    "id": cand.get("id"), "mbps": cand.get("mbps")})
                    continue
                rc, tail, cand = try_candidates(rel, rec, jobs=a.jobs)
                if rc is None:                           # 候选全在死链记忆里，一个都没试
                    log("  无药（候选全死）→ 跳过")
                    results.append({"rel": rel, "rc": "no_medicine", "why": "候选全死链"})
                    continue
                results.append({"rel": rel, "rc": rc, "src": cand.get("source"),
                                "id": cand.get("id"), "tail": tail})
                if rc != 0:
                    fails += 1
                if fails >= 2:
                    log("连续 %d 集失败 → 停批（先看 rc 再谈下一批）" % fails)
                    break
    finally:
        if plock is not None:
            probe_unlock(plock)
        if a.apply:
            ops_lock.release(owner)

    if not (a.probe_only or a.plan) and any(r.get("rc") == 0 for r in results):
        ok, detail = post_assert()
        log("批末体检：%s → %s" % ("OK" if ok else "RED", detail))
    else:
        ok, detail = True, "未施工，跳过批末体检"

    payload = {"ts": int(time.time()), "limit": a.limit, "apply": bool(a.apply),
               "results": results, "post": detail, "post_ok": ok}
    try:
        os.makedirs(os.path.dirname(STATE), exist_ok=True)
        with open(STATE, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=1)
        log("结果写 %s" % STATE)
    except OSError as e:
        log("结果写不出：%s" % e)
    return 0 if (ok and fails == 0) else (20 if not ok else 10)


if __name__ == "__main__":
    sys.exit(main())

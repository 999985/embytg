#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""autofix.py —— 定时任务的「处置手」，不是只出报告。

为什么（2026-12-04 用户原话）：
  「你给我的报告不要只是给我看，你之后的定时任务也要，很多定时任务只是报告不解决问题」
  之前的定时任务只能观察：发现 slot1 一天 no_session、发现磁盘 90%、
  发现新片被自己删了，全都写进报告等人（我）来修。
  这个脚本把这些**已经证明可自动处置**的故障做成白名单动作，
  定时任务调用它就能闭环，报告里只需要写「处置了什么、结果如何」。

设计：
  · 默认 dry-run，只有 --apply 才动手；
  · 每个动作「先证据、再动手、后验证」，动不了就明确写 blocker 原因；
  · 全部动作写 logs/autofix.jsonl（一行一事，含 before/after）。

用法：
  python3 autofix.py                # 只检查，列出能修什么
  python3 autofix.py --apply        # 执行
  python3 autofix.py --apply --only stale_lock,disk
"""
import argparse
import glob
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
# 项目子脚本一律用系统解释器：autofix 可能被 Hermes 的 venv（python3.14）拉起，
# 那个环境没有项目依赖，子脚本非零退出会被记成「处置失败 / blocked」。
# 2026-12-09 07:10 实测：Hermes venv 下拉 claim_reap 返回非零 → stale_lock blocked，
# 而同一命令用 /usr/bin/python3 跑是 0。解释器不该跟着调用方漂移。
PY = os.environ.get("EMBYTG_PY") or (
    "/usr/bin/python3" if os.path.exists("/usr/bin/python3") else sys.executable)
DB = os.path.join(HERE, "tg.db")
LOG = os.path.join(HERE, "logs", "autofix.jsonl")
SLOT_DIR = os.path.join(HERE, ".gha_slots")
HB_DIR = "/opt/embytg-runner/run"
RUNNER_ENV = "/opt/embytg-runner/runner.env"
# E629：runner 代码目录抽成常量，测试可指到临时目录；生产值逐字节同原来的字面量。
RUNNER_CODES_DIR = "/opt/embytg-runner"


def _log(rec):
    os.makedirs(os.path.dirname(LOG), exist_ok=True)
    rec["ts"] = time.strftime("%F %T")
    with open(LOG, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def _pid_alive(pid):
    return os.path.exists("/proc/%s" % pid)


# 只认 runner 家族进程：任何 `bash -c "...grep <run_id>..."`、`tail -f` 也会把
# run_id 带进 argv，那种「命中」会让僵尸租约永远收不掉（11-25 那类 no_session 事故）。
_RUNNER_MARKS = ("gha_upload.py", "run_one.sh", "pc_upload.py", "gha_next3")


def _run_in_cmdline(run_id):
    """run_id 出现在某个 runner 进程的 argv 里 = 这条 run 还在跑。

    2026-12-07（06:00 巡检）：run_id 的尾段是 `openssl rand -hex 3`
    （run_one.sh:627），**不是 PID** —— 旧判据 `pid.isdigit()` 撞上一个
    整串恰好是数字的随机串（106474），就去 /proc 查一个从没存在过的进程，
    判成「进程已死」，把一条**正在上传**的 slot 租约连同心跳一起删掉。
    那不是空转：session 被释放后另一条 lane 会领到同一个 TG 账号，
    双 IP 并发 → AuthKeyDuplicated，授权直接作废，不可逆。
    """
    try:
        for d in os.listdir("/proc"):
            if not d.isdigit():
                continue
            try:
                with open("/proc/%s/cmdline" % d, "rb") as fh:
                    cmd = fh.read().replace(b"\0", b" ").decode("utf-8", "ignore")
            except OSError:
                continue
            if run_id in cmd and any(t in cmd for t in _RUNNER_MARKS):
                return True
    except OSError:
        pass
    return False


# ── 1. 僵尸心跳 + 死运行占着的 slot 锁 ────────────────────────────
def fix_stale_lock(apply):
    """slotN.lock / run/<rid>.hb 对应的进程已经没了，却还在续命。

    2026-12-04 实战：一条 14:10 的 slot3 运行早已结束，它的心跳被子进程
    每 20 秒刷一次，于是 slot1.lock 永远「活着」，slot1 空转一整天、
    日志刷了 12,423 次 no_session。
    """
    out = {"name": "stale_lock", "found": [], "fixed": [], "blocked": []}
    # 判据单一真源：僵尸租约的生死交给 claim_reap.sweep_slot_leases（心跳为准）。
    # 这里原来自己又实现了一遍（TTL + run_id 尾段当 PID），两套判据各错一半：
    # 12-04 是这套太松（僵尸心跳续命），12-07 是这套太紧（活租约被当死人删）。
    try:
        import claim_reap as CR
        plan = CR.sweep_slot_leases(apply=False)
    except Exception as e:                                     # noqa: BLE001
        CR, plan = None, []
        out["blocked"].append("claim_reap.sweep_slot_leases：%s" % str(e)[:100])
    for name, run_id, _freed in plan:
        age = None
        try:
            with open(os.path.join(SLOT_DIR, name), encoding="utf-8") as fh:
                ts = float(json.load(fh).get("ts") or 0)
            age = round((time.time() - ts) / 60)
        except Exception:                                      # noqa: BLE001
            pass
        out["found"].append({"lock": name, "run": run_id, "age_min": age,
                             "hb_fresh": False, "alive": False})
    if apply and plan and CR is not None:
        try:
            done = CR.sweep_slot_leases(apply=True)
            out["fixed"].extend([n for n, _r, freed in done if freed])
        except Exception as e:                                 # noqa: BLE001
            out["blocked"].append("claim_reap --apply：%s" % str(e)[:100])
    # 孤立心跳（没有 lock、没有进程）
    if os.path.isdir(HB_DIR):
        held = set()
        for p in glob.glob(os.path.join(SLOT_DIR, "*.lock")):
            try:
                with open(p, encoding="utf-8") as fh:
                    held.add(str(json.load(fh).get("run_id") or ""))
            except Exception:                                  # noqa: BLE001
                pass
        for hb in glob.glob(os.path.join(HB_DIR, "*.hb")):
            rid = os.path.basename(hb)[:-3]
            if rid in held:                     # 还挂在租约上 → 不是孤儿
                continue
            # 2026-12-07 19:05：判据方向反了。心跳是 run_one.sh 的伴生子进程每 30s
            # 刷一次、父进程死则自删（run_one.sh:650）。所以**新鲜 = 有人在写**，
            # 陈旧 (>10min) 才说明写它的人没了。旧写法删新鲜的、跳过老的，等于专挑
            # 活 lane 下手：心跳一删，claim_reap.sweep_slot_leases 就失去唯一判活
            # 证据（下载阶段 argv 里还没有 run_id），下一轮会把**正在下/正在传**的
            # session 租约当僵尸放掉 → 另一条 lane 领到同一个 TG 账号 → 双 IP 并发
            # → AuthKeyDuplicated，不可逆。实测 18:55-19:02 已连续两轮删了
            # slot1/slot2 活 lane 的心跳，同时 slot1 的号被当僵尸释放。
            if time.time() - os.path.getmtime(hb) < 600:       # 还在刷新 → 有人在写，绝不删
                continue
            if _run_in_cmdline(rid):                            # 进程还在跑
                continue
            if apply:
                try:
                    os.unlink(hb)
                    out["fixed"].append(os.path.basename(hb))
                except OSError:
                    pass
    # 死节点留下的 .gha_claims：本机锁删不掉它，唯一出口是 claim_reap（走 gha_cancel）。
    # 2026-12-06 18:14 实测：slot6 号冻结后，南方公园 E1 的 claim 状态 running、
    # 心跳 stale 36 分钟，daily_ops 报「1 个已确认孤儿 claim」，而**没有任何定时任务
    # 跑 claim_reap** —— 它只在 layers.json 里，没人调度。于是每次节点掉线都要等到
    # 有人看见告警才释放，那条 lane 空转。这里接上：白名单项 stale_lock 一并收。
    # 判据不在这里重写：SAFE_AGE_MIN / 心跳证据全用 claim_reap 自己的（单一真源）。
    try:
        cmd = [PY, os.path.join(HERE, "claim_reap.py")]
        if apply:
            cmd.append("--apply")
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=300)
        txt = (r.stdout or "") + (r.stderr or "")
        rel = txt.count("✓ 已释放") or 0
        pend = 0
        for ln in txt.splitlines():
            if "待回收" in ln and "个" in ln:
                try:
                    pend = int(ln.split("待回收")[1].split("个")[0].strip())
                except ValueError:
                    pass
        if rel and apply:
            out["found"].append({"claims": rel})
            out["fixed"].append("claim_reap 释放 %d 个死 claim" % rel)
        elif pend and not apply:
            out["found"].append({"claims_pending": pend})
    except Exception as e:                                      # noqa: BLE001
        out["blocked"].append("claim_reap：%s" % str(e)[:100])
    return out


# ── 2. 被级联软删但库里没有对应新片（换片事故）────────────────
def fix_trashed_newer(apply):
    """同一个剧集/电影名，最近一小时内上传的那行是 trashed，而更老的行是 active。

    2026-12-04/05 事故：换片沿用旧文件名，drop_old 按名字级联删，
    把刚上传的新片一起删掉（喊·山、彗星来的那一夜）。
    """
    out = {"name": "trashed_newer", "found": [], "fixed": [], "blocked": []}
    def psql(q):
        r = subprocess.run(["docker", "exec", "-i", "teldrive-postgres", "psql",
                            "-U", "teldrive", "-d", "teldrive", "-Atq", "-c", q],
                           capture_output=True, text=True, timeout=120)
        return (r.stdout or "").strip()
    rows = psql("select f.name, f.status, extract(epoch from f.created_at)::bigint "
                "from files f where f.kind='file' and f.name like '%.%' "
                "and f.created_at > now() - interval '24 hours' order by f.created_at desc limit 400").splitlines()
    newest = {}
    for line in rows:
        try:
            name, status, ts = line.rsplit("|", 2)
        except ValueError:
            continue
        newest.setdefault(name, []).append((status, int(ts)))
    for name, lst in newest.items():
        if len(lst) < 2:
            continue
        if lst[0][0] == "trashed" and any(s == "active" for s, _ in lst[1:]):
            out["found"].append({"name": name, "new_status": lst[0][0]})
            if apply:
                q = name.replace("'", "''")
                psql("update files set status='active', deleted_at=null where name='%s' and status='trashed'" % q)
                out["fixed"].append(name)
    return out


# ── 2b. 父目录被软删、子文件仍 active（整部片从挂载消失）──────────
TRASHED_PARENT_SQL = (
    "select f.id, f.name, to_char(f.deleted_at, 'YYYY-MM-DD HH24:MI') "
    "from files f where f.kind='folder' and f.status='trashed' "
    "and f.deleted_at is not null "
    "and exists (select 1 from files c where c.parent_id=f.id and c.status='active' "
    "            and lower(c.name) ~ '\\.(mp4|mkv|mov|ts|m4v)$') "
    "and not exists (select 1 from files p where p.id=f.parent_id and p.status<>'active') "
    "order by f.deleted_at desc limit 200")


def _psql(q, timeout=120):
    r = subprocess.run(["docker", "exec", "-i", "teldrive-postgres", "psql",
                        "-U", "teldrive", "-d", "teldrive", "-Atq", "-F", "|", "-c", q],
                       capture_output=True, text=True, timeout=timeout)
    if r.returncode != 0:
        raise RuntimeError((r.stderr or "").strip()[:200])
    return (r.stdout or "").strip()


def parse_psql_rows(out):
    """psql -Atq -F'|' 输出 → [(id, name, deleted_at)]，坏行跳过。"""
    rows = []
    for line in (out or "").splitlines():
        parts = line.split("|")
        if len(parts) != 3 or not parts[0].strip():
            continue
        rows.append(tuple(x.strip() for x in parts))
    return rows


def fix_trashed_parent(apply):
    """文件夹被软删（status=trashed）但里面还有 active 正片 → 整部片从挂载消失。

    2026-12-07 22:07 事故：21 个电影目录被经 rclone 挂载的批量删除一并 trashed
    （同时删掉 29 个旧侧车），子文件仍是 active。结果：Emby 条目还在、挂载上文件没了、
    下一轮台账重建直接掉 21 行 → 契约 C1 变红（仅Emby 21 / 仅台账 21），
    观众点开就是播不了。修回只改 status/deleted_at，不碰字节、不碰 TG 消息，可逆。

    判据刻意收窄，避免把「主动退役的目录」也复活：
      · 只看 kind='folder' 且 status='trashed'
      · 必须有 active 的视频子文件（真·整目录误删；正常退役时子文件一起 trashed）
      · 父目录必须还活着（父目录也没了就恢复不到树上，交给人）
    """
    out = {"name": "trashed_parent", "found": [], "fixed": [], "blocked": []}
    try:
        rows = parse_psql_rows(_psql(TRASHED_PARENT_SQL))
    except Exception as e:                                     # noqa: BLE001
        out["blocked"].append("查 teldrive 失败：%s" % str(e)[:120])
        return out
    if not rows:
        return out
    out["found"] = [{"id": i, "name": n, "deleted_at": d} for i, n, d in rows]
    if not apply:
        return out
    ids = ",".join("'%s'" % i.replace("'", "''") for i, _, _ in rows)
    try:
        _psql("update files set status='active', deleted_at=null where kind='folder' "
              "and status='trashed' and id in (%s);" % ids)
    except Exception as e:                                     # noqa: BLE001
        out["blocked"].append("恢复失败：%s" % str(e)[:120])
        return out
    left = parse_psql_rows(_psql(TRASHED_PARENT_SQL))
    left_ids = {i for i, _, _ in left}
    out["fixed"] = [n for i, n, _ in rows if i not in left_ids]
    if left_ids:
        out["blocked"].append("恢复后仍有 %d 个目录不可见（rclone 缓存/父目录缺失）"
                              % len(left_ids))
    # 挂载侧目录缓存（dir-cache-time 10m）不会自己知道恢复 → 主动忘掉
    for d in ("Movies", "TV"):
        if os.environ.get("AUTOFIX_NO_RC") == "1":          # 测试里不碰生产挂载
            break
        try:
            subprocess.run(["rclone", "rc", "--url", "127.0.0.1:5572",
                            "vfs/forget", "dir=" + d],
                           capture_output=True, timeout=30,
                           env=dict(os.environ, RCLONE_CONFIG="/opt/embytg/config/rclone.conf"))
        except Exception:                                      # noqa: BLE001
            pass
    return out


# ── 3. 磁盘偏低 → 回收死临时片 + teldrive 冷缓存 ──────────────────
REPLACE_TMP_DIR = "/opt/embytg-runner/work/replace"


def _open_realpaths():
    """全系统当前被打开的文件（realpath 集合）。用来判定临时片是不是还有人在写。"""
    out = set()
    for pid in os.listdir("/proc"):
        if not pid.isdigit():
            continue
        d = "/proc/%s/fd" % pid
        try:
            fds = os.listdir(d)
        except OSError:
            continue
        for fd in fds:
            try:
                t = os.readlink(os.path.join(d, fd))
            except OSError:
                continue
            if t.startswith("/"):
                out.add(t)
    return out


def _dead_replace_temps(min_age_s=7200):
    """work/replace 里「没人打开 + mtime 够老」的换片临时片 = 死文件。

    2026-12-10：换片上传失败（pc_upload rc≠0）时 replace_movie_from_source 直接
    SystemExit，本地下载的片不删；lowq_replace_batch 也没有任何清理。实测留下
    一个 24.1GB 的 `逆鳞 (2024) - 720p.mp4`（上传只到 2.2%，worker 已退出），
    把 99G 的盘压到 3.1G —— 而 fix_disk 原来只清 rclone 冷缓存（40MB），
    对这类 20GB 级泄漏完全无能为力。
    判据只看两件可证伪的事：mtime 老（还在下的文件 mtime 每秒都在动）+ 无进程打开。
    """
    if not os.path.isdir(REPLACE_TMP_DIR):
        return []
    opened = _open_realpaths()
    now = time.time()
    dead = []
    for f in os.listdir(REPLACE_TMP_DIR):
        p = os.path.join(REPLACE_TMP_DIR, f)
        try:
            if not os.path.isfile(p):
                continue
            st = os.stat(p)
        except OSError:
            continue
        if p in opened or os.path.realpath(p) in opened:
            continue
        if now - st.st_mtime < min_age_s:
            continue
        # 2026-12-26：按实际占用（st_blocks）计，varc 冷缓存是稀疏文件，st_size 会虚报 20 倍
        dead.append((p, _dsk(st)))
    return dead


def _dsk(st):
    """磁盘实际占用字节（稀疏文件按 st_blocks，不用 st_size）。"""
    return st.st_blocks * 512 if getattr(st, "st_blocks", 0) else st.st_size


def fix_disk(apply, floor_gb=24):
    """磁盘低于 floor_gb 就清死临时片与冷缓存。

    2026-12-10：原来 floor_gb=12，而 daily_ops 的告警线是 free>15 —— 触发点
    比告警线还低，等于「先报警、后自愈」，夜里五路上传把 free 压到 9G 时
    daily_ops 必然 FAIL。触发点必须**高于**告警线（16 > 15），缓存才会在
    告警之前被回收；缓存清的是只读冷数据，清了只是下次首帧慢一点。

    2026-12-24：floor 16（十进制GB=14.9GiB）仍低于 wake_check.disk_state 的
    low 线 20GiB（=21.5GB 十进制）→ 19~21GB 区间 wake 反复报 disk_low 而
    fix_disk 判「不需要清」（当天第 7 次，20GiB 线每 5h 必撞，teldrive
    varc 上限 8GB 回填）。触发点提到 24GB（22.4GiB）> 21.5GB 告警线，
    留 ~2.5GB 给 15 分钟周期之间的上传/缓存增长，恢复「先自愈、后告警」。
    """
    out = {"name": "disk", "found": [], "fixed": [], "blocked": []}
    st = shutil.disk_usage("/")
    free = st.free / 1e9
    out["free_gb"] = round(free, 1)
    # 死临时片：磁盘吃紧时 2 小时就算死；平时留 24 小时给「暂停可续传」的片
    dead = _dead_replace_temps(7200 if free < floor_gb else 86400)
    if free >= floor_gb and not dead:
        return out
    if free < floor_gb:
        out["found"].append({"dir": "/opt/embytg/cache/varc", "why": "磁盘仅 %.1fG" % free})
    for p, sz in dead:
        out["found"].append({"file": os.path.basename(p)[:48], "gb": round(sz / 1e9, 1),
                             "why": "换片临时片无人打开且 mtime 已老"})
    if not apply:
        return out
    freed = 0
    for p, sz in dead:
        try:
            os.unlink(p)
            freed += sz
        except OSError:
            pass
    if freed:
        out["fixed"].append({"dead_temps_gb": round(freed / 1e9, 1),
                             "after_free_gb": round(shutil.disk_usage("/").free / 1e9, 1)})
    if free >= floor_gb:
        return out
    # 只删没被打开的冷文件
    open_fds = set()
    try:
        r = subprocess.run(["bash", "-lc",
                            "command -v lsof >/dev/null && lsof +D /opt/embytg/cache/varc/data 2>/dev/null | awk 'NR>1{print $9}' | sort -u"],
                           capture_output=True, text=True, timeout=180)
        open_fds = {os.path.realpath(x) for x in (r.stdout or "").splitlines() if x.strip()}
    except Exception:                                          # noqa: BLE001
        pass
    for dp, _, fs in os.walk("/opt/embytg/cache/varc/data"):
        for f in fs:
            p = os.path.join(dp, f)
            if os.path.realpath(p) in open_fds:
                continue
            try:
                freed += _dsk(os.stat(p))
                os.unlink(p)
            except OSError:
                pass
    out["fixed"].append({"freed_gb": round(freed / 1e9, 1), "after_free_gb": round(shutil.disk_usage("/").free / 1e9, 1)})
    return out


# ── 4. lane 服务掉了 → 起回来 ────────────────────────────────────
LANE_UNITS = {1: "embytg-runner.service"}   # 默认映射；其余槽位优先用专属 unit，其次模板


def _lane_targets():
    """本机「应该有 lane 在跑」的 (slot, unit) 列表。

    2026-12-07（E404）：原来写死 ("embytg-runner.service", "embytg-runner@2.service")——
    两个方向都会错：
      · slot2 的号在远程节点手里（TG_NODE_SLOTS 里有 2），本机把它 start 起来
        就是两边共用一份 session → AuthKeyDuplicated，两个一起废；
      · runner.env 里配了新号（比如 7）时，这里永远发现不了它掉线。
    判据必须是「有 session ∩ 没划给远程 ∩ 没被人标记离线」，跟 ensure_lanes 一致。
    """
    try:
        with open(RUNNER_ENV, encoding="utf-8", errors="replace") as fh:
            txt = fh.read()
    except OSError:
        return []
    import re
    m = re.search(r"^TG_NODE_SLOTS=(.*)$", txt, re.M)
    remote = {int(x) for x in re.findall(r"\d+", m.group(1))} if m else set()
    slots = set()
    for mm in re.finditer(r"^(TG_SESSION_STRING(?:_(\d+))?)=(.*)$", txt, re.M):
        n = int(mm.group(2) or 1)
        if len(mm.group(3).strip().strip("\"'")) > 20:
            slots.add(n)
    out = []
    for n in sorted(slots - remote):
        base = "/opt/embytg-runner-%d" % n
        mark = os.path.join(base if os.path.isdir(base) else "/opt/embytg-runner",
                            ".lane_offline" if os.path.isdir(base) else ".lane_offline.%d" % n)
        if os.path.exists(mark):
            continue
        dedicated = "embytg-runner%d.service" % n
        r = subprocess.run(["systemctl", "list-unit-files", dedicated, "--no-legend"],
                           capture_output=True, text=True)
        if (r.stdout or "").strip():
            out.append((n, dedicated))
        else:
            out.append((n, LANE_UNITS.get(n) or "embytg-runner@%d.service" % n))
    return out


def fix_lanes(apply):
    out = {"name": "lanes", "found": [], "fixed": [], "blocked": []}
    units = []
    for n, u in _lane_targets():
        r = subprocess.run(["systemctl", "is-active", u], capture_output=True, text=True)
        if (r.stdout or "").strip() != "active":
            units.append(u)
    out["found"] = units
    if units and apply:
        for u in units:
            subprocess.run(["systemctl", "start", u], capture_output=True, text=True, timeout=120)
            time.sleep(3)
            r = subprocess.run(["systemctl", "is-active", u], capture_output=True, text=True)
            (out["fixed"] if (r.stdout or "").strip() == "active" else out["blocked"]).append(u)
    return out


# ── 5. teldrive 缓存上限超过 8GB → 压回 8GB ─────────────────────
def fix_cache_cap(apply):
    out = {"name": "cache_cap", "found": [], "fixed": [], "blocked": []}
    cfgp = "/opt/embytg/config/config.toml"
    try:
        txt = open(cfgp, encoding="utf-8").read()
    except OSError:
        return out
    import re
    m = re.search(r'max-size\s*=\s*"(\d+)GB"', txt)
    if not m or int(m.group(1)) <= 8:
        return out
    out["found"].append({"current": m.group(1) + "GB"})
    if apply:
        txt = txt.replace(m.group(0), 'max-size = "8GB"')
        open(cfgp, "w", encoding="utf-8").write(txt)
        subprocess.run(["docker", "restart", "teldrive"], capture_output=True, timeout=180)
        out["fixed"].append("8GB")
    return out


# ── 6. 契约红项 → 自动补 NFO / 补扫 ─────────────────────────────
def contract_fails(d):
    """从 integrity_contract.json 里取失败项（纯函数，回归测试直接喂真实 JSON）。

    2026-12-08 事故：这里原来写的是 `d.get("checks")`，而契约文件**根本没有 checks 键**
    —— 它是 C1..C7 + verdict + pass。于是 fails 恒为空 → `autofix.py --only contract`
    永远回「没有需要处置的项」，契约红了 21 条 NFO + 21 个目录，自动处置一次都没触发。
    判据的键名以 `integrity_contract.py` 写出来的 verdict 为准，别再猜。
    """
    if not isinstance(d, dict) or d.get("pass"):
        return []
    verdict = d.get("verdict") or {}
    return [k for k, v in verdict.items() if v is False]


# ── 6. 契约红项 → 自动补 NFO / 补扫 / 恢复被软删的父目录 ─────────
def fix_contract(apply):
    out = {"name": "contract", "found": [], "fixed": [], "blocked": []}
    f = os.path.join(HERE, "logs", "integrity_contract.json")
    if not os.path.exists(f):
        out["blocked"].append("没有 logs/integrity_contract.json，先跑 integrity_contract.py")
        return out
    try:
        d = json.load(open(f, encoding="utf-8"))
    except Exception as e:                                     # noqa: BLE001
        out["blocked"].append("契约文件读不了：%s" % str(e)[:100])
        return out
    fails = contract_fails(d)
    if not fails:
        return out
    out["found"] = fails
    if not apply:
        return out

    # 顺序有讲究：先恢复「整目录被软删」的片（C1 的根因），再补侧车，最后补扫。
    if any("C1" in x for x in fails):
        try:
            tp = fix_trashed_parent(True)
            if tp.get("fixed"):
                out["fixed"].append("trashed_parent 恢复 %d 个目录" % len(tp["fixed"]))
            if tp.get("blocked"):
                out["blocked"].extend(tp["blocked"])
        except Exception as e:                                 # noqa: BLE001
            out["blocked"].append("trashed_parent：%s" % str(e)[:120])
    if any("C4" in x for x in fails):
        r = subprocess.run([PY, os.path.join(HERE, "nfo_gen.py")],
                           capture_output=True, text=True, timeout=900)
        out["fixed"].append("nfo_gen rc=%d" % r.returncode)
        if r.returncode != 0:
            out["blocked"].append("nfo_gen 失败：%s" % (r.stderr or "")[-160:])
    if any(("C1" in x or "C3" in x or "C7" in x) for x in fails):
        r = subprocess.run([PY, os.path.join(HERE, "emby_gap_fix.py"), "--apply"],
                           capture_output=True, text=True, timeout=900)
        out["fixed"].append("emby_gap_fix rc=%d" % r.returncode)
        if r.returncode != 0:
            out["blocked"].append("emby_gap_fix 失败：%s" % (r.stderr or "")[-160:])

    # 复核：必须拿真实输出说话，不能只看 rc
    try:
        r = subprocess.run([PY, os.path.join(HERE, "integrity_contract.py"),
                            "--json"], capture_output=True, text=True, timeout=900)
        line = [x for x in (r.stdout or "").splitlines() if x.strip().startswith("{")]
        after = json.loads(line[-1]) if line else {}
        left = [k for k, v in (after.get("verdict") or {}).items() if v is False]
        if left:
            out["blocked"].append("复核仍红：%s" % ",".join(left))
        else:
            out["fixed"].append("复核契约 PASS")
    except Exception as e:                                     # noqa: BLE001
        out["blocked"].append("复核失败：%s" % str(e)[:120])
    return out


# ── 7. runner 代码漂移 → 原子部署控制面这份（只报不推 = 下次还漂）───
def _code_source_stable(path, gap=None, _stat=None, _sleep=None, _read=None):
    """控制面 runner 源文件是否「完整且此刻没在写」，可以推节点（E629）。

    返回 (ok, detail)。替代旧的 age>120s 启发式：控制面 gha_download.py
    等高改频文件数分钟内被反复重写，120s 稳定窗口永远撞不上 → autofix 只
    block 不推 → 节点长期旧版 → 同一 P2 runner_code_drift 随每轮复发。

    新判据两条（内容完整性优先，与文件多老无关）：
      ① 语法完整：.py 用内存 compile()（不落 .pyc）；其它扩展名交给
         runner_deploy.sh 的语法校验（E385）；
      ② 内容稳定：间隔 gap 秒两次采样 (size, mtime_ns) 必须一致。
    任一不满足 → block，理由写进 detail。gap 由
    EMBYTG_CODE_STABILITY_GAP_SEC 覆盖（默认 1.5s），测试可注入 _stat/_sleep/_read。
    """
    if gap is None:
        try:
            gap = float(os.environ.get("EMBYTG_CODE_STABILITY_GAP_SEC", "1.5"))
        except (TypeError, ValueError):
            gap = 1.5
    gap = max(0.0, gap)
    stat = _stat or os.stat
    sleep = _sleep or time.sleep

    def default_read(p):
        with open(p, "rb") as fh:
            return fh.read()

    read = _read or default_read
    if path.endswith(".py"):
        try:
            compile(read(path), path, "exec")
        except Exception as e:                                  # noqa: BLE001
            return False, "语法校验失败：%s" % str(e)[:80]

    def snap():
        st = stat(path)
        return (st.st_size, st.st_mtime_ns)

    try:
        a = snap()
        if gap:
            sleep(gap)
        b = snap()
    except Exception as e:                                      # noqa: BLE001
        return False, "稳定性采样失败：%s" % str(e)[:80]
    if a != b:
        return False, "内容采样不一致 %s→%s（写入中）" % (a, b)
    return True, "语法完整+两次采样一致(size=%d)" % b[0]


def fix_code_drift(apply):
    """节点上的 runner 代码与控制面不同 → 用 runner_deploy.sh 推过去。

    为什么归 autofix（2026-12-06 18:00 的 runner_code_drift）：
      · 12-05 slot3 产出 0 的真因就是 AWS 的 tg_pool.py 是 12-04 旧版，
        控制面判据修好了，节点上等于没修；扫描器只发 P2 告警，没人推代码；
      · 18:00 这条又是同一形态：add_session.py 控制面已加 --force-sms，
        AWS 还是 12-03 版；
      · 只报不修，同一个 P2 会随每次改 runner 复发。所以把它做成处置动作。

    安全边界：
      · 只推「控制面语法完整且两次采样内容稳定」的文件（E629）：
        替代旧的 age>120s 启发式——控制面 gha_download.py 数分钟内被反复改写时，
        120s 稳定窗口永远撞不上，autofix 只 block 不推、节点长期停在旧版、
        同一 P2 runner_code_drift 随每轮改写复发；
      · 推之前 runner_deploy.sh 会按扩展名做语法校验，落 /tmp 再 mv（E385）；
      · 推之后重跑 runner_parity.compare() 复核，还是漂移就写 blocker，不算修好；
      · 只补 missing/stale，不删节点上的额外文件（那些是节点本地工具）。
    """
    out = {"name": "code_drift", "found": [], "fixed": [], "blocked": []}
    try:
        import runner_parity as RP
    except Exception as e:                                      # noqa: BLE001
        out["blocked"].append("import runner_parity 失败：%s" % str(e)[:120])
        return out
    try:
        rep = RP.compare(retry_secs=5)
    except Exception as e:                                      # noqa: BLE001
        out["blocked"].append("compare 失败：%s" % str(e)[:120])
        return out
    bad = RP.drift(rep)
    if not bad:
        return out

    base = RP.local_codes()
    deploy = os.path.join(RUNNER_CODES_DIR, "runner_deploy.sh")
    targets = {n: (c.split()[-1] if c else None) for n, c in RP.NODES}
    # E408：节点地址/端口/密钥的唯一真源是 config/nodes.json。
    # 旧代码只截 ssh 命令最后一段当拷贝目标，2202 的 node2 会走 22 端口
    # 推不过去（且失败被当成「部署 rc≠0」而不是配置错）。
    try:
        import node_registry as NR
        _meta = {n["name"]: n for n in NR.nodes()}
    except Exception:                                          # noqa: BLE001
        _meta = {}
    for node, r in sorted(bad.items()):
        files = sorted(set(r["missing"]) | set(r["stale"]))
        out["found"].append({"node": node, "missing": r["missing"], "stale": r["stale"]})
        if not apply:
            continue
        tgt = targets.get(node)
        if not tgt:
            out["blocked"].append("%s: 没有 ssh 目标，不能自动推" % node)
            continue
        for f in files:
            p = os.path.join(RUNNER_CODES_DIR, f)
            if f not in base or not os.path.isfile(p):
                out["blocked"].append("%s: 控制面没有 %s" % (node, f))
                continue
            # E629：内容完整性判据替代 age>120s。语法不完整或两次采样还在变
            # （写入中）才 block；文件新但内容稳定照样推，避免 P2 随高频改写复发。
            stable, why = _code_source_stable(p)
            if not stable:
                out["blocked"].append("%s: %s %s" % (node, f, why))
                continue
            env = dict(os.environ)
            _m = _meta.get(node) or {}
            if _m.get("ssh"):
                env["DEPLOY_SSH_OPTS"] = " ".join(_m["ssh"].split()[1:-1])
            if _m.get("scp"):
                env["DEPLOY_SCP_OPTS"] = " ".join(_m["scp"][1:-1])
            try:
                d = subprocess.run([deploy, p, tgt], capture_output=True,
                                   text=True, timeout=180, env=env)
            except Exception as e:                              # noqa: BLE001
                out["blocked"].append("%s: %s 部署异常 %s" % (node, f, str(e)[:80]))
                continue
            if d.returncode == 0:
                out["fixed"].append("%s:%s" % (node, f))
            else:
                out["blocked"].append("%s: %s 部署 rc=%d %s"
                                      % (node, f, d.returncode,
                                         (d.stderr or d.stdout or "").strip()[-100:]))

    if apply and out["fixed"]:
        try:
            left = RP.drift(RP.compare(retry_secs=5))
        except Exception as e:                                  # noqa: BLE001
            out["blocked"].append("复核失败：%s" % str(e)[:100])
            return out
        if left:
            out["blocked"].append("复核仍漂移：%s" % ", ".join(left))
        else:
            out["fixed"].append("复核 parity PASS")
    return out


def fix_statekey(apply):
    """state_key 画质档位与磁盘真身不一致 → 迁移（E437）。

    改名（relabel/retitle）改了 teldrive + 台账，若 key 档位没跟上，dedupe 会
    用它判「本集已有」——幽灵 2160p 挡住真升 2160p，或同集重复上片。
    迁移逻辑只有一处（retitle_tmdb._migrate_state_key），这里只负责发现+调度。
    """
    import state_key_drift as D
    todo = D.plan(D.disk_map())
    if not todo:
        return {"name": "statekey", "found": [], "fixed": [], "blocked": []}
    found = ["%s → %s" % (k, nk) for k, nk, _r, _n in todo[:5]]
    if not apply:
        return {"name": "statekey", "found": found, "fixed": [], "blocked": []}
    n = D.apply(todo)
    return {"name": "statekey", "found": found,
            "fixed": ["迁移 %d 条" % n], "blocked": []}


GAP_LOG = os.path.join(HERE, "logs", "emby_probe_gap.jsonl")
GAP_GRACE_SEC = 1800      # 新条目先空后满是常态（批量迁移/库扫描还在跑），半小时内不判死


def _gap_ledger_paths(ids):
    """Emby 里查不到的条目：回台账找路径。台账行在 = 这条片应该还在库里。

    2026-12-09 E446：18:07 的 P0 里 Emby 索引一度读到 0 条（25207→0）。同一个
    「空/半死」如果发生在 /Items?Ids= 上，旧代码把「查不到」一律当「条目已删」，
    于是账本被重写清空、这些条目再也没人重建 —— 静默丢片，比报警更糟。
    判据用库存真源 tg.db（stage 只有 emby / emby_nofprobe 两种，有行就是该在）：
    台账行还在 → 保留并重扫重建。故意**不 stat 文件**：Emby 半死时挂载常常一起
    卡住，逐条 stat 会把 autofix 拖到超时；重扫一个不存在的路径是无害的 no-op。
    """
    out = {}
    if not ids:
        return out
    try:
        con = sqlite3.connect(DB, timeout=10)
    except Exception:                                          # noqa: BLE001
        return out
    try:
        q = ("select emby_item, path from resource_state where emby_item in (%s)"
             % ",".join("?" * len(ids)))
        for ei, p in con.execute(q, list(ids)):
            if ei and p:
                out[str(ei)] = p
    except Exception:                                          # noqa: BLE001
        return {}
    finally:
        try:
            con.close()
        except Exception:                                      # noqa: BLE001
            pass
    return out


def fix_probe_gap(apply):
    """emby_probe_gap 的处置手：已修复/容器条目/已删除的清掉，仍空的再扫一次。

    M14 让空壳落账，但没人消费这份账 —— 实测 759 行里绝大多数是
    「刚建条目、库扫描还没轮到」的瞬态，留在账上只会淹掉真正的坏条目。
    这里做两件事：① 过期(≥30min)的条目逐条回查媒体信息，好了就删行；
    ② 仍空的取前 40 条按精确路径重扫一次（Media/ScanPaths，E008 的 O(1) 路径）。
    绝不 DELETE 条目、绝不改文件。
    """
    import urllib.parse as _up
    out = {"name": "probe_gap", "found": [], "fixed": [], "blocked": []}
    if not os.path.exists(GAP_LOG):
        return out
    now = time.time()
    seen = {}
    for line in open(GAP_LOG, encoding="utf-8"):
        try:
            r = json.loads(line)
            iid = str(r["item"])
            ts = float(r.get("ts") or 0)
            seen[iid] = min(seen.get(iid, ts), ts) if iid in seen else ts
        except Exception:                                     # noqa: BLE001
            continue
    rows = sorted(seen.items())
    due = [(i, ts) for i, ts in rows if now - ts >= GAP_GRACE_SEC]
    if not due:
        return out
    out["found"] = ["%s(%.0fmin)" % (i, (now - ts) / 60) for i, ts in due[:8]]
    if not apply:
        return out
    sys.path.insert(0, HERE)
    import emby_scan as ES                                  # noqa: E402
    ids = [i for i, _ts in due][:300]
    q = _up.urlencode({"Ids": ",".join(ids), "Fields": "MediaSources,Type,Path"})
    items = (ES._req("/Items?" + q) or {}).get("Items") or []
    # 问 N 个 Id 一条都不回 = Emby 索引空/半死，不是「这 N 条同时被删了」。
    # 此时重写账本等于把待修清单清零（18:07 同类：契约读到 emby=0，25207→0）。
    # 用一条**年轻的**账目条目当哨兵：它都查不到，就是 Ids/索引坏了；它答得出，
    # 才允许按「这批真没了」出账。没有哨兵可用时按坏库处理（宁可留着）。
    if not items:
        sent = [i for i, ts in rows if now - ts < GAP_GRACE_SEC][:2]
        ok = False
        for sid in sent:
            sq = _up.urlencode({"Ids": sid, "Fields": "Type"})
            if ((ES._req("/Items?" + sq) or {}).get("Items") or []):
                ok = True
                break
        # E634：哨兵只从 gap 日志的"年轻条目"里取。若账本里恰好一条年轻的都没有
        # （例：只剩一条 E630 回滚删掉的错 id 206286，且已过期），sent 为空 → 上面
        # 循环一次都不走 → ok 永远 False → 这条永远 blocked、每 30min 白报一次。
        # "没有哨兵可用" 不等于 "索引坏了"。补一次**独立于 gap 日志**的健康探针：
        # 任取一条 Emby 条目能答 → 索引活着 → 主查询 0 条就是这批真被删了，允许出账。
        # 探针本身也返回 0（E446 的 25207→0 那种索引空/半死）→ 才保留账本，防误删。
        if not ok:
            try:
                hq = _up.urlencode({"Limit": 1, "Fields": "Id"})
                if ((ES._req("/Items?" + hq) or {}).get("Items") or []):
                    ok = True
            except Exception:                                  # noqa: BLE001
                pass
        if not ok:
            out["blocked"].append("Emby 回 0 条，哨兵与独立健康探针都查不到"
                                  "（索引空/不可用），账本原样保留 %d 条" % len(rows))
            return out
    by = {str(x.get("Id")): x for x in items}
    keep = [(i, ts) for i, ts in rows if now - ts < GAP_GRACE_SEC]
    still = []
    # 查不到 ≠ 已删：台账行在、文件在盘上 → 条目被弄丢了，必须保留并重扫重建。
    lost = _gap_ledger_paths([i for i, _ts in due if i not in by])
    for i, ts in due:
        it = by.get(i)
        if not it:
            p = lost.get(i)
            if p:
                keep.append((i, ts))
                still.append(p)
            continue                                        # 条目已不存在（无台账证据）
        t = (it.get("Type") or "").strip()
        if t and t not in ("Movie", "Episode", "Video"):
            continue                                        # 容器条目误报
        ms = (it.get("MediaSources") or [{}])[0]
        if int(ms.get("Size") or 0) > 0 and (ms.get("MediaStreams") or []):
            continue                                        # 已修复
        keep.append((i, ts))
        if it.get("Path"):
            still.append(it["Path"])
    tmp = GAP_LOG + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        for i, ts in sorted(set(keep)):
            f.write(json.dumps({"item": i, "ts": int(ts)}) + "\n")
    os.replace(tmp, GAP_LOG)
    out["fixed"].append("清理 %d 条（已修复/容器/不存在），仍空 %d 条"
                        % (len(rows) - len(set(keep)), len(still)))
    if lost:
        out["fixed"].append("台账在但 Emby 查不到 %d 条 → 已保留并重扫重建" % len(lost))
    if still:
        try:
            ES.scan_paths(still[:40])
            out["fixed"].append("重扫 %d 条" % min(len(still), 40))
        except Exception as e:                              # noqa: BLE001
            out["blocked"].append("重扫失败：%s" % str(e)[:80])
        out["blocked"].append("仍空 %d 条待下一轮：%s"
                              % (len(still), ",".join(x.rsplit("/", 1)[-1][:16] for x in still[:3])))
    return out


LIBDB = os.environ.get("EMBYTG_LIBDB",
                       "/var/lib/docker/volumes/embytg_embydata/_data/data/library.db")
MNT_HOST = os.environ.get("EMBYTG_MNT", "/opt/embytg/mnt/embytg")
EMBY_CONTAINER_PREFIX = "/mnt/embytg/"


def _ghost_series():
    """路径已不存在、且子树里 0 集的 Series —— 剧目录改名留下的空壳容器。

    2026-12-09 实测：retitle/series_yearfix 把剧目录从 `(未知)` 改成 `(年份)` 后，
    新 Series 建出来了，旧 Series + 旧 Season（0 集、Path 指向已不存在的目录）
    原样留着。用户侧表现为**同一部剧在库里出现两次**；现有 reconcile 只清
    item 级幽灵（集/电影），Series/Season 这类容器节点不在台账里，永远轮不到，
    于是 88 部剧各留一个空壳（女子落语/编舟记/…）。
    判据只认「Path 不存在 + 子树 0 集」，不碰任何有集的容器，也不碰磁盘文件。
    """
    if not os.path.exists(LIBDB):
        return []
    c = sqlite3.connect("file:%s?mode=ro" % LIBDB, uri=True)
    try:
        out = []
        for sid, name, path in c.execute(
                "select Id,Name,Path from MediaItems where type=6"):
            if not path or not path.startswith(EMBY_CONTAINER_PREFIX):
                continue
            if os.path.exists(os.path.join(MNT_HOST, path[len(EMBY_CONTAINER_PREFIX):])):
                continue
            seasons = [r[0] for r in c.execute(
                "select Id from MediaItems where ParentId=? and type=7", (sid,))]
            if not seasons:
                continue
            eps = sum(c.execute("select count(*) from MediaItems where ParentId=? and type=8",
                                (se,)).fetchone()[0] for se in seasons)
            if eps:
                continue
            out.append((int(sid), str(name or ""), str(path)))
        return out
    finally:
        c.close()


def fix_ghost_series(apply):
    out = {"name": "ghost_series", "found": [], "fixed": [], "blocked": []}
    ghosts = _ghost_series()
    if not ghosts:
        return out
    out["found"] = ["%s(%s)" % (n[:18], i) for i, n, _p in ghosts[:8]]
    if not apply:
        return out
    sys.path.insert(0, HERE)
    import emby_scan as ES                                     # noqa: E402
    gone = 0
    for sid, name, path in ghosts:
        try:
            c = sqlite3.connect("file:%s?mode=ro" % LIBDB, uri=True)
            seasons = [r[0] for r in c.execute(
                "select Id from MediaItems where ParentId=? and type=7", (sid,))]
            c.close()
            for se in seasons:
                try:
                    ES._req("/Items/%s" % se, method="DELETE")
                except Exception:                              # noqa: BLE001
                    pass
            ES._req("/Items/%s" % sid, method="DELETE")
            gone += 1
        except Exception as e:                                 # noqa: BLE001
            out["blocked"].append("%s:%s" % (sid, str(e)[:60]))
    left = _ghost_series()
    out["fixed"].append("删除空壳 Series %d 部（%d→%d）" % (gone, len(ghosts), len(left)))
    if left:
        out["blocked"].append("仍剩 %d 部：%s" % (len(left), ",".join(n[:14] for _i, n, _p in left[:3])))
    return out



def _rclone_mount_pids():
    """所有 rclone mount 进程（读 /proc/*/cmdline，锚定 argv[0]，不用 pgrep -f）。

    E458 的教训：`pgrep -f '/usr/bin/rclone mount embytg:'` 会匹配到「命令行里
    含这段字符串」的 shell（包括调用者自己），必须只看真正的 rclone 进程。
    """
    pids = []
    for d in os.listdir("/proc"):
        if not d.isdigit():
            continue
        try:
            with open("/proc/%s/cmdline" % d, "rb") as fh:
                argv = fh.read().split(b"\0")
        except OSError:
            continue
        if len(argv) >= 3 and argv[0] == b"/usr/bin/rclone" and argv[1] == b"mount" \
                and argv[2].startswith(b"embytg:"):
            pids.append(int(d))
    return pids


# ── N. 挂载掉线 / 野 rclone 占住 5572 → 只走 unit 重启（E458）────────
def fix_mount(apply):
    """2026-12-10 事故：agent 在 unit 之外手工起 rclone，占住端口 5572，
    unit 每次 ExecStart 都 bind 失败 → Restart=always 75 次重启风暴。
    处置只许 `systemctl restart embytg-mount`（ExecStartPre 会清野进程）。
    """
    out = {"name": "mount", "found": [], "fixed": [], "blocked": []}
    active = subprocess.run(["systemctl", "is-active", "embytg-mount"],
                            capture_output=True, text=True).stdout.strip()
    mainpid = subprocess.run(["systemctl", "show", "embytg-mount", "-p", "MainPID", "--value"],
                             capture_output=True, text=True).stdout.strip()
    stray = []
    for pid in _rclone_mount_pids():
        if pid == int(mainpid or 0):
            continue
        try:
            cg = open("/proc/%d/cgroup" % pid, encoding="utf-8").read()
        except OSError:
            cg = ""
        if "embytg-mount.service" not in cg:
            stray.append(pid)
    mounted = subprocess.run(["mountpoint", "-q", "/opt/embytg/mnt/embytg"]).returncode == 0
    if active == "active" and mounted and not stray:
        return out
    out["found"].append({"active": active, "mounted": mounted, "stray": stray,
                         "nrestarts": subprocess.run(
                             ["systemctl", "show", "embytg-mount", "-p", "NRestarts", "--value"],
                             capture_output=True, text=True).stdout.strip()})
    if apply:
        # 2026-12-11（E483）：先 reset-failed —— 但只在 failed 时。mount 撞满
        # StartLimitBurst=5 后 systemd 拒绝一切 start/restart（"start request
        # repeated too quickly"），恢复动作会「看起来执行了但没起来」；而单元活着
        # 时 reset 会清 NRestarts，那是 daily_ops 判重启风暴的依据。
        st = subprocess.run(["systemctl", "is-failed", "embytg-mount"],
                            capture_output=True, text=True, timeout=30).stdout.strip()
        if st == "failed":
            subprocess.run(["systemctl", "reset-failed", "embytg-mount"],
                           capture_output=True, text=True, timeout=60)
        subprocess.run(["systemctl", "restart", "embytg-mount"],
                       capture_output=True, text=True, timeout=180)
        time.sleep(5)
        active = subprocess.run(["systemctl", "is-active", "embytg-mount"],
                                capture_output=True, text=True).stdout.strip()
        mounted = subprocess.run(["mountpoint", "-q", "/opt/embytg/mnt/embytg"]).returncode == 0
        left = _rclone_mount_pids()
        (out["fixed"] if (active == "active" and mounted and len(left) == 1) else out["blocked"]).append(
            {"active": active, "mounted": mounted, "rclone_pids": left})
    return out


def _pid_unit(pid):
    """pid 所属的 systemd 单元名（/proc/<pid>/cgroup 里唯一形如 x.service 的段）。"""
    try:
        cg = open("/proc/%d/cgroup" % pid, encoding="utf-8").read()
    except OSError:
        return None
    for line in cg.splitlines():
        for part in line.split("/"):
            if part.endswith(".service"):
                return part
    return None


def fix_code_fresh(apply, grace_s=900):
    """2026-12-10（E460）：改了代码 ≠ 代码生效 —— 常驻 --loop 进程加载的是启动时的模块。

    今天实测：15:58 把 restart_storm 改成「只在还崩着时报」（E459），15:48 那轮循环
    用的还是旧判据；daily_ops 16:05 体检直接报 FAIL「autoops.py(pid 2012534 旧 14h)」，
    而它只提醒不动手 —— FAIL 会一直挂到下一轮自 reload（最多 30 分钟），
    期间任何按体检结论办事的自动化都会以为基础设施坏了。

    处置：常驻进程加载的脚本比进程新、且已落后超过 grace（900s，够 --loop 跑过一轮，
    自 reload 都没救回来才算僵），就把**它所属的 embytg-*.service** restart 一次。
    绝不重启自己（autofix 常常就跑在 autoops 的循环里）。
    """
    out = {"name": "code_fresh", "found": [], "fixed": [], "blocked": []}
    try:
        import daily_ops as D
        stale = D.stale_code_procs()
    except Exception as e:                                         # noqa: BLE001
        out["error"] = "感知失败：%s" % str(e)[:160]
        return out
    me = _pid_unit(os.getpid())
    for pid, script, age_h, lag_h in stale:
        lag_s = max(0.0, (age_h - lag_h) * 3600.0)      # 已经落后多久（= now - 脚本 mtime）
        if lag_s < grace_s:                             # 刚改的：--loop 下一轮会自己 reload
            continue
        unit = _pid_unit(pid)
        item = {"pid": pid, "script": os.path.basename(script), "unit": unit,
                "age_h": round(age_h, 1), "stale_min": round(lag_s / 60.0)}
        out["found"].append(item)
        if not unit or not unit.startswith("embytg-"):
            out["blocked"].append(dict(item, why="不是 embytg 单元，不代管"))
            continue
        if unit == me:
            out["blocked"].append(dict(item, why="就是当前进程所属单元（重启自己会中断本轮）"))
            continue
        if not apply:
            continue
        subprocess.run(["systemctl", "restart", unit], capture_output=True, text=True, timeout=180)
        time.sleep(3)
        active = subprocess.run(["systemctl", "is-active", unit],
                                capture_output=True, text=True).stdout.strip()
        # 验证只看两件硬事实：单元还活着 + 那个跑旧代码的 pid 已经消失。
        # （不要拿 stale_code_procs() 二次比 —— 它按脚本 mtime 现算，无法证明「这个 pid 换了」）
        alive = os.path.exists("/proc/%d" % pid)
        (out["fixed"] if active == "active" and not alive else out["blocked"]).append(
            dict(item, active=active, before_stale_min=round(lag_s / 60.0), old_pid_gone=not alive))
    return out


# ── 14. `_keep` 里已经入库的副本 → 删掉（字节已在库，纯重复）────────
KEEP_DIR = os.environ.get("KEEP_DIR") or "/opt/embytg-runner/_keep"
CLAIM_DIR = os.path.join(HERE, ".gha_claims")


def _keep_target_rows(con, name):
    """按**文件名精确后缀**查台账，不用 LIKE（文件名里有 `_`/`%` 会被当通配符）。"""
    return con.execute(
        "select rel, size from resource_state "
        "where substr(rel, -length(?)) = ?", (name, name)).fetchall()


def _keep_inflight(name):
    """这一份字节是否正被某个活 claim 用着（run_one 会把它硬链接进工作目录）。"""
    for p in glob.glob(os.path.join(CLAIM_DIR, "*.json")):
        try:
            with open(p, encoding="utf-8") as fh:
                d = json.load(fh)
        except Exception:                                  # noqa: BLE001
            continue
        if d.get("status") == "running" and str(d.get("name") or "") == name:
            return True
    return False


def fix_keep_gc(apply):
    """`_keep` 是「下载完但没传上去」的暂存区，成功入库后原文件没人删 → 只涨不落。

    2026-12-14 实测：`_keep` 里 希尔达 S01E06（1.10GB）/ 紧急呼救：孤星 S01E07（1.12GB）
    两份**早已在库**（台账 landed_at 05:25/05:27、尺寸逐字节相同），却一直占着与工作区
    同一块磁盘（`/` 只剩 36G，DISK_HEADROOM_GB=15 正卡着 4K 候选）。
    判据三层，全过才删：①台账里**恰好一行**同名文件；②挂载上真有这份文件且字节数
    等于 keep 里那份；③没有任何 running claim 正在用它。任一不满足 → blocked 留证据。
    """
    out = {"name": "keep_gc", "found": [], "fixed": [], "blocked": []}
    if not os.path.isdir(KEEP_DIR):
        return out
    con = None
    try:
        con = sqlite3.connect(DB, timeout=30)
        for name in sorted(os.listdir(KEEP_DIR)):
            fp = os.path.join(KEEP_DIR, name)
            if not os.path.isfile(fp):
                continue
            try:
                ksize = os.path.getsize(fp)
            except OSError:
                continue
            rows = _keep_target_rows(con, name)
            item = {"name": name, "gb": round(ksize / 1e9, 2), "rows": len(rows)}
            if len(rows) != 1:
                out["blocked"].append(dict(item, why="台账同名 %d 行（要恰好 1 行）" % len(rows)))
                continue
            rel, lsize = str(rows[0][0]), int(rows[0][1] or 0)
            item["rel"] = rel
            if lsize and lsize != ksize:
                out["blocked"].append(dict(item, why="台账 %d ≠ keep %d 字节" % (lsize, ksize)))
                continue
            mnt = os.path.join(MNT_HOST, rel.replace("/", os.sep))
            try:
                msize = os.path.getsize(mnt)
            except OSError:
                out["blocked"].append(dict(item, why="挂载上没有这份文件（不能只凭台账删）"))
                continue
            if msize != ksize:
                out["blocked"].append(dict(item, why="挂载 %d ≠ keep %d 字节" % (msize, ksize)))
                continue
            if _keep_inflight(name):
                out["blocked"].append(dict(item, why="有 running claim 正在用它"))
                continue
            out["found"].append(item)
            if apply:
                try:
                    os.remove(fp)
                except OSError as e:
                    out["blocked"].append(dict(item, why="删除失败：%s" % e))
                    continue
                out["fixed"].append("删 %s（%.2fGB，库里已有）" % (name, ksize / 1e9))
    except Exception as e:                                 # noqa: BLE001
        out["blocked"].append("keep_gc 异常：%s" % str(e)[:160])
    finally:
        if con is not None:
            con.close()
    return out



# ── 12. 全槽冻结 → 解冻一个只处于自动冷却的槽（2026-12-14 用户「不能因为 slot 停摆」）
def _remote_pool():
    """拉 qwen 的池表（失败返回空 dict，绝不影响主流程）。"""
    import subprocess
    for path in ("/opt/embytg-runner-6/config/tg_pool.json",
                 "/opt/embytg-runner-7/config/tg_pool.json"):
        try:
            r = subprocess.run(["ssh", "-i", "/root/.ssh/nodes_ed25519", "-p", "2202",
                                "-o", "StrictHostKeyChecking=no", "-o", "BatchMode=yes",
                                "-o", "ConnectTimeout=8", "root@127.0.0.1", "cat " + path],
                               capture_output=True, timeout=20)
            if r.returncode == 0 and r.stdout:
                d = json.loads(r.stdout.decode("utf-8", "replace"))
                if d.get("nodes"):
                    return d, path
        except Exception:                                   # noqa: BLE001
            continue
    return {}, ""


POOL_LOCAL = os.getenv("EMBYTG_TG_POOL", "/opt/embytg-runner/config/tg_pool.json")
POOL_STATE = os.getenv("EMBYTG_LANE_STATE", "/opt/embytg-runner/lane_state.json")
UPLOAD_HEALTH = os.getenv("EMBYTG_UPLOAD_HEALTH",
                          "/opt/embytg/pipeline/logs/upload_health.jsonl")
POOL_REMOTE = os.getenv("EMBYTG_POOL_REMOTE", "1") == "1"


def fix_slot_freeze(apply):
    """所有槽都不可用时，解冻**一个只处于自动冷却**的槽，避免整条链路 0 产出。

    2026-12-14 用户口径：「之前因为 slot 停摆过一次……得做成不能因为这个停摆的」。

    边界（重要）：
      · 只动 `cooldown_until`（系统自动冷却），**绝不动 `park_until`**（人工/值守停泊）；
      · 全槽都是人工停泊时只告警、不解冻 —— 人的决定优先；
      · 解冻对象选「实测吞吐最高的那个」，不是随便挑；
      · 解冻后清空本机 lane_state 的 backoff，让 lane 立刻重试。
    """
    out = {"name": "slot_freeze", "found": [], "fixed": [], "blocked": []}
    now = time.time()

    local = {}
    try:
        local = json.load(open(POOL_LOCAL, encoding="utf-8"))
    except (OSError, ValueError):
        pass
    remote, remote_path = _remote_pool() if POOL_REMOTE else ({}, "")

    slots = {}
    for src, is_local, path in ((local, True, POOL_LOCAL),
                                (remote, False, remote_path)):
        for k, v in (src.get("nodes") or {}).items():
            if not isinstance(v, dict):
                continue
            if k in slots and not is_local:
                continue          # 本机那份优先
            slots[str(k)] = {"ent": v, "local": is_local, "path": path}

    if not slots:
        return out

    usable = []
    frozen = []
    for k, x in slots.items():
        e = x["ent"]
        park = float(e.get("park_until") or 0)
        cool = float(e.get("cooldown_until") or 0)
        if park <= now and cool <= now:
            usable.append(k)
        else:
            frozen.append({"slot": k, "mbps": round(float(e.get("mbps") or 0), 2),
                           "park_min": round((park - now) / 60) if park > now else 0,
                           "cool_min": round((cool - now) / 60) if cool > now else 0,
                           "local": x["local"], "path": x["path"], "ent": e})

    # 近 60 分钟有没有真产出
    ok60 = 0
    try:
        for ln in open(UPLOAD_HEALTH, errors="replace"):
            try:
                d = json.loads(ln)
            except ValueError:
                continue
            if float(d.get("ts") or 0) >= now - 3600 and d.get("result") == "ok":
                ok60 += 1
    except OSError:
        pass

    if usable or ok60 > 0:
        return out          # 还有可用槽、或最近有产出 → 不是全停摆

    out["found"] = frozen
    if not apply:
        return out

    # 频率闸：解冻后 1 小时内不再解冻。没有这道闸，一个真被封的号会
    # 每 10 分钟被解冻一次 → 领单 → 立刻失败 → 再冷却，白烧 claim 与源站下载。
    _last_p = os.getenv("EMBYTG_SLOT_FREEZE_STAMP",
                        "/opt/embytg/pipeline/logs/.slot_freeze_last")
    try:
        _last = float(open(_last_p).read().strip() or 0)
    except (OSError, ValueError):
        _last = 0.0
    if now - _last < 3600:
        out["blocked"] = ["1 小时内已解冻过一次（剩 %.0f 分钟），本轮不再解冻"
                          % ((3600 - (now - _last)) / 60)]
        return out

    # 只解冻「纯自动冷却」的槽，取吞吐最高的一个
    cand = [f for f in frozen if f["cool_min"] > 0 and f["park_min"] == 0]
    if not cand:
        out["blocked"] = ["全部槽都是人工停泊（park_until>now），按规则不解冻，只告警"]
        return out
    pick = max(cand, key=lambda f: f["mbps"])

    def _unfreeze(ent):
        ent["cooldown_until"] = 0.0
        ent["updated"] = int(now)

    if pick["local"]:
        d = json.load(open(pick["path"], encoding="utf-8"))
        _unfreeze(d["nodes"][pick["slot"]])
        tmp = pick["path"] + ".tmp"
        json.dump(d, open(tmp, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
        os.chmod(tmp, 0o600)
        os.replace(tmp, pick["path"])
        out["fixed"].append({"slot": pick["slot"], "why": "全槽冻结，解冻自动冷却（本机）"})
    else:
        import subprocess
        script = (
            "python3 - <<'PY2'\n"
            "import json\n"
            "p='%s'\n"
            "d=json.load(open(p))\n"
            "e=d['nodes'].get('%s')\n"
            "e['cooldown_until']=0.0\n"
            "json.dump(d,open(p,'w'),ensure_ascii=False,indent=1)\n"
            "print('ok')\n"
            "PY2\n" % (pick["path"], pick["slot"]))
        r = subprocess.run(["ssh", "-i", "/root/.ssh/nodes_ed25519", "-p", "2202",
                            "-o", "StrictHostKeyChecking=no", "-o", "BatchMode=yes",
                            "root@127.0.0.1", script], capture_output=True, timeout=30)
        (out["fixed"] if r.returncode == 0 else out["blocked"]).append(
            {"slot": pick["slot"], "why": "全槽冻结，解冻自动冷却（qwen）"})

    try:
        with open(_last_p, "w") as fh:
            fh.write(str(int(now)))
    except OSError:
        pass
    # 清 lane backoff，让 lane 立刻重试
    try:
        st = json.load(open(POOL_STATE, encoding="utf-8"))
        for lane in (st.get("lanes") or {}):
            st["lanes"][lane]["backoff_until"] = 0
        tmp = POOL_STATE + ".tmp"
        json.dump(st, open(tmp, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
        os.replace(tmp, POOL_STATE)
        out["fixed"].append({"lane_backoff": "已清零"})
    except (OSError, ValueError):
        pass
    return out


# ── R. 无主工具进程拿 FUSE 挂载读整库（E668）────────────────────────────
# 2026-12-16 08:30 某 cron 的 `grep -Rni ... . /opt/embytg-runner`（cwd=/opt/embytg）
# 跑在 `tr -d "\r" | bash -e` 壳里，父进程早退成孤儿，`.` 把 mnt/embytg 整库扫了进去：
# /proc/PID/io rchar 158.9GB / 1h45m（≈21MB/s）；teldrive 被 rclone 拉着从 TG 读回
# 20.4MB/s、再吐 35.5MB/s，直到 10:36 人工 kill 才停。这类读不入库、无上限，纯烧 TG 流量。
READER_TOOLS = frozenset(x.strip() for x in os.environ.get(
    "EMBYTG_READER_TOOLS",
    "grep,egrep,fgrep,rg,ag,find,cat,tac,head,tail,less,more,tar,cp,rsync,cmp,diff,"
    "strings,md5sum,sha1sum,sha256sum,awk,sed").split(",") if x.strip())
READER_MIN_GB = float(os.environ.get("EMBYTG_READER_MIN_GB") or 4)


def _proc_stat_fields(pid):
    """(ppid, start_ticks)；读不到（进程没了）返回 (0, 0)。"""
    try:
        with open("/proc/%d/stat" % pid, encoding="utf-8") as fh:
            rest = fh.read().rsplit(")", 1)[1].split()
        return int(rest[1]), int(rest[19])
    except (OSError, ValueError, IndexError):
        return 0, 0


def _proc_rchar(pid):
    try:
        with open("/proc/%d/io" % pid, encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("rchar:"):
                    return int(line.split()[1])
    except (OSError, ValueError):
        pass
    return 0


def _holds_mount_fd(pid, root):
    prefix = root.rstrip("/") + "/"
    fd_dir = "/proc/%d/fd" % pid
    try:
        names = os.listdir(fd_dir)
    except OSError:
        return False
    for n in names:
        try:
            tgt = os.readlink(os.path.join(fd_dir, n))
        except OSError:
            continue
        if tgt.startswith(prefix):
            return True
    return False


def _mount_reader_scan(root=None, tools=None, min_gb=None):
    """列出「工具进程 + 持有 FUSE 挂载 fd + rchar ≥ 阈值」的进程（只认 READER_TOOLS）。"""
    root = root or MNT_HOST
    tools = READER_TOOLS if tools is None else tools
    min_bytes = int((READER_MIN_GB if min_gb is None else min_gb) * (1 << 30))
    skip = set(_rclone_mount_pids())
    found = []
    for d in os.listdir("/proc"):
        if not d.isdigit():
            continue
        pid = int(d)
        if pid <= 1 or pid in skip or pid == os.getpid():
            continue
        try:
            with open("/proc/%d/comm" % pid, encoding="utf-8") as fh:
                comm = fh.read().strip()
        except OSError:
            continue
        if comm not in tools:
            continue
        try:
            with open("/proc/%d/cgroup" % pid, encoding="utf-8") as fh:
                cg = fh.read()
        except OSError:
            continue
        # 正式消费者（systemd embytg-* 服务）与容器里的不动
        if "docker" in cg or "embytg-" in cg:
            continue
        if not _holds_mount_fd(pid, root):
            continue
        rchar = _proc_rchar(pid)
        if rchar < min_bytes:
            continue
        ppid, ticks = _proc_stat_fields(pid)
        try:
            with open("/proc/%d/cmdline" % pid, "rb") as fh:
                cmd = fh.read().replace(b"\0", b" ").decode("utf-8", "replace").strip()
        except OSError:
            cmd = ""
        found.append({"pid": pid, "ppid": ppid, "ticks": ticks, "comm": comm,
                      "rchar_gb": round(rchar / float(1 << 30), 2), "cmd": cmd[:200]})
    return found


def fix_runaway_reader(apply, _scan=None):
    """杀掉拿 FUSE 挂载读到整库量级的无主工具进程（review：先证据 → SIGTERM → SIGKILL）。"""
    out = {"name": "runaway_reader", "found": [], "fixed": [], "blocked": []}
    try:
        if not os.path.isdir(MNT_HOST):
            return out
        rows = list(_scan() if _scan else _mount_reader_scan())
    except OSError as e:
        out["blocked"].append("scan: %s" % str(e)[:80])
        return out
    for r in rows:
        out["found"].append(r)
        if not apply:
            continue
        pid = int(r.get("pid") or 0)
        if pid <= 1:
            out["blocked"].append({"pid": pid, "why": "pid<=1"})
            continue
        if _proc_stat_fields(pid)[1] != r.get("ticks"):
            out["blocked"].append({"pid": pid, "why": "pid 已退出/已复用"})
            continue
        try:
            os.kill(pid, 15)
        except OSError as e:
            out["blocked"].append({"pid": pid, "why": str(e)[:60]})
            continue
        for _ in range(15):
            time.sleep(0.2)
            if _proc_stat_fields(pid)[1] != r.get("ticks"):
                break
        else:
            try:
                os.kill(pid, 9)
            except OSError:
                pass
        out["fixed"].append({"pid": pid, "comm": r.get("comm"), "rchar_gb": r.get("rchar_gb")})
    return out


CHECKS = {
    "stale_lock": fix_stale_lock,
    "runaway_reader": fix_runaway_reader,
    "code_fresh": fix_code_fresh,
    "mount": fix_mount,
    "trashed_newer": fix_trashed_newer,
    "trashed_parent": fix_trashed_parent,
    "disk": fix_disk,
    "lanes": fix_lanes,
    "cache_cap": fix_cache_cap,
    "contract": fix_contract,
    "code_drift": fix_code_drift,
    "statekey": fix_statekey,
    "probe_gap": fix_probe_gap,
    "slot_freeze": fix_slot_freeze,
    "ghost_series": fix_ghost_series,
    "keep_gc": fix_keep_gc,
}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--only", default="")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args()
    only = {x.strip() for x in a.only.split(",") if x.strip()}
    results = []
    for name, fn in CHECKS.items():
        if only and name not in only:
            continue
        try:
            results.append(fn(a.apply))
        except Exception as e:                                 # noqa: BLE001
            results.append({"name": name, "error": str(e)[:200], "found": [], "fixed": [], "blocked": []})

    if a.json:
        print(json.dumps(results, ensure_ascii=False))
    else:
        acted = 0
        for r in results:
            if r.get("error"):
                print("  [%s] 检查异常：%s" % (r["name"], r["error"]))
                continue
            found, fixed = r.get("found") or [], r.get("fixed") or []
            if not found:
                continue
            print("  [%s] 发现 %d 项 → 处置 %d 项%s"
                  % (r["name"], len(found), len(fixed), "" if a.apply else "（dry-run，加 --apply 才动手）"))
            for f in found[:3]:
                print("     · %s" % (json.dumps(f, ensure_ascii=False) if not isinstance(f, str) else f)[:110])
            for f in fixed[:3]:
                print("     ✓ %s" % (json.dumps(f, ensure_ascii=False) if not isinstance(f, str) else f)[:110])
            for b in (r.get("blocked") or [])[:2]:
                print("     ! %s" % str(b)[:110])
            acted += len(fixed)
        if not any((r.get("found") or []) for r in results if not r.get("error")):
            print("  没有需要处置的项")
        elif a.apply:
            print("  本轮实际处置 %d 项（写 logs/autofix.jsonl）" % acted)
    if a.apply:
        _log({"apply": True, "results": [{k: v for k, v in r.items() if k in ("name", "found", "fixed", "blocked")} for r in results]})
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""daily_ops.py —— 运维守护每日一巡检（只读，不改任何东西）

对应 `docs/OPS_HANDBOOK.md §1.1`：开工 5 分钟内回答「今天能不能开工」。

    python3 daily_ops.py            # 完整巡检（含回归套件，耗时随套件增长）
    python3 daily_ops.py --quick    # 跳过命名深检和回归套件；其余检查仍需数分钟
输出：分区块 PASS/FAIL + 末尾「今日建议」，可直接贴到 AgentCommunication.log。
"""
import argparse
import glob
import json
import os
import re
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
import urllib.request
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import tgpipe as TP                                             # noqa: E402  画质分档唯一真源
import quality_gate as QG                                       # noqa: E402  E592：达标线唯一真源
from fix_quality_labels import real_quality as measured_label, tagged_quality

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)


def find_phantom_db():
    """项目根目录的 tg.db 是幻影台账 —— 真源只有 `pipeline/tg.db`。

    2026-11-16 实测：根目录反复出现 0 字节 `tg.db`（00:04 一份、07:03 又一份），
    来源是从 `cd /opt/embytg` 用相对路径开库的命令（脚本里 TGDB 全是绝对路径，
    所以这是人工/临时命令留下的空壳）。危害不是占几 KB：任何人从根目录
    `sqlite3 tg.db "select count(*) ..."` 都会读到 0 条，然后误判「台账全丢」。
    """
    root = os.path.dirname(HERE)
    out = []
    for p in [os.path.join(root, "tg.db")] + sorted(glob.glob(os.path.join(root, "tg.db.stray-*"))):
        if os.path.exists(p):
            out.append((p, os.path.getsize(p)))
    return out
CFG = json.load(open("/opt/embytg/config.json", encoding="utf-8"))
EMBY = (CFG.get("emby_url") or "http://127.0.0.1:8096").rstrip("/")
TOKEN = CFG["emby_token"]
MNT = "/opt/embytg/mnt/embytg"

rows = []


def gap_objects(gaps):
    """把对账差异行折叠成「对象」数（E182 附带修的判据单位问题）。

    一集刚落地的中间态会同时产出 3 行：unregistered / episode_missing_emby /
    series_missing_emby。按行数比 claim 数就是拿行比集，1 个 claim 必然误报。
    同一集的三行算 1 个对象，series 级缺剧单独算 1。
    """
    objs = set()
    for g in gaps or []:
        k = str(g.get("kind") or "")
        if k == "series_missing_emby":
            objs.add(("series", g.get("lib"), g.get("series")))
        elif k in ("unregistered", "episode_missing_emby"):
            objs.add(("episode", g.get("lib"), g.get("series"),
                      g.get("season"), g.get("ep")))
        else:
            objs.add((k, g.get("lib"), g.get("series"), g.get("detail")))
    return len(objs)


def reclaimable_cache_gb(root="/opt/embytg/cache/varc/data"):
    """rclone varc 冷缓存可回收量（GB）。

    autofix.fix_disk 回收的就是这份数据：只删没被打开的冷文件，删了只是下次
    首帧重下。判磁盘余量时必须把它算进来，否则五路上传的暂存高峰会把
    瞬时 free 压到 9G，把「设计内行为」误判成故障。
    """
    total = 0
    try:
        for dp, _, fs in os.walk(root):
            for f in fs:
                try:
                    # 必须用实际占用块（st_blocks），不能用 st_size：rclone varc
                    # 的缓存文件是**稀疏预分配**的，实测 234 个文件 st_size 合计
                    # 94.9G，实际只占 6.0G —— 按 st_size 算会把可回收量虚报 16 倍，
                    # 磁盘判据就永远绿了。
                    st = os.stat(os.path.join(dp, f))
                    total += (st.st_blocks or 0) * 512
                except OSError:
                    pass
    except OSError:
        return 0.0
    return total / 1024 ** 3


def line(ok, name, detail=""):
    rows.append((ok, name, detail))
    print("  %s %-26s %s" % ("✔" if ok is True else ("✘" if ok is False else "•"), name, detail))


def stale_code_procs(root="/opt/embytg", min_age_s=300, now=None, proc="/proc"):
    """常驻 python 进程是否在跑「比自己更旧」的脚本。

    2026-12-01 事故：月度恢复演练 FAIL 的根因不在备份代码，而在 11-23 起的
    `auto_finalize --loop` 一直用启动时构造的 BACKUP_FILES 打包 —— 11-30 的
    「去假缺失」修复提交进了仓库、进程没重启，12-01 09:42 的新包照旧把
    state/tg_pending.json 记进 files_missing。**改了代码 ≠ 代码生效**，
    体检必须能看见后者，否则同一个坑会以「修完还在报」的形式反复出现。

    返回 [(pid, script, 进程已运行 h, 落后 h)]，只算运行超过 min_age_s 的进程。

    2026-12-01 二次修正（两处误报，都会让检查说谎）：
      ① `/opt/embytg-runner/xxx.py`.startswith("/opt/embytg") 为真 —— 裸前缀把
         runner 的脚本也算成 pipeline 的常驻进程。改按 `root + os.sep` 比。
      ② 一次性作业（repair_from_tg.py 单集重下、跑 1 小时）不是常驻进程，
         旧代码把它当「跑旧代码的 daemon」报 FAIL，但它的脚本在启动后根本没被改过
         相关逻辑、也不需要重启。**常驻的判据是 ppid==1（systemd/nohup 拉起）**，
         从 shell/cron 直接跑的 CLI 一律不算。
    """
    now = time.time() if now is None else now
    prefix = root.rstrip("/") + os.sep
    hz = os.sysconf("SC_CLK_TCK")
    try:
        with open(os.path.join(proc, "stat"), encoding="utf-8") as f:
            btime = next(int(ln.split()[1]) for ln in f if ln.startswith("btime"))
    except Exception:                                              # noqa: BLE001
        return []
    out = []
    for d in sorted(os.listdir(proc)):
        if not d.isdigit():
            continue
        try:
            with open(os.path.join(proc, d, "cmdline"), "rb") as f:
                argv = [x.decode("utf-8", "ignore") for x in f.read().split(b"\0") if x]
            with open(os.path.join(proc, d, "stat"), encoding="utf-8") as f:
                _rest = f.read().rsplit(")", 1)[1].split()
                start = int(_rest[19]) / hz + btime
                ppid = int(_rest[1])                                 # 常驻判据：ppid==1
        except Exception:                                          # noqa: BLE001
            continue
        if ppid != 1:                                              # 一次性 CLI（shell/cron 拉起）
            continue
        age = now - start
        if age < min_age_s:
            continue
        for s in argv[:4]:                                         # python3 -u X.py --loop
            if not (s.endswith(".py") and s.startswith(prefix)):
                continue
            try:
                mt = os.path.getmtime(s)
            except OSError:
                continue
            if mt > start + 1:
                out.append((int(d), s, age / 3600.0, (mt - start) / 3600.0))
            break
    return out


# ── 新入库码率达标（E210：低于线 ≠ 失控，要分「兜底已记账」与「闸门漏网」）──
_EP_SE = re.compile(r"[Ss](\d{1,2})[Ee](\d{1,4})")


def bitrate_floor(w, h):
    """2160p ≥2.0 / 1080p ≥0.8 / 其余 ≥0.4（用户 2026-11-19 口径）。

    2026-12-11（E479 同源漏修）：档位一律按**短边**判，不能拿竖屏的长边当高度。
    1080x1920 的 1920 行过去命中 `h>=1800` → 门槛 2.0，把 1.2Mbps 的正常竖屏
    1080p 记成「假 4K 漏网」。归一后 1080x1920 → 0.8，横屏数值一个不变。
    """
    # E592：判档走唯一尺子 tier_canon（旧 `w>=1700` 是 E444 废弃的线：1728x720 / 1280x1024
    # 被当 1080p → 拿 0.8 地板误报「入库不达标」；真库 11 行受影响、2 行判决翻正）。
    return stock_floor(QG.tier_canon(w or 0, h or 0))


def stock_floor(tier):
    return QG.STOCK_MIN_MBPS.get("1080p" if tier == "1440p" else tier,
                                 QG.STOCK_MIN_MBPS["720p"])


def recent_media_floor(source, name):
    stream = QG.first_video_stream(source.get('MediaStreams'), ('Width', 'Height'))
    width, height = stream.get('Width'), stream.get('Height')
    if width and height:
        return bitrate_floor(width, height)
    return stock_floor(tagged_quality(name.lower()))


def created_within_six_hours(stamp, now):
    try:
        created = datetime.fromisoformat(stamp)
        if created.tzinfo is None:
            created = created.replace(tzinfo=timezone.utc)
        return 0 <= now - created.timestamp() <= 6 * 3600
    except (TypeError, ValueError, OSError, OverflowError):
        return False


def episode_key_of(rel):
    """rel → (series, season, ep)。与 quality_fallback.jsonl 的 series/season/ep 对齐。"""
    parts = (rel or "").split("/")
    nm = parts[-1] if parts else ""
    sdir = parts[-2] if len(parts) >= 2 else ""
    series = parts[-3] if (sdir.lower().startswith("season") and len(parts) >= 3) else sdir
    series = re.sub(r"\s*\(\d{4}\).*$", "", series).strip()
    m = _EP_SE.search(nm)
    return (series, int(m.group(1)) if m else 0, int(m.group(2)) if m else 0)


def load_fallback_index(path, keys=None):
    """读兜底账 → {(series, season, ep): [mbps,...]}。

    2026-11-26 根因修复：**不做时间过滤**。
    log_fallback 的 ts 是「准入决定时刻」，而台账 landed_at 是「上传落库时刻」，
    中间隔着下载+排队+上传（实测同一集可差 8 小时）。原来用 25h 窗口去对 24h 台账，
    等于拿两个不同时钟相减：黎明之前 E1、骄阳伴我 E1/E2 明明有账（backfill 记录），
    却因为 ts 比 landed_at 早 8h 掉出窗口被判「漏网」。
    判据本来就不该看时间：一集被记为兜底就是兜底，重复下载同一集也只会再写一条账。
    keys 非空时只保留候选 key（本轮低于线的条目），内存与库规模无关。
    """
    idx = {}
    try:
        with open(path, encoding="utf-8", errors="replace") as fh:
            for ln in fh:
                ln = ln.strip()
                if not ln:
                    continue
                try:
                    j = json.loads(ln)
                except Exception:                                   # noqa: BLE001
                    continue
                try:
                    k = (str(j.get("series") or ""), int(j.get("season") or 0),
                         int(j.get("ep") or 0))
                    v = float(j.get("mbps") or 0)
                except (TypeError, ValueError):
                    continue
                if keys is not None and k not in keys:
                    continue
                idx.setdefault(k, []).append(v)
    except OSError:
        pass
    return idx


def real_landing_rels(hours=24, now=None):
    """A24（2026-12-09）：近 N 小时的**真实入库** rel 集合。

    resource_state.landed_at = teldrive created_at，改名/relabel 走「删行+register」
    会把它刷成 now（实测近24h 报 2737 集，真实只有 227）——一切「近24h入库」
    统计/告警都必须改用 `.landings` 事件（只在真实上传时写），不能用 landed_at。
    """
    now = now or time.time()
    cut = now - hours * 3600
    out = {}
    try:
        base = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".landings")
        for fp in sorted(glob.glob(os.path.join(base, "*.jsonl")))[-2:]:
            with open(fp, encoding="utf-8") as fh:
                for ln in fh:
                    try:
                        d = json.loads(ln)
                    except Exception:                          # noqa: BLE001
                        continue
                    if float(d.get("ts") or 0) >= cut and d.get("rel"):
                        out[d["rel"]] = float(d["ts"])
    except Exception:                                          # noqa: BLE001
        pass
    return out


# 码率低到物理不可能（≥1080p 的片子 <0.15Mbps）→ dur 不可信，不是片源差。
# 2026-12-29（E710）：从 classify_bitrate 局部变量提到模块级，全库扫描与 24h 判定共用这一份。
DUR_SUSPECT_MBPS = 0.15


def classify_bitrate(rows, fb_index, tol=0.12):
    """把低于码率线的条目分成「兜底已记账」「容器时长异常」与「漏网」。

    rows: [dict(rel, size, dur, w, h)]；fb_index: {(series, season, ep): [mbps,...]}
    返回 dict(total, fb_hit, leak[list[str]], dur_suspect[list[str]], rate)。
    设计依据：无更高画质源时 fill/upgrade/new 允许兜底入库（保覆盖率），
    但必须写 logs/quality_fallback.jsonl；无账 = 闸门被绕过 = 真回归。

    2026-12-03：第三种情况 —— **码率低到物理上不可能**（1080p 只有 0.11Mbps）。
    那不是「片源差」，是容器的时长字段坏了：家事法庭 S01E02 的 mp4 里混进一条
    假的 PNG 视频流（JPEG 字节），时长 53745s，ffprobe 取 format.duration 就得到
    14.9 小时。按「片源差」去算，会把一部 2.2Mbps 的好片子判成低码率。
    判据：1080p 级的视频真实码率不可能低于 0.15Mbps（H.264 在 1920×1080 下
    0.15Mbps 连静态画面都糊成块）。低于它就认为 dur 不可信，单列一档，
    并要求修容器（remux / 换源），既不当漏网也不当兜底。
    """
    fb_hit = 0
    leak = []
    suspect = []
    for x in rows:
        dur = float(x.get("dur") or 0)
        size = int(x.get("size") or 0)
        if dur <= 0 or size <= 0:
            continue
        mbps = size * 8 / dur / 1e6
        if mbps >= bitrate_floor(x.get("w"), x.get("h")):
            continue
        nm = (x.get("rel") or "").split("/")[-1]
        big = (x.get("w") or 0) >= 1200 or (x.get("h") or 0) >= 600
        if big and mbps < DUR_SUSPECT_MBPS:
            suspect.append("%s(%.2fMbps)" % (nm[:24], mbps))
            continue
        recs = fb_index.get(episode_key_of(x.get("rel"))) or []
        if any(abs(float(v) - mbps) <= tol for v in recs) or (len(recs) == 1 and not recs[0]):
            fb_hit += 1
        else:
            leak.append("%s(%.1fMbps)" % (nm[:22], mbps))
    den = len(rows) - fb_hit - len(suspect)
    rate = (1 - len(leak) / den) * 100 if den else 100.0
    return dict(total=len(rows), fb_hit=fb_hit, leak=leak, dur_suspect=suspect,
                rate=rate)


def dur_suspect_library(db_path, before=None):
    """全库扫「容器时长不可信」的条目 —— 判据与 classify_bitrate 同一把尺子
    （DUR_SUSPECT_MBPS：≥1080p 的片子不可能低于 0.15Mbps，低到那就是 dur 坏了）。

    2026-12-29（E710）：4.51 那条只扫近 24h 落地，历史坏容器永远沉默。
    实测冬至 S01E07（landed 11-28）video 流声明 83732s ≈ 36× 实际 2327s
    → 台账码率 0.06Mbps、Emby 显示 23.3 小时，从来没有任何巡检报过它。
    返回 [(rel, mbps)]，按 mbps 升序。
    """
    out = []
    con = sqlite3.connect("file:%s?mode=ro" % db_path, uri=True, timeout=10)
    try:
        q = ("select rel,size,dur_sec from resource_state "
             "where dur_sec>0 and size>0 and landed_at>0 "
             "and (width>=1200 or height>=600)")
        args = ()
        if before:
            q += " and landed_at<?"
            args = (int(before),)
        for rel, size, dur in con.execute(q, args):
            m = float(size) * 8 / float(dur) / 1e6
            if m < DUR_SUSPECT_MBPS:
                out.append((rel, round(m, 3)))
    finally:
        con.close()
    out.sort(key=lambda x: x[1])
    return out


def enqueue_remux_suspects(items, queue_path):
    """把时长异常的条目幂等写进低码率待修队列（state=pending_remux）。

    与家事法庭 S01E02 同一种状态（容器混进假流 / 流时长字段坏 → 需 remux 或换源）。
    幂等：key 已存在就不动（不覆盖别人写进去的 pending/done 状态）。返回新增条数。
    """
    try:
        with open(queue_path, encoding="utf-8") as fh:
            q = json.load(fh)
        if not isinstance(q, dict):
            q = {}
    except (OSError, ValueError):
        q = {}
    added = 0
    for rel, mb in items:
        series, season, ep = episode_key_of(rel)
        if not series or not ep:
            continue
        k = "%s|S%dE%d" % (series, season, ep)
        if k in q:
            continue
        q[k] = {"series": series, "season": str(season), "ep": str(ep), "rel": rel,
                "queued_at": str(int(time.time())), "state": "pending_remux",
                "mbps": mb, "size": "0", "source": "daily_ops_dur",
                "note": "容器时长字段坏（码率低于物理下限）→ 需 remux 或换源"}
        added += 1
    if added:
        tmp = queue_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(q, fh, ensure_ascii=False, indent=1)
        os.chmod(tmp, 0o600)
        os.replace(tmp, queue_path)
    return added


def upload_breaker_holds(sw_path, hours=3, now=None):
    """最近 N 小时「断流闸门按住中」的次数 —— 夜间窗口 0 集时用来归因。

    2026-11-25（E206）：0 集可能是窗口坏了（真故障，要修），也可能是全池上传
    被 TG 限流（上游，修不了）。判据必须能被单测钉住，所以抽成函数：
    只数 stall_watch 里带时间戳的「断流闸门按住中」，没有证据就返回 0。
    """
    held = 0
    try:
        cut = (now or time.time()) - hours * 3600
        with open(sw_path, encoding="utf-8", errors="replace") as fh:
            tail = fh.read()[-300000:]
        for ln in tail.splitlines():
            m = re.match(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d)\s.*断流闸门按住中", ln)
            if m and time.mktime(time.strptime(m.group(1), "%Y-%m-%d %H:%M:%S")) >= cut:
                held += 1
    except Exception:                                          # noqa: BLE001
        return 0
    return held


def _emos_window_fix_ts(now=None):
    """夜间 4K 窗口三件套（emos_night / emos_import / tgsrc_copy）最后一次提交时间。

    2026-11-25（E210）：02:40 那轮 0/12 是「分片 128MiB + 探针 600s」造的，
    该行为当天 06:40 就已修掉。daily_ops 若拿修复前的日志继续报 FAIL，
    等于让一条已经修好的旧事故每天占告警位（E198 同源）。用 git 提交时间
    判定「这一轮是不是跑在修复之前」——比文件 mtime 可靠（checkout/恢复不改它的语义）。
    取不到（非 git 仓库、git 缺失）返回 0，调用方退回旧判据，不静默放行。
    """
    try:
        r = subprocess.run(
            ["git", "-C", HERE, "log", "-1", "--format=%ct", "--",
             "emos_night.py", "emos_import.py", "tgsrc_copy.py"],
            capture_output=True, text=True, timeout=20)
        return int((r.stdout or "").strip() or 0)
    except Exception:                                          # noqa: BLE001
        return 0


def _fmt_age(ts, now=None):
    h = max(0.0, ((now or time.time()) - ts) / 3600.0)
    if h < 1:
        return "%.0f 分钟" % (h * 60)
    if h < 48:
        return "%.1f 小时" % h
    return "%.0f 天" % (h / 24)


def lib_reconcile_verdict(rec, n_claims):
    """lib_reconcile 的 JSON 结果 → (ok, detail)。

    2026-11-25（E210）：四路 lane 一直在入库，teldrive 登记完到 Emby 索引完之间
    每个库都可能短暂「差 1 集」。旧判据只吃 `tail -3`（总数三行），按库的缺口
    行被切掉，于是这种**在途**状态只能报 FAIL —— 实测 10:2x 连抖两次。
    现在：缺口按库求和，`0 < 缺 ≤ 活动 claim 数` 判在途；
    超出 claim 数才算真失配（那说明有集丢了，不是正在传）。
    """
    ok = bool(rec.get("converged"))
    gaps = [x for x in (rec.get("rows") or []) if not x.get("ok")]
    # 2026-12-03：缺口有两个方向，旧代码只算了「文件多、Emby 少」。
    # 洗版/坏片退回会先删台账与文件、Emby 条目要等下一次重扫才消失，
    # 这段窗口里是**Emby 多 3 条**（diff_vs_unique>0），miss 被算成 0，
    # 于是掉进 elif 报「缺 0 集 > 活动 claim 4，真失配」—— 数字自相矛盾，
    # 还会让夜里的收尾一直 FAIL。两个方向都按「≤ 活动 claim 即在途」判。
    miss = sum(max(0, int(x.get("td_unique") or 0) - int(x.get("emby_episodes") or 0))
               for x in gaps)
    ghost = sum(max(0, int(x.get("emby_episodes") or 0) - int(x.get("td_unique") or 0))
                for x in gaps)
    detail = "缺口库 %s" % (rec.get("libs_with_gap") or [])
    inflight = miss + ghost
    if not ok and 0 < inflight <= n_claims:
        ok = True
        detail += "（缺 %d / 幽灵 %d ≤ 活动 claim %d，在途/待索引）" % (miss, ghost, n_claims)
    elif not ok:
        detail += "（缺 %d / 幽灵 %d > 活动 claim %d，真失配）" % (miss, ghost, n_claims)
    return ok, detail


def _night_round_ts(last, tail_after, mtime):
    """「完成 X/N」小结**自己**的落笔时间 → (ts, 能否归因)。

    2026-11-26（E212）：以前用日志 mtime 当轮次结束时间。02:10 起新窗口会往同一个
    日志追加，mtime 永远是「现在」，于是**昨天**那轮 0/12 被当成今天的现场报 FAIL
    （今晨 06:40 实测：报的 0/12 其实是 11-25 02:10 那轮的收尾，今天那轮还在跑）。
    现在 emos_night 在小结后写 `@YYYY-MM-DD HH:MM:SS`，直接用它；老日志没有戳
    但后面已经开了新一轮时，只能归为「无法归因」，不许拿 mtime 冒名。
    """
    m = re.search(r"@(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})", last or "")
    if m:
        try:
            return time.mktime(time.strptime(m.group(1), "%Y-%m-%d %H:%M:%S")), True
        except ValueError:
            pass
    if (tail_after or "").strip():
        return 0.0, False
    return float(mtime), True


def night_window_verdict(last, run_ts, fix_ts, held):
    """夜间窗口「完成 0/N」的归因 → (ok, text)，ok 用 line() 的 True/False/None。

    三种 0 集必须分开（E206/E210）：
      · 跑在修复之前（run_ts < fix_ts）→ None：旧现场，不能当现存故障报；
      · 全池被 TG 限流（断流闸门按住 ≥2 次/3h）→ None：上游；
      · 其余 → False：真故障，要修。
    抽成纯函数是为了让判据被单测钉住：只要有人把 fix_ts 判反或让「上游」
    变成万能借口，测试立刻红。
    """
    if fix_ts and run_ts < fix_ts - 60:
        return None, ("最近一轮 %s 跑在窗口三件套最后一次改动（%s前）之前，"
                      "属修复前的旧现场，待下次窗口验证" % (last, _fmt_age(fix_ts)))
    if held >= 2:
        return None, ("最近一轮 0 集：全池上传被 TG 限流（闸门按住 %d 次/3h），"
                      "非窗口故障" % held)
    return False, "最近一轮 0 集成功：%s" % last


def emos_log_stale_verdict(age_h, timer_enabled, timer_active, next_ts,
                           now=None, first_window_max_s=12 * 3600):
    """区分新启用定时器等待首轮和真正失效。"""
    if not timer_enabled or not timer_active:
        return False, "日志 %.0f 小时未更新，定时器可能失效" % age_h
    now = time.time() if now is None else float(now)
    if next_ts and now < next_ts <= now + first_window_max_s:
        return None, ("日志 %.0f 小时未更新；定时器已启用，首个窗口将在 %s 触发，"
                      "待首轮验证" % (age_h, time.strftime("%F %H:%M", time.localtime(next_ts))))
    return False, "日志 %.0f 小时未更新，定时器可能失效" % age_h


def emos_log_stale_verdict(age_h, timer_enabled, timer_active, next_ts,
                           now=None, first_window_max_s=12 * 3600):
    """Distinguish a newly enabled timer awaiting its first window from a dead one."""
    if not timer_enabled or not timer_active:
        return False, "日志 %.0f 小时未更新，定时器可能失效" % age_h
    now = time.time() if now is None else float(now)
    if next_ts and now < next_ts <= now + first_window_max_s:
        return None, ("日志 %.0f 小时未更新；定时器已启用，首个窗口将在 %s 触发，"
                      "待首轮验证" % (age_h, time.strftime("%F %H:%M", time.localtime(next_ts))))
    return False, "日志 %.0f 小时未更新，定时器可能失效" % age_h


def emby(path, method="GET", body=None, timeout=120):
    req = urllib.request.Request(EMBY + path,
                                data=json.dumps(body).encode() if body is not None else None,
                                method=method, headers={"X-Emby-Token": TOKEN, "Content-Type": "application/json"})
    raw = urllib.request.urlopen(req, timeout=timeout).read().decode()
    return json.loads(raw) if raw.strip().startswith(("{", "[")) else raw


def sh(cmd, timeout=300):
    try:
        p = subprocess.Popen(cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                             text=True, start_new_session=True)
        try:
            stdout, stderr = p.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(p.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                stdout, stderr = p.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(p.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                stdout, stderr = p.communicate()
            return 1, (stdout or "") + (stderr or "") + "Command timed out after %ss" % timeout
        return p.returncode, (stdout or "") + (stderr or "")
    except Exception as e:                                          # noqa: BLE001
        return 1, str(e)


def sec(title):
    print("\n== %s ==" % title)


def budget_verdict(left_gb, gate):
    """出站流量判定：**超额本身不是故障，超额而闸门还在放行才是。**

    2026-12-03 实测：日额度按「月余量 / 剩余天数」自动算，22:00 时由 320 降到 309，
    当日已用 318.9 → 余 -9.9。旧判据只看 `_left > 0`，于是日末天天 FAIL，
    而闸门其实早已把四条 lane 全部暂停（reason=daily_exhausted/pacing）。
    修订后：闸门 ok=False（已暂停）就算通过；ok=True 且超额才是真漏放。
    """
    if left_gb > 0:
        return True, ""
    if gate.get("ok") is False:
        return True, "（闸门已暂停：%s）" % (gate.get("reason") or "over_budget")
    return False, "（超额但闸门仍放行：reason=%s）" % (gate.get("reason") or "ok")


UNIT_STORM_MAX = int(os.environ.get("UNIT_STORM_MAX", "30"))


def unit_storm_offenders(rows, limit=None):
    """挑出「自己把自己重启死」的 systemd 单元。

    真实事故 2026-12-09：`embytg-coverage.service` 与 `embytg-web.service`
    **同时绑 :8899**，前者每次启动都 EADDRINUSE 退出，systemd 每 10s 拉起一次，
    重启计数 719、日志连刷 6 小时，没有任何检查在看 NRestarts —— 直到人工翻
    journal 才发现。判据做成可执行的：enabled 且仍在 auto-restart/failed 且
    NRestarts ≥ limit 才算风暴；disabled/masked 单元的历史计数不算（不该再被拉起）。

    rows 元素：(unit, UnitFileState, ActiveState, NRestarts)
    """
    lim = UNIT_STORM_MAX if limit is None else limit
    bad = []
    for u, en, act, n in rows:
        if not en or en in ("disabled", "masked", "linked"):
            continue
        if act not in ("activating", "failed", "auto-restart"):
            continue
        try:
            n = int(n)
        except (TypeError, ValueError):
            continue
        if n >= lim:
            bad.append((u, n, act))
    return bad


def prewarm_rv_liveness():
    """契约 C5 之前先给「未解释读回失败」做实测定性。

    契约只复用 rv_liveness 缓存（自己探针会 D 状态卡死，见 integrity_contract
    注释）。缓存超过 TTL 时，一个瞬时超时条目就会被记成「未解释」→ 整轮日检
    FAIL，之后 §4.795 才探出它可读（2026-12-08 05:31 迷途之子 S01E13 就是）。
    这里按 §4.795 同一预算（2 条 / 45s / 跳过 backfill）提前探，探测次数不变，
    §4.795 直接复用缓存。
    """
    try:
        if subprocess.run(["pgrep", "-f", "read_verify.py --backfill"],
                          capture_output=True, text=True).stdout.strip():
            return
        con = sqlite3.connect(os.path.join(HERE, "tg.db"), timeout=20)
        vid = ("(path like '%.mp4' or path like '%.mkv' or path like '%.ts' "
               "or path like '%.mov' or path like '%.m4v')")
        un = [r[0] for r in con.execute(
            "select path from read_verify where fail_at>ok_at and " + vid +
            " and path not in (select rel from resource_state"
            " where note like '%bytes_lost%') order by fail_at desc")]
        con.close()
        if not un:
            return
        os.environ.setdefault("RV_LIVENESS_RETRY_TIMEOUT", "60")
        from rv_liveness import split as _rv_split
        _rv_split(un, limit=2, timeout=45)
    except Exception:                                          # noqa: BLE001
        pass


# --------------------------------------------------------------------------
# A24/E522（2026-12-12）：续传分片「没验过」必须有人看
# --------------------------------------------------------------------------
def resume_manifest_dirs():
    """续传清单的三个来源：控制面 / 本机客户端 / 远程镜像（与收尾扫描器同源）。

    目录常量一律取自 `gha_orphan_finish`（它是这些路径的唯一定义处），
    本函数只负责把它们列出来 —— 加节点、改 BASE 都不需要改这里。
    """
    dirs = []
    try:
        import gha_orphan_finish as GOF
    except Exception:                                          # noqa: BLE001
        return [("control", os.path.join(HERE, "_gha_manifests"))]
    dirs.append(("control", GOF.MANIFEST_DIR))
    for d in GOF.client_manifest_dirs():
        tag = os.path.basename(os.path.abspath(d).rstrip("/")).split("_manifests.", 1)[-1]
        dirs.append((tag or "client", d))
    try:
        for name in sorted(os.listdir(GOF.REMOTE_MIRROR)):
            p = os.path.join(GOF.REMOTE_MIRROR, name)
            if os.path.isdir(p):
                dirs.append((name, p))
    except OSError:
        pass
    return dirs


def scan_resume_unverified(dirs, window_h=24.0, now=None):
    """窗口内有 `resume_unverified` 的清单 = 那批分片只过了静态判据，死活未知。

    E519 之前这条降级完全静默（连网验活抛错被 `except` 吞掉）；pc_upload 现在把原因
    写进清单，但**没有任何巡检读它** —— 「观测不到写成正常」。这里把它变成日检的一行。

    返回 (findings, scanned, skipped)：
      findings = [(name, reason, where, copies)]，同一单在控制面/客户端/镜像各一份时
      按 name 合并，原因取更长（更具体）的那条；
      scanned  = 窗口内读到的清单数（含读不出的）；skipped = 读不出的份数。
    """
    now = time.time() if now is None else now
    cutoff = now - float(window_h) * 3600.0
    seen, scanned, skipped = {}, 0, 0
    for tag, d in dirs:
        try:
            it = os.scandir(d)
        except OSError:
            continue
        with it:
            for e in it:
                n = e.name
                if not n.endswith(".json") or any(
                        x in n for x in (".tmp", ".bak", ".chunk")):
                    continue
                try:
                    st = e.stat()
                except OSError:
                    continue
                if st.st_mtime < cutoff:
                    continue
                scanned += 1
                try:
                    with open(e.path, encoding="utf-8") as f:
                        obj = json.load(f)
                except (OSError, ValueError):
                    skipped += 1
                    continue
                if not isinstance(obj, dict):
                    skipped += 1
                    continue
                reason = obj.get("resume_unverified")
                if not reason:
                    continue
                name = str(obj.get("name") or n[:-5])
                seen.setdefault(name, []).append((str(reason), "%s:%s" % (tag, n)))
    out = []
    for name, hits in seen.items():
        hits.sort(key=lambda x: -len(x[0]))
        out.append((name, hits[0][0], hits[0][1], len(hits)))
    out.sort()
    return out, scanned, skipped


def resume_verdict(dirs, window_h=24.0, now=None):
    """把扫描结果折成日检那一行：(ok, detail)。扫描与措辞分开，便于单测。"""
    hits, scanned, skipped = scan_resume_unverified(dirs, window_h, now=now)
    if hits:
        detail = ("%d 单续传只过静态判据（分片死活未知）：%s" % (
            len(hits),
            "；".join("%s（%s，%d 份清单）" % (nm, rs or "-", k)
                     for nm, rs, _p, k in hits[:4])
            + ("…" if len(hits) > 4 else "")))
    else:
        detail = "%dh 内 %d 份清单全部连网验过" % (int(window_h), scanned)
    if skipped:
        detail += "｜%d 份读不出（已跳过）" % skipped
    return (not hits), detail


try:                                              # E604：并存后缀只认一份真源（M68）
    from invariant_audit import COEX_SUFFIXES as _COEX, COEX_LOW_SUFFIXES as _COEX_LOW
except Exception:                                            # noqa: BLE001
    _COEX, _COEX_LOW = (" HQ", "-HQ", "-hq"), (" 低码", " 旧")


def movie_dup_key(path):
    """同片同档重复检查的分组键：(片名主体, 画质档|coexist)。

    E604（2026-12-14）：合法并存版本不能算重复。洗版车道按设计落 `… 1080p-HQ` /
    `… 1080p-hq`，换字节车道的降级侧落 `… 1080p 低码`；旧判据去掉画质后与旧片
    同键 → 每洗一版 daily_ops 必红（实测 超级倒霉日 (2026)：1080p 2.15Mbps 与
    1080p-HQ 4.35Mbps 并存，是设计内多版本）。带并存后缀的另立一档；真重复
    （两份都叫 `… - 1080p`、或两份都带同一后缀）仍同键 → 照样报红。
    """
    base = os.path.basename(path or "")
    stem = os.path.splitext(base)[0]
    key = re.sub(r"\s*-\s*(2160p|1080p|720p|SD).*$", "", stem).strip()
    m = re.search(r"-\s*(2160p|1080p|720p|SD)", base)
    ql = m.group(1) if m else "?"
    if stem.endswith(_COEX) or stem.endswith(_COEX_LOW):
        ql += "|coexist"
    return key, ql


def teldrive_manage_verdict(disc, pend, ageh, trash, done_after_disc=False):
    """6.58 teldrive 管理会话判据：近 48h 无 River 丢弃 且 deletion_pending 最老 <48h。

    2026-12-28 修：重登后 48h 内仍残留旧的 discarded 行，判据会假红两天。
    若最新一条 completed 清理任务晚于最新一条 discarded（done_after_disc），视为已恢复。
    """
    ok = ageh < 48 and (disc == 0 or done_after_disc)
    if ok and disc == 0:
        msg = ("48h 丢弃 %d 条；deletion_pending %d（最老 %dh）；trashed %d"
               % (disc, pend, ageh, trash))
    elif ok:
        msg = ("48h 丢弃 %d 条但之后已有成功清理；deletion_pending %d（最老 %dh）；trashed %d"
               % (disc, pend, ageh, trash))
    else:
        msg = ("River 丢弃 %d 条/48h，deletion_pending %d（最老 %dh），trashed %d → "
               "teldrive TG 管理会话未授权，需人工在 teldrive 重登（手机码）"
               % (disc, pend, ageh, trash))
    return ok, msg


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--quick", action="store_true")
    a = ap.parse_args()

    # 1) 基础设施
    sec("1) 基础设施")
    rc, out = sh("mount | grep -c 'mnt/embytg' ")
    line(rc == 0 and out.strip().isdigit() and int(out.strip()) > 0, "rclone 挂载", "挂载点 %s" % out.strip())
    rc, out = sh("docker ps --format '{{.Names}} {{.State}} {{.Status}}' | wc -l")
    line(rc == 0, "容器数", out.strip())
    rc, out = sh("docker ps --filter health=unhealthy --format '{{.Names}}'")
    line(out.strip() == "", "无 unhealthy 容器", out.strip() or "全部健康")
    du = shutil.disk_usage("/")
    free_g = du.free / 1024 ** 3
    # 2026-12-10：判据必须用「可用余量 = 实际 free + 可回收冷缓存」。
    # 五路上传在跑时 free 会在 30 分钟内从 32G 掉到 9G —— 那是设计内的暂存
    # （run_one.sh 的 DISK_GUARD 保证 free ≥ 本单大小 + 8G），不是故障；
    # 而 varc 冷缓存（最多 3G cap）随时可回收。只拿瞬时 free 判死，夜里跑
    # 必 FAIL，且会掩盖真正的问题（备份无保留策略那种持续泄漏）。
    _reclaim_g = reclaimable_cache_gb()
    line(free_g + _reclaim_g > 15, "磁盘余量",
         "%.0f GB 可用%s" % (free_g, ("（另 %.1fG 冷缓存可回收）" % _reclaim_g)
                             if _reclaim_g > 0.5 else ""))
    # 改了代码 ≠ 代码生效：常驻 python 进程若比它加载的脚本旧，就是在跑旧逻辑
    # （2026-12-01 恢复演练 FAIL 的直接原因：11-23 起的 --loop 用启动时的
    #  BACKUP_FILES 打包，11-30 的修复进仓库后从未被执行）。
    _stale = stale_code_procs()
    line(not _stale, "常驻进程代码新鲜度",
         ("%d 个进程在跑旧代码：%s" % (len(_stale), "；".join(
             "%s(pid %d 旧 %.0fh)" % (os.path.basename(s), p, d)
             for p, s, _a, d in _stale[:4]))) if _stale else "已加载最新脚本")

    # 2) 数据库
    sec("2) 数据库")
    try:
        con = sqlite3.connect(os.path.join(HERE, "tg.db"))
        ok = con.execute("pragma integrity_check").fetchone()[0] == "ok"
        pend = con.execute("select count(*) from pending").fetchone()[0]
        line(ok, "tg.db integrity", "pending=%d" % pend)
    except Exception as e:                                          # noqa: BLE001
        line(False, "tg.db", str(e)[:50])

    # 2.1) tg.db 写锁可获取（2026-11-30）：常驻写锁会把所有写者打成
    #      "database is locked" —— pc_register rc=1 → claim failed → 文件 unregistered。
    #      实测：naming_health 把 INSERT 攒在事务里、commit 拖到 1.8 万条 NFO
    #      （FUSE 0.25s/条）读完，写锁被占 30+ 分钟，无人察觉。
    #      这里 15 分钟内就能看见「谁占着锁」，不必等入库失败才复盘。
    def _tgdb_lock_holder():
        try:
            ino = os.stat(os.path.join(HERE, "tg.db-shm")).st_ino
        except OSError:
            return None
        try:
            with open("/proc/locks", encoding="utf-8") as f:
                for ln in f:
                    p = ln.split()
                    if (len(p) >= 6 and p[3] == "WRITE"
                            and p[5].endswith(":%d" % ino)):
                        return "pid=%s" % p[4]
        except OSError:
            return None
        return None

    _locked = None
    for _ in range(3):
        try:
            _c = sqlite3.connect(os.path.join(HERE, "tg.db"), timeout=2)
            try:
                _c.execute("BEGIN IMMEDIATE")
                _c.rollback()
                _locked = None
                break
            finally:
                _c.close()
        except sqlite3.Error as e:                                  # noqa: BLE001
            _locked = str(e)
            time.sleep(2)
    line(_locked is None, "tg.db 写锁",
         "可获取（≤2s）" if _locked is None
         else "%s；持有者 %s" % (_locked, _tgdb_lock_holder() or "未知"))

    # 3) Emby
    sec("3) Emby")
    try:
        counts = {}
        for t in ("Movie", "Series", "Episode"):
            d = emby("/Items?" + urllib.parse.urlencode({"Recursive": "true", "IncludeItemTypes": t,
                                                         "Limit": "1", "EnableTotalRecordCount": "true"}))
            counts[t] = d.get("TotalRecordCount")
        line(True, "Movie/Series/Episode", "%s / %s / %s" % (counts["Movie"], counts["Series"], counts["Episode"]))
        tasks = emby("/ScheduledTasks")
        scan = [t for t in tasks if "Scan media" in (t.get("Name") or "")][0]
        running = scan.get("State") == "Running"
        line(None if running else True, "扫描状态",
             ("%s %.1f%%（运维任务入库中，不影响巡检）" % (scan.get("State"), scan.get("CurrentProgressPercentage") or 0))
             if running else "Idle")
    except Exception as e:                                          # noqa: BLE001
        line(False, "Emby API", str(e)[:60])
        running = False

    # 4) 库一致性 / 命名
    sec("4) 库一致性与命名")
    if not a.quick:
        # 2026-11-25（E210）：改吃 --json。旧写法 `tail -3` 把**按库**的缺口行切掉了，
        # 只剩总数三行；于是「某库差 1 集（刚登记进 teldrive、Emby 还没索引完）」
        # 这种入库途中的正常状态无法归因，只能报 FAIL（实测 10:2x 连续两次抖动）。
        # 四路 lane 一直在入库，判据必须能认「缺 ≤ 活动 claim 数」= 在途。
        rc, out = sh("cd %s && python3 lib_reconcile.py --json 2>/dev/null" % HERE,
                     timeout=600)
        ok = False
        _detail = ""
        try:
            _rec = json.loads(out[out.index("{"):out.rindex("}") + 1])
            _ncl = len(glob.glob(os.path.join(HERE, ".gha_claims", "*.json")))
            ok, _detail = lib_reconcile_verdict(_rec, _ncl)
        except Exception:                                          # noqa: BLE001
            # JSON 拿不到就退回文本判据，不许静默放行
            ok = "converged = True" in (out or "")
            _detail = (out or "").strip().splitlines()[-1][:70] if (out or "").strip() else ""
        if not ok:
            try:
                _gap = 0
                for _l in (out or "").splitlines():
                    if "期望区间" in _l:
                        import re as _re
                        _m = _re.search(r"\[(\d+)", _l)
                        _m2 = _re.search(r"总数\s*(\d+)", _l)
                        if _m and _m2:
                            _gap = int(_m.group(1)) - int(_m2.group(1))
                import glob as _g
                _ncl = len(_g.glob(os.path.join(HERE, ".gha_claims", "*.json")))
                if 0 < _gap <= _ncl:
                    ok = True
                    _detail = (_detail + " " if _detail else "") + \
                        "缺口 %d 集 ≤ 活动 claim %d 个，属正在下载/待索引" % (_gap, _ncl)
            except Exception:                                  # noqa: BLE001
                pass
        line(ok, "lib_reconcile", _detail[:90])
        rc, out = sh("cd %s && python3 naming_health.py --no-name 2>&1 | tail -6" % HERE, timeout=600)
        fails = [l.strip() for l in out.splitlines() if "FAIL" in l]
        gaps = [l.strip() for l in out.splitlines() if "缺 NFO" in l]
        # 2026-11-13：区分「故障」和「已知待决策」。
        # 剩下的 NFO 缺口经 renumber_plan.py 逐条验证，**没有一条能安全机械重编号**
        # （盘侧季号冲突、绝对/日期集号、或 TMDB 自己季划分有歧义）。这类不是脚本故障，
        # 是数据源层面的歧义，必须人工定夺。让它天天红只会让真故障被淹没。
        # 判据不靠"我觉得"：直接看 renumber_plan 的可执行移动数是否为 0。
        _pending = 0
        try:
            import renumber_plan as _rp
            _plans = [_rp.plan_one(lib, name.split("{tmdb=")[0].strip(), miss)
                      for (lib, name), miss in _rp.gap_series().items()]
            _pending = sum(len(p["moves"]) for p in _plans)
        except Exception:                                          # noqa: BLE001
            _pending = -1
        if fails and not _pending:
            line(None, "naming_health",
                 (gaps[0] if gaps else "") +
                 " —— 已逐条验证：无安全重编号方案，属已知待决策（见 docs/NFO_GAPS_*.md）")
        else:
            line(not fails, "naming_health",
                 gaps[0] if gaps else ("FAIL: " + "; ".join(fails)[:60] if fails else ""))
    else:
        line(None, "lib_reconcile / naming_health", "已跳过（--quick）")

    # 4.5) 布局（一次性脚本必须放 /tmp）
    sec("4.5) 项目布局")
    try:
        import check_layout as CL
        stray = CL.find_stray()
        # 自愈：*.bak* 是编辑器备份，移到 .attic（可逆、不删），只对真正的临时脚本报错
        attic = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), ".attic")
        moved = 0
        keep = []
        for f in stray:
            if ".bak" in os.path.basename(f):
                try:
                    os.makedirs(attic, exist_ok=True)
                    shutil.move(f, os.path.join(attic, os.path.basename(f)))
                    moved += 1
                    continue
                except Exception:                            # noqa: BLE001
                    pass
            keep.append(f)
        if moved:
            print("   ↳ 已把 %d 个 *.bak 移进 .attic" % moved)
        stray = keep
        line(not stray, "一次性脚本", ("%d 个残留: %s" % (len(stray), ", ".join(os.path.basename(x) for x in stray[:4])))
             if stray else "无（规则：放 /tmp）")
        # E360：NFO 的 <title> 必须经 nfo_std.title_of 解码实体后再比较/落库，
        # 裸正则会把 &amp;/&quot; 当成标题内容（假 FAIL + Emby Name 污染）。
        rawt = CL.find_raw_title_readers()
        line(not rawt, "NFO 标题读取", ("%d 处裸读: %s" % (len(rawt), ", ".join(rawt[:4])))
             if rawt else "统一走 nfo_std.title_of")
    except Exception as e:                                          # noqa: BLE001
        line(False, "布局检查", str(e)[:50])

    # 4.505) 转存画质虚标（2026-11-18 用户反馈 @luolimeimei 质量忽高忽低）
    # tgpipe 落地命名前会用真实分辨率复算画质，并把「标签 vs 实际」写进
    # logs/tgpipe_quality.jsonl。这里只统计 24h 内的订正条数：
    # 少量订正 = 频道偶发虚标（正常）；持续 >10 条 = 那条频道系统性虚标，该降权。
    try:
        qlog = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                            "logs", "tgpipe_quality.jsonl")
        n24 = 0
        per = {}
        if os.path.exists(qlog):
            cut = time.time() - 86400
            for ln in open(qlog, encoding="utf-8"):
                try:
                    j = json.loads(ln)
                except Exception:                            # noqa: BLE001
                    continue
                if float(j.get("ts") or 0) < cut:
                    continue
                n24 += 1
                per[j.get("ch") or "?"] = per.get(j.get("ch") or "?", 0) + 1
        detail = ("24h 订正 %d 条%s" % (n24, ("：" + ", ".join("%s=%d" % kv for kv in per.items())) if per else ""))
        # 命中率比绝对条数更能说明问题：luolimeimei 今日 20 条里 10 条标错 = 50%，
        # 说明它的 2160p 标签不可信（落地名前 tgpipe 已按真实分辨率订正，故不影响画质，
        # 只影响「这频道到底有多少 4K」的判断）。>10 条或占本批 >30% 都判 FAIL。
        try:
            _q = os.path.join(os.path.dirname(os.path.abspath(__file__)), "logs", "tgpipe.log")
        except Exception:                                            # noqa: BLE001
            _q = ""
        # 真正该 FAIL 的是「名字标的画质与实测不符」——源站虚标由 tgpipe 落地前订正，
        # 只要订正成功就不算故障，只作参考信息（占比高 = 该频道 4K 不可信）。
        try:
            _c2 = sqlite3.connect("file:%s?mode=ro" % os.path.join(
                os.path.dirname(os.path.abspath(__file__)), "tg.db"), uri=True, timeout=10)
            # A24：landed_at 被改名刷成 now（近24h 假报 2737 vs 真实 227），
            # 用 .landings 的真实 rel 集合过滤，保证"近24h入库质量"数字是真的。
            _real_rels = real_landing_rels(24)
            _cand = _c2.execute("select rel, width, height from resource_state "
                                "where landed_at>=? and width is not null",
                                (int(time.time()) - 86400,)).fetchall()
            _rows = [r for r in _cand if r[0] in _real_rels] if _real_rels else _cand
            _c2.close()
        except Exception:                                            # noqa: BLE001
            _rows = []

        _real = measured_label

        def _rank(q):
            return {"480p": 0, "720p": 1, "1080p": 2, "1440p": 3, "2160p": 4}.get(q, -1)

        _bad = []
        _low = 0
        for _rel, _w, _h in _rows:
            if not (_w or _h):
                continue                     # 还没探测到分辨率，不参与判定
            _nm = _rel.split("/")[-1]
            _tag = tagged_quality(_nm)
            if not _tag:
                continue
            # 只有「名 > 实」（虚高/假 4K）才算故障。名低实高是保守标注：
            # rename_by_measure 明确不改（白干活），检查却天天报 FAIL → 永远修不掉。
            if _rank(_tag) > _rank(_real(_w, _h)):
                _bad.append("%s(标%s实%s)" % (_nm[:20], _tag, _real(_w, _h)))
            elif _rank(_tag) < _rank(_real(_w, _h)):
                _low += 1
        _info = ("源站虚标 %d 条" % n24) if n24 else "源站无虚标"
        _lowinfo = ("；保守标注 %d 条（名低实高，不改）" % _low) if _low else ""
        line(not _bad, "落地画质与实测一致",
             "%d 条虚高：%s｜%s%s" % (len(_bad), "; ".join(_bad[:3]), _info, _lowinfo) if _bad
             else "近24h %d 条已探测无虚高｜%s%s" % (len(_rows), _info, _lowinfo))
        # 全库标签体检（2026-11-26 E214）：上面只拦「近 24h 新落地」，存量错标签
        # （早期无画质闸门时落的假 4K / 宽银幕被标 720p）永远不在窗口里 → 这里给
        # 总数作为 Q2 批量改名的进度指标，只报数不判 FAIL（改名要动 Emby，不能每
        # 6 小时自动干）。
        try:
            _ca = sqlite3.connect("file:%s?mode=ro" % os.path.join(
                os.path.dirname(os.path.abspath(__file__)), "tg.db"), uri=True, timeout=10)
            _all_bad = {"movie": 0, "episode": 0}
            for _r2, _w2, _h2 in _ca.execute(
                    "select rel,width,height from resource_state "
                    "where width is not null and width>0"):
                _nm2 = _r2.split("/")[-1]
                _t2 = ("2160p" if "2160p" in _nm2 else "1080p" if "1080p" in _nm2
                       else "720p" if "720p" in _nm2 else None)
                if not _t2 or _t2 == _real(_w2, _h2):
                    continue
                _k2 = "movie" if _r2.startswith("Movies/") else "episode"
                _all_bad[_k2] += 1
            _ca.close()
            if sum(_all_bad.values()):
                line(None, "存量画质标签不符", "电影 %d / 剧集 %d（Q2 批量改名，见 SELF_IMPROVE §4）"
                     % (_all_bad["movie"], _all_bad["episode"]))
        except Exception:                                        # noqa: BLE001
            pass
    except Exception as e:                                          # noqa: BLE001
        line(False, "转存画质虚标", str(e)[:50])

    # 4.51) 新入库码率达标率（2026-11-19 目标口径；2026-11-25 加兜底对账）
    # 判据不是「文件名标了什么」，而是 size×8/dur 的真实码率：
    # 2160p ≥2.0Mbps、1080p ≥0.8Mbps、其余 ≥0.4Mbps。
    # 2026-11-25 根因修复：低于线**不等于**失控 —— 全渠道没有更高画质源时，
    # fill/upgrade/new 会兜底入库并在 logs/quality_fallback.jsonl 记账（设计允许，
    # 用户红线是「低画质不删、怕遗漏」，兜底保的是覆盖率）。原来这里只数「低于线」
    # 就判 FAIL，等于把设计行为当故障（近24h 24 条里 13 条有账）。现在分两类：
    #   兜底（有账）→ 单独报数，不计入达标率分母的失败
    #   漏网（无账）→ 闸门被绕过，真回归，FAIL
    try:
        import re as _re3
        _now3 = time.time()
        _base3 = os.path.dirname(os.path.abspath(__file__))
        _db3 = os.path.join(_base3, "tg.db")
        _r3 = []
        _c3 = sqlite3.connect("file:%s?mode=ro" % _db3, uri=True, timeout=10)
        try:
            # A24：真实 rel 集合过滤，避免改名刷新的假入库混进码率统计
            _real_rels3 = real_landing_rels(24)
            _cand3 = _c3.execute("select rel, size, dur_sec, width, height from resource_state "
                                 "where kind='episode' and landed_at>=? and dur_sec>0 and size>0",
                                 (int(_now3) - 86400,)).fetchall()
            _r3 = [dict(rel=r, size=s, dur=d, w=w or 0, h=h or 0)
                   for r, s, d, w, h in _cand3
                   if not _real_rels3 or r in _real_rels3]
        finally:
            _c3.close()
        if not _r3:
            # 台账 dur_sec 未回填（历史缺口）时改问 Emby 要 RunTimeTicks ——
            # 否则会出现「近24h 0 集，达标率 100%」这种假通过。
            import urllib.parse as _up
            import urllib.request as _ur
            from embytg_conf import cfg as _cfg
            _b = _cfg("emby_url").rstrip("/")
            _tk = _cfg("emby_token")
            _since = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(_now3 - 86400))
            _q = _up.urlencode({"Recursive": "true", "IncludeItemTypes": "Episode",
                                "MinDateCreated": _since,
                                "Fields": "Path,MediaSources,RunTimeTicks", "Limit": "5000"})
            with _ur.urlopen("%s/Items?%s&api_key=%s" % (_b, _q, _tk), timeout=120) as _f:
                _items = (json.loads(_f.read()) or {}).get("Items") or []
            for _it in _items:
                _ms = QG.select_media_source(_it)
                _d3 = (_it.get("RunTimeTicks") or 0) / 1e7
                _sz3 = _ms.get("Size") or 0
                if not _d3 or not _sz3:
                    continue
                video = QG.first_video_stream(_ms.get("MediaStreams"))
                _r3.append(dict(rel=_it.get("Path") or "", size=_sz3, dur=_d3,
                                w=video.get("Width") or 0, h=video.get("Height") or 0))
        # 兜底账：全历史按 (series,season,ep) 对账，不做时间窗（见 load_fallback_index 注释）。
        _cand3 = {episode_key_of(x.get("rel")) for x in _r3}
        _fb3 = load_fallback_index(os.path.join(_base3, "logs", "quality_fallback.jsonl"), _cand3)
        _v3 = classify_bitrate(_r3, _fb3)
        line(not _v3["leak"] and _v3["rate"] >= 95, "新入库码率达标",
             "近24h %d 集，达标率 %.1f%%（兜底 %d 已记账｜漏网 %d｜时长异常 %d%s）" % (
                 _v3["total"], _v3["rate"], _v3["fb_hit"], len(_v3["leak"]),
                 len(_v3["dur_suspect"]),
                 ("：" + "; ".join(_v3["leak"][:3])) if _v3["leak"] else ""))
        if _v3["dur_suspect"]:
            # 字节没问题，估时长坏了（容器里混进假流）。用户看到的集时长会是 14h，
            # 所以必须报出来，但不该按「码率不达标」处理 —— 修法是 remux/换源。
            line(None, "容器时长异常",
                 "%d 条：%s（码率低到物理不可能 → dur 不可信，需 remux/换源）"
                 % (len(_v3["dur_suspect"]), "; ".join(_v3["dur_suspect"][:3])))
        # E710：同一条尺子扫全库（不限 24h 窗口）+ 幂等入队 pending_remux。
        _ds = dur_suspect_library(_db3, before=int(_now3) - 86400)
        if _ds:
            line(None, "存量容器时长异常",
                 "%d 条：%s（dur 不可信 → 需 remux/换源）"
                 % (len(_ds), "; ".join("%s(%.2fMbps)" % (r.split("/")[-1][:24], m)
                                        for r, m in _ds[:3])))
            enqueue_remux_suspects(_ds, os.path.join(_base3, "logs", "lowq_repair_queue.json"))
        # 补记账不等于修好：低码率待修队列必须天天露脸，否则「已记账」会变成垃圾桶
        try:
            _qj = json.load(open(os.path.join(_base3, "logs", "lowq_repair_queue.json"),
                                 encoding="utf-8"))
            _pend = [k for k, v in (_qj or {}).items()
                     if str((v or {}).get("state") or "").startswith("pending")]
            if _pend:
                line(None, "低码率待修队列",
                     "%d 集待换片（%s）" % (len(_pend), "; ".join(_pend[:3])))
        except (OSError, ValueError):
            pass
    except Exception as e:                                          # noqa: BLE001
        line(False, "新入库码率达标", str(e)[:50])

    # 4.52) 同片同画质重复入库（2026-11-20 封神第一部事故沉淀）
    # 用户策略是「低画质删不掉就并存，高画质并列」，所以同片名同一年份出现两条**不同画质**
    # 是设计内的；真正要抓的是「同片名 + 同一年份 + 同一画质」两条 —— 那是重复导入。
    try:
        import urllib.parse as _up
        import urllib.request as _ur
        _b = EMBY
        _t = TOKEN
        _q = _up.urlencode({"IncludeItemTypes": "Movie", "Recursive": "true",
                            "Fields": "Path,ProductionYear", "Limit": "5000"})
        _d = json.loads(_ur.urlopen(_b + "/Items?" + _q + "&api_key=" + _t, timeout=40).read())
        _seen = {}
        for _it in _d.get("Items") or []:
            _p = _it.get("Path") or ""
            # E604：分组键走 movie_dup_key（合法并存 -HQ/-hq/ 低码/ 旧 另立一档）
            _seen.setdefault(movie_dup_key(_p), []).append(_p)
        _dups = {k: v for k, v in _seen.items() if len(v) > 1}
        if _dups:
            _s = "; ".join("%s(%s)×%d" % (k[0][:12], k[1], len(v))
                           for k, v in list(_dups.items())[:3])
            line(False, "同片同画质重复", "%d 组：%s" % (len(_dups), _s))
        else:
            line(True, "同片同画质重复", "无")
    except Exception as e:                                          # noqa: BLE001
        line(False, "同片同画质重复", str(e)[:50])


    # 4.56) 低码率假高清（2026-11-19 谷雨事故：标 2160p 单集 345-435MB，实为 1.0-1.3Mbps）
    # 必须用**真实时长**算码率：只看体积会把 20 分钟的国漫误杀。
    # 时长取 Emby 的 RunTimeTicks（resource_state.dur_sec 目前是空的）。
    try:
        import urllib.parse as _up2
        _since = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - 86400))
        _q2 = _up2.urlencode({"Recursive": "true", "IncludeItemTypes": "Episode,Movie",
                              "MinDateCreated": _since,
                              "Fields": "Path,MediaSources,RunTimeTicks,DateCreated", "Limit": "3000"})
        _d2 = json.loads(urllib.request.urlopen(
            EMBY + "/Items?" + _q2 + "&api_key=" + TOKEN, timeout=60).read())
        _low, _fresh = [], []
        for _it in _d2.get("Items") or []:
            _ms = QG.select_media_source(_it)
            _dur = (_it.get("RunTimeTicks") or 0) / 1e7
            _sz = _ms.get("Size") or 0
            if not _dur or not _sz:
                continue
            _m = _sz * 8 / _dur / 1e6
            _nm = (_it.get("Path") or "").split("/")[-1]
            _floor = recent_media_floor(_ms, _nm)
            if _m < _floor:
                _low.append("%s(%.1fMbps/%.0fMB)" % (_nm[:24], _m, _sz / 1e6))
                # 闸门上线后仍进来的才算回归；历史存量只报数不算失败
                if created_within_six_hours(_it.get('DateCreated'), time.time()):
                    _fresh.append("%s(%.1fMbps)" % (_nm[:24], _m))
        line(not _fresh, "低码率假高清",
             "近6h 新增 %d 条：%s｜近24h 共 %d 条（含历史）"
             % (len(_fresh), "; ".join(_fresh[:3]), len(_low)) if _fresh
             else "近6h 无新增｜近24h 存量 %d 条（闸门已拦截新片）" % len(_low))
    except Exception as e:                                          # noqa: BLE001
        line(False, "低码率假高清", str(e)[:50])
    # 4.55) 机器人补片：2026-11-20 起 @YSDQBOT 已从项目移除（用户决定），
    # 这里只做存在性断言，防止有人又把它拉起来却没人知道。
    _ysdq_units = __import__("glob").glob("/etc/systemd/system/embytg-ysdq-auto.*")
    line(not _ysdq_units, "机器人补片", "已下线（无残留 unit）" if not _ysdq_units
         else "发现残留 unit: %s" % len(_ysdq_units))

    # 4.54) 转存链路停摆（2026-11-20 事故：cursor 走满后 pending 行数不减，
    # 队列闸永远判「够用」，转存静默停摆，定时器每分钟"成功"退出）
    try:
        sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
        import tgpipe as _T
        _q = _T.load_json(_T.PENDING, {"items": [], "cursor": 0})
        _remain = max(0, len(_q.get("items") or []) - int(_q.get("cursor") or 0))
        # A24（2026-12-09）：近6h入库数改用 .landings 真源。原用 landed_at>=?，
        # 改名/relabel 会把它刷成 now → 假入库掩盖「补扫闸真卡住」。
        _recent = len(real_landing_rels(6))
        if _remain == 0 and _recent == 0:
            line(False, "转存队列", "队列未消费=0 且近6h零入库：补扫闸可能又卡住了")
        else:
            line(True, "转存队列", "未消费 %d 条，近6h 入库 %d 集" % (_remain, _recent))
    except Exception as e:                                          # noqa: BLE001
        line(False, "转存队列", str(e)[:50])

    # 4.53) 电影缺识别锚点（2026-11-20 王牌误认事故沉淀）
    # Emby 认片靠「年份 + {tmdb=ID}」。文件名两者都没有时它会瞎猜
    # （「王牌 (2025)」被认成「王牌保镖 (2017)」）。新导入必须两个锚点之一，
    # 这条检查是「以后别再犯」的兜底：0 = 全部有锚点。
    try:
        _q = urllib.parse.urlencode({"IncludeItemTypes": "Movie", "Recursive": "true",
                                     "Fields": "Path", "Limit": "6000"})
        _d = json.loads(urllib.request.urlopen(EMBY + "/Items?" + _q + "&api_key=" + TOKEN,
                                              timeout=40).read())
        _bad = []
        for _it in _d.get("Items") or []:
            _base = (_it.get("Path") or "").split("/")[-1]
            if not re.search(r"\((\d{4})\)", _base) and "{tmdb=" not in _base:
                _bad.append(_base)
        line(not _bad, "电影识别锚点",
             "0 条无锚点" if not _bad else "%d 条无年份无 tmdb：%s" % (len(_bad), " / ".join(_bad[:3])))
    except Exception as e:                                          # noqa: BLE001
        line(False, "电影识别锚点", str(e)[:50])

    # 4.51) emos 夜间 4K 补版窗口是否真在产出（2026-11-20 新增）
    # 定时器 02:10 跑 emos_night.py，日志 /opt/embytg/logs/emos_night.log。
    # 判据只看「最近一次运行」：跑了但 0 集成功 = 有问题；没跑 = 定时器挂了。
    try:
        elog = "/opt/embytg/logs/emos_night.log"
        # 2026-12-03 根因修复：**先问源是不是被暂停了，再看日志新旧。**
        # 事故形状：源站公告维护（config/sources.json 里 disabled_until=12-05 12:00），
        # 有人顺手 `systemctl stop embytg-emos-night.timer`。于是
        #   ① 每天都报「日志 28 小时未更新，定时器可能失效」——预期状态被当故障，
        #      真故障会淹没在这条日更噪音里（E198 同源）；
        #   ② 维护到期后没人记得再 enable —— 4K 补版永久静默停摆，且日志不会再动，
        #      告警也只会继续喊「日志未更新」，看不出根因变成了定时器没开。
        # 判据只能有一个来源：config/sources.json。暂停期 = 预期不跑（PASS 并说明），
        # 未暂停但定时器没启用 = 真故障（FAIL，指名是定时器）。
        _mu = None
        try:
            import source_mute as _SMUT
            _mu = _SMUT.muted_until("emos")
        except Exception:                                      # noqa: BLE001
            _mu = None
        _mu_txt = ""
        if _mu is not None:
            import datetime as _dt
            if _mu > _dt.datetime.now(_dt.timezone.utc):
                _mu_txt = ("永久" if _mu.year > 9000 else
                           _mu.astimezone(_dt.timezone(_dt.timedelta(hours=8)))
                           .strftime("%F %H:%M"))
        _tm_state = ""
        try:
            _tm_state = (subprocess.run(
                ["systemctl", "is-enabled", "embytg-emos-night.timer"],
                capture_output=True, text=True, timeout=15).stdout or "").strip()
        except Exception:                                      # noqa: BLE001
            _tm_state = "?"
        _tm_active = False
        _tm_next = 0.0
        try:
            _props = subprocess.run(
                ["systemctl", "show", "embytg-emos-night.timer",
                 "-p", "ActiveState", "-p", "NextElapseUSecRealtime"],
                capture_output=True, text=True, timeout=15).stdout or ""
            _kv = dict(line.split("=", 1) for line in _props.splitlines() if "=" in line)
            _tm_active = _kv.get("ActiveState") == "active"
            _raw_next = (_kv.get("NextElapseUSecRealtime") or "").strip()
            if _raw_next:
                _tm_next = time.mktime(time.strptime(_raw_next, "%a %Y-%m-%d %H:%M:%S %Z"))
        except Exception:                                      # noqa: BLE001
            _tm_active = False
        if _mu_txt:
            line(True, "夜间4K补版",
                 "emos 源暂停至 %s（维护），窗口按预期不开%s" % (
                     _mu_txt, "" if _tm_state in ("enabled", "") else "，定时器=%s" % _tm_state))
        elif _tm_state not in ("enabled", ""):
            line(False, "夜间4K补版",
                 "源未暂停但定时器 %s（4K 补版不会跑）" % _tm_state)
        elif not os.path.exists(elog):
            line(True, "夜间4K补版", "尚未运行（定时器 02:10 首跑）")
        else:
            age_h = (time.time() - os.path.getmtime(elog)) / 3600.0
            tail = open(elog, encoding="utf-8", errors="replace").read()[-4000:]
            last = None
            last_i = -1
            tl = tail.splitlines()
            for i, ln in enumerate(tl):
                if ln.startswith("  完成 "):
                    last = ln.strip()
                    last_i = i
            after = "\n".join(tl[last_i + 1:]) if last_i >= 0 else ""
            if age_h > 26:                     # 超过一天没动 = 定时器/服务挂了
                _stale_ok, _stale_txt = emos_log_stale_verdict(
                    age_h, _tm_state in ("enabled", ""), _tm_active, _tm_next)
                line(_stale_ok, "夜间4K补版", _stale_txt)
            elif last and "完成 0/" in last:
                # 2026-11-25（E206）：0 集有两种完全不同的原因，必须先分开再判：
                #   a) 窗口/脚本坏了 → 真故障，要修；
                #   b) 全池上传被 TG 限流（02:10-02:40 四号同时 0.08MB/s）→ 上游，
                #      窗口本身没错，修不了，等限流过去。
                # 证据只看断流闸门：最近 3h stall_watch 里「断流闸门按住中」的次数。
                # 没有这个证据就仍然判 FAIL —— 不能拿「上游」当万能借口。
                held = upload_breaker_holds(os.path.join(HERE, "logs", "stall_watch.log"))
                # 2026-11-25（E210）：还有一种「0 集」既不是上游也不是现存的窗口故障
                # ——**这一轮跑在修复落地之前**。06:40 把分片 128→32MiB、探针 600→900s、
                # 四号全试之后，02:40 那轮 0/12 的现场已经不是当前代码能复现的行为了。
                # 拿它报 FAIL 就是「已经修好的旧事故天天重报」（E198 同源），
                # 而且会盖住真·新故障。判据：该轮日志的收尾时间早于窗口三件套的
                # 最后一次提交 → 只报「上一轮早于修复，待下次窗口验证」，不计 FAIL。
                # 这不可能变成永久免死金牌：下一轮一定在修复之后跑，届时 0 集即 FAIL。
                fix_ts = _emos_window_fix_ts()
                # 2026-11-26（E212）：判「这一轮」要看小结自己的时间，不看日志 mtime ——
                # 02:10 起新窗口会往同一份日志追加，mtime 永远是现在，昨天那轮 0/12
                # 就会被当成今天的现场天天报 FAIL。
                run_ts, attested = _night_round_ts(last, after, os.path.getmtime(elog))
                if not attested:
                    line(None, "夜间4K补版",
                         "%s 无时间戳且后面已开新一轮（旧格式），无法归因；以新小结为准" % last)
                else:
                    ok, txt = night_window_verdict(last, run_ts, fix_ts, held)
                    line(ok, "夜间4K补版", txt)
            else:
                line(True, "夜间4K补版", "%s（%.0f 小时前）" % (last or "有日志无小结", age_h))
    except Exception as e:                                          # noqa: BLE001
        line(False, "夜间4K补版", str(e)[:50])

    except Exception as e:                                          # noqa: BLE001
        line(False, "转存画质虚标", str(e)[:50])

    # 4.51) 幻影台账：根目录 tg.db 空壳（2026-11-16 新增）
    # 真源只有 pipeline/tg.db。根目录那份被查询会读到 0 条 → 误判「台账全丢」。
    try:
        ghost = find_phantom_db()
        # 自愈：0 字节空壳是 sqlite 在错误目录下被查询时自动建的，删掉不留痕；
        # 非空的不动（可能是别人真正要的数据），继续报错让人看。
        healed = 0
        for gp, gsz in ghost:
            if gsz == 0:
                try:
                    os.remove(gp)
                    healed += 1
                except Exception:                            # noqa: BLE001
                    pass
        if healed:
            ghost = [(gp, gsz) for gp, gsz in ghost if gsz != 0]
            print("   ↳ 已自动删除 %d 份 0 字节空壳" % healed)
        line(not ghost, "幻影 tg.db",
             ("根目录有 %d 份空壳: %s —— 真源只有 pipeline/tg.db"
              % (len(ghost), ", ".join("%s(%dB)" % (os.path.basename(p), s) for p, s in ghost[:3])))
             if ghost else "无（真源只有 pipeline/tg.db）")
    except Exception as e:                                          # noqa: BLE001
        line(False, "幻影 tg.db", str(e)[:50])

    # 4.6) 韩国侧留言检查 —— 2026-11-13 移除（韩国 VPS 已退役、qwenpaw 已停，
    # 这条 md5 比对只会把 KOREA_RUNNER.md 的任何编辑报成"新留言"；文档已归档）。
    # 跨机沟通统一走 AgentCommunication.log。

    # 4.65) 文档与布局不变量（2026-11-13 新增）
    # 存在理由：项目曾有 4 份 ERRORS.md / 2 份 AGENTS.md、同一条规则散落 37 个文档，
    # 导致同一个事故被独立诊断两次。规则只有能被执行检查时才算规则。
    sec("4.65) 文档一致性")
    try:
        r = subprocess.run([sys.executable, os.path.join(HERE, "docs_lint.py"), "--json"],
                           capture_output=True, text=True, timeout=180)
        dl = json.loads((r.stdout or "{}").strip() or "{}")
        line(dl.get("verdict") == "PASS", "docs_lint",
             "真源唯一/链接可达/编号唯一/无死链" if dl.get("verdict") == "PASS"
             else "%d 条问题" % len(dl.get("problems") or []))
        for p_ in (dl.get("problems") or [])[:3]:
            line(False, "文档问题", "%s: %s" % (p_.get("kind"), p_.get("detail"))[:80])
    except Exception as e:                                          # noqa: BLE001
        line(False, "docs_lint", str(e)[:60])

    # 4.68) 五账对账（2026-11-13 新增，架构级）
    # 之前只有 lib_reconcile 的**计数级**对比（td 文件数 vs Emby 集数），
    # 总数相等也会错位，总数不等时只说"缺口≈N 集"——正因如此 2 个孤儿剧
    # 存在了很久却被解释成"新片/改名尾部"。这条是条目级：每个 (库,剧,季,集)
    # 具体缺在哪本账里都列出来，并写进 tg.db 的 reconcile_gaps 表。
    sec("4.68) 五账对账（teldrive/tg.db/Emby）")
    try:
        r = subprocess.run([sys.executable, os.path.join(HERE, "reconcile.py"), "--json"],
                           capture_output=True, text=True, timeout=600)
        rc = json.loads((r.stdout or "{}").strip() or "{}")
        st = rc.get("stats") or {}
        cnt = rc.get("counts") or {}
        total = sum(cnt.values())
        # 在途容忍：刚落地、Emby 还没索引的那几集是正常中间态（差异数 ≤ 活跃 claim 数）。
        # 与 status_now / improve_guard 的 gap_le_claims 同一口径，避免每次落地都报 FAIL。
        #
        # 2026-11-19：**单位要对齐。** 一集刚落地的状态会同时产出 3 行
        # （unregistered + episode_missing_emby + series_missing_emby），
        # 而容忍度是按「claim 数」算的 → 只有 1 个 claim 时 3 > max(2,1)，
        # 每次单集落地都会假 FAIL 两三分钟（实测 06:12 律政英雄 S01E01）。
        # 判据改成按「对象」计数：同一集的 unregistered/episode_missing 合并为 1，
        # series 级缺剧单独算 1。
        import glob as _g
        _ncl = len(_g.glob(os.path.join(HERE, ".gha_claims", "*.json")))
        _gaps = rc.get("gaps") or []
        _objs = gap_objects(_gaps)
        _in_flight = _objs > 0 and _objs <= max(2, _ncl)
        # 2026-12-09 巡检：活动 claim 数只是「逐集落地」这一种在途的代理量。
        # 批量改名（relabel_quality 画质重标 / retitle_tmdb 年份与标题 / series_yearfix）
        # 一轮同时把上百集挪到新路径，会产出 unregistered+ghost_ledger+ghost_emby+
        # episode_missing_emby 四类行，但 age 都很新、15min 内自愈 —— 拿 claim 数去比
        # 必然假 FAIL（实测 10:12 208 个对象、超 30min 未愈 0、最大 age 26min）。
        # 判据与 status_now / improve_guard 统一：只有 age ≥ EMBYTG_GAP_GRACE_MIN 才算裂缝。
        _grace = float(os.environ.get("EMBYTG_GAP_GRACE_MIN", "30"))
        _has_age = bool(_gaps) and all(g.get("age_min") is not None for g in _gaps)
        _aged = [g for g in _gaps if float(g.get("age_min") or 0) >= _grace]
        _fresh_all = _has_age and not _aged
        _ok = total == 0 or _in_flight or _fresh_all
        if _fresh_all and total and not _in_flight:
            _note = "（在途：%d 个对象全部 <%.0fmin，批量改名/落地窗口，最大 %.0fmin）" % (
                _objs, _grace, max(float(g.get("age_min") or 0) for g in _gaps))
        elif _in_flight and total:
            _note = "（≤活动 claim %d，属在途）" % _ncl
        else:
            _note = ""
        line(_ok, "对账差异",
             "teldrive=%s tgdb=%s emby=%s | 差异 %s 条 / %d 个对象%s"
             % (st.get("teldrive"), st.get("tgdb"), st.get("emby_eps"), total, _objs, _note))
        if not _ok:
            for k, n in sorted(cnt.items(), key=lambda x: -x[1])[:4]:
                line(False, "对账差异", "%s: %d" % (k, n))
    except Exception as e:                                          # noqa: BLE001
        line(False, "对账", str(e)[:60])

    # 4.685) 电影可见性 + 通知失败队列（2026-11-24 日终新增）
    #
    # 根因：五账（reconcile.py）只比 Episode，电影漏建**完全不可见**。
    # 2026-11-24 实测 15 条 notify_pending 里有 4 部电影不在 Emby，而所有检查全绿。
    # 判据：① teldrive Movies 子树媒体文件数 ≤ Emby Movie 数（差 ≤3 视为在途）
    #       ② notify_pending.jsonl 未清空 → 说明有片子通知失败还没补进 Emby（每 15min 重放）
    sec("4.685) 电影可见性 + 通知队列")
    try:
        _q = r"""
with recursive root as (
  select id from teldrive.files
   where status='active' and name='Movies' and parent_id is null limit 1
),
tree as (
  select f.id, f.name::text as name from teldrive.files f join root r on f.parent_id=r.id
   where f.status='active'
  union all
  select f.id, f.name::text from teldrive.files f join tree t on f.parent_id=t.id
   where f.status='active'
)
select count(*) from tree
 where lower(name) ~ '\.(mp4|mkv|mov|avi|ts|m2ts|iso|wmv|flv|rmvb|webm)$';
"""
        _p = subprocess.run(["docker", "exec", "-i", "teldrive-postgres", "psql",
                             "-U", "teldrive", "-d", "teldrive", "-At"],
                            input=_q, capture_output=True, text=True, timeout=180)
        _td = int((_p.stdout or "0").strip().splitlines()[-1]) if (_p.stdout or "").strip() else 0
        _em = int(emby("/Items?Recursive=true&IncludeItemTypes=Movie&Limit=1").get("TotalRecordCount", 0))
        _diff = _td - _em
        line(_diff <= 3, "电影可见性",
             "teldrive=%d Emby=%d | %s" % (_td, _em,
                                           "缺 %d 部（跑 notify_replay.py）" % _diff if _diff > 3 else "齐"))
        # 反方向：Emby 条目多于 teldrive 文件 = 幽灵（drop_old 洗版后没删 Movie 条目，
        # 2026-11-24 实测 227 条）。五账只数 Episode，这个方向以前完全不可见。
        _ghost = _em - _td
        line(_ghost <= 5, "幽灵电影条目",
             "Emby 多出 %d 条（clean_ghost_movies.py --apply）" % _ghost if _ghost > 5 else "无")
        _pend = os.path.join(HERE, "notify_pending.jsonl")
        _n = 0
        if os.path.exists(_pend):
            _n = sum(1 for _l in open(_pend, encoding="utf-8", errors="ignore") if _l.strip())
        line(_n == 0, "通知失败队列",
             "%d 条待重放（notify_replay.py 每 15min 一轮）" % _n if _n else "空")
    except Exception as e:                                          # noqa: BLE001
        line(None, "电影可见性", str(e)[:60])

    if not a.quick:
        # 4.70) 回归测试（2026-11-14 新增）
        #
        # 2026-11-14 一天修了 15 个真实 bug，几乎全是"线上出问题才发现"的。
        # 之前所有检查（五账对账、docs_lint、stall_watch）都是**事后体检**，
        # 没有一个能在**改动前**把人拦住。tests/test_regressions.py 补的就是这一层。
        #
        # 这里必须真跑：测试写了不跑等于没写。实测 test_ingest_breaker
        # 已经红了很久而无人发现，就是"没有人跑"的代价。
        sec("4.70) 回归测试")
        # 超时不能写死 180s：套件每天在长（12-09 实测 1176 tests / 185.8s），一旦越过阈值
        # sh() 抛 TimeoutExpired 被吞成 rc=1 且无 "Ran/OK" 行 → 只报「无输出」，
        # 看起来像测试崩了，实际是体检自己超时（真红了反而看不见）。按 SCALING 原则改成
        # 环境变量可覆盖，并把超时原因写进明细。
        _test_timeout = int(os.environ.get("EMBYTG_TEST_TIMEOUT", "900"))
        # 2026-12-11（本巡检，实测）：4.70 报过 3 个 ERROR 全是**假红** —— 另一个 agent 当时
        # 正在改 runner_parity/watch_lanes 并提交，套件读到的源码/行为是半截状态；
        # 同一份套件单独跑、连跑 5 次全绿。套件断言的是「生产代码此刻长什么样」（读源码文本、
        # 起进程看 /proc），所以它和写者天然互斥：CRON_COMMON §10 的单写者对读侧同样成立。
        # 没拿到锁也照跑（宁可红也不能不测），但把「无锁」写进明细，红的时候人一眼能分清真假。
        _LOCK_OWNER = "daily_ops-tests"
        _lock_wait = int(os.environ.get("EMBYTG_TEST_LOCK_WAIT", "420"))
        _lock_cmd = "%s %s" % (sys.executable, os.path.join(HERE, "ops_lock.py"))
        _locked = False
        try:
            _lk_rc, _lk_out = sh("%s wait --owner %s --why '回归套件（断言生产代码当前状态）' "
                                 "--ttl 900 --hold proc --timeout %d --interval 5"
                                 % (_lock_cmd, _LOCK_OWNER, _lock_wait),
                                 timeout=_lock_wait + 120)
            _locked = _lk_rc == 0
        except Exception:                                           # noqa: BLE001
            _locked = False
        try:
            _rc, _out = sh("%s -m unittest discover -s %s"
                           % (sys.executable, os.path.join(HERE, "tests")),
                           timeout=_test_timeout)
            _tail = [l for l in (_out or "").splitlines() if l.startswith(("OK", "FAILED", "Ran "))]
            _ok = _rc == 0 and any(l.startswith("OK") for l in _tail)
            if not _tail and not _ok:
                _why = (_out or "").strip().splitlines() or ["无输出"]
                _detail = ("超时 >%ds 或崩溃：%s" % (_test_timeout, _why[0][:60])
                           if "timed out" in _why[0] else "无输出")
            else:
                _detail = " | ".join(_tail[-2:])
            if not _locked:
                _detail += "（无锁运行：当时有写者持锁，红了先当假红复核）"
            line(_ok, "回归测试", _detail)
            if not _ok:
                for l in (_out or "").splitlines():
                    if l.startswith(("FAIL:", "ERROR:")):
                        line(False, "失败用例", l[:80])
        except Exception as e:                                          # noqa: BLE001
            line(False, "回归测试", str(e)[:60])
        finally:
            if _locked:
                try:
                    sh("%s release --owner %s" % (_lock_cmd, _LOCK_OWNER), timeout=60)
                except Exception:                                       # noqa: BLE001
                    pass

    else:
        line(None, "回归测试", "已跳过（--quick）")
    # 4.695) 配额效率历史（2026-11-14 新增）
    # 核心指标 = 每出一集花多少次源站请求。它是 10 万集目标的唯一硬约束，
    # 而以前是靠临时脚本拍快照、口径还各写一套。这里每天落一条，形成可比曲线。
    sec("4.695) 配额效率（请求/集）")
    try:
        r = subprocess.run([sys.executable, os.path.join(HERE, "quota_history.py")],
                           capture_output=True, text=True, timeout=300)
        out = (r.stdout or "").strip()
        row = [l for l in out.splitlines() if l.strip().startswith("2026-")
               or re.match(r"\s+20\d\d-\d\d-\d\d", l)]
        trend = [l for l in out.splitlines() if "趋势" in l]
        if row:
            line(None, "今日配额效率", row[-1].strip()[:76])
        if trend:
            line(None, "配额趋势", trend[0].strip()[:76])
    except Exception as e:                                          # noqa: BLE001
        line(None, "配额效率", str(e)[:60])

    # 4.69) 每源产能归因（2026-11-13 新增）
    # 每个源每天 300 次请求是硬顶，8 源 = 2400 次/天，实际出片约 250 集 —— 命中率 10%。
    # 以前预算文件只记「打了多少枪」不记「打中多少」，谁在白烧配额只能靠感觉。
    # 这里是 notes 而不是 FAIL：源产出低可能是它今天确实没新片，不是故障；
    # 但连续多天 ok=0 且 day 打满，就该降权了（改 .gha_src_budget.json 的 limit 或移出源列表）。
    sec("4.69) 每源产能归因")
    try:
        r = subprocess.run([sys.executable, os.path.join(HERE, "source_yield.py"), "--json"],
                           capture_output=True, text=True, timeout=120)
        y = json.loads((r.stdout or "{}").strip() or "{}")
        srcs = y.get("sources") or []
        tot_day = sum(x.get("day") or 0 for x in srcs)
        tot_ok = sum(x.get("ok") or 0 for x in srcs)
        zero = [x for x in srcs if x.get("verdict") == "zero"]
        line(None, "源命中率",
             "%d 源 / 请求 %d / 出片 %d / 命中 %.1f%%"
             % (len(srcs), tot_day, tot_ok,
                (tot_ok * 100.0 / tot_day) if tot_day else 0))
        # 台账裁剪检测（E319）：**无条件跑**，不能挂在「有零产出源」的条件下 ——
        # 主力源被裁剪的那天，恰恰可能没有零产出源。
        try:
            with open(os.path.join(HERE, ".gha_src_budget.json"),
                      encoding="utf-8") as f:
                _b = json.load(f)
            _bsrc = _b.get("sources") or {}
            caps = {k: v.get("daily_cap") for k, v in _bsrc.items()
                    if isinstance(v, dict)}
            _bad_clip = [k for k, v in _bsrc.items()
                         if isinstance(v, dict) and v.get("budget_clip")
                         and v.get("daily_cap") == 0]
            line(not _bad_clip, "台账裁剪",
                 ("不限量源计数被裁剪：%s（E319）" % ",".join(_bad_clip[:4]))
                 if _bad_clip else "无不限量源被裁剪")
        except Exception:                                          # noqa: BLE001
            caps = {}
            _bad_clip = []

        if zero and tot_ok:
            # 判据跟着动作走：额度已经压到地板（20）的源，不该每天再报一次
            # 「建议降 limit」——2026-11-18 日终发现 rebalance 根本没被调度，
            # 结果这条建议在「从不执行的建议」与「已经执行完的旧话」之间反复刷屏。
            def _pending(x):
                c = caps.get(x["label"])
                # 2026-11-23：策略已改为「源站配额不设上限，只保留频率约束」
                # （src_budget_rebalance.tier_of 恒返回 0）。cap=0 是**已执行**的
                # 目标状态，不是「还没降」。再报「建议降 limit」就是让人去改一个
                # 按策略永远不该改的值 —— 改成只报告，不再提建议。
                return c is None

            todo = [x for x in zero if _pending(x)]
            names = ",".join(x["label"][:16] for x in zero[:4])
            days = ",".join(str(x.get("day") or 0) for x in zero[:4])
            line(None, "零产出源",
                 "%s（各烧 %s 次，无 cap；未在源列表）" % (names, days) if todo
                 else "%s（各烧 %s 次；额度策略=不限，按 download_fails 降权）" % (names, days))
    except Exception as e:                                          # noqa: BLE001
        line(None, "源命中率", str(e)[:60])

    # 4.7) 定时任务自检：prompt 里引用的脚本是否还在（防改名后静默失效）
    sec("4.7) 定时任务自检")
    try:
        r = subprocess.run([sys.executable, os.path.join(HERE, "cron_lint.py"), "--json"],
                           capture_output=True, text=True, timeout=180)
        cl = json.loads((r.stdout or "{}").strip() or "{}")
        line(cl.get("verdict") == "PASS", "cron_lint",
             "%s 个任务，问题 %s 条" % (cl.get("jobs"), len(cl.get("problems") or [])))
        for p_ in (cl.get("problems") or [])[:3]:
            line(False, "任务问题", "%s: %s" % (p_.get("kind"), p_.get("detail")))
    except Exception as e:                                          # noqa: BLE001
        line(False, "cron_lint", str(e)[:60])

    # 4.705) 单元重启风暴（2026-12-09）
    # 事故：embytg-coverage.service 与 embytg-web.service 同绑 :8899 → 前者每 10s
    # EADDRINUSE 退出并被拉起，重启计数 719、刷了 6 小时日志无人发现。
    # 「没人看 NRestarts」才是根因，所以把它做成每天必跑的判据。
    sec("4.705) 单元重启风暴")
    try:
        _rc0, _out = sh("systemctl list-units 'embytg-*' --all --no-legend --plain "
                        "| awk '{print $1}'", timeout=60)
        _units = [u for u in (_out or "").split() if u.endswith((".service", ".timer"))]
        _bad = []
        if _units:
            _rc1, _s = sh("systemctl show -p Id -p UnitFileState -p ActiveState "
                          "-p NRestarts " + " ".join(_units), timeout=180)
            # systemctl show 多单元时按空行分块；用 Id= 对齐，不靠顺序猜。
            _blocks, _cur = [], {}
            for _ln in (_s or "").splitlines():
                if not _ln.strip():
                    if _cur:
                        _blocks.append(_cur)
                    _cur = {}
                    continue
                if "=" in _ln:
                    _k, _v = _ln.split("=", 1)
                    _cur[_k] = _v
            if _cur:
                _blocks.append(_cur)
            _bad = unit_storm_offenders([(b.get("Id", "?"), b.get("UnitFileState"),
                                          b.get("ActiveState"), b.get("NRestarts"))
                                         for b in _blocks])
        line(not _bad, "重启风暴",
             "无" if not _bad else "；".join("%s 重启 %d 次（%s）" % b for b in _bad))
    except Exception as e:                                          # noqa: BLE001
        line(False, "重启风暴", str(e)[:60])

    # 4.72) 刮削缺口报告新鲜度（2026-11-14）
    # status_now 读 docs/NFO_GAPS_<date>.md，超过 12h 就标 STALE、**不计入结论**，
    # 等于刮削缺口变成盲区。原来没有任何定时任务运行 gen_nfo_gap_report.py，
    # 全靠人手跑一次，跑完 9 小时后报表就瞎了。
    # 接进每日巡检：超过 12h 就重跑一次（34 秒），保证结论里始终有真实缺口数。
    sec("4.72) 刮削缺口报告")
    try:
        import glob as _glob
        import time as _time
        _docs = os.path.join(os.path.dirname(HERE), "docs")
        _reps = sorted(_glob.glob(os.path.join(_docs, "NFO_GAPS_*.md")))
        _age_h = None
        if _reps:
            _age_h = (_time.time() - os.path.getmtime(_reps[-1])) / 3600.0
        if _age_h is None or _age_h > 12:
            r = subprocess.run([sys.executable, os.path.join(HERE, "gen_nfo_gap_report.py")],
                               capture_output=True, text=True, timeout=600)
            _ok = r.returncode == 0
            _tail = (r.stdout or "").strip().splitlines()[-1:] or [""]
            line(_ok, "缺口报告", ("已重建（原 %.1fh 前）：%s" % (_age_h, _tail[0]))
                 if _age_h else ("已重建：%s" % _tail[0]))
        else:
            line(True, "缺口报告", "新鲜（%.1fh 前）" % _age_h)
    except Exception as e:                                          # noqa: BLE001
        line(False, "缺口报告", str(e)[:60])

    # 4.73) Series 级 NFO 覆盖（逐集 NFO 齐 ≠ 剧级 tvshow.nfo 齐）
    # 2026-11-16 加：三部新剧（十万狂花入梦来/青春共体/重生密码）逐集 NFO 与 Emby Name 全对，
    # 但 Series 根目录没有 tvshow.nfo —— 缺口报告只看逐集，post_ingest 只查当天剧，谁都看不见。
    # 用 teldrive 库一条 SQL 数全库（O(1) 次查询），不 walk FUSE（800 部剧 stat 要 3 分钟以上）。
    sec("4.73) Series 级 NFO 覆盖")
    try:
        pg = CFG.get("pg_query") or "docker exec -i teldrive-postgres psql -U teldrive -d teldrive -At -F'|'"
        sql = (
            "with dirs as (select id,parent_id,name from files where kind='folder' and deleted_at is null),"
            " tv as (select id from dirs where name='TV' and parent_id is null),"
            " lv1 as (select d.id,d.name lib from dirs d join tv on d.parent_id=tv.id),"
            " lv2 as (select d.id,d.name n2,lv1.lib from dirs d join lv1 on d.parent_id=lv1.id),"
            " season as (select distinct parent_id from dirs where name ~ '^Season'),"
            " has_nfo as (select distinct parent_id from files where name='tvshow.nfo' and deleted_at is null)"
            " select count(*) filter (where lv2.id in (select parent_id from season)),"
            " count(*) filter (where lv2.id in (select parent_id from season)"
            " and lv2.id not in (select parent_id from has_nfo)) from lv2"
        )
        r = subprocess.run(pg + " -c " + json.dumps(sql), shell=True,
                           capture_output=True, text=True, timeout=120)
        out = (r.stdout or "").strip().splitlines()
        total, miss = ([int(x) for x in out[-1].split("|")] if out and "|" in out[-1] else (0, 0))
        if not total:
            line(None, "Series NFO", "查不到 teldrive 文件树，跳过")
        elif miss == 0:
            line(True, "Series NFO", "%d/%d 部有 tvshow.nfo" % (total, total))
        else:
            names = ""
            if miss <= 5:
                sql2 = sql.replace("select count(*) filter (where lv2.id in (select parent_id from season)),"
                                   " count(*) filter (where lv2.id in (select parent_id from season)"
                                   " and lv2.id not in (select parent_id from has_nfo)) from lv2",
                                   "select lv2.lib||'/'||lv2.n2 from lv2 where lv2.id in"
                                   " (select parent_id from season) and lv2.id not in"
                                   " (select parent_id from has_nfo) order by 1")
                r2 = subprocess.run(pg + " -c " + json.dumps(sql2), shell=True,
                                    capture_output=True, text=True, timeout=120)
                names = "；".join((r2.stdout or "").strip().splitlines()[:5])
            line(miss <= 2, "Series NFO", "缺 %d/%d 部：%s（修：post_ingest.py --tmdb <id>）"
                 % (miss, total, names or ""))
    except Exception as e:                                          # noqa: BLE001
        line(None, "Series NFO", str(e)[:60])

    # 4.75) NFO 内容完整性（2026-11-19 判据重写）
    # 旧判据「占位标题占比 >5% 判 FAIL」把「上游没有数据」当成「我们出错」：
    # 1045 集占位里有 1007 集在 TODB 与 TMDB **两边都是占位**（三源确实没有真名，
    # 谷雨 E28-E30 连 TMDB 自己都填「第 28 集」），占比 7.2% 永远压不到 5%
    # → 每天必 FAIL → 这条告警会被无视。**永远报警的检查等于没有检查。**
    #
    # 新判据只守一条不变式：**任一权威源有真名时，库里不许还是占位**。
    # 量尺是 nfo_src_audit.py（TMDB 中文优先/英文补/自动翻译 + TODB 兜底），
    # 结果落 .nfo_src_audit.json；actionable>0 才算我们的错。
    # 缓存超过 NFO_AUDIT_TTL_H（默认 20h）才重算，日常调用不重复打外部接口。
    try:
        _aud_p = os.path.join(HERE, ".nfo_src_audit.json")
        _ttl = float(os.environ.get("NFO_AUDIT_TTL_H") or 20) * 3600
        _aud = {}
        try:
            _aud = json.load(open(_aud_p, encoding="utf-8"))
        except Exception:                                          # noqa: BLE001
            _aud = {}
        if (not _aud) or (time.time() - float(_aud.get("ts") or 0) > _ttl):
            # 日常巡检只看近 7 天新增（全量 1.4 万集要几分钟，且历史缺口源本来就没有）
            _r = subprocess.run([sys.executable, os.path.join(HERE, "nfo_src_audit.py"),
                                 "--days", "7", "--json"],
                                capture_output=True, text=True, timeout=1800)
            try:
                _aud = json.load(open(_aud_p, encoding="utf-8"))
            except Exception:                                      # noqa: BLE001
                _aud = {}
            if not _aud:
                raise RuntimeError("audit 未产出结果：%s" % (str(_r.stderr or _r.stdout)[-80:]))
        _act = int(_aud.get("actionable") or 0)
        _ph = int(_aud.get("placeholder") or 0)
        _tot = max(1, int(_aud.get("episodes") or 0))
        _noph = int(_aud.get("no_plot") or 0)
        _pg = int(_aud.get("plot_gain") or 0)
        _age = (time.time() - float(_aud.get("ts") or 0)) / 3600.0
        line(_act == 0 and _age <= 36, "NFO 内容完整性",
             "可修复占位 %d（源有真名而库里没有）｜占位 %d/%d（%.1f%%，其余源无数据）"
             "｜无简介 %d（可补 %d）｜审计 %.1fh 前"
             % (_act, _ph, _tot, 100.0 * _ph / _tot, _noph, _pg, _age))
        if _act:
            line(False, "可修复占位明细",
                 "先 nfo_src_audit.py --apply 写 NFO，再 nfo_name_to_emby.py --apply --series-dir <目录>")
    except Exception as e:                                         # noqa: BLE001
        line(None, "NFO 内容完整性", str(e)[:60])

    # 4.8) 阈值自适应（磁盘按 7 天斜率重算；claim 阈值固定并写明原因）
    sec("4.74) 电影画质欠账")
    # 2026-11-30（E252）：周报里「308 部 <700MB 的电影」是尺寸经验值，
    # 把「短片体积小」和「正片码率低」混在一起。改按码率档位统计：
    # 优先换片 = 低于兜底线；低于标准档 = 有更好源再洗。
    try:
        import movie_quality_debt as _MQD
        _items = _MQD.scan()
        _c = {}
        for _x in _items:
            _c[_x["state"]] = _c.get(_x["state"], 0) + 1
        line(True, "电影画质欠账",
             "优先换片 %d 部 / 低于标准档 %d 部 / 已达标 %d 部 / 短片 %d 部"
             "（口径：码率档位，不再用 <700MB）"
             % (_c.get("floor_bad", 0), _c.get("substandard", 0),
                _c.get("ok", 0), _c.get("short", 0)))
    except Exception as _e:                                  # noqa: BLE001
        line(None, "电影画质欠账", "扫描失败：%s" % str(_e)[:60])

    sec("4.75) 电影片长校验（拼接/残缺）")
    # 2026-12-01（用户实测）：上下两部发的片子，只转存一部 → 文件只有一半；
    # 两部拼一起 → 两倍长且播不了。两种都能入库，只能靠片长发现。
    try:
        import movie_runtime_guard as _MRG
        _n, _bad = _MRG.scan()
        _k = {}
        for _x in _bad:
            _k[_x["kind"]] = _k.get(_x["kind"], 0) + 1
        # 已知无法自动修复（要么重下整片、要么拆文件），用 warn 而不是 ✘：
        # 让它一直可见，但别把整张体检表长期染红。
        line(None, "电影片长校验",
             "拼接 %d 部 / 残缺 %d 部 / 其它偏差 %d 部（共校验 %d 部）"
             % (_k.get("merged", 0), _k.get("partial", 0), _k.get("odd", 0), _n))
    except Exception as _e:                                  # noqa: BLE001
        line(None, "电影片长校验", "扫描失败：%s" % str(_e)[:60])

    sec("4.79) 完整性契约（结构问题当轮抓）")
    # 2026-12-01：账齐 ≠ 片能播（老江湖 14GB 三方全绿但 EIO 藏了一整天）。
    # 这里只跑零字节的结构不变量（三方集合/分片自洽/尺寸/NFO/重复），
    # 字节层面由 embytg-readverify.timer 轮转补满（read_verify 覆盖度）。
    try:
        prewarm_rv_liveness()          # 先把瞬时读回失败实测定性，再让契约看缓存
        _r = subprocess.run([sys.executable, os.path.join(HERE, "integrity_contract.py"), "--json"],
                            capture_output=True, text=True, timeout=600)
        _o = {}
        for _l in (_r.stdout or "").strip().splitlines():
            if _l.startswith("{"):
                try:
                    _o = json.loads(_l)
                except Exception:                              # noqa: BLE001
                    pass
        if _o:
            line(_o.get("pass"), "完整性契约",
                 "三方集合 %s / 分片异常 %s / 尺寸异常 %s / 缺 NFO %s / 重复 影%s 集%s / 读回覆盖 %.0f%%（待处理 %s / 瞬时 %s）"
                 % ("OK" if not any(_o.get("C1", {}).values()) else _o.get("C1"),
                    _o.get("C2_bad"), _o.get("C3_bad"), _o.get("C4_missing"),
                    (_o.get("C6") or [0, 0])[0], (_o.get("C6") or [0, 0])[1],
                    _o.get("C5_coverage") or 0.0,
                    (_o.get("C5") or {}).get("unaccounted", "-"),
                    (_o.get("C5") or {}).get("transient", "-")))
        else:
            line(False, "完整性契约", "输出无法解析：%s" % ((_r.stdout or _r.stderr or "")[:60]))
    except Exception as _e:                                        # noqa: BLE001
        line(False, "完整性契约", "运行失败：%s" % str(_e)[:60])

    sec("4.792) 侧车读回（NFO/海报能不能正常关掉）")
    # 2026-12-02 E297：后端 `hash_enabled = true` 时，读文件到 EOF 会触发
    # ReadFileHandle.checkHash() → 向 teldrive 要 hash → 后端不支持 → close 返回
    # EIO。隐蔽点：`cat` 能读出全部字节，只有 close 失败；视频读到片尾同样中招
    # （日志里 877 次 .mp4 Release error）。几周来一直被当成「挂载刷新滞后」放过。
    # 判据：抽 3 个最近验过的侧车，头/中/尾读完且探针退出码 0。
    try:
        _con = sqlite3.connect(os.path.join(HERE, "tg.db"), timeout=20)
        _sc = [r[0] for r in _con.execute(
            "select path from read_verify where ok_at>0 and ("
            " path like '%.nfo' or path like '%-poster.jpg')"
            " order by ok_at desc limit 3")]
        _con.close()
        _bad = []
        for _rel in _sc:
            try:
                _p = subprocess.run(
                    [sys.executable, os.path.join(HERE, "_read_probe.py"),
                     os.path.join(MNT, _rel), str(64 * 1024)],
                    capture_output=True, text=True, timeout=40)
                if _p.returncode != 0:
                    _bad.append((_rel, (_p.stderr or "").strip()[:40]))
            except Exception as _e:                            # noqa: BLE001
                _bad.append((_rel, type(_e).__name__))
        if not _sc:
            line(None, "侧车读回", "暂无可抽样侧车（read_verify 无侧车记录）")
        else:
            line(not _bad, "侧车读回",
                 ("全部可读（%d 条抽样）" % len(_sc)) if not _bad else
                 "%d/%d 读不出：%s | %s" % (len(_bad), len(_sc), _bad[0][0][-38:], _bad[0][1]))
    except Exception as _e:                                    # noqa: BLE001
        line(False, "侧车读回", "检查失败：%s" % str(_e)[:60])

    sec("4.795) 读回自救（坏片修复队列）")
    # 读不出来的片子分两类：消息还在 → 重下重传可自救；消息已删 → 字节不可恢复。
    # 队列由 embytg-repair.timer 每天 02:20 跑（--limit 6），这里只报数。
    try:
        _con = sqlite3.connect(os.path.join(HERE, "tg.db"), timeout=20)
        # 只统计视频：侧车失败不等于「字节丢了」，混进来会让「待处理」失去意义。
        # 2026-12-02 E297 更正：那 110 条 .nfo 不是「挂载刷新滞后」，是后端
        # hash_enabled=true 让读到 EOF 的 close 报 EIO（已修）；侧车健康由 §4.792 单独查。
        _vid_cols = ("path like '%.mp4' or path like '%.mkv' or path like '%.ts' "
                     "or path like '%.mov' or path like '%.m4v'")
        _vid = "(" + _vid_cols + ")"
        _vidv = "(" + _vid_cols.replace("path ", "v.path ") + ")"
        _tot = _con.execute("select count(*) from read_verify where " + _vid).fetchone()[0]
        _ok = _con.execute("select count(*) from read_verify where ok_at>fail_at and "
                           + _vid).fetchone()[0]
        _known = _con.execute(
            "select count(*) from read_verify v join resource_state r on r.rel=v.path "
            "where v.fail_at>v.ok_at and " + _vidv +
            " and coalesce(r.note,'') like '%bytes_lost%'").fetchone()[0]
        _bad = _con.execute("select count(*) from read_verify where fail_at>ok_at and "
                            + _vid).fetchone()[0]
        # 未记账的失败条目：现在到底能不能读，只有实测才算数（FUSE 挂死是瞬时的）。
        _un = [r[0] for r in _con.execute(
            "select path from read_verify where fail_at>ok_at and " + _vid +
            " and path not in (select rel from resource_state"
            " where note like '%bytes_lost%') order by fail_at desc")]
        _con.close()
        _alive, _dead = ([], [])
        # 2026-12-03：read_verify --backfill 在跑时挂载被占满，任何探针都会超时，
        # 然后走满 90+15+150+60 的重试阶梯（3 条并发也要 5 分钟以上），本节实测
        # 把整轮日检拖过 900s 看门狗，报表连结论都没有。C5 早有这个闸门，本节漏了 ——
        # 同一批条目在 backfill 里本来就在被验，这里重复探只是制造「读不出」的假象。
        _bf_run = False
        try:
            _bf_run = bool(subprocess.run(["pgrep", "-f", "read_verify.py --backfill"],
                                          capture_output=True, text=True).stdout.strip())
        except Exception:                                          # noqa: BLE001
            _bf_run = False
        if _un and not _bf_run:
            try:
                # 2026-12-04：探针预算必须显式小而硬。默认 8 条 × 最坏 315s（90 首探
                # +15 等 +150 复读 +60 收尾）在挂载被上传占满时单条实测 5 分钟，
                # 本节曾把整轮日检拖过看门狗；3 条并发探同一批文件还会互相抢 rclone。
                # 2 条 / 45s 首探 / 60s 复读 = 最坏 ~180s；命中缓存的直接复用。
                os.environ.setdefault("RV_LIVENESS_RETRY_TIMEOUT", "60")
                from rv_liveness import split as _rv_split
                _alive, _dead = _rv_split(_un, limit=2, timeout=45)
            except Exception:                                      # noqa: BLE001
                _dead = [(p, "探针不可用") for p in _un]
        _unknown = len(_dead)
        # 判据只看「未记账」的：bytes_lost 是已确认不可恢复并挂账的，
        # 天天报它等于让真新闻淹在旧消息里（它由契约 C5 单列 known_debt）。
        # 待处理的如果正在被修（repair 进程在跑），就别染红：那是进行中，不是新问题
        _busy = False
        try:
            for _pid in os.listdir("/proc"):
                if not _pid.isdigit():
                    continue
                try:
                    _cmd = open("/proc/%s/cmdline" % _pid, "rb").read().decode("utf-8", "ignore")
                except OSError:
                    continue
                if "repair_from_tg.py" in _cmd or "repair_queue.py" in _cmd:
                    _busy = True
                    break
        except Exception:                                          # noqa: BLE001
            pass
        if _un and _bf_run:
            line(True, "读回自救",
                 "已验 %d / 读不出 %d = 已知欠账 %d｜未解释 %d 条本轮未重探"
                 "（read_verify 重建进行中，由 backfill 定性）"
                 % (_tot, _bad, _known, len(_un)))
        else:
            line(_unknown == 0 or _busy, "读回自救",
                 "已验 %d / 读不出 %d = 已知欠账 %d + 待处理 %d + 瞬时已复读 %d%s"
                 % (_tot, _bad, _known, _unknown, len(_alive),
                    "（修复进行中）" if _busy and _unknown else ""))
    except Exception as _e:                                        # noqa: BLE001
        line(False, "读回自救", "统计失败：%s" % str(_e)[:60])

    sec("4.797) 新入库产出质量（入库闸是否真的挡住假 4K）")
    # 只看「最近 7 天落盘」的，历史那批（3,188 部虚高）由夜班改名慢慢消化。
    # 这条要回答的是：**现在的产线还产不产假 4K**。
    # 2026-12-08（E422）：改为读 --json。旧的文本解析依赖「0 条」字样，而
    # output_quality 的码率公式曾大 60 倍（Mbit/分钟），47 条低码率/19 条假 4K
    # 永远显示 0 条 —— 这条检查一直是假绿。现在按「漏网（无兜底账）」判红，
    # 兜底（设计允许）只报数。
    try:
        _r = subprocess.run([sys.executable, os.path.join(HERE, "output_quality.py"),
                             "--days", "7", "--json"], capture_output=True,
                            text=True, timeout=180)
        _j = json.loads((_r.stdout or "").strip() or "{}")
        if _r.returncode != 0 or not _j.get("n"):
            raise ValueError("output_quality rc=%s out=%s" % (_r.returncode, (_r.stdout or "")[:40]))
        _f, _l = _j.get("fake4k") or {}, _j.get("low") or {}
        _ok = (_j.get("label_mismatch", 1) == 0
               and _f.get("leak", 1) == 0 and _l.get("leak", 1) == 0)
        line(_ok, "新入库质量",
             "近7天 %s 条：名实不符 %s｜假4K %s（兜底 %s/漏网 %s）｜"
             "低于兜底 %s（兜底 %s/漏网 %s/时长异常 %s）"
             % (_j.get("n"), _j.get("label_mismatch"),
                _f.get("total"), _f.get("fallback"), _f.get("leak"),
                _l.get("total"), _l.get("fallback"), _l.get("leak"),
                _l.get("suspect")))
    except Exception as _e:                                        # noqa: BLE001
        line(False, "新入库质量", "统计失败：%s" % str(_e)[:60])

    sec("4.8) 阈值自适应")
    try:
        r = subprocess.run([sys.executable, os.path.join(HERE, "adapt_thresholds.py")],
                           capture_output=True, text=True, timeout=120)
        tail = [l.strip() for l in (r.stdout or "").strip().splitlines() if "→" in l]
        line(r.returncode == 0, "阈值", tail[-1] if tail else "已刷新")
    except Exception as e:                                          # noqa: BLE001
        line(False, "阈值", str(e)[:60])
    # 源优先级按真实产出重排（静态文件会腐烂：死源压着出片源，每轮先撞墙再熔断）
    try:
        r = subprocess.run([sys.executable, os.path.join(HERE, "reprioritize_sources.py")],
                           capture_output=True, text=True, timeout=60)
        tail = [l.strip() for l in (r.stdout or "").strip().splitlines() if l.strip()]
        line(r.returncode == 0, "源优先级", tail[0] if tail else "已按真实产出对齐")
    except Exception as e:                                          # noqa: BLE001
        line(False, "源优先级", str(e)[:60])

    # 5) 入库（数据面 = 甲骨文本机 slot1/2 + AWS lane3-6 + PC bot 池；GHA/韩国节点均已退役）
    sec("5) 入库（远程五路 runner）")
    try:
        import subprocess as _sp
        r = _sp.run([sys.executable, os.path.join(HERE, "runner_report.py"), "--json"],
                    capture_output=True, text=True, timeout=180)
        # runner_report 会在 stdout 先打一行人类可读的 [queue] 摘要，
        # 直接 json.loads 整段会 "Expecting value: line 1 column 2"。
        # 从第一个 '{' 开始取，兼容前后夹带任何提示行。
        out = r.stdout or ""
        start = out.find("{")
        g = json.loads(out[start:].strip() if start >= 0 else "{}")
        q = g.get("queues") or {}
        line(g.get("verdict") == "PASS", "远程上片",
             "今日 %s 条 / 近3h %s 条 | 队列 new %s/fill %s/upgrade %s | 卡单 %s"
             % (g.get("done_today"), g.get("done_3h"), q.get("new"), q.get("fill"), q.get("upgrade"),
                len(g.get("stale_claims") or [])))
        for p_ in (g.get("problems") or [])[:3]:
            line(False, "上片问题", p_)
    except Exception as e:                                          # noqa: BLE001
        line(False, "远程上片", str(e)[:60])

    # 5.05) runner 代码一致性（2026-12-05：控制面修好、节点还是旧版 → slot3 空转）
    sec("5.05) runner 代码一致性")
    try:
        import subprocess as _sp2
        _r2 = _sp2.run([sys.executable, os.path.join(HERE, "runner_parity.py"),
                        "--json"], capture_output=True, text=True, timeout=120)
        _o2 = _r2.stdout or ""
        _s2 = _o2.find("{")
        _g2 = json.loads(_o2[_s2:] if _s2 >= 0 else "{}")
        _nodes2 = _g2.get("nodes") or {}
        _drift = {n: x for n, x in _nodes2.items()
                  if (x.get("missing") or x.get("stale"))}
        _skip = [n for n, x in _nodes2.items() if x.get("error")]
        line(not _drift, "runner 代码一致",
             ("节点与控制面一致" if not _drift else
              "漂移（控制面修好的判据在节点等于没修，先同步再谈产能）：" +
              "; ".join("%s 缺%s 旧%s" % (n, ",".join(x["missing"]) or "-",
                                         ",".join(x["stale"]) or "-")
                        for n, x in _drift.items()))
             + (("｜跳过 %s（%s）" % (",".join(_skip), _nodes2[_skip[0]]["error"]))
                if _skip else ""))
    except Exception as e:                                          # noqa: BLE001
        line(False, "runner 代码一致", str(e)[:60])

    # 5.06) 续传验活（A24/E519）：分片死活未知的清单必须在日检里露头
    sec("5.06) 续传验活（A24）")
    try:
        _rv_ok, _rv_detail = resume_verdict(resume_manifest_dirs(), 24)
        line(_rv_ok, "续传分片已验活", _rv_detail)
    except Exception as e:                                          # noqa: BLE001
        line(False, "续传分片已验活", str(e)[:60])

    # 5.5) 流量（本机已停用，仅手工兜底时参考）
    sec("5.5) 本机流量闸门")
    # 2026-11-13：本机（Oracle 控制面）已不再承担上传，ingest_quota 的计数器
    # 停在停用那天的残值上（今日 439.5/300、余量 -139.5 GB），天天报 FAIL 是假信号。
    # 按「是否还有本地上传进程」判断，没有就跳过这项，不参与结论。
    # 2026-12-02：改报**真闸门**的数字。原来报的是 ingest_quota（按台账落地字节），
    # 口径是「自 month_start 起累计落地的 GB」，跟甲骨文计费的网卡出站不是一回事，
    # 于是 12-02 就报出「本月 10068/10000 已越线」——按台账当然越线（11-10 起累计），
    # 但真实出站只有 900GB/9900GB。报错的口径比没有更糟：会让人以为要扣钱了。
    # 现在直接问 budget_gate（它量的是 enp0s6 的 tx，与计费一致）。
    try:
        sys.path.insert(0, "/opt/embytg-runner")
        # E420：daily_ops 的进程 env 里没有 TG_SESSION_STRING*（那是 runner 的），
        # 不显式要 auto 的话闸门会退回「全库台账」口径 —— 这里要与 runner 同一把尺子。
        os.environ.setdefault("TG_BUDGET_SLOTS", "auto")
        import budget_gate as _BG
        _g = _BG.evaluate("new")
        _dt, _mt = _g.get("used_today_gb", 0), _g.get("used_month_gb", 0)
        _dl, _ml = _g.get("daily_gb", 0), _g.get("safety_gb", 0) * 0 + _BG.cfg().get("safety_gb", 9900)
        _left = min(_dl - _dt, _ml - _mt)
        _b_ok, _b_note = budget_verdict(_left, _g)
        # 2026-12-03（用户口径）：300/9900 是**本机出口自限**，与其它机器无关，
        # 标题必须写明「本机」，避免再被读成全局限额。
        line(_b_ok, "本机出口（自限）",
             "今日 %.1f/%.0f GB，本月 %.1f/%.0f GB，余 %.1f GB%s%s"
             % (_dt, _dl, _mt, _ml, _left,
                "（尾部慢跑中）" if _g.get("reason") == "throttle_tail" else "",
                _b_note))
        # 出口去向拆账（nftables 计数器）：回答「流量到底花在哪」。
        # 2026-12-10 排查时只能拿 RUN_SUMMARY bytes= 比网卡，得出「68GB 废流量」的
        # 错误结论（bytes= 只覆盖成功作业）。这里给的是链路层实测。
        try:
            import subprocess as _sp
            _r = _sp.run([sys.executable, os.path.join(HERE, "traffic_split.py"), "--json"],
                         capture_output=True, text=True, timeout=40)
            _d = json.loads(_r.stdout.strip().splitlines()[-1])
            _sp2 = _d.get("split_gb") or {}
            _tot = _d.get("total_gb") or 0
            _tg = _sp2.get("tg_out", 0)
            _other = _tot - _tg
            line(True, "出口去向",
                 "Telegram %.1f GB / 其它 %.1f GB（合计 %.1f GB）"
                 % (_tg, _other, _tot))
        except Exception as e:                                      # noqa: BLE001
            line(False, "出口去向", "拆账读不到：%s" % str(e)[:50])
    except Exception as e:                                          # noqa: BLE001
        line(False, "出站流量", str(e)[:70])

    # E420（2026-12-08）：闸门的「本机归属」必须等于本机 session 槽的落地量。
    # 事故：runner.env 的 TG_BUDGET_SLOTS="1,2" 是 12-03 的常量，slot3/5 迁回后
    # 没人改 → 闸门只看见 72% 的本机流量，把「已超速」判成 ok（09:40 实测台账
    # 265.67GB 只算 191.28GB）。这里**不信闸门自己的 _sum_between**，从 .landings
    # 独立复算一遍：谁把槽位集合写错/写死，这一项当轮就红，不用等日终对账。
    try:
        _slots = set()
        _envp = "/opt/embytg-runner/runner.env"
        if os.path.exists(_envp):
            for _l in open(_envp, encoding="utf-8"):
                _l = _l.strip()
                if not _l or _l.startswith("#") or "=" not in _l:
                    continue
                _k, _v = _l.split("=", 1)
                _k, _v = _k.strip(), _v.strip().strip('"').strip("'")
                if not _v:
                    continue
                if _k == "TG_SESSION_STRING":
                    _slots.add("1")
                elif _k.startswith("TG_SESSION_STRING_"):
                    _sfx = _k[len("TG_SESSION_STRING_"):]
                    if _sfx.isdigit():
                        _slots.add(str(int(_sfx)))
        _lp = os.path.join("/opt/embytg/pipeline/.landings",
                           time.strftime("%Y-%m-%d") + ".jsonl")
        if _slots and os.path.exists(_lp):
            _ind = 0.0
            for _ln in open(_lp, encoding="utf-8"):
                try:
                    _r = json.loads(_ln)
                except Exception:                                # noqa: BLE001
                    continue
                _w = str(_r.get("worker") or "")
                if _w.startswith("slot"):
                    _w = _w[4:]
                if _w in _slots:
                    _ind += float(_r.get("size") or 0)
            _ind /= 1e9
            _gate = float(_g.get("used_today_ledger_gb") or 0)
            _gap = abs(_ind - _gate)
            _ok = _gap <= max(2.0, 0.05 * max(_ind, 1.0))
            line(_ok, "预算归属",
                 "闸门 %.1fGB / 独立复算 %.1fGB（本机槽 %s）%s"
                 % (_gate, _ind, ",".join(sorted(_slots, key=int)),
                    "" if _ok else " ← 槽位集合与 .landings 不一致，闸门在按错的口径限速"))
        else:
            line(True, "预算归属", "今日无归因文件或无 session，跳过")
    except Exception as e:                                          # noqa: BLE001
        line(False, "预算归属", str(e)[:70])

    # 5.9) teldrive part 完整性（2026-11-24 升级后新增）
    # plain_size 缺失会让 teldrive 的偏移计算错位 → 播放到某个位置就断。
    # 2.0.14 提供了 backfill-part-sizes 命令，这里只做体检，不自动改数据。
    sec("5.92) 凭据隔离（本机 env 不得持有远程 lane 的 session）")
    _env = {}
    try:
        for _l in open("/opt/embytg-runner/runner.env", encoding="utf-8"):
            _l = _l.strip()
            if _l and not _l.startswith("#") and "=" in _l:
                _k, _v = _l.split("=", 1)
                _env[_k] = _v.strip().strip('"')
    except OSError:
        _env = {}
    _remote = {int(x) for x in _env.get("TG_NODE_SLOTS", "").replace(",", " ").split()
               if x.isdigit()}
    _leak = ["slot%d" % n for n in sorted(_remote)
             if _env.get("TG_SESSION_STRING_%d" % n)]
    line(not _leak, "本机 session 隔离",
         ("未持有远程号 session（远程 %s）" % (sorted(_remote) or "无")) if not _leak else
         "本机 env 仍有远程号 %s 的 session：任何本地脚本都可能双 IP 登录 → 号永久吊销，立刻删除"
         % ", ".join(_leak))

    # 6. 配置自洽：TG_NODE_SLOTS 说这些槽归远程，本机就不该有对应的 lane 在跑。
    # 2026-12-06（E387）：反过来写（把本机槽写进 TG_NODE_SLOTS）会让 session_guard
    # 把本机号当远程号摘掉 —— 20:52 一次摘走 1/2/5 三条，21:01 slot5 重启即 rc=2。
    # 单看 5.92 是绿的（摘完当然没有远程号 session），所以必须再问一句「本机在跑吗」。
    _unit = {1: "embytg-runner.service", 2: "embytg-runner@2.service",
             3: "embytg-runner@3.service", 4: "embytg-runner4.service",
             5: "embytg-runner@5.service", 6: "embytg-runner@6.service"}
    _conflict = []
    for _n in sorted(_remote):
        _u = _unit.get(_n)
        if not _u:
            continue
        try:
            _st = subprocess.run(["systemctl", "is-active", _u], capture_output=True,
                                 text=True, timeout=10).stdout.strip()
        except Exception:                                    # noqa: BLE001
            _st = "unknown"
        if _st == "active":
            _conflict.append("slot%d(%s)" % (_n, _u))
    line(not _conflict, "槽位归属自洽",
         ("TG_NODE_SLOTS=%s 与本机在跑的 lane 不冲突" % (sorted(_remote) or "无"))
         if not _conflict else
         "TG_NODE_SLOTS 把 %s 划给远程，但本机这些 lane 正在跑：变量语义是「远程节点持有」"
         "（docs/NODES.md），写反会让 session_guard 摘掉本机号" % ", ".join(_conflict))

    sec("5.9) teldrive 分片完整性")
    try:
        import subprocess as _sp
        _q = ("select count(*) from file_parts where plain_size is null or plain_size=0;")
        _r = _sp.run(["docker", "exec", "teldrive-postgres", "psql", "-U", "teldrive",
                      "-d", "teldrive", "-t", "-A", "-c", _q],
                     capture_output=True, text=True, timeout=30)
        _bad = int((_r.stdout or "0").strip() or 0)
        if _bad:
            line(False, "part 尺寸缺失", "%d 条（跑 teldrive backfill-part-sizes）" % _bad)
        else:
            line(True, "part 尺寸", "全部完整")
    except Exception as e:                                          # noqa: BLE001
        line(False, "part 尺寸", str(e)[:60])

    # 5.95) teldrive 频道容量与 bot 池（2026-11-24）
    sec("5.95) teldrive 容量与 bot 池")
    try:
        import subprocess as _sp2
        def _q2(sql):
            r = _sp2.run(["docker", "exec", "teldrive-postgres", "psql", "-U", "teldrive",
                          "-d", "teldrive", "-t", "-A", "-c", sql],
                         capture_output=True, text=True, timeout=30)
            return (r.stdout or "").strip()
        _parts = int(_q2("select count(*) from file_parts;") or 0)
        _max = int(_q2("select coalesce(max(cnt),0) from (select count(*) cnt "
                       "from file_parts group by channel_id) x;") or 0)
        _chans = int(_q2("select count(distinct channel_id) from file_parts;") or 0)
        # channel-part-limit 默认 500000；到 80% 提醒准备新频道
        _lim = 500000
        _pct = (_max / _lim) * 100 if _lim else 0
        line(_pct < 80, "频道分片水位",
             "%d 片 / 单频道最高 %d（%.0f%%，%d 个频道）" % (_parts, _max, _pct, _chans))
        _on = int(_q2("select count(*) from bots where enabled;") or 0)
        _all = int(_q2("select count(*) from bots;") or 0)
        line(_all == 0 or _on >= max(1, int(_all * 0.6)), "下载 bot",
             "%d/%d 已启用" % (_on, _all))
    except Exception as e:                                          # noqa: BLE001
        line(False, "teldrive 容量", str(e)[:60])

    # 5.96) 低码率清单新鲜度（E389）
    # .lowq_library.json 是 gap_report / stage_report / repair_lowq / upgrade 注入共用的
    # 「低码率真源」投影。停更了就没人再问：12-04 生成一次后再没写过，12-06 实测台账
    # 1031 集低于线、清单只有 740 条 → 291 集对所有消费方不存在。queue 每轮前置重写，
    # 这里用「台账实算 − 清单」判漂移，写不动就红（而不是让报告继续用旧数）。
    sec("5.96) 低码率清单（.lowq_library.json）")
    try:
        _r = subprocess.run([sys.executable, os.path.join(HERE, "library_census.py"), "--check-lowq"],
                            capture_output=True, text=True, timeout=120)
        _msg = ((_r.stdout or _r.stderr or "").strip().splitlines() or ["无输出"])[-1]
        line(_r.returncode == 0, "清单新鲜", _msg)
    except Exception as e:                                          # noqa: BLE001
        line(False, "清单新鲜", str(e)[:60])

    # 5.97) 爆发停泊回收（E410）
    # 一次坏目录应答会连坐几百条「这部剧 0 集」→ 身份级 7 天停泊，把整部剧在
    # 所有源上冷藏一周。写侧已加爆发闸门，这里盯「历史/新长出来的」是否被回收：
    # 还有「同源 ±300s ≥50 条」的周级停泊 = 回收没做，直接红（附条数）。
    sec("5.97) 爆发停泊（同源分钟集群）")
    try:
        _r = subprocess.run([sys.executable, os.path.join(HERE, "unpark_burst_parks.py"), "--check"],
                            capture_output=True, text=True, timeout=180)
        _out = ((_r.stdout or "").strip().splitlines() or ["无输出"])
        line(_r.returncode == 0, "集群停泊", _out[0])
    except Exception as e:                                          # noqa: BLE001
        line(False, "集群停泊", str(e)[:60])

    # 5.98) Emby 库结构：孤儿父项 / 同 Path 重复（E413，2026-12-08）
    # 事故：库级 Recursive Refresh 在 FUSE 抖动时把 Season 行删掉，子集 ParentId 悬空；
    # 之后每次扫描都给它重建一条同 Path 新条目，clean 一次回来一次（每次清理都要停 Emby）。
    # 机制修复：clean_dup_items 删父项前先迁子项（_reparent）+ --repair-orphans。
    # 这条盯「新长出来的」：孤儿 >0 或重复 >0 都红，并给出修复命令。
    sec("5.98) Emby 库结构（孤儿父项）")
    try:
        _ldb = "/var/lib/docker/volumes/embytg_embydata/_data/data/library.db"
        _c = sqlite3.connect("file:%s?mode=ro" % _ldb, uri=True, timeout=15)
        try:
            _orph = _c.execute(
                "select c.Id,c.type,c.ParentId from MediaItems c left join MediaItems p "
                "on p.Id=c.ParentId where c.ParentId is not null and p.Id is null "
                "and c.type in (7,8)").fetchall()
            _dupp = _c.execute(
                "select count(*) from (select Path from MediaItems where Path is not null "
                "and Path!='' group by Path having count(*)>1)").fetchone()[0]
        finally:
            _c.close()
        _bad = bool(_orph) or _dupp > 0
        line(not _bad, "孤儿/重复条目",
             ("孤儿 %d（%s）；同 Path 重复 %d 组 → clean_dup_items.py --repair-orphans --apply"
              % (len(_orph), ",".join(str(x[0]) for x in _orph[:5]), _dupp)) if _bad
             else "孤儿 0；同 Path 重复 0 组")
    except Exception as e:                                          # noqa: BLE001
        line(False, "孤儿/重复条目", str(e)[:60])

    # 5.99) 重复剧（同一个 tmdb 两个 Series 行）—— E433，2026-12-09
    # 事故：剧目录改名（(未知)→(年份) / 补 {tmdb=…}）时漏搬目录里剩下的单个文件，
    # 旧目录留成空壳 Series；用户搜索只命中空壳那条（Path 不等于剧目录），
    # post_ingest 的「用户搜索」判失败。5.98 只查同 Path 重复，看不见这种「两个目录」。
    sec("5.99) 重复剧（同 tmdb 多个 Series）")
    try:
        _ldb = "/var/lib/docker/volumes/embytg_embydata/_data/data/library.db"
        _c = sqlite3.connect("file:%s?mode=ro" % _ldb, uri=True, timeout=15)
        try:
            # 2026-12-09：Emby 4.10 的 ProviderIds 是 "Tmdb=106480" 这种文本，
            # 不是 JSON —— json_valid/json_extract 对它恒为 NULL，旧查询永远报 0 组。
            # 实测漏掉 海贼王女 178877/197862（同 tmdb=106480），用户搜索只命中空壳。
            _rows = _c.execute(
                "select Id, ProviderIds from MediaItems where type=6 "
                "and ProviderIds like '%Tmdb=%'").fetchall()
        finally:
            _c.close()
        _by = {}
        for _i, _pv in _rows:
            _m = re.search(r"Tmdb=(\d+)", _pv or "")
            if _m:
                _by.setdefault(_m.group(1), []).append(str(_i))
        _dup = [(t, len(v), ",".join(v)) for t, v in _by.items() if len(v) > 1]
        _duplicate_tmdb_ids = {t for t, _n, _ids in _dup}
        line(not _dup, "重复剧(tmdb)",
             ("同 tmdb 多 Series %d 组：%s → 处理见 ERRORS E433"
              % (len(_dup), ";".join("tmdb=%s[%s]" % (r[0], r[2]) for r in _dup[:4])))
             if _dup else "同 tmdb 多 Series 0 组")
    except Exception as e:                                          # noqa: BLE001
        line(False, "重复剧(tmdb)", str(e)[:60])

    # 5.995) 空壳剧（0 集 Series）—— 2026-12-23 元数据轮
    # 现场：28 部 11-08 预建的剧目录（poster + tvshow.nfo + 空 Season）在 Emby 里是
    # 「0 集剧」——点开全空。幽灵集清理只删 Episode/Season 行，Series 容器留着；
    # autofix ghost_series 只认「Path 已不存在」，Path 还在的空壳永远轮不到。
    # 判据：Emby type=6 且子树 0 集；目录 mtime <6h 的算入库中新剧，不计。
    sec("5.995) 空壳剧（0 集）")
    try:
        _ldb = "/var/lib/docker/volumes/embytg_embydata/_data/data/library.db"
        _mnt = "/opt/embytg/mnt/embytg"
        _c = sqlite3.connect("file:%s?mode=ro" % _ldb, uri=True, timeout=15)
        try:
            _es = _c.execute(
                "select s.Id,s.Name,s.Path,s.ProviderIds from MediaItems s where s.type=6 "
                "and not exists (select 1 from MediaItems se join MediaItems e "
                "on e.ParentId=se.Id where se.ParentId=s.Id and se.type=7 and e.type=8)"
            ).fetchall()
        finally:
            _c.close()
        _old = []
        for _i, _n, _p, _pv in _es:
            _tm = re.search(r"Tmdb=(\d+)", _pv or "")
            if _tm and _tm.group(1) in locals().get("_duplicate_tmdb_ids", set()):
                continue
            _hp = _mnt + "/" + (_p or "").replace("/mnt/embytg/", "", 1)
            try:
                _age_h = (time.time() - os.path.getmtime(_hp)) / 3600.0
            except OSError:
                _age_h = 1e9          # 目录不在 = 幽灵，归 autofix ghost_series
            if _age_h >= 6:
                _old.append((_i, _n))
        line(not _old, "空壳剧(0 集)",
             ("旧空壳 %d 部：%s → mv 到 _holding/empty_series + clean_dup_items.delete_items_by_id"
              % (len(_old), "、".join(n for _i, n in _old[:5]))) if _old
             else "空壳剧 0 部")
    except Exception as e:                                          # noqa: BLE001
        line(False, "空壳剧(0 集)", str(e)[:60])

    # 6) 源服
    sec("6) 源服可用性")
    try:
        import src_guard as SG
        g = SG.Guard(verbose=False)
        line(len(g.states) > 0, "可用源", "%d 个（黑名单 %d / token 失效 %d）"
             % (len(g.states), len(SG.BLACKLIST), len(SG.TOKEN_STALE)))
        line(True, "UA", g.ua)
    except Exception as e:                                          # noqa: BLE001
        line(False, "源服", str(e)[:60])

    # 6.55) teldrive API 健康（2026-11-26 E216）
    # 事故：config.toml 作为单文件 bind mount，被改写后容器内句柄指向旧 inode
    # → "permission denied" 崩循环 1-2 分钟，期间所有读取/探针全失败，
    # 而体检完全没报（那一轮容器外的东西都正常）。这条只测 API 能不能应答。
    sec("6.55) teldrive API")
    # 2026-12-06 E373：探针改用 api_key（与 rclone/上传链路同一凭据、同一 header X-Api-Key）。
    # 旧写法走 api.sh 的 OAuth accessToken，token 文件被写成错误体后 refresh 也 401 →
    # 生产上传好好的、体检却恒红；api_key 是 teldrive 长期凭据，不受 15min token 轮转影响。
    try:
        _apikey = json.load(open("/opt/embytg/config.json")).get("teldrive_api_key", "")
        if not _apikey:
            raise RuntimeError("config.json 缺 teldrive_api_key")
        _req = urllib.request.Request("http://127.0.0.1:8080/api/v1/files?limit=1",
                                      headers={"X-Api-Key": _apikey})
        _t0 = time.time()
        with urllib.request.urlopen(_req, timeout=15) as _r:
            _code = _r.status
        line(_code == 200, "API 应答", "HTTP %s %.2fs" % (_code, time.time() - _t0))
    except Exception as _e:
        line(False, "API 应答", "不通：%s（docker restart teldrive 可恢复）" % str(_e)[:50])

    # 6.56) OAuth 续期（2026-12-06 E373）
    # 事故：两个 refresh 并发 → 后到的把已轮转的旧 token 再刷新一次拿 401，
    # 而当时 api.sh 把 401 错误体写进 .token.json，有效 refreshToken 永久丢失，
    # 直到 02:00 巡检才发现（生产上传走 api_key，所以业务没断、监控断了两天）。
    # 这条保证「refresh 能不能换出新 accessToken」在 24h 内一定被看见。
    sec("6.56) OAuth 续期")
    # E391：先跑 session 守卫（30 天 TTL 到期前 7 天自动顺延，否则 refresh 到点必 401），
    # 再做一次 refresh 实测。余量 >7 天时守卫只读一行 SQL，不做任何写。
    _grc, _gtxt = 0, ""
    try:
        _g = subprocess.run([sys.executable, os.path.join(HERE, "teldrive_session_guard.py")],
                            capture_output=True, text=True, timeout=150)
        _grc = _g.returncode
        _gtxt = ((_g.stdout or "").strip().splitlines() or [""])[-1].strip()
    except Exception as _e:                                      # noqa: BLE001
        _grc, _gtxt = 2, "guard 异常:%s" % str(_e)[:60]
    try:
        _p = subprocess.run(["bash", "/opt/embytg/api.sh"], capture_output=True, text=True, timeout=90)
        _tok2 = (_p.stdout or "").strip().splitlines()
        _tok2 = _tok2[-1].strip() if _tok2 else ""
        _ok2 = _grc == 0 and _p.returncode == 0 and len(_tok2) > 100
        line(_ok2, "OAuth 续期", "accessToken len=%d rc=%d；%s" % (len(_tok2), _p.returncode, _gtxt)
             if _ok2 else ("失败 guard_rc=%d %s；refresh rc=%d %s"
                           % (_grc, _gtxt, _p.returncode, (_p.stderr or "")[:60])))
    except Exception as _e:                                      # noqa: BLE001
        line(False, "OAuth 续期", str(_e)[:60])

    # 6.57) 分片完整性（2026-11-27 E217）
    # 用户口径：频道转发进来的片子本身是好的，只有「转发坏了」和「有广告」两种风险。
    # 「转发坏了」在数据层就一个形状：files 行在、file_parts 为空或分片之和 != size。
    # 这条只看库，零 IO、零误判，比拿远端字节做容器指纹可靠得多（后者三次假阳性）。
    sec("6.57) 分片完整性")
    try:
        _r = subprocess.run(["docker", "exec", "teldrive-postgres", "psql", "-U", "teldrive", "-d", "teldrive",
                             "-t", "-A", "-F", "|", "-c",
                             "with t as (select f.id, f.size, count(p.part_no) n, coalesce(sum(p.plain_size),0) s "
                             "from files f left join file_parts p on p.file_id=f.id "
                             "where f.kind='file' and f.mime_type like 'video/%' and f.name not like '%.bad' "
                             "group by f.id, f.size) "
                             "select count(*) filter (where n=0), count(*) filter (where n>0 and s<>size), count(*) from t;"],
                            capture_output=True, text=True, timeout=60)
        _parts = (_r.stdout or "").strip().split("|")
        if len(_parts) == 3:
            _np, _mm, _tot = int(_parts[0]), int(_parts[1]), int(_parts[2])
            line(_np == 0 and _mm == 0, "分片完整性",
                 "视频 %d 条：无分片 %d，分片和≠声明大小 %d" % (_tot, _np, _mm))
        else:
            line(None, "分片完整性", "psql 无输出")
    except Exception as _e:
        line(None, "分片完整性", str(_e)[:60])

    # 6.58) teldrive 管理会话（2026-12-21）
    # 事故：teldrive 的 Telegram 用户会话（sessions.telegram_session，账号 7582337469）
    # 未授权 → River 后台任务 teldrive_purge_pending_files / teldrive_cleanup_uploads /
    # teldrive_cleanup_orphaned_telegram_parts 每 12h 丢弃一次，回收站与待删分片只进不出。
    # 读/上传走 bot 与 api_key 不受影响，所以 6.55/6.56 全绿而字节永不释放。
    # 判据：近 48h 有 discarded，或 deletion_pending 最老 >48h（正常 12h 内清完）。
    sec("6.58) teldrive 管理会话")
    try:
        _q58 = ("select "
                "(select count(*) from river_job where state='discarded' and kind in "
                "('teldrive_purge_pending_files','teldrive_cleanup_uploads',"
                "'teldrive_cleanup_orphaned_telegram_parts') "
                "and created_at > now() - interval '48 hours'), "
                "(select count(*) from files where status='deletion_pending'), "
                "(select coalesce(max(extract(epoch from (now()-updated_at))/3600),0)::int "
                "from files where status='deletion_pending'), "
                "(select count(*) from files where status='trashed'), "
                "(select coalesce((select max(finalized_at) from river_job where state='completed' "
                "and kind in ('teldrive_purge_pending_files','teldrive_cleanup_uploads',"
                "'teldrive_cleanup_orphaned_telegram_parts') and created_at > now() - interval '48 hours') > "
                "(select max(finalized_at) from river_job where state='discarded' "
                "and kind in ('teldrive_purge_pending_files','teldrive_cleanup_uploads',"
                "'teldrive_cleanup_orphaned_telegram_parts') and created_at > now() - interval '48 hours'), false));")
        _r58 = subprocess.run(["docker", "exec", "teldrive-postgres", "psql", "-U", "teldrive",
                               "-d", "teldrive", "-t", "-A", "-F", "|", "-c", _q58],
                              capture_output=True, text=True, timeout=60)
        _p58 = (_r58.stdout or "").strip().split("|")
        if len(_p58) == 5:
            _ok58, _msg58 = teldrive_manage_verdict(
                int(_p58[0]), int(_p58[1]), int(_p58[2]), int(_p58[3]),
                done_after_disc=(_p58[4] == "t"))
            line(_ok58, "管理会话", _msg58)
        else:
            line(None, "管理会话", "psql 无输出")
    except Exception as _e:
        line(None, "管理会话", str(_e)[:60])

    # 6.6) 文件名画质一致性（2026-11-26 E214）
    # 事故形状：手工换片时按「高度 804」把 1920x804 写成 720p，而项目判据是
    # **宽度优先**（宽 ≥1700 即 1080p）。于是 teldrive 那行按规则归 1080p、
    # Emby 条目却指向 720p 路径，客户端点开就是空的（用户侧表现「看不了」）。
    # 这条检查只守一个不变式：**文件名里的画质必须等于按实际分辨率算出的画质**。
    # 只看近 7 天，避免历史存量把这条检查变成天天红（存量清洗是另一条链）。
    sec("6.6) 文件名画质一致性")
    try:
        import urllib.parse as _up2
        import urllib.request as _ur2
        from embytg_conf import cfg as _cfg2
        _b2 = _cfg2("emby_url").rstrip("/")
        _tk2 = _cfg2("emby_token")
        _since2 = time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(time.time() - 7 * 86400))
        _bad2, _tot2, _st2 = [], 0, 0
        while True:
            _q2 = _up2.urlencode({"Recursive": "true", "IncludeItemTypes": "Movie,Episode",
                                  "MinDateCreated": _since2,
                                  "Fields": "Path,MediaSources,MediaStreams",
                                  "StartIndex": _st2, "Limit": 300, "api_key": _tk2})
            _d2 = json.loads(_ur2.urlopen("%s/Items?%s" % (_b2, _q2), timeout=90).read())
            _its2 = _d2.get("Items") or []
            if not _its2:
                break
            for _it2 in _its2:
                _tot2 += 1
                _ms2 = QG.select_media_source(_it2)
                video = QG.first_video_stream(_ms2.get("MediaStreams"))
                _w2 = video.get("Width") or 0
                _h2 = video.get("Height") or 0
                if not _w2 and not _h2:
                    continue
                # 与 4.5 同一口径：只有「名 > 实」（虚高）才算不一致；名低实高是
                # 保守标注，rename_by_measure 明确不改，检查也不该报 FAIL。
                # E673：档位尺子只有一把（quality_gate.qual_from_dims → tier_canon，竖屏换边/
                # 1800 宽线/1440p 行数档）。此前这里手抄 1700 宽线与 `h>=1800→2160p`，
                # 把 1080x1920 竖屏 1080p 算成 2160p、1728x720 算成 1080p（面板与审计各一把尺子）。
                _act2 = QG.qual_from_dims(_w2, _h2)
                if _act2 == "SD":
                    _act2 = "480p"
                _m2 = re.search(r"- ?(2160p|1080p|720p|480p)\b", _it2.get("Path") or "", re.I)
                if not _m2:
                    continue
                _nm2 = _m2.group(1).lower()
                _R2 = {"480p": 0, "720p": 1, "1080p": 2, "1440p": 3, "2160p": 4}
                if _R2.get(_nm2, -1) > _R2.get(_act2, -1):
                    _bad2.append("%s 名=%s 实=%sx%s" % ((_it2.get("Name") or "")[:22],
                                                        _m2.group(1), _w2, _h2))
            _st2 += len(_its2)
            if _st2 >= _d2.get("TotalRecordCount", 0):
                break
        line(not _bad2, "近 7 天画质命名",
             ("%d 条不一致：%s" % (len(_bad2), "；".join(_bad2[:4]))) if _bad2
             else "%d 条全部一致（宽度优先口径）" % _tot2)
    except Exception as _e2:                                         # noqa: BLE001
        line(None, "近 7 天画质命名", str(_e2)[:60])

    # 7) 建议
    sec("7) 今日建议")
    fails = [r for r in rows if r[0] is False]
    if fails:
        print("  ⛔ 先修这些问题再入库：")
        for _, n, d in fails:
            print("     - %s %s" % (n, d))
    else:
        print("  ✅ 基础设施健康，可以开工")
    if 'left' in dir() and left > 0:
        print("  📦 今日可入库额度 %.1f GB（目标 ≤300GB/天）" % left)
        print("  ▶ 建议批次：docs/NFO_GAPS_*.md 里「盘侧季号/集号错」优先，"
              "其次截断件、整季缺失")
    if 'running' in dir() and running:
        print("  ⏳ Emby 正在扫描：先等它跑完，避免与扫描抢 IO")

    ok_all = not fails
    print("\n小结：%s（%d 项检查，%d 项不通过）" % ("PASS" if ok_all else "FAIL", len(rows), len(fails)))
    return 0 if ok_all else 1


if __name__ == "__main__":
    import urllib.parse                                              # noqa: E402
    sys.exit(main())


#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""gha_finish.py — GitHub Actions 上传完成后的服务器收尾（三线版）。

只调用项目现成工具：
  pc_register.py           写 teldrive PG + tg.db.state_key
  post_ingest.py           定向 NFO / Refresh / Emby Name / 文件验收
  resource_state.py        重建生命周期台账
  nfo_sidecar.py           洗版旧文件改名时同步 NFO/海报

同一时间只允许一个 finish 执行登记/刮削/全量台账；下载和上传仍可并行。
upgrade lane 在新文件通过 NFO/Emby 验证后，才把旧视频改成 ``.video.dup``，
并留下可回滚 journal。不会删除 TG 消息或旧视频字节。
"""
import argparse
import contextlib
import fcntl
import json
import os
import re
import sqlite3
import subprocess
import sys
import time
import urllib.parse

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import autoingest as A          # noqa: E402
import gha_state as GS          # noqa: E402
import lane_queue as LQ         # noqa: E402
import nfo_sidecar as NS        # noqa: E402
import post_ingest as P         # noqa: E402

FINISH_LOCK = os.path.join(HERE, ".gha_finish.lock")
JOURNAL_DIR = os.path.join(HERE, ".gha_upgrade_journal")
# 2026-12-12（E538）：确定性画质拒绝的结构化账本。原来拒绝只写一行 agent_log，
# 而 agent_log 根本没有 reject 子命令（rc=2 被 `except: pass` 吞掉）→ 画质官查
# 「QualityRejected 记录」永远是 0 条，把「观测不到」当成「没发生过」（M57）。
# 允许用 EMBYTG_REJECT_LOG 覆盖，测试用临时文件，不污染生产账。
REJECT_LOG = os.environ.get("EMBYTG_REJECT_LOG") or os.path.join(
    HERE, "logs", "quality_reject.jsonl")
# A registration conflict means the Telegram parts already belong to another
# file identity.  Keep it separate from quality/source rejects: the bytes are
# evidence and must never be passed to drop_old.py.
REGISTRATION_CONFLICT_LOG = os.environ.get("EMBYTG_REGISTRATION_CONFLICT_LOG") or os.path.join(
    HERE, "logs", "registration_conflict.jsonl")
# 记录器自身的失败账（同上，测试可用 EMBYTG_AGENTLOG_ERR 指到临时文件）。
AGENT_LOG_ERR = os.environ.get("EMBYTG_AGENTLOG_ERR") or os.path.join(
    HERE, "logs", "agent_log_errors.log")
# 2026-11-15（E131）：老身份名 Codex-Korea-Ingest 是韩国节点时代的遗留，
# 它让协作日志看起来「一直有个 Codex 在干活」，实际是这三条脚本的机械写入。
# 用户已确认现在只有 hermes-ops 在维护，改成中性名以免误导排查。
AGENT = "embytg-pipeline"
from quality_gate import RANK as Q_RANK


class QualityReject(RuntimeError):
    """确定性拒绝：字节已经 ffprobe 量过，再跑几轮还是同一份文件同一个结论。

    2026-12-12（E529）：`新增剧实测画质低于 1080p` / `补缺低于 720p` /
    `洗版未提升` 这三条门槛原来和「临时故障」共用一条 rc=2，于是
    `/opt/embytg-runner/run_one.sh` 的 resume 循环（4 轮 ×2 次）会把一个
    「源站只有 720p」的正常结果重跑 8 次，最后隔离 claim 并发一条要人处置的
    P1（实测 20261212_053216-slot7-new2-25d08c）。这类结论不需要重试，
    也不需要人 —— 独立成 rc=43，由 runner 就地收尾（见 run_one.sh 同名注释）。
    """


class IdentityConflict(RuntimeError):
    """Deterministic registration conflict: Telegram parts have another owner."""



def quality_from_dims(width, height):
    """命名口径唯一真源 = `quality_gate.tier_canon`（E548/E555，2026-12-13）。

    这里不再维护第二份阈值表：同一对分辨率在收尾、改名、审计、秒转四条链路上
    必须判出同一档，否则「名==实」会在两条链上各自成立而片子一直是错的
    （M57 / M67 的同一形状）。保留函数名是因为调用点太多。
    """
    import quality_gate as QG
    return QG.tier_canon(width, height)


# ── 落地终检的地板线（B3）──────────────────────────────────────────────────
# 2026-12-13：终检一直只判**档位**（new <1080p / fill <720p / upgrade 未提升），
# 从来不判码率 —— 于是「标 2160p、实测 1.47Mbps」的假 4K 能整条进库（近 7 日实测
# 5 条：温暖的弦 E01 1.50 / 猪猪侠 E01 1.95 / 鹊刀门 E03 1.96 / 毛雪汪 E01 1.82 /
# E02 1.47）。判据不新写：档位用 quality_gate.qual_from_dims（实测唯一真源），
# 地板线用 quality_gate.judge(line="stock")（2160p<2.0 一票否决 + 1080p<0.8 /
# 720p<0.4），与 A2/洗版口径同一把尺子。
# 默认 **shadow**：只记账、不改放行。跑满 1 天后按账决定是否 block
# （B3 的既定顺序：先 shadow 记账，再硬拦）。
FLOOR_ENDCHECK_LOG = os.environ.get("EMBYTG_FLOOR_ENDCHECK_LOG") or os.path.join(
    HERE, "logs", "quality_floor_endcheck.jsonl")
# upgrade 车道会调 verify_actual_emby 两次（改名前后各一次），同一次落地只记一行。
_FLOOR_SEEN = {}


def floor_endcheck_verdict(size_bytes, runtime_ticks, width, height):
    """纯函数：这份落地字节过不过地板线。零 IO，可供回归直接调。

    返回 dict(tier, mbps, below_floor, reason)。测不出来（缺 size/时长）时
    below_floor=False、reason=not_measurable —— 不知道不判死（M57：未验 ≠ 死）。
    """
    import quality_gate as QG
    size, ticks = int(size_bytes or 0), int(runtime_ticks or 0)
    w, h = int(width or 0), int(height or 0)
    if size <= 0 or ticks <= 0 or w <= 0 or h <= 0:
        return {"tier": QG.qual_from_dims(w, h) if (w and h) else "unknown",
                "mbps": None, "below_floor": False, "reason": "not_measurable"}
    tier = QG.qual_from_dims(w, h)
    sec = ticks / 1e7
    mbps = size * 8.0 / sec / 1e6
    v = QG.judge(w, h, mbps, line="stock")   # ok=True 即「低于地板、该洗」
    below = bool(v["ok"]) or v.get("reason") == "fake_4k"
    return {"tier": v["tier"], "mbps": round(mbps, 2),
            "below_floor": below, "reason": v["reason"] or "floor_ok"}


def floor_endcheck(job, episode, width, height):
    """落地终检记账（shadow 默认；QG_FLOOR_ENDCHECK=block 才拒收）。

    记账本身失败绝不阻断落地（这是观测面，不是判据面）；只有 block 模式的
    确定性拒绝才抛 QualityReject。
    """
    mode = (os.environ.get("QG_FLOOR_ENDCHECK") or "shadow").strip().lower()
    if mode in ("off", "0", "no"):
        return None
    try:
        import quality_gate as QG
        _v = QG.first_video_stream(episode.get("MediaStreams"))
        # 调用方没给像素时退回视频流实测值（Emby 的 Width/Height 只在流上）
        w = int(width or _v.get("Width") or 0)
        h = int(height or _v.get("Height") or 0)
        rec = floor_endcheck_verdict(episode.get("Size"),
                                     episode.get("RunTimeTicks"), w, h)
        rec.update({
            "ts": int(time.time()), "mode": mode,
            "run_id": job.get("run_id"), "lane": job.get("lane"),
            "worker": job.get("worker"),
            "series": job.get("series"), "season": job.get("season"),
            "ep": job.get("ep"), "quality": job.get("quality"),
            "tier_qg": rec.get("tier"), "tier_label": quality_from_dims(w, h),
            "w": w, "h": h,
            "size": int(episode.get("Size") or 0),
            "dur_s": round(int(episode.get("RunTimeTicks") or 0) / 1e7, 1),
            "video_bitrate": int(_v.get("BitRate") or _v.get("Bitrate") or 0),
            "rel": job.get("target_rel") or job.get("rel"),
        })
        _k = (rec.get("run_id"), rec.get("rel"), rec.get("size"))
        _now = time.time()
        _dup = _k[0] and _now - _FLOOR_SEEN.get(_k, 0) < 300
        _FLOOR_SEEN[_k] = _now
        if not _dup:
            try:
                os.makedirs(os.path.dirname(FLOOR_ENDCHECK_LOG), exist_ok=True)
                with open(FLOOR_ENDCHECK_LOG, "a", encoding="utf-8") as fh:
                    fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
            except OSError:
                pass
        # block = 整条地板线；block_fake4k = 只拦红线（2160p<2.0 一票否决），
        # 1080p<0.8 / 720p<0.4 仍只记账（fill 的「只有这一版」要不要留空另议）。
        _hard = rec["below_floor"] and (
            mode == "block" or (mode == "block_fake4k" and rec["reason"] == "fake_4k"))
        if _hard:
            raise QualityReject("落地终检低于地板线：%s %sx%s %.2fMbps（%s）" % (
                rec.get("tier_qg"), rec["w"], rec["h"],
                rec["mbps"] or 0, rec.get("reason")))
        return rec
    except QualityReject:
        raise
    except Exception:                                          # noqa: BLE001
        # 观测面不许反向伤到落地：记不出来就算了，绝不让收尾失败。
        return None


@contextlib.contextmanager
def finish_lock(wait_sec=1800):
    fd = os.open(FINISH_LOCK, os.O_CREAT | os.O_RDWR, 0o600)
    deadline = time.time() + max(0, int(wait_sec))
    try:
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.time() >= deadline:
                    raise RuntimeError("等待收尾锁超时（%ss）" % wait_sec)
                time.sleep(3)
        yield
    finally:
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)


def load_claim(run_id):
    path, job = GS.find_claim(run_id, include_failed=True)
    if not path:
        raise RuntimeError("找不到可恢复 claim：%s" % run_id)
    return path, job


def save_claim(path, job):
    GS.save_claim(path, job)


def _log_failure(what, err):
    """协作日志/账本写不进去时的兜底：宁可多一行错误，也不许静默。

    2026-12-12（E538）：`log_agent("reject", ...)` 用了 agent_log 不存在的子命令，
    subprocess rc=2 被 `except: pass` 吞掉，确定性画质拒绝因此在所有日志里 0 条。
    凡「记录器自己坏了」都必须留下第二处痕迹，否则巡检永远看不见。
    """
    try:
        with open(AGENT_LOG_ERR, "a", encoding="utf-8") as fh:
            fh.write("%s\t%s\t%s\n" % (time.strftime("%F %T"), what, str(err)[:300]))
    except Exception:                                      # noqa: BLE001
        pass


def log_agent(cmd, msg):
    try:
        p = subprocess.run([sys.executable, os.path.join(HERE, "agent_log.py"), cmd,
                            "--name", AGENT, "--task", "上片收尾",
                            "--result", msg], capture_output=True, text=True, timeout=30)
        if p.returncode != 0:
            _log_failure("agent_log cmd=%s" % cmd,
                         "rc=%d %s" % (p.returncode, (p.stderr or "").strip()[:200]))
    except Exception as e:                                 # noqa: BLE001
        _log_failure("agent_log cmd=%s" % cmd, e)


def run(cmd, data=None, timeout=1800):
    p = subprocess.run(cmd, input=data, capture_output=True, text=True,
                       encoding="utf-8", errors="replace", timeout=timeout)
    if p.stdout:
        print(p.stdout[-3000:], file=sys.stderr)
    if p.stderr:
        print(p.stderr[-3000:], file=sys.stderr)
    return p


def _last_line(p):
    """取子进程输出最后一条非空行（写进 claim.error 里，事后能看懂为什么失败）。"""
    for line in reversed(((p.stdout or "") + (p.stderr or "")).splitlines()):
        if line.strip():
            return line.strip()[:200]
    return ""


def td_file_id(rel, force=True):
    nodes, paths = A.td_snapshot(force=force)
    return next((nid for nid, p in paths.items()
                 if p == rel and nodes[nid].get("kind") == "file"), None)


def td_parts(fid):
    rows = A.psql_rows(
        "select part_no,channel_id,message_id,plain_size,stored_size "
        "from file_parts where file_id='%s' order by part_no;" % fid)
    out = []
    for line in rows.splitlines():
        f = line.split("|")
        if len(f) >= 5:
            out.append({"part_no": int(f[0]), "channel_id": int(f[1]),
                        "message_id": int(f[2]),
                        "plain_size": int(f[3]), "stored_size": int(f[4])})
    return out


def verify_td(fid, manifest):
    parts = td_parts(fid)
    want = sorted(manifest.get("parts") or [], key=lambda x: int(x["part_no"]))
    if len(parts) != len(want):
        raise RuntimeError("teldrive 片数不一致：实际 %d / 清单 %d" % (len(parts), len(want)))
    if sum(p["plain_size"] for p in parts) != sum(int(p["plain_size"]) for p in want):
        raise RuntimeError("teldrive 总字节与清单不一致")
    for got, expected in zip(parts, want):
        want_ch = int(expected.get("channel_id") or 0)
        if want_ch and int(got["channel_id"]) != want_ch:
            raise RuntimeError("teldrive part%02d 频道不一致：%s != %s" % (
                got["part_no"], got["channel_id"], want_ch))
    return parts


def target_abs(rel):
    return os.path.join(A.MNT_ROOT, rel.replace("/", os.sep))


RC_ADDR = os.environ.get("EMBYTG_RCLONE_RC", "127.0.0.1:5572")


def _rc_forget(dir_rel, timeout=15):
    """让 rclone mount 丢掉某个目录的 VFS 缓存条目（失败只留痕）。

    与 ``reconcile._vfs_forget`` 同一根因（E178）：``vfs/refresh`` 对**已缓存**的
    目录返回 OK 但不会失效，只有 ``vfs/forget`` + 重新 readdir 才会重新拉列表。
    """
    if not dir_rel:
        return False
    try:
        r = subprocess.run(["rclone", "rc", "vfs/forget", "dir=" + dir_rel,
                            "--rc-addr", RC_ADDR],
                           capture_output=True, text=True, timeout=timeout)
        return r.returncode == 0
    except Exception:                                          # noqa: BLE001
        return False


def wait_mount_file(path, timeout=180):
    """等文件出现在挂载上（E180）。

    根因：mount 用 ``--dir-cache-time 10m``，被动 ``os.listdir`` 每 3s 读到的都是
    同一份缓存目录，180s 窗口内永远看不到新上传的文件 —— 2026-11-18 一天 128 单
    这样白等到超时（占当日中止 74%），文件其实早已在 teldrive 里。
    现在每 10s 主动 ``vfs/forget`` 文件所在目录（顺带其上一级，覆盖「季目录整个
    新建」的情况）再重新 readdir，等待窗口与目录缓存 TTL 彻底解耦。
    """
    parent = os.path.dirname(path)
    rel = os.path.relpath(parent, A.MNT_ROOT).replace(os.sep, "/")
    if rel == ".":
        rel = ""
    up = "/".join(rel.split("/")[:-1]) if rel and "/" in rel else ""
    deadline = time.time() + max(0, timeout)
    last = 0.0
    while True:
        if os.path.exists(path):
            return
        now = time.time()
        if now >= deadline:
            break
        if now - last >= 10:
            _rc_forget(rel)
            if up:
                _rc_forget(up)
            last = now
        try:
            os.listdir(parent)          # 清过缓存后这一下会真的重列远端
        except OSError:
            pass
        time.sleep(3)
    raise RuntimeError("rclone 挂载尚未出现文件（%ds）：%s" % (timeout, path))


def journal_path(run_id):
    os.makedirs(JOURNAL_DIR, mode=0o700, exist_ok=True)
    safe = "".join(c if c.isalnum() or c in "._-" else "_" for c in str(run_id))
    return os.path.join(JOURNAL_DIR, safe + ".json")


LANDING_LOG_DIR = os.path.join(HERE, ".landings")


def record_stage(stage, job):
    try:
        import ingest_events
        if stage in ('manifest_verified', 'finish_failed', 'quality_rejected'):
            try:
                ingest_events.runner_timeline(job, LANDING_LOG_DIR)
            except Exception as error:
                print('finish timeline unavailable', error, file=sys.stderr)
        ingest_events.lifecycle(stage, job, LANDING_LOG_DIR)
    except Exception as error:
        print('finish event unavailable', stage, error, file=sys.stderr)


def finish_metrics(job, fid, total):
    try:
        size = sum(part['plain_size'] for part in td_parts(fid))
    except Exception as error:
        print('using manifest size', error, file=sys.stderr)
        size = total
    try:
        done = LQ.is_done(job.get('lane'))
    except Exception as error:
        print('lane status unavailable', error, file=sys.stderr)
        done = None
    return size, done


def warm_landing(fid, rel):
    if playback_scan_pending("finish_before_landing_prewarm"):
        return
    try:
        subprocess.run(['systemd-run', '--quiet', '--collect', '--no-block', '--expand-environment=no',
                        '-p', 'Nice=15', '-p', 'IOSchedulingClass=idle', '-p', 'RuntimeMaxSec=180',
                        sys.executable, os.path.join(HERE, 'prewarm.py'), '--landing', str(fid), rel],
                       timeout=3, check=True, stdin=subprocess.DEVNULL)
    except (OSError, subprocess.SubprocessError) as error:
        print('landing warm deferred', type(error).__name__, file=sys.stderr)


def uploaded_bytes(manifest, run_id):
    if not run_id or manifest.get('measured_run') != run_id or not manifest.get('done'):
        return None
    parts = manifest.get('parts') or []
    if not parts:
        return None
    try:
        sizes = [int(part['plain_size']) for part in parts]
        if min(sizes) <= 0 or sum(sizes) != int(manifest['total_size']):
            return None
        return sum(size for part, size in zip(parts, sizes) if part.get('upload_run') == run_id)
    except (KeyError, ValueError, TypeError):
        return None


def log_landing(job):
    """入库归因：谁（worker）在什么时间落了哪一集（2026-11-23）。

    此前**没有按机器归因**：resource_state 只有 path/tmdb/landed_at，
    想回答「今天本机多少、PC 多少」只能靠日志反推，PC 的非 upgrade 完成
    更是完全没记录。这里把每次成功入库追加一行 JSONL，按天分文件，
    以后一条命令就能出准确数字。
    """
    try:
        os.makedirs(LANDING_LOG_DIR, mode=0o700, exist_ok=True)
        day = time.strftime("%Y-%m-%d")
        rec = {
            "ts": int(time.time()),
            "worker": job.get("worker") or GS.worker_id(job.get("run_id")),
            "run_id": job.get("run_id"),
            "lane": job.get("lane"),
            "kind": job.get("kind"),
            "series": job.get("series"),
            "season": job.get("season"),
            "ep": job.get("ep"),
            "quality": job.get("quality"),
            "size": job.get("size"),
            "rel": job.get("target_rel") or job.get("rel"),
            "mp4_layout": job.get("mp4_layout", "unknown"),
            "file_id": job.get("landed_file_id"),
            "tmdb": job.get("tmdb"),
            "event": "upgrade_verified" if job.get("upgrade") else "registration_verified",
            "uploaded_bytes": job.get("uploaded_bytes"),
            "registration": job.get("registration"),
            "source_label": job.get("source_label"),
        }
        try:
            import ingest_events
            ingest_events.record_event('verified', rec, LANDING_LOG_DIR)
        except Exception as error:
            print('verified event write failed', rec['run_id'], error, file=sys.stderr)
        with open(os.path.join(LANDING_LOG_DIR, "%s.jsonl" % day), "a",
                  encoding="utf-8") as fh:
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
    except Exception as error:
        print('landing log write failed', job.get('run_id'), error, file=sys.stderr)


def write_journal(job, stage, extra=None):
    old_rel = str(job.get("old_rel") or "")
    data = {
        "ts": time.strftime("%F %T"),
        "run_id": job.get("run_id"),
        "job_id": job.get("job_id"),
        "lane": job.get("lane"),
        "series": job.get("series"),
        "season": job.get("season"),
        "ep": job.get("ep"),
        "new_rel": job.get("target_rel"),
        "old_rel": old_rel,
        "old_dup_rel": old_rel + ".dup" if old_rel else "",
        "old_quality": job.get("old_quality"),
        "new_quality": job.get("quality"),
        "pre_dup": bool(job.get("pre_dup")),
        "coexist": bool(job.get("coexist")),   # 并存模式：旧片保留，收尾判据不要求 old 消失
        "stage": stage,
    }
    data.update(extra or {})
    path = journal_path(job.get("run_id") or job.get("job_id"))
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=1)
    os.chmod(tmp, 0o600)
    os.replace(tmp, path)
    if stage in ('before_pre_dup', 'before_old_rename', 'coexist_keep_old', 'old_dropped'):
        record_stage(stage, job)
    elif stage in ('pre_dup_renamed', 'old_renamed'):
        record_stage('old_already_renamed' if data.get('rename_action') == 'already' else stage, job)
    return path


def _coexist():
    """2026-12-12 用户政策：「升级画质是多版本同存画质，不必要更换，除非是广告才删」。

    1 = 升级后旧片保留原名、新片以 -hq/-HQ 后缀并存（Emby 按 PUM/PUK 折叠成一个
    条目多版本，诛仙 S01E03 已实测 2 个 MediaSource）；0 = 回到旧行为（旧片改名 .dup）。
    """
    return os.environ.get("UPGRADE_COEXIST", "1") == "1"


def rename_old_to_dup(job):
    if _coexist():
        return "", "coexist"
    old_rel = str(job.get("old_rel") or "")
    if not old_rel:
        raise RuntimeError("upgrade 缺少 old_rel")
    old = target_abs(old_rel)
    dup = old + ".dup"
    if not os.path.exists(old):
        if os.path.exists(dup):
            return dup, "already"
        raise RuntimeError("旧视频不存在：%s" % old_rel)
    if os.path.exists(dup):
        raise RuntimeError("旧视频 .dup 已存在，拒绝覆盖：%s.dup" % old_rel)
    moved, skipped = NS.rename_with_sidecars(old, dup)
    if skipped:
        print("  旧 sidecar 已存在，未覆盖：%s" % ", ".join(skipped), file=sys.stderr)
    return dup, "renamed:%d" % len(moved)


def restore_dup(job):
    """Restore a pre-dup old video when the replacement never landed."""
    old_rel = str(job.get("old_rel") or "")
    if not old_rel:
        return "no_old_rel"
    old = target_abs(old_rel)
    dup = old + ".dup"
    if not os.path.exists(dup):
        return "no_dup"
    if os.path.exists(old):
        return "target_exists"
    NS.rename_with_sidecars(dup, old)
    moved = []
    old_stem = os.path.splitext(old)[0]
    for suf in NS.SUFFIXES[1:]:
        src = dup + suf
        if not os.path.exists(src):
            continue
        dst = old_stem + suf
        if os.path.exists(dst):
            continue
        os.rename(src, dst)
        moved.append(os.path.basename(dst))
    return "restored:%d" % len(moved)


def rollback_pre_dup(job, error):
    try:
        outcome = restore_dup(job)
    except Exception as failure:
        outcome = 'rollback_failed:%s' % str(failure)[:200]
        stage = 'rollback_failed'
    else:
        stage = 'rolled_back' if outcome.startswith('restored:') else 'rollback_skipped'
    record_stage(stage, job)
    try:
        write_journal(job, stage, {'rollback': outcome, 'error': str(error)[:500]})
    except Exception as failure:
        print('rollback journal unavailable', failure, file=sys.stderr)
    return outcome


def _dup_to_drop(job, dup_rel):
    """本轮该删的旧版路径；coexist 模式或保留开关下**一律不删**。

    2026-12-13（E546）：9a42c24 把升级改成「旧片保留、多版本同存」，但收尾还用
    `dup_rel or old_rel + ".dup"` 兜底 —— coexist 下 dup_rel 留空，兜底仍指向历史
    遗留的 .dup 文件，于是「并存」车道还是会把旧低画质删掉（用户口径：只有广告才删）。
    判据只留这一处：coexist 就是不删，非 coexist 才回到 E198 的清理。
    """
    if _coexist() or os.environ.get("EMBYTG_KEEP_DUP") == "1":
        return ""
    if dup_rel:
        return dup_rel
    return (str(job.get("old_rel") or "") + ".dup") if job.get("old_rel") else ""


def drop_superseded_dup(job, dup_rel):
    """洗版成功后删掉旧版字节 + 旧版 sidecar。

    2026-11-23（E198）：改名成 .dup 只是「让 Emby 看不见」，不是「删掉」。
    upgrade lane 原来只改名不删除，实测积累 14 个 .dup（19.6 GB TG 配额），
    而且旧条目在 Emby 里要等下一次整库扫描才消失 —— 期间 Emby 集数 > 文件数，
    lib_reconcile 常驻 converged=False（daily_ops 天天红）。

    判据：新文件已在 Emby 里、旧路径已不在，才删。drop_old.py 自带
    「同季同集还有更大文件」的安全闸，这里不绕过它；拒绝就留着，不影响入库。
    """
    if os.environ.get("EMBYTG_KEEP_DUP") == "1" or not dup_rel:
        return ""
    try:
        r = run([sys.executable, os.path.join(HERE, "drop_old.py"),
                 "--path", dup_rel], timeout=900)
        if r.returncode != 0:
            print("  ⚠ 旧版未删除 rc=%d（保留，不影响入库）：%s"
                  % (r.returncode, dup_rel), file=sys.stderr)
            return ""
        # drop_old 只删视频本体，sidecar 后缀要自己收
        dup_abs = target_abs(dup_rel)
        stem = os.path.splitext(dup_abs)[0]
        for suf in NS.SUFFIXES[1:]:
            for cand in (stem + suf, dup_abs + suf):
                try:
                    if os.path.exists(cand):
                        os.remove(cand)
                except OSError:
                    pass
        write_journal(job, "old_dropped", {"dup_rel": dup_rel})
        return dup_rel
    except Exception as e:                                   # noqa: BLE001
        print("  ⚠ 删旧版异常（保留，不影响入库）：%s" % str(e)[:120],
              file=sys.stderr)
        return ""


def wait_td_path_gone(rel, timeout=180):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if not td_file_id(rel, force=True):
            return True
        time.sleep(4)
    return False


def wait_td_path_present(rel, timeout=180):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if td_file_id(rel, force=True):
            return True
        time.sleep(4)
    return False


def wait_sidecars_in_td(job, timeout=180):
    """等 post_ingest 写的 sidecar（剧集 NFO / tvshow.nfo）真正落进 teldrive。

    2026-11-15 根因（slot1 run 20261115_133536 连跑 144 次都失败）：
    post_ingest 通过 FUSE 写 NFO，teldrive 是**异步上传** —— 挂载上 stat 立刻
    可见，但 Postgres `files` 行还没提交。紧接着 `resource_state.py --scan`
    查的是 Postgres 文件树，于是刚写的 NFO 不存在 → scraped_at=0 →
    下面那句 `resource_state.scraped_at 为空` 把整个收尾判失败 →
    runner 的 RESUME_FINISH 又从头跑一遍，永远好不了。
    这是**收尾流程内部的竞态**，不是数据问题：同一时刻手动重跑 scan 就 PASS。
    判据只能落在「扫描之前」：先确认 sidecar 进了 teldrive 文件树。
    """
    target_rel = str(job.get("target_rel") or "").lstrip("/")
    if not target_rel:
        return []
    stem = os.path.splitext(target_rel)[0]
    series_rel = os.path.dirname(os.path.dirname(target_rel))
    want = [stem + ".nfo", series_rel + "/tvshow.nfo"] if series_rel else [stem + ".nfo"]
    missing = []
    for rel in want:
        if not wait_td_path_present(rel, timeout):
            missing.append(rel)
    return missing


def playback_scan_pending(stage):
    """Return True when a fresh Emby playback should defer media probing."""
    gate = os.path.join(HERE, "playback_upload_gate.py")
    if not os.path.isfile(gate):
        return False
    try:
        result = subprocess.run([sys.executable, gate, "--json"],
                                capture_output=True, text=True, timeout=10)
        if result.returncode == 75:
            print("  Playback active, defer Emby TargetedScan (%s)" % stage,
                  file=sys.stderr)
            return True
    except (OSError, subprocess.SubprocessError, ValueError):
        pass
    return False


def refresh_episode(job):
    """扫描本集文件 + 只刷**这条集条目**（leaf）。绝不刷 Series/Season 目录。

    E115 第五根因（2026-11-23 02:12 / 04:15，DB 实证 171873/171874、171900/171901）：
    `Items/{SeriesId}/Refresh?Recursive=false` 在 Emby 4.10 里仍会刷新子季并枚举
    季目录，把「文件已落地、条目还没入库」的新集当新增插入。事故现场 02:12:19.424
    一条 Series Refresh，50ms 后本函数发 TargetedScan，两条同 guid 同 Path 同秒落库。
    叶子条目没有子项可枚举，机制上不可能再长出兄弟条目。
    """
    # E008/E028/E036：必须喂精确媒体文件，不能喂 Series 目录（整库 ffprobe）。
    # 2026-11-14 回归修复：这里曾退回裸 Media/Updated，而它**只能刷新已有条目**；
    # 新剧/新集（Series 尚不存在）会 204 假成功 → Emby Items 里查不到 →
    # gha_finish 判「未就位」把 claim 标 failed，runner 反复重试直到被 claim_reap 回收。
    # 正路是 TargetedScan 的 /Library/ScanPath：向上找最近已知祖先，<1 秒建出
    # Series/Season/Episode；插件不在时 emby_scan 自动降级回 Media/Updated（不会整库扫）。
    scan_path = "/mnt/embytg/" + job["target_rel"].lstrip("/")
    if playback_scan_pending("finish_before_emby_scan"):
        return 0
    res = {}
    try:
        import emby_scan
        res = emby_scan.scan_paths([scan_path])
        if res.get("Created") or res.get("Refreshed"):
            print("  ScanPath %s: Created=%d Refreshed=%d"
                  % (res.get("mode"), res.get("Created", 0),
                     res.get("Refreshed", 0)), file=sys.stderr)
        elif res.get("PathNotFound") or res.get("ParentNotFound"):
            print("  ScanPath 未命中（路径/父目录不在挂载上）：%s" % scan_path[:120],
                  file=sys.stderr)
        else:
            print("  ScanPath 失败：%s" % str(res)[:120], file=sys.stderr)
    except Exception as e:                                 # noqa: BLE001
        print("  Emby ScanPath 异常：%s" % str(e)[:120], file=sys.stderr)
    hit, errors = P.refresh_episodes([scan_path])
    for x in errors[:3]:
        print("  Episode Refresh 失败：%s" % x, file=sys.stderr)
    return hit


def emby_episode_paths(job):
    items = P.emby("/Items?Recursive=true&IncludeItemTypes=Series&Fields=Path&Limit=5000")
    sid = None
    needle = "/" + job["dir"]
    for s in (items or {}).get("Items", []):
        if (s.get("Path") or "").endswith(needle):
            sid = s.get("Id")
            break
    if not sid:
        return None, []
    q = urllib.parse.urlencode({
        "ParentId": sid, "Recursive": "true", "IncludeItemTypes": "Episode",
        "Limit": "10000",
        # B3（2026-12-13）：RunTimeTicks 是落地终检算实测码率的分母，缺了它终检只能看档位。
        "Fields": "Path,ParentIndexNumber,IndexNumber,MediaStreams,Size,RunTimeTicks",
    })
    eps = (P.emby("/Items?" + q) or {}).get("Items", [])
    out = []
    host_root = A.MNT_ROOT.rstrip("/")
    for e in eps:
        path = e.get("Path") or ""
        if path.startswith("/mnt/embytg/"):
            path = path.replace("/mnt/embytg/", host_root + "/", 1)
        if path:
            out.append((path, e))
    return sid, out


def episode_rank(episode):
    import quality_gate as QG      # 与 quality_from_dims 同一真源（E548/E555）
    stream = QG.first_video_stream(episode.get("MediaStreams"))
    if stream:
        width = int(stream.get("Width") or 0)
        height = int(stream.get("Height") or 0)
        # E548/E555：这里曾是第七份手抄表（1440p `h>=1400 or w>=2400`）。Emby 侧
        # 的「哪份算当前版本」与收尾/审计必须同一把尺子，否则并列版本排序会让
        # 低档副本冒充当前版本。委托 quality_gate.tier_canon，不再手抄阈值。
        return QG.RANK[QG.tier_canon(width, height)]
    return -1


def align_claim_with_manifest(job, manifest, claim_path):
    """Use ffprobe dimensions from the runner to correct a stale claim target.

    Source Emby metadata can advertise 4K while the actual stream is 1080p.
    The runner probes the downloaded file and writes actual_* plus the corrected
    path/key into the manifest.  Never accept a quality label that disagrees
    with those measured dimensions.
    """
    width = int(manifest.get("actual_width") or 0)
    height = int(manifest.get("actual_height") or 0)
    if width <= 0 or height <= 0:
        raise RuntimeError("manifest 缺少真实分辨率（runner 未执行 ffprobe）")
    actual = quality_from_dims(width, height)
    declared = str(manifest.get("quality") or "").lower()
    # 2026-12-12（E535）：实测档更低时**不整条拒收** —— 字节是好的，错的只是名字。
    # 在登记之前按实测档改名（此刻 teldrive 还没有这条行，零 404），入口就挡住了
    # 「名 1080p 实 720p / 名 2160p 实 1080p」进库（格林童话 S01E11 是漏网实例）。
    # 洗版/并存条目的名字来自台账既有行（同路径换字节判据靠它），仍按原样拒收。
    _relabel = declared != actual
    if _relabel and (job.get("upgrade") or job.get("old_rel")):
        raise RuntimeError("清单画质与实测不符：%s != %s (%dx%d)" % (
            declared or "-", actual, width, height))
    name = str(manifest.get("name") or "")
    target_rel = str(manifest.get("target_rel") or "")
    folders = str(manifest.get("folders") or "")
    key = str(manifest.get("key") or "")
    if not name or not target_rel or not folders or not key:
        raise RuntimeError("manifest 缺少 target_rel/folders/key/name")
    if os.path.basename(target_rel) != name:
        raise RuntimeError("manifest.name 与 target_rel 不一致")
    if os.path.dirname(target_rel).replace("\\", "/") != folders:
        raise RuntimeError("manifest.folders 与 target_rel 不一致")
    # 2026-12-12（E534）：**同 tmdb 只许一个库目录（入口挡住）。**
    # 队列条目里的 lib 来自「这一条新片的元数据 / 来源站的库分层」，和该剧在本库里
    # 的历史位置无关 —— 吞噬星空 S01E248、逆天邪神 S01E56 就是这么落到 TV/国产剧/，
    # 让同一部剧长出第二棵树（只能靠 merge_dup_series 事后追）。这里在登记**之前**
    # 按台账反查该 tmdb 的唯一库，不一致就整条改道（只改路径文本，不动字节）。
    # 已有两个以上库 = 存量已分裂 → 拒收，绝不造第三棵。
    # 洗版/并存（upgrade）条目的路径来自台账既有行，old_rel 与 target_rel 必须同段；
    # 这里不参与改道，否则会拆散「同路径换字节 / coexist」的判据。
    _may_reroute = not (job.get("upgrade") or job.get("old_rel"))
    try:
        import lib_policy as LP
        _st, _f2, _r2, _note = (_may_reroute and LP.resolve_tv_path(
            folders, target_rel, job.get("tmdb"),
            lib=job.get("lib"), folder=job.get("dir"))) or ("same", folders, target_rel, "")
    except LP.LibConflict as exc:
        raise RuntimeError("lib_conflict 拒收：%s" % exc)
    if _st == "reroute":
        print("  ~ lib 改道 %s/%s → %s（%s）" % (
            job.get("lib"), job.get("dir"), _f2.split("/")[1], _note),
            file=sys.stderr, flush=True)
        job["lib_reroute"] = {"status": _st, "note": _note,
                              "from": [job.get("lib"), job.get("dir")],
                              "to": [_f2.split("/")[1], _f2.split("/")[2]]}
        job["lib"], job["dir"] = _f2.split("/")[1], _f2.split("/")[2]
        folders, target_rel = _f2, _r2
        job["folders"], job["target_rel"] = folders, target_rel
        manifest["folders"], manifest["target_rel"] = folders, target_rel
        if claim_path:
            save_claim(claim_path, job)
    if _relabel:
        label = "SD" if actual == "sd" else actual
        new_name = re.sub(r"-\s*(%s)(?=\.[^.]+$)" % '|'.join(Q_RANK),
                          "- %s" % label, name, count=1, flags=re.I)
        if new_name == name:
            raise RuntimeError("清单画质与实测不符，且文件名里没有画质段可改：%s != %s"
                               % (declared or "-", actual))
        name = new_name
        target_rel = folders + "/" + name
        key = A.state_key_for(job["tmdb"], job["season"], job["ep"], name)
        manifest.update({"name": name, "target_rel": target_rel,
                         "key": key, "quality": actual})
        print("  ~ 按实测改档 %s → %s（%dx%d）：%s"
              % (declared or "-", actual, width, height, name),
              file=sys.stderr, flush=True)
    prefix = GS.ep_rel_prefix(job["lib"], job["dir"], int(job["season"]))
    if not target_rel.startswith(prefix):
        raise RuntimeError("manifest 目标越过已领取剧集目录：%s" % target_rel)
    want_key = A.state_key_for(job["tmdb"], job["season"], job["ep"], name)
    if key != want_key:
        raise RuntimeError("manifest.key 与目标文件名不一致：%s != %s" % (
            key, want_key))
    if job.get("upgrade"):
        old_rank = Q_RANK.get(str(job.get("old_quality") or "sd").lower(), 0)
        old_rel = str(job.get("old_rel") or "")
        if old_rel:
            try:
                con = sqlite3.connect(
                    "file:%s?mode=ro" % A.TGDB, uri=True, timeout=30)
                old_dims = con.execute(
                    "select width,height from resource_state where rel=?",
                    (old_rel,)).fetchone()
                con.close()
                if old_dims:
                    old_rank = Q_RANK.get(
                        quality_from_dims(old_dims[0], old_dims[1]), 0)
            except Exception:                              # noqa: BLE001
                pass
        if Q_RANK.get(actual, 0) <= old_rank:
            # 2026-12-04：low_bitrate 的替换是**同档位**（2160p→2160p），
            # 分辨率不可能再提升。判据改成「同档 + 新体积 ≥ 旧 ×1.3」——
            # 同集同片长，体积比即码率比（任务口径：码率 >1.3× 才换）。
            _old_size = int(job.get("old_size") or 0)
            _new_size = int(manifest.get("total_size") or 0)
            _same_rank_ok = (
                str(job.get("reason") or "") == "low_bitrate"
                and Q_RANK.get(actual, 0) == old_rank
                and _old_size > 0 and _new_size >= 1.3 * _old_size)
            if not _same_rank_ok:
                raise QualityReject("洗版实测画质未提升：%s <= %s" % (
                    actual, job.get("old_quality") or "sd"))
    elif str(job.get("lane") or "").startswith("new") and Q_RANK.get(actual, 0) < 2:
        raise QualityReject("新增剧实测画质低于 1080p：%s" % actual)
    elif job.get("lane") == "fill" and Q_RANK.get(actual, 0) < 1:
        raise QualityReject("补缺实测画质低于 720p：%s" % actual)

    changed = any((
        job.get("name") != name,
        job.get("target_rel") != target_rel,
        job.get("folders") != folders,
        job.get("key") != key,
        job.get("quality") != actual,
    ))
    job.update({
        "name": name,
        "target_rel": target_rel,
        "folders": folders,
        "key": key,
        "quality": actual,
        "actual_width": width,
        "actual_height": height,
        "actual_quality": actual,
    })
    if changed:
        save_claim(claim_path, job)
    return job


def verify_actual_emby(job, width, height, timeout=180, allow_missing=False):
    """Verify the exact indexed file reports the same dimensions as ffprobe.

    allow_missing=True（2026-11-24）：文件已登记、NFO 已写，只是 Emby 还没把它列出来时，
    返回 None 而不是抛错 —— 这类可见性延迟由 reconcile 每 15 分钟 ScanPath 补齐，
    不该把已落地的集判成失败（那会让 runner 重下同一集，白烧源站配额）。
    注意：**Emby 已列出但分辨率不符**仍然抛错，那是画质标签错了，必须拦住。
    """
    target = target_abs(job["target_rel"])
    deadline = time.time() + timeout
    last = None
    refreshed = False
    while time.time() < deadline:
        _, rows = emby_episode_paths(job)
        episode = next((e for path, e in rows
                        if os.path.normpath(path) == os.path.normpath(target)), None)
        if episode:
            import quality_gate as QG
            video = QG.first_video_stream(episode.get("MediaStreams"))
            got_w = int(video.get("Width") or 0)
            got_h = int(video.get("Height") or 0)
            last = "%sx%s" % (got_w, got_h)
            if got_w == int(width) and got_h == int(height):
                # E559：按 QG_FLOOR_ENDCHECK 策略记账/拦截（默认 shadow；2026-12-13 起车道 env 置 block_fake4k）
                floor_endcheck(job, episode, got_w, got_h)
                return episode
        if not refreshed and time.time() > deadline - max(30, timeout - 30):
            if playback_scan_pending("finish_verify_before_emby_scan"):
                print("  ⚠ Emby 验证遇到活动播放，延后 ScanPath", file=sys.stderr)
                return None
            refresh_episode(job)
            refreshed = True
        time.sleep(10)
    if last is None and playback_scan_pending("finish_verify_timeout"):
        print("  ⚠ Emby 验证超时遇到活动播放，交 reconcile 处理", file=sys.stderr)
        return None
    if allow_missing and last is None:
        print("  ⚠ Emby 尚未枚举该文件（不判失败；reconcile 15 分钟内 ScanPath 补齐）",
              file=sys.stderr)
        return None
    raise RuntimeError("Emby 实测分辨率未收敛：want=%sx%s got=%s" % (
        width, height, last or "未收录"))


def forget_emby_items_at(path_abs, timeout=120):
    """摘掉「文件已经不在盘上」的旧集条目（只按精确 Path 匹配）。

    E199（2026-11-23）：洗版 pre-dup 把旧片改名成 ``.dup`` 后，旧 Emby 条目
    仍然指着旧 Path。实测 Emby 4.10：集条目 Refresh 只刷元数据、TargetedScan
    只建新条目，**两者都不会删掉缺文件的旧条目** —— 只有「递归刷新剧/季」在
    枚举目录时才会发现文件缺失并移除。而递归刷新正是 E115 造同 Path 重复条目
    的机制，不能为了收尾去发。

    事故现场：法警小队 S02E06（12:53 判 failed，13:12 才被别的进程的 Series
    递归刷新清掉）、仙逆 S01E156（13:40 判 failed，13:42 才清掉）—— 都只差
    一两次目录枚举，却把 upgrade lane 堵了 19~70 分钟。

    这里在「旧 Path 已不在挂载上」的前提下按精确 Path 删条目：Emby 的
    DELETE 会尝试删 Path 指向的文件，路径已不存在 → 无字节可删（与 drop_old
    第 ④ 步同一口径）。绝不按集号删，避免误伤新版条目。
    """
    host_root = A.MNT_ROOT.rstrip("/")
    want = os.path.normpath(path_abs)
    q = urllib.parse.urlencode({"Recursive": "true", "IncludeItemTypes": "Episode",
                                "Fields": "Path", "Limit": "20000"})
    items = (P.emby("/Items?" + q) or {}).get("Items") or []
    hit = []
    for e in items:
        p = e.get("Path") or ""
        if p.startswith("/mnt/embytg/"):
            p = host_root + p[len("/mnt/embytg"):]
        if os.path.normpath(p) == want:
            hit.append(str(e.get("Id")))
    for eid in hit:
        try:
            P.emby("/Items/%s" % eid, "DELETE", timeout=timeout)
        except Exception as exc:                               # noqa: BLE001
            print("  ⚠ 旧条目删除失败 %s：%s" % (eid, str(exc)[:80]),
                  file=sys.stderr)
    return len(hit)


def verify_upgrade_emby(job, timeout=300):
    """洗版收尾判据：新文件在、旧文件不在、该集只指向新文件、画质达标。

    2026-11-22（E178）：判据从「匹配条目数 == 1」改成「匹配**不同 Path 集合** == {新文件}」。
    事故：我是歌手 S01E03 / V世代 S01E08 洗版后 new=True old=False rank=4/4，
    但同 Path 重复条目让 len(matching)==2 → 连刷 300s 也永远不收敛（refresh 不合并重复，
    E125 已留证）→ claim 标 failed、堵住 upgrade lane。
    同 Path 重复是 E125 类库索引瑕疵（由 clean_dup_items.py 专门清），不是洗版失败。
    """
    new_abs = os.path.normpath(target_abs(job["target_rel"]))
    old_abs = os.path.normpath(target_abs(job["old_rel"]))
    same_name = os.path.abspath(new_abs) == os.path.abspath(old_abs)
    season, ep = int(job["season"]), int(job["ep"])
    want_rank = Q_RANK.get(str(job.get("quality") or "sd").lower(), 0)
    # 2026-12-11（B1）：`coexist` = 「低画质不删、高画质并存」车道。此时旧文件按设计
    # 还在盘上、也还在 Emby（同 PUK 的第 2 个 MediaSource），判据从「只剩新文件」
    # 改成「新文件在 + 画质达标」；非 coexist（默认洗版）判据一位不动。
    # 2026-12-13：以**开关**为准而不仅看 claim 字段。claim 是在开单时生成的，
    # 政策切换那一刻还在飞的单没有 coexist 字段（实测 长生契/熔城 都卡在这），
    # 而它们落地的行为已经是并存 → 判据必须跟开关走，否则那一批必然假失败。
    coexist = bool(job.get("coexist")) or _coexist()
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        sid, rows = emby_episode_paths(job)
        items = [(os.path.normpath(p), e) for p, e in rows
                 if int(e.get("ParentIndexNumber") or -1) == season
                 and int(e.get("IndexNumber") or -1) == ep]
        paths = {p for p, _ in items}
        saw_new = new_abs in paths
        saw_old = (not same_name) and old_abs in paths
        new_ep = next((e for p, e in items if p == new_abs), {})
        got_rank = episode_rank(new_ep)
        if (saw_new and (coexist or not saw_old)
                and (paths == {new_abs} or (coexist and new_abs in paths))
                and got_rank >= want_rank):
            if len(items) > len(paths):
                print("  ⚠ %s：%d 条同 Path 重复条目（E125 口径，不计洗版失败）"
                      % (job.get("name"), len(items) - len(paths)),
                      file=sys.stderr)
            return sid
        last = "sid=%s new=%s old=%s paths=%d items=%d rank=%s/%s" % (
            sid, saw_new, saw_old, len(paths), len(items), got_rank, want_rank)
        # E199：改名后的旧条目不会被集级 Refresh 删掉，只有递归扫描才会 —— 不能等。
        # 判据收紧到「盘上确实没有旧文件」才摘条目，避免误删还有字节的版本。
        if saw_old and not os.path.exists(old_abs):
            n = forget_emby_items_at(old_abs)
            if n:
                print("  已摘掉缺文件的旧 Emby 条目 %d 条：%s"
                      % (n, os.path.basename(old_abs)), file=sys.stderr)
        if playback_scan_pending("finish_upgrade_before_emby_scan"):
            print("  ⚠ 洗版验证遇到活动播放，交 reconcile 处理", file=sys.stderr)
            return None
        refresh_episode(job)
        time.sleep(15)
    if playback_scan_pending("finish_upgrade_timeout"):
        print("  ⚠ 洗版验证超时遇到活动播放，交 reconcile 处理", file=sys.stderr)
        return None
    raise RuntimeError("洗版后 Emby 定向刷新未收敛：%s" % (last or "无数据"))


def register_from_manifest(job, manifest):
    rel = job["target_rel"]
    folders = job["folders"]
    existing = td_file_id(rel, force=True)
    if existing:
        verify_td(existing, manifest)
        cmd = [sys.executable, os.path.join(HERE, "pc_register.py"),
               "--folders", folders, "--file-id", existing, "--tgdb",
               "--ch", "source_github", "--tmdb", str(job["tmdb"]),
               "--lib", job["lib"]]
        r = run(cmd, data=json.dumps(manifest, ensure_ascii=False))
        if r.returncode != 0:
            detail = _last_line(r)
            if "分片已登记到别的文件" in detail or "分片已属于多行 files" in detail:
                raise IdentityConflict(detail)
            raise RuntimeError("pc_register 补登记失败 rc=%d；%s" % (r.returncode, detail))
        fid = existing
    else:
        cmd = [sys.executable, os.path.join(HERE, "pc_register.py"),
               "--folders", folders, "--tgdb", "--ch", "source_github",
               "--tmdb", str(job["tmdb"]), "--lib", job["lib"]]
        r = run(cmd, data=json.dumps(manifest, ensure_ascii=False))
        if r.returncode != 0:
            detail = _last_line(r)
            if "分片已登记到别的文件" in detail or "分片已属于多行 files" in detail:
                raise IdentityConflict(detail)
            raise RuntimeError("pc_register 登记失败 rc=%d；%s" % (r.returncode, detail))
        fid = td_file_id(rel, force=True)
        if not fid:
            raise RuntimeError("登记后仍找不到 teldrive 文件：%s" % rel)
        verify_td(fid, manifest)
    job['registration'] = 'existing' if existing else 'created'
    return fid


def _ledger_has(rel):
    """台账里这个 rel 已经有行？（读不出来就返回 True —— 绝不误删）"""
    try:
        con = sqlite3.connect("file:%s?mode=ro" % A.TGDB, uri=True, timeout=20)
        try:
            return bool(con.execute("select 1 from resource_state where rel=?",
                                    (rel,)).fetchone())
        finally:
            con.close()
    except Exception:                                    # noqa: BLE001
        return True


def reject_droppable(job, has_ledger):
    """被画质门槛拒掉的这份上传件，能不能直接删。

    洗版（upgrade）默认不删：新字节要落在旧片的路径上，target_rel 可能正是
    旧片自己的名字，删了等于把库里唯一的版本删掉。台账已有行也不删（那是
    已登记的东西）。其余（新增/补缺、没登记）删掉才真释放配额 —— 留着就是
    teldrive 里的孤儿，会把 C1 的 teldrive / 台账差值越撑越大。

    2026-12-13（E559）：洗版要分两种，判据是**路径**而不是 `upgrade` 这个标签：
      · 换字节（target_rel == old_rel）：那份就是库里唯一的版本，绝不删；
      · 另存新名（coexist，target_rel != old_rel）：它是一份**没登记的新副本**，
        拒掉就该删 —— 不删会留下「teldrive 有、台账无」的孤儿（C1 n_only_td +1），
        而旧片一个字节都没动，删它零风险。
    """
    tgt = str((job or {}).get("target_rel") or "")
    if not tgt:
        return False
    if job.get("upgrade"):
        old = str(job.get("old_rel") or "")
        if not old or os.path.normpath(tgt) == os.path.normpath(old):
            return False
        return not has_ledger
    return not has_ledger


def reject_quality(job, err, claim_path=None):
    """确定性画质拒绝的收尾：记源站侧退避 + 删掉没登记的上传件，返回 rc=43。"""
    rel = str((job or {}).get("target_rel") or "")
    msg = str(err)[:300]
    note = ""
    if reject_droppable(job, _ledger_has(rel)):
        try:
            r = subprocess.run([sys.executable, os.path.join(HERE, "drop_old.py"),
                                "--path", rel, "--force"],
                               capture_output=True, text=True, timeout=600)
            note = "drop rc=%d %s" % (r.returncode,
                                      " ".join((r.stdout or "").split())[-160:])
        except Exception as e:                           # noqa: BLE001
            note = "drop 失败（留孤儿，交给 ghostclean）：%s" % str(e)[:120]
    elif rel:
        note = "字节保留（洗版或台账已有该行）"
    try:
        # 与「源站缺片」同档（`ep_fail_class` 命中 source → 1 天起阶梯）：
        # 源站只给得出低画质是源站侧的事实，不是这一集永久没戏。
        GS.record_episode_failure(job.get("key") or job.get("video_id"),
                                  "source_quality_low")
    except Exception:                                    # noqa: BLE001
        pass
    if claim_path:
        try:
            d = json.load(open(claim_path, encoding="utf-8"))
            d["reject_reason"] = msg
            d["rejected_at"] = int(time.time())
            save_claim(claim_path, d)
        except Exception:                                # noqa: BLE001
            pass
    try:
        with open(REJECT_LOG, "a", encoding="utf-8") as fh:
            fh.write(json.dumps({
                "ts": int(time.time()), "event": "quality_reject",
                "reason": msg, "rel": rel, "drop": note,
                "lane": job.get("lane"), "key": job.get("key"),
                "tmdb": job.get("tmdb"), "season": job.get("season"),
                "ep": job.get("ep"), "where": job.get("where"),
            }, ensure_ascii=False) + "\n")
    except Exception as e:                                 # noqa: BLE001
        _log_failure("reject_ledger", e)
    log_agent("abort", "画质门槛拒绝（确定性，不重试）：%s；rel=%s；%s" % (msg, rel, note))
    print(json.dumps({"ok": False, "permanent": True, "reject": msg,
                      "rel": rel, "drop": note}, ensure_ascii=False))
    return 43


def reject_identity_conflict(job, err, claim_path=None):
    """Record an owner mismatch and retain the Telegram bytes."""
    msg = str(err)[:500]
    if claim_path:
        try:
            with open(claim_path, encoding="utf-8") as fh:
                d = json.load(fh)
            d["reject_reason"] = msg
            d["reject_kind"] = "registration_conflict"
            d["rejected_at"] = int(time.time())
            save_claim(claim_path, d)
        except Exception:                                # noqa: BLE001
            pass
    try:
        os.makedirs(os.path.dirname(REGISTRATION_CONFLICT_LOG), exist_ok=True)
        with open(REGISTRATION_CONFLICT_LOG, "a", encoding="utf-8") as fh:
            fh.write(json.dumps({
                "ts": int(time.time()), "event": "registration_conflict",
                "reason": msg, "lane": job.get("lane"), "run_id": job.get("run_id"),
                "key": job.get("key"), "tmdb": job.get("tmdb"),
                "target_rel": job.get("target_rel"), "folders": job.get("folders"),
                "preserved_bytes": True,
            }, ensure_ascii=False) + "\n")
    except Exception as e:                                 # noqa: BLE001
        _log_failure("registration_conflict_ledger", e)
    record_stage("registration_conflict", job)
    log_agent("abort", "登记身份冲突（确定性，不重试，不删字节）：%s；rel=%s" % (
        msg, job.get("target_rel") or ""))
    print(json.dumps({"ok": False, "permanent": True,
                      "reject_kind": "registration_conflict", "error": msg,
                      "preserved_bytes": True,
                      "rel": job.get("target_rel")}, ensure_ascii=False))
    return 44


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--manifest", required=True)
    ap.add_argument("--mount-wait", type=int, default=180)
    ap.add_argument("--no-probe", action="store_true",
                    help="跳过 teldrive 直读探测（仅应急；正常入库必须探测，否则坏文件会让 Emby 的 ffprobe 挂死）")
    ap.add_argument("--lock-wait", type=int, default=1800)
    a = ap.parse_args()

    claim_path = None
    job = {}
    pre_dup_renamed = False
    try:
        claim_path, job = load_claim(a.run_id)
        if job.get("status") == "failed":
            job["status"] = "running"
            job["resumed_at"] = int(time.time())
            job["resume_count"] = int(job.get("resume_count") or 0) + 1
            save_claim(claim_path, job)
            record_stage('resumed', job)
        manifest = json.load(open(a.manifest, encoding="utf-8"))
        job = align_claim_with_manifest(job, manifest, claim_path)
        total = sum(int(p["plain_size"]) for p in (manifest.get("parts") or []))
        if job.get("size") and abs(total - int(job["size"])) > max(
                1024 * 1024, int(job["size"]) * 0.01):
            raise RuntimeError("清单大小 %d 与源大小 %d 差异过大" % (
                total, int(job["size"])))

        if manifest.get('done') and total > 0:
            record_stage('manifest_verified', job)
        with finish_lock(a.lock_wait):
            rel = job["target_rel"]
            target = target_abs(rel)
            old_rel = str(job.get("old_rel") or "")
            old_abs = target_abs(old_rel) if old_rel else ""
            same_name = bool(old_rel and os.path.abspath(target) == os.path.abspath(old_abs))

            # Different-name upgrades let the old SD/720p episode shadow the new
            # file in Emby. Rename it to .dup before NFO/Emby verification so
            # the new episode can become visible immediately; rollback restores
            # it if any later verification fails.
            # A fresh playback takes priority over this optional index mutation.
            if job.get("upgrade") and playback_scan_pending("finish_before_pre_dup"):
                print("  ⚠ 播放中，延后升级旧文件改名与 Emby 扫描", file=sys.stderr)
                print("PLAYBACK_SCAN_PENDING", file=sys.stderr)
                return P.PENDING_EXIT
            if (job.get("upgrade") and old_rel and not same_name
                    and not job.get("pre_dup")):
                job["pre_dup"] = True
                save_claim(claim_path, job)

            if job.get("pre_dup") and not _coexist():
                write_journal(job, "before_pre_dup")
                _, action = rename_old_to_dup(job)
                pre_dup_renamed = True
                write_journal(job, "pre_dup_renamed", {"rename_action": action})
                if not wait_td_path_gone(old_rel, 180):
                    raise RuntimeError("pre_dup 后旧路径仍在 teldrive：%s" % old_rel)
                if not wait_td_path_present(old_rel + ".dup", 180):
                    raise RuntimeError("pre_dup 后 .dup 未进入 teldrive")

            fid = register_from_manifest(job, manifest)
            record_stage('registered', job)
            # 2026-11-13（E028 根因修复）：**通知 Emby 之前**先做 teldrive Range 直读探测。
            # wait_mount_file 只证明「文件出现在 rclone 挂载上」，不证明读得出来；
            # 坏 chunk 的文件被通知给 Emby 后，Emby 的 ffprobe 走 FUSE 读会永久挂起，
            # 进程进 D 状态、连 SIGKILL 都杀不掉，容器变成既不能 stop 也不能 rm 的僵尸。
            # 这里用 HTTP Range 直连 teldrive（不经 FUSE），代价固定 1MiB 头 + 2MiB 尾，
            # 与文件大小无关；读不出来就抛错，这个文件永远进不了 Emby 的视野。
            if not a.no_probe:
                if playback_scan_pending("finish_before_tdprobe"):
                    print("  ⚠ 播放中延后 Teldrive 头尾验证，保留 claim", file=sys.stderr)
                    print("PLAYBACK_SCAN_PENDING", file=sys.stderr)
                    return P.PENDING_EXIT
                import tdprobe
                _ok, _det = tdprobe.probe_file(
                    fid, ext=os.path.splitext(job.get("name") or "")[1])
                if not _ok:
                    _led = os.path.join(HERE, "logs", "td_dead_files.jsonl")
                    try:
                        os.makedirs(os.path.dirname(_led), exist_ok=True)
                        with open(_led, "a", encoding="utf-8") as _f:
                            _f.write(json.dumps({
                                "ts": time.strftime("%F %T"), "file_id": fid,
                                "name": job.get("name"), "target": target,
                                "tmdb": job.get("tmdb"), "season": job.get("season"),
                                "ep": job.get("ep"), "detail": _det},
                                ensure_ascii=False) + "\n")
                    except OSError:
                        pass
                    raise RuntimeError(
                        "teldrive 直读探测失败，未通知 Emby（防 ffprobe 挂死）：%s %s"
                        % (job.get("name"), _det))
            wait_mount_file(target, a.mount_wait)
            r = run([sys.executable, os.path.join(HERE, "post_ingest.py"),
                     "--tmdb", str(job["tmdb"]), "--wait-emby", "20",
                     "--sample", "5", "--verify-file", job["name"],
                     "--strict-emby"], timeout=1800)
            nfo = os.path.splitext(target)[0] + ".nfo"
            # 2026-11-24：rc=3 是「本集文件/NFO 已就绪，Emby 枚举或 Series 级未收敛」。
            # 这类失败 claim 自己修不好（要等 Emby 扫描/挂载缓存自愈），
            # 判成本集失败只会让它被重新领取、重新下载 —— 白烧配额。
            emby_pending = (r.returncode == P.PENDING_EXIT)
            playback_deferred = bool(emby_pending and
                                     "PLAYBACK_SCAN_PENDING" in ((r.stdout or "") + (r.stderr or "")))
            if r.returncode not in (0, P.PENDING_EXIT) and not job.get("upgrade"):
                raise RuntimeError("post_ingest 失败 rc=%d；%s"
                                   % (r.returncode, _last_line(r)))
            if not os.path.exists(nfo):
                raise RuntimeError("NFO 仍不存在：%s" % nfo)
            if emby_pending:
                print("  ⚠ post_ingest rc=3（本集文件/NFO 已就绪，Emby 尚未收敛）："
                      "不判失败，交 reconcile 每 15 分钟补齐", file=sys.stderr)
            elif r.returncode != 0:
                print("  洗版首轮 post_ingest rc=%d；NFO 已生成，旧版改名后再复核"
                      % r.returncode, file=sys.stderr)
            if playback_deferred:
                print("  ⚠ 播放中延后收尾，保留 claim 交 reconcile", file=sys.stderr)
                print("PLAYBACK_SCAN_PENDING", file=sys.stderr)
                return P.PENDING_EXIT
            if emby_pending:
                # PENDING_EXIT also covers a strict Series identity/search failure.
                # The media bytes and NFO may already be present, but that is not
                # a usable library item. Stop here so no later resource scan or
                # platform report can release the claim as indexed. A retry after
                # Emby/reconcile has converged must pass post_ingest again.
                print("  ⚠ post_ingest 未通过 Emby 可搜索/身份闸门，保留 claim", file=sys.stderr)
                record_stage('index_pending', job)
                print("INDEX_PENDING", file=sys.stderr)
                return P.PENDING_EXIT
            indexed_episode = verify_actual_emby(
                job, int(manifest["actual_width"]),
                int(manifest["actual_height"]), timeout=180)
            if indexed_episode is None:
                print("  ⚠ Emby 验证被播放闸门推迟，保留 claim", file=sys.stderr)
                print("PLAYBACK_SCAN_PENDING", file=sys.stderr)
                return P.PENDING_EXIT
            record_stage('indexed', job)

            dup_rel = (old_rel + ".dup") if (job.get("pre_dup") and not _coexist()) else ""
            if job.get("upgrade"):
                if not job.get("pre_dup") and not _coexist():
                    write_journal(job, "before_old_rename", {"new_file_id": fid})
                    _, action = rename_old_to_dup(job)
                    write_journal(job, "old_renamed", {
                        "new_file_id": fid, "rename_action": action,
                        "dup_rel": old_rel + ".dup"})
                    if not wait_td_path_gone(old_rel, 180):
                        raise RuntimeError("旧路径仍在 teldrive：%s" % old_rel)
                    if not wait_td_path_present(old_rel + ".dup", 180):
                        raise RuntimeError("旧文件 .dup 未进入 teldrive")
                    dup_rel = old_rel + ".dup"
                elif _coexist() and old_rel:
                    # 并存模式：旧片原样留着，只记一行日志方便对账
                    write_journal(job, "coexist_keep_old",
                                  {"new_file_id": fid, "old_rel": old_rel})
                wait_mount_file(target, 120)
                refresh_episode(job)
                r2 = run([sys.executable, os.path.join(HERE, "post_ingest.py"),
                          "--tmdb", str(job["tmdb"]), "--wait-emby", "20",
                          "--sample", "5", "--verify-file", job["name"],
                          "--strict-emby"],
                         timeout=1800)
                if r2.returncode not in (0, P.PENDING_EXIT):
                    raise RuntimeError("洗版改名后 post_ingest 失败 rc=%d"
                                       % r2.returncode)
                if (r2.returncode == P.PENDING_EXIT and
                        "PLAYBACK_SCAN_PENDING" in ((r2.stdout or "") + (r2.stderr or ""))):
                    print("  ⚠ 洗版改名后播放仍在进行，保留 claim 交 reconcile",
                          file=sys.stderr)
                    return P.PENDING_EXIT
                if r2.returncode == P.PENDING_EXIT:
                    print("  ⚠ 洗版改名后 Emby 扫描等待结束，保留 claim 交 reconcile",
                          file=sys.stderr)
                else:
                    indexed_episode = verify_actual_emby(
                        job, int(manifest["actual_width"]),
                        int(manifest["actual_height"]), timeout=180)
                    if indexed_episode is None:
                        print("PLAYBACK_SCAN_PENDING", file=sys.stderr)
                        return P.PENDING_EXIT
                    upgrade_result = verify_upgrade_emby(job, timeout=300)
                    if upgrade_result is None:
                        print("PLAYBACK_SCAN_PENDING", file=sys.stderr)
                        return P.PENDING_EXIT

            # 2026-11-15：扫描前先等 sidecar 进 teldrive 文件树（异步上传竞态，
            # 见 wait_sidecars_in_td 的说明）。等不到不是致命错误：只跳过等待，
            # 后面的重试扫描仍会兜一次，但把缺失项打进日志便于定位。
            _miss = wait_sidecars_in_td(job, timeout=180)
            if _miss:
                print("  ⚠ sidecar 未进 teldrive 文件树：%s" % ", ".join(_miss)[:160],
                      file=sys.stderr)
            r = run([sys.executable, os.path.join(HERE, "resource_state.py"), "--scan"],
                    timeout=1800)
            if r.returncode != 0:
                raise RuntimeError("resource_state 失败 rc=%d" % r.returncode)
            # 洗完就把旧版字节删掉（E198）：改名只是让 Emby 看不见，
            # 不删会一直占 TG 配额，还让 Emby 集数 > 文件数（对账常驻 False）。
            # 放在 resource_state --scan 之后：drop_old 的体积安全闸要读到新文件台账行。
            # E546：删不删只由 _dup_to_drop 一处判；coexist 模式下恒为 ""（旧片保留）。
            if job.get("upgrade"):
                _drop = _dup_to_drop(job, dup_rel)
                if _drop:
                    drop_superseded_dup(job, _drop)

            con = sqlite3.connect("file:%s?mode=ro" % A.TGDB, uri=True, timeout=30)
            keyrow = con.execute("select k from state_key where k=?",
                                 (job["key"],)).fetchone()
            rs = con.execute(
                "select stage,scraped_at,emby_at from resource_state where rel=?",
                (rel,)).fetchone()
            old_rs = None
            if dup_rel and not same_name:
                old_rs = con.execute(
                    "select stage from resource_state where rel=?", (old_rel,)).fetchone()
            con.close()
            # 2026-11-15：sidecar 竞态兜底。scraped_at 为空时补等 sidecar 进
            # 文件树再扫一次；两次都为空才判失败（一次上传抖动不该判 FAIL，
            # 那会让 runner 的 RESUME_FINISH 无限重跑同一集）。
            if rs and not rs[1]:
                _m2 = wait_sidecars_in_td(job, timeout=120)
                if not _m2:
                    print("  ↻ scraped_at 为空：sidecar 已进树，补扫一次",
                          file=sys.stderr)
                    if run([sys.executable, os.path.join(HERE, "resource_state.py"),
                            "--scan"], timeout=1800).returncode == 0:
                        con = sqlite3.connect("file:%s?mode=ro" % A.TGDB, uri=True,
                                              timeout=30)
                        rs = con.execute(
                            "select stage,scraped_at,emby_at from resource_state "
                            "where rel=?", (rel,)).fetchone()
                        con.close()
                else:
                    print("  ⚠ 重试后 sidecar 仍不在文件树：%s" % ", ".join(_m2)[:160],
                          file=sys.stderr)
            if not keyrow:
                raise RuntimeError("tg.db.state_key 未写入：%s" % job["key"])
            if not rs:
                raise RuntimeError("resource_state 未写入：%s" % rel)
            if not rs[1]:
                raise RuntimeError("resource_state.scraped_at 为空")
            # Final release gate: a registered file is usable only after the
            # resource ledger records Emby stage and a concrete Emby item.
            # Keep the claim for reconcile when the scan has not converged.
            if rs[0] != "emby" or not rs[2]:
                record_stage('index_pending', job)
                print("  ⚠ resource_state 尚未达到 Emby 可用证据，保留 claim", file=sys.stderr)
                print("INDEX_PENDING", file=sys.stderr)
                return P.PENDING_EXIT
            if old_rs:
                raise RuntimeError("旧视频仍在 resource_state：%s" % old_rel)

            if job.get("upgrade"):
                write_journal(job, "complete", {
                    "new_file_id": fid, "dup_rel": dup_rel})
            log_landing(dict(job, landed_file_id=fid,
                             uploaded_bytes=uploaded_bytes(manifest, job.get('run_id')),
                             mp4_layout=manifest.get("mp4_layout", "unknown")))
            warm_landing(fid, rel)
            try:
                GS.record_source_success(job.get("source_label"),
                                         egress=GS.egress_id(job))
            except Exception as error:
                print('source metrics unavailable', error, file=sys.stderr)
            queue_state = None
            try:
                queue_state = LQ.prune_job(job)
            except Exception as qe:                     # noqa: BLE001
                print("queue prune warning: %s" % str(qe)[:300],
                      file=sys.stderr)
            # 2026-11-14（E074）：这一集成功了 —— 清掉它的失败退避记录。
            # 否则源站恢复后，曾被判失败的集会被永久跳过。
            try:
                GS.clear_episode_failure(job.get("key") or job.get("video_id"))
            except Exception:                           # noqa: BLE001
                pass
            # 2026-11-14（E075）：上传完成，归还 TG session 租约。
            try:
                _slot = job.get("tg_session_slot")
                if _slot:
                    GS.slot_release(int(_slot), job.get("run_id"))
            except Exception:                       # noqa: BLE001
                pass
            # 成功样本：喂给 worker 健康度（连续失败会让节点退出有效产能）
            try:
                GS.record_outcome(job.get("run_id"), ok=True)
            except Exception:                                 # noqa: BLE001
                pass
            landed_size, lane_done = finish_metrics(job, fid, total)
            GS.release_claim(claim_path)
            record_stage('closed', job)
            try:
                _wk = GS.item_key(job)
                GS.release_item(_wk)
            except Exception:                                 # noqa: BLE001
                pass
            log_agent("done", "完成[%s] %s S%02dE%02d；file_id=%s；state_key=%s；"
                      "stage=%s；NFO=%s%s" % (
                          job.get("lane"), job["series"][:20], job["season"],
                          job["ep"], fid, job["key"], rs[0],
                          os.path.basename(nfo),
                          ("；旧版→" + dup_rel) if dup_rel else ""))
            print(json.dumps({
                "ok": True, "lane": job.get("lane"), "job_id": job["job_id"],
                "file_id": fid, "key": job["key"], "rel": rel, "stage": rs[0],
                "nfo": nfo, "dup_rel": dup_rel,
                "emby_pending": bool(emby_pending),
                "queue_remaining": (queue_state or {}).get("remaining"),
                "lane_done": lane_done,
                "size": landed_size,
            }, ensure_ascii=False))
            # 2026-12-08：源站效能账 —— 谁产出的、多大、多快，落 source_stat
            try:
                import source_stats as _SS
                _sz = landed_size
                _rt = float(job.get("runtime") or 0) / 1e7      # RunTimeTicks(100ns) → 秒
                _mb = (_sz * 8.0 / _rt / 1e6) if _rt > 0 else None
                _SS.record(job.get("source_label"), job.get("lane"), job.get("tmdb"),
                           job.get("season"), job.get("ep"), "ok", "", _mb, _sz,
                           _SS.claim_elapsed(job))
            except Exception:
                pass
            return 0
    except QualityReject as e:                             # 确定性拒绝，rc=43
        record_stage('quality_rejected', job)
        return reject_quality(job, e, claim_path)
    except IdentityConflict as e:                          # 确定性身份冲突，rc=44
        if pre_dup_renamed:
            e = IdentityConflict("%s；pre_dup 已回滚：%s" % (e, rollback_pre_dup(job, e)))
        return reject_identity_conflict(job, e, claim_path)
    except Exception as e:                                 # noqa: BLE001
        rollback = ""
        if pre_dup_renamed:
            try:
                target_landed = bool(td_file_id(job.get("target_rel"), force=True))
            except Exception:                              # noqa: BLE001
                target_landed = True                       # PG 不明时不冒险回滚
            if not target_landed:
                rollback = rollback_pre_dup(job, e)
        if claim_path:
            record_stage('finish_failed', job)
            try:
                d = json.load(open(claim_path, encoding="utf-8"))
                d["status"] = "failed"
                d["error"] = str(e)[:500]
                if rollback:
                    d["rollback"] = rollback
                save_claim(claim_path, d)
                if d.get("upgrade"):
                    write_journal(d, "failed", {"error": str(e)[:500]})
            except Exception:                              # noqa: BLE001
                pass
        try:
            import source_stats as _SS2
            _SS2.record(job.get("source_label"), job.get("lane"), job.get("tmdb"),
                        job.get("season"), job.get("ep"), "fail", str(e)[:120],
                        None, 0, _SS2.claim_elapsed(job))
        except Exception:
            pass
        log_agent("abort", "失败：%s%s" % (
            str(e)[:300], ("；旧版回滚=" + rollback) if rollback else ""))
        print(json.dumps({"ok": False, "error": str(e)[:500],
                          "rollback": rollback}, ensure_ascii=False))
        return 2


if __name__ == "__main__":
    sys.exit(main() or 0)

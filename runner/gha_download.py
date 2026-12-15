#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""从 gha_next.py 领取的源直链下载一集。

默认是完整下载；--resume 会先只读扫描 TG 存储频道里已经成功的
`<name>.partNN` 消息，把断点写进 manifest，再只对缺失的分片发 HTTP Range。
这样 runner 重启后不会重新传已有分片，也不会为了续传重下整集。
"""
import argparse
import asyncio
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time

import requests

# 档位映射只有一份（quality_tier.py）；importlib 直接加载本文件时补 sys.path
_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)


def http_proxies():
    raw = (os.getenv("HTTPS_PROXY") or os.getenv("HTTP_PROXY") or "").strip()
    if not raw or os.getenv("EMBYTG_FORCE_DIRECT") == "1":
        return {}
    return {"http": raw, "https": raw}


def tg_proxy():
    raw = os.getenv("TG_PROXY", "").strip()
    if not raw:
        return None
    from urllib.parse import urlparse
    u = urlparse(raw)
    return dict(proxy_type="http" if u.scheme.startswith("http") else "socks5",
                addr=u.hostname, port=u.port, rdns=True,
                username=u.username, password=u.password or "")

FIXED_UA = "Hills Windows/1.5.1 (windows; 19041.vb_release.191206-1406)"
MAGIC = (b"\x1aE\xdf\xa3", b"RIFF", b"\xff\xd8")
PART_RE = re.compile(r"\.part(\d+)$")
NAME_QUALITY_RE = re.compile(
    r"(?i)(\s+-\s+)(2160p|1440p|1080p|720p|480p|sd)(?:-hq)?(\.[^.]+)$")
Q_RANK = {"2160p": 4, "1440p": 3, "1080p": 2, "720p": 1, "480p": 0, "sd": 0}
# 与服务器 pipeline/quality_gate.py 的 STOCK_MIN_MBPS 保持一致。
# 这条线决定存量是否会进入 upgrade；1440p 在服务器 STOCK 表中未设阈值，
# 因此不在 PC 侧额外加严（选源排序/ADMIT 是另一条策略线）。
QUALITY_FLOOR_MBPS = {
    "2160p": 2.0,
    "1080p": 0.8,
    "720p": 0.4,
}
PARTIAL_DIR = os.getenv(
    "TG_PARTIAL_DIR",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "_partials"),
)
MIN_SPEED_MBPS = float(os.getenv("TG_MIN_DOWNLOAD_MBPS", "1.5"))
SPEED_SAMPLE_MB = int(os.getenv("TG_SPEED_SAMPLE_MB", "32"))
MAX_ETA_SEC = int(os.getenv("TG_MAX_DOWNLOAD_ETA_SEC", "7200"))
DOWNLOAD_RETRIES = max(1, int(os.getenv("TG_DOWNLOAD_RETRIES", "3")))
RETRY_BASE = max(0, int(os.getenv("TG_DOWNLOAD_RETRY_BASE", "30")))
RETRY_CAP = max(RETRY_BASE, int(os.getenv("TG_DOWNLOAD_RETRY_CAP", "90")))
RETRY_429_SEC = max(0, int(os.getenv("TG_DOWNLOAD_429_WAIT_SEC", "120")))
RETRY_429_CAP = max(RETRY_429_SEC, int(os.getenv("TG_DOWNLOAD_429_WAIT_CAP", "600")))

# E521（2026-12-12）：源站对「整档 GET / 开区间 Range」直接 413。实测 ct.cdn.bgp.yt：
#   无 Range → 413；`bytes=0-536870911`(末字节 512MB) → 413；`bytes=0-268435455` → 206。
# 413 的含义是「这一次请求的写法被拒」，不是源坏、不是链接失效（同一 URL 小窗就是 206），
# 所以不许重试整档、更不许把整集判死，必须降级成有界分段拉。
SOURCE_RANGE_MIB = max(8, int(os.getenv("TG_SOURCE_RANGE_MIB", "128")))


class SourceHTTPError(RuntimeError):
    """源站返回非 200/206（含 429 限流）。

    2026-12-12：这里原先是 `raise SystemExit(...)`。SystemExit 不是 Exception
    子类，外层 `for attempt in range(...)` 的 `except Exception` 捕不到它 ——
    一次瞬时 429（源站限流，几十秒内就恢复）直接把整轮 claim 判死 rc=1。
    实测 02:16 / 02:26 两轮 lite.cn2gias.uk 429，白丢 25 分钟才靠第三轮重领回来。
    改成普通异常让重试循环接管；429 另外等得更久（Retry-After 优先）。
    """

    def __init__(self, status, retry_after=0):
        super().__init__("源返回 HTTP %s" % status)
        self.status = int(status)
        self.retry_after = float(retry_after or 0)


# ── 2026-12-13（E581，复盘官）：**下载失败必须带证据，不许一律当「源站缺片」。**
# 旧实现里 main() 的 except 分支对所有异常都 `return 2`，run_one 于是统一记
# `cancel_claim source_download_failed --source-failed`：这一集走
# 1/2/4/8/16/30 天长退避，源同时被降额。实测 12-12 19:25→12-13 17:45 的
# 29 次下载失败，能取到证据的 18 次**全部**是 HTTP 403(13)/429(4)/522(1)，
# **0 次 404/410** —— 没有一次是「源站没有这一集」，29 集却被冻 ≥24h
# （≥696 集·小时）并把源罚了一遍。
# 判据：源站明确说没有（404/410）才长退避；限流/拒绝/5xx 是源的**暂时**状态
# （换源或等一会儿就能下）→ short 档；连接/本地异常归我方 → short 档且不罚源。
DL_RC_SRC = 2          # 源站缺片（404/410）—— 长阶梯
DL_RC_THROTTLED = 7    # 源站限流/拒绝/5xx —— short 档 + 罚源退避（源确实没供上）
DL_RC_OURS = 8         # 连接/本地异常 —— short 档，不罚源

_TX_RE = re.compile(r"timed out|timeout|reset by peer|refused|incomplet|SSL|EOF|"
                    r"temporar|broken pipe|RemoteDisconnected|Connection", re.I)


def exc_rc(exc):
    """下载异常 → 退避类别退出码（纯函数，单测直接调，不发网络）。"""
    status = int(getattr(exc, "status", 0) or 0)
    if status:
        return DL_RC_SRC if status in (404, 410) else DL_RC_THROTTLED
    if isinstance(exc, (ConnectionError, TimeoutError)) or (isinstance(exc, OSError) and exc.errno is not None):
        return DL_RC_OURS
    msg = str(exc)
    m = re.search(r"HTTP\s*(\d{3})", msg) or re.search(r"\b(4\d\d|5\d\d)\b", msg)
    if m:
        code = int(m.group(1))
        return DL_RC_SRC if code in (404, 410) else DL_RC_THROTTLED
    if _TX_RE.search(msg):
        return DL_RC_OURS
    # 原因不明 → 保守，与 gha_state.ep_fail_class 的「未知按 src」同一把尺子
    return DL_RC_SRC


def retry_wait(attempt, exc):
    """第 attempt 次失败后要睡多久。429 单独抬高（限流是按时间窗放的）。"""
    wait = min(RETRY_BASE * attempt, RETRY_CAP)
    if isinstance(exc, SourceHTTPError) and exc.status == 429:
        wait = max(wait, min(RETRY_429_CAP, exc.retry_after or RETRY_429_SEC))
    return wait


class SourceTooSlow(RuntimeError):
    """源站速度低于保护阈值，应该释放 claim 并换源。"""


class ResumeScanError(RuntimeError):
    """TG 断点扫描失败；不能把这种情况误记为源站失败。"""


class QualityRejected(RuntimeError):
    """Downloaded bytes do not match the claimed quality or lane threshold."""


def magic_ok(head):
    """容器识别：mkv/webm、avi(RIFF)、jpeg（封面误判）、mp4(ftyp)、MPEG-TS。

    2026-12-01：源站 aaa.yusen6 的部分条目是 MPEG-TS（首字节 0x47），
    旧判据只认 mkv/RIFF/ftyp → 直接判「不是视频容器」把整部片丢掉
    （实测《罪恶救赎》5GB 下载完被判失败）。TS 是合法容器，同步补上。
    """
    if head[:4] in MAGIC or b"ftyp" in head[:32]:
        return True
    # MPEG-TS：每 188 字节一个同步字节 0x47，看前 3 个包（0/188/376）
    if head[:1] == b"\x47":
        # 只看得到几十个字节时（调用方可能只给 64B），单个 0x47 也认：
        # TS 的每个包都以 0x47 开头，误判成 TS 的概率远低于把整部片丢掉。
        if len(head) < 377:
            return True
        return head[188] == 0x47 and head[376] == 0x47
    return False


def _partial_paths(job, expect):
    raw = "\0".join((
        str(job.get("name") or ""),
        str(job.get("source_url") or ""),
        str(int(expect or 0)),
    ))
    key = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:40]
    os.makedirs(PARTIAL_DIR, exist_ok=True)
    base = os.path.join(PARTIAL_DIR, key)
    return base + ".part", base + ".json"


def _read_partial_meta(path):
    try:
        with open(path, encoding="utf-8") as f:
            value = json.load(f)
        return value if isinstance(value, dict) else {}
    except Exception:  # noqa: BLE001
        return {}


def _write_partial_meta(path, value):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(value, f, ensure_ascii=False, indent=1)
    os.replace(tmp, path)


def _partial_size(job, expect, part, meta_path):
    if not os.path.exists(part):
        return 0
    meta = _read_partial_meta(meta_path)
    if (
        str(meta.get("name") or "") != str(job.get("name") or "")
        or str(meta.get("source_url") or "") != str(job.get("source_url") or "")
        or int(meta.get("total_size") or 0) != int(expect or 0)
    ):
        print("  ! 忽略无源校验的旧断点: %s" % part, file=sys.stderr)
        return 0
    have = os.path.getsize(part)
    if expect and have > int(expect):
        return 0
    return have


def _prune_partials(max_age_sec=None):
    """清理不再可能续传的残片。

    2026-11-14（E104 同批）：原 TTL 是 **7 天**，实测 `_partials.slot1` 攒了
    11 份 12–50 小时前的残片共 3.7G、`_partials.slot4` 2.7G —— 这些文件
    **永远不可能被用上**：续传依赖 claim + manifest，claim 最长 150 分钟就被
    `claim_reap.py` 回收，重领时 state_key 对不上就直接从头下。
    留 7 天纯属占盘（磁盘 99G，可用已从 37G 掉到 25G）。

    改为 **6 小时**（= 4 倍 claim 超时，留足慢速大文件的中断窗口），
    可用 `TG_PARTIAL_TTL_H` 覆盖。
    """
    if max_age_sec is None:
        try:
            max_age_sec = float(os.getenv("TG_PARTIAL_TTL_H", "6")) * 3600.0
        except (TypeError, ValueError):
            max_age_sec = 6 * 3600.0
    try:
        names = os.listdir(PARTIAL_DIR)
    except OSError:
        return
    cutoff = time.time() - max_age_sec
    for name in names:
        if not (name.endswith(".part") or name.endswith(".json")):
            continue
        path = os.path.join(PARTIAL_DIR, name)
        try:
            if os.path.getmtime(path) < cutoff:
                os.remove(path)
        except OSError:
            pass


def _speed_gate(job, done, session_bytes, t0, expect, checked):
    """在采样窗口后拦截慢源；返回是否已完成本次检查。"""
    if checked:
        return True
    elapsed = max(time.time() - t0, 0.1)
    if session_bytes < SPEED_SAMPLE_MB * 1024 * 1024 and elapsed < 20:
        return False
    if session_bytes <= 0:
        return False
    rate = session_bytes / elapsed / 1e6
    remaining = max(0, int(expect or 0) - int(done))
    eta = (remaining / 1e6) / max(rate, 0.001) if remaining else 0
    if rate < MIN_SPEED_MBPS:
        raise SourceTooSlow(
            "%s 速度 %.2f MB/s 低于 %.2f MB/s（已下载 %.1f%%）"
            % (job.get("source_label") or "source", rate, MIN_SPEED_MBPS,
               (done * 100.0 / expect) if expect else 0)
        )
    if expect and eta > MAX_ETA_SEC:
        raise SourceTooSlow(
            "%s 预计剩余 %.1f 分钟，超过上限 %.1f 分钟"
            % (job.get("source_label") or "source", eta / 60.0,
               MAX_ETA_SEC / 60.0)
        )
    return True


def _file_name(msg):
    for attr in getattr(getattr(msg, "document", None), "attributes", []):
        name = getattr(attr, "file_name", None)
        if name:
            return name
    return ""


def _manifest_path(base):
    root = os.getenv(
        "TG_MANIFEST_DIR",
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "_manifests"),
    )
    os.makedirs(root, exist_ok=True)
    return os.path.join(root, base + ".json")


def quality_from_dims(width, height):
    """宽高 → 画质档。唯一实现搬到 quality_tier.py（三份手抄本各漏过一次档）。"""
    from quality_tier import quality_from_dims as _q
    return _q(width, height)


def probe_media(path, fallback_runtime=0):
    """Measure downloaded bytes; source metadata is not trusted."""
    exe = shutil.which("ffprobe")
    if not exe:
        raise RuntimeError("ffprobe 未安装，拒绝用源站元数据猜画质")
    cmd = [
        exe, "-v", "error", "-select_streams", "v:0",
        "-show_entries", "stream=width,height,codec_name:format=duration",
        "-of", "json", path,
    ]
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=180)
    if p.returncode != 0:
        raise RuntimeError("ffprobe 失败：%s" % (p.stderr or "")[-300:])
    try:
        stream = json.loads(p.stdout)["streams"][0]
        width = int(stream.get("width") or 0)
        height = int(stream.get("height") or 0)
    except Exception as e:  # noqa: BLE001
        raise RuntimeError("ffprobe 输出无法解析：%r" % (e,))
    if width <= 0 or height <= 0:
        raise RuntimeError("ffprobe 未返回有效宽高")
    # 2026-12-08：必须带时长，否则入库闸算不出码率，假 4K 会凭「码率未知」混进来
    # （实测 温暖的弦 S01E01 3820x2160 只有 1.50Mbps，12-07 就是这么进来的）。
    dur = 0.0
    try:
        dur = float((json.loads(p.stdout).get("format") or {}).get("duration") or 0)
    except Exception:                                          # noqa: BLE001
        dur = 0.0
    if dur <= 0 and fallback_runtime:
        dur = float(fallback_runtime)
    # 2026-12-09：字幕也是选片维度。全库实测 83.1% 条目没有字幕轨（外挂 0 条），
    # 内封是唯一可靠来源，落地时必须把字幕轨数记下来，否则选片永远看不见它。
    subs_n, subs_langs = 0, ""
    try:
        ps = subprocess.run([exe, "-v", "error", "-select_streams", "s",
                             "-show_entries", "stream_tags=language",
                             "-of", "json", path],
                            capture_output=True, text=True, timeout=120)
        st = json.loads(ps.stdout or "{}").get("streams") or []
        subs_n = len(st)
        subs_langs = ",".join(sorted({str((x.get("tags") or {}).get("language") or "")
                                      for x in st} - {""}))[:60]
    except Exception:                                          # noqa: BLE001
        pass
    return {
        "width": width,
        "height": height,
        "codec": str(stream.get("codec_name") or ""),
        "duration": dur,
        "subs": subs_n,
        "subs_langs": subs_langs,
        "quality": quality_from_dims(width, height),
        "size": int(os.path.getsize(path)),
        "bitrate_mbps": (int(os.path.getsize(path)) * 8 / dur / 1e6) if dur > 0 else 0.0,
    }


def quality_floor_verdict(probe):
    """Return (ok, reason) using the same per-tier floor as the server."""
    quality = str(probe.get("quality") or "sd").lower()
    mbps = float(probe.get("bitrate_mbps") or 0)
    floor = QUALITY_FLOOR_MBPS.get(quality)
    if floor is None:
        return True, "no_floor"
    if mbps < floor:
        return False, "%s %.2fMbps < %.2fMbps" % (quality, mbps, floor)
    return True, "ok"


def corrected_name(name, quality):
    match = NAME_QUALITY_RE.search(name or "")
    if not match:
        raise RuntimeError("目标文件名没有可替换的画质后缀：%s" % name)
    return name[:match.start(2)] + quality + name[match.end(2):]


def apply_actual_quality(job_file, payload, job, target, probe):
    """Rewrite the local job/name/key to the measured quality before upload."""
    actual = probe["quality"]
    old_name = job["name"]
    new_name = corrected_name(old_name, actual)
    new_target = os.path.join(os.path.dirname(target), new_name)
    old_base = os.path.splitext(os.path.basename(old_name))[0]
    new_base = os.path.splitext(os.path.basename(new_name))[0]
    old_manifest = _manifest_path(old_base)
    new_manifest = _manifest_path(new_base)
    if old_manifest != new_manifest and os.path.exists(new_manifest):
        raise RuntimeError("修正后的 manifest 已存在：%s" % new_manifest)
    if new_target != target:
        if os.path.exists(new_target):
            raise RuntimeError("实测画质修正目标已存在：%s" % new_target)
        os.replace(target, new_target)
    new_rel = os.path.join(
        os.path.dirname(job["target_rel"]), new_name).replace("\\", "/")
    old_key = str(job.get("key") or "")
    new_key = old_key.rsplit("|", 1)[0] + "|" + actual if old_key else ""
    reported = job.get("quality")
    job.update({
        "name": new_name,
        "target_rel": new_rel,
        "folders": os.path.dirname(new_rel).replace("\\", "/"),
        "key": new_key,
        "quality": actual,
        "source_reported_quality": reported,
        "actual_width": int(probe["width"]),
        "actual_height": int(probe["height"]),
        "actual_duration": float(probe.get("duration") or 0),
        "actual_quality": actual,
    })
    if payload.get("job") is job:
        payload["job"] = job
    tmp = job_file + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=1)
    os.replace(tmp, job_file)

    if old_manifest != new_manifest and os.path.exists(old_manifest):
        seed = json.load(open(old_manifest, encoding="utf-8"))
        seed.update({
            "name": new_name,
            "src": new_target,
            "actual_width": int(probe["width"]),
            "actual_height": int(probe["height"]),
            "actual_duration": float(probe.get("duration") or 0),
            "actual_quality": actual,
        })
        with open(new_manifest, "w", encoding="utf-8") as f:
            json.dump(seed, f, ensure_ascii=False, indent=1)
        os.remove(old_manifest)
    return new_target


def probe_and_gate(job_file, payload, job, target):
    """对**本地这份字节**做真实画质探测 + 全部画质闸 + 名称修正；返回（可能改名的）target。

    2026-12-13（E568）：原来这段只存在于下载成功后的路径里。`from_keep`（本地已有整集字节、
    job 没有 source_url）走的是 main 里的短路分支，**探测与画质闸全被跳过** —— 后果两条：
      ① 上传完成后 gha_upload 因 job 缺 actual_width/height/quality 直接 SystemExit，
         字节已经在 TG 里但登记没发生（14:54 熔城 S01E09 2160p 1.70GB，13/13 段全落地、白传）；
      ② 假 4K / 低于地板线的字节绕过整条画质链直接入库（与用户「入库前先看清质量」相反）。
    判据只有一条：只要这份字节要入库，就必须过一次 ffprobe 和同样的闸 —— 不分它从哪来。
    """
    try:
        fallback_runtime = float(job.get("runtime") or 0) / 10_000_000
        probe = probe_media(target, fallback_runtime=fallback_runtime)
    except Exception as e:  # noqa: BLE001
        raise QualityRejected("真实画质探测失败：%s" % str(e)[:300])
    floor_ok, floor_reason = quality_floor_verdict(probe)
    if not floor_ok:
        raise QualityRejected(
            "实测码率低于服务器兜底线：%s (%dx%d, %.2fMbps)" % (
                floor_reason, probe["width"], probe["height"],
                probe.get("bitrate_mbps") or 0.0))
    actual_rank = Q_RANK.get(probe["quality"], 0)
    # 2026-12-08：**假 4K 入库否决**（用户红线：一票否决）。
    # 以前这里只比分辨率档位不看码率 —— 温暖的弦 S01E01 3820x2160 实际 1.50 Mbps，
    # 12-07 照样入库，再靠事后洗版去捞，等于自己制造返工。
    if probe.get("quality") == "2160p" and float(probe.get("duration") or 0) > 0:
        _mbps = os.path.getsize(target) * 8.0 / float(probe["duration"]) / 1e6
        if _mbps < 2.0:
            raise QualityRejected(
                "假 4K 拒收：2160p 实测只有 %.2f Mbps（门槛 2.0）" % _mbps)

    if job.get("lane") == "new" and actual_rank < 2:
        raise QualityRejected(
            "实测画质低于新增线门槛：%s (%dx%d)" % (
                probe["quality"], probe["width"], probe["height"]))
    if job.get("lane") == "fill" and actual_rank < 1:
        raise QualityRejected(
            "实测画质低于补缺线门槛：%s (%dx%d)" % (
                probe["quality"], probe["width"], probe["height"]))
    if job.get("lane") == "upgrade":
        old_rank = Q_RANK.get(
            str(job.get("old_quality") or "sd").lower(), 0)
        if actual_rank <= old_rank:
            # 2026-12-04：low_bitrate 的替换是**同档位**（2160p→2160p），
            # 分辨率不可能提升。判据改成「同档且新体积 ≥ 旧 ×1.3」——
            # 同集同片长，体积比即码率比（任务口径：码率 >1.3× 才算换）。
            _old_size = int(job.get("old_size") or 0)
            _same_rank_ok = (
                str(job.get("reason") or "") == "low_bitrate"
                and actual_rank == old_rank
                and _old_size > 0
                and os.path.getsize(target) >= 1.3 * _old_size)
            if not _same_rank_ok:
                raise QualityRejected(
                    "洗版实测画质未提升：%s <= %s (%dx%d)" % (
                        probe["quality"], job.get("old_quality"),
                        probe["width"], probe["height"]))
    try:
        target = apply_actual_quality(job_file, payload, job, target, probe)
    except Exception as e:  # noqa: BLE001
        raise QualityRejected("真实画质修正失败：%s" % str(e)[:300])
    print("MEDIA=%s\nSIZE=%d\nACTUAL=%dx%d %s bitrate=%.2fMbps duration=%.1fs\nSUBS=%d %s" % (
        target, os.path.getsize(target), probe["width"],
        probe["height"], probe["quality"], probe.get("bitrate_mbps") or 0.0,
        probe.get("duration") or 0.0, probe.get("subs", 0),
        probe.get("subs_langs", "")))
    return target


def _load_old_manifest(path, total, chunk):
    try:
        d = json.load(open(path, encoding="utf-8"))
        if int(d.get("total_size") or 0) == total and int(d.get("chunk_bytes") or 0) == chunk:
            return d
    except Exception:  # noqa: BLE001
        pass
    return {}


def _part_valid(part, idx, total, chunk):
    try:
        if int(part.get("part_no")) != idx:
            return False
        length = min(chunk, total - (idx - 1) * chunk)
        return (
            int(part.get("plain_size") or 0) == length
            and int(part.get("message_id") or 0) > 0
            and int(part.get("channel_id") or 0) > 0
        )
    except Exception:  # noqa: BLE001
        return False


def list_tg_parts(job, total, chunk, scan_limit):
    """只读扫描 job 指定的所有 TG 存储频道，返回 {part_no: part}。

    任一频道在所有会话里都扫描失败时必须停止，不能把“没看见”当成“没上传”，
    否则一次网络抖动就会把已有分片重新传一遍。
    """
    # 2026-11-14（E089）：与 pc_upload.py 同一个坑，写死只读前两个账号。
    # 第 3/4 个账号上传的分片，在这里扫不到 —— 会被当成"没上传"重传一遍。
    # 动态扫描所有 TG_SESSION_STRING[_N]。
    sessions = []
    _extra = []
    for _k, _v in os.environ.items():
        if not _k.startswith("TG_SESSION_STRING"):
            continue
        _v = (_v or "").strip()
        if not _v:
            continue
        _sfx = _k[len("TG_SESSION_STRING"):]
        if _sfx.startswith("_") and _sfx[1:].isdigit():
            _i = int(_sfx[1:])
        elif not _sfx:
            _i = 1
        else:
            continue
        _extra.append((_i, _v))
    for _i, _v in sorted(_extra):
        if _v not in sessions:
            sessions.append(_v)
    channels = []
    for raw in (job.get("store_channels") or []):
        try:
            channel = int(raw)
        except Exception:  # noqa: BLE001
            continue
        if channel and channel not in channels:
            channels.append(channel)
    for raw in (job.get("store_channel_id"), os.getenv("TG_STORE_CH", "").strip()):
        try:
            channel = int(raw or 0)
        except Exception:  # noqa: BLE001
            channel = 0
        if channel and channel not in channels:
            channels.append(channel)
    if not sessions or not channels or total <= 0:
        return {}
    try:
        from telethon import TelegramClient
        from telethon.sessions import StringSession
        from telethon.tl.functions.channels import GetChannelsRequest
        from telethon.tl.types import InputChannel
    except Exception as e:  # noqa: BLE001
        print("  ! TG 断点扫描不可用：%s" % str(e)[:100], file=sys.stderr)
        return {}

    base = os.path.splitext(os.path.basename(job["name"]))[0]
    api_id = int(os.getenv("TG_API_ID", "0") or 0)
    api_hash = os.getenv("TG_API_HASH", "").strip()
    if not api_id or not api_hash:
        return {}

    async def scan_one(client, channel, base):
        found = {}
        entity = (await client(GetChannelsRequest(
            [InputChannel(int(channel), 0)]))).chats[0]
        async for msg in client.iter_messages(entity, limit=scan_limit):
            doc = getattr(msg, "document", None)
            if not doc:
                continue
            fname = _file_name(msg)
            if not fname.startswith(base + "."):
                continue
            match = PART_RE.search(fname)
            if not match:
                continue
            idx = int(match.group(1))
            if idx < 1 or (idx - 1) * chunk >= total:
                continue
            expected = min(chunk, total - (idx - 1) * chunk)
            if int(getattr(doc, "size", 0) or 0) != expected:
                continue
            item = {
                "part_no": idx,
                "message_id": int(msg.id),
                "channel_id": int(channel),
                "plain_size": expected,
                "stored_size": expected,
                "date_ts": msg.date.timestamp() if getattr(msg, "date", None) else 0,
            }
            old = found.get(idx)
            if not old or item["date_ts"] >= old["date_ts"]:
                found[idx] = item
        return found

    async def scan_session(session, targets, base):
        client = TelegramClient(StringSession(session), api_id, api_hash,
                                connection_retries=2, timeout=60,
                                proxy=tg_proxy())
        found = {}
        errors = {}
        await asyncio.wait_for(client.connect(), timeout=90)
        try:
            for channel in targets:
                try:
                    got = await scan_one(client, channel, base)
                    for idx, item in got.items():
                        old = found.get(idx)
                        if not old or item["date_ts"] >= old["date_ts"]:
                            found[idx] = item
                except Exception as e:  # noqa: BLE001
                    errors[int(channel)] = str(e)[:120]
        finally:
            try:
                await asyncio.wait_for(client.disconnect(), timeout=15)
            except Exception:  # noqa: BLE001
                pass
        return found, errors

    async def scan_all():
        found = {}
        remaining = list(channels)
        for session in sessions:
            if not remaining:
                break
            try:
                got, errors = await scan_session(session, remaining, base)
            except Exception as e:  # noqa: BLE001
                print("  ! TG 会话扫描失败：%s" % str(e)[:120], file=sys.stderr)
                continue
            for idx, item in got.items():
                old = found.get(idx)
                if not old or item["date_ts"] >= old["date_ts"]:
                    found[idx] = item
            remaining = [c for c in remaining if c in errors]
            for channel, err in errors.items():
                print("  ! TG 频道 %s 扫描失败：%s" % (channel, err), file=sys.stderr)
        if remaining:
            raise RuntimeError("TG 断点扫描未覆盖频道 %s，停止以避免重复上传" % remaining)
        if found:
            print("  TG 断点：找到 %d/%d 片（%d 个频道，扫描上限 %d）" % (
                len(found), (total + chunk - 1) // chunk, len(channels), scan_limit),
                flush=True)
        return found

    return asyncio.run(scan_all())


def write_seed(job, target, total, chunk, parts):
    base = os.path.splitext(os.path.basename(job["name"]))[0]
    path = _manifest_path(base)
    old = _load_old_manifest(path, total, chunk)
    merged = {}
    for source in (list(parts.values()), old.get("parts") or []):
        for part in source:
            idx = int(part.get("part_no") or 0)
            fallback_ch = int(part.get("channel_id") or old.get("channel_id")
                              or job.get("store_channel_id")
                              or os.getenv("TG_STORE_CH", "0") or 0)
            candidate = dict(part)
            candidate["channel_id"] = fallback_ch
            if _part_valid(candidate, idx, total, chunk):
                merged.setdefault(idx, {
                    "part_no": idx,
                    "message_id": int(part["message_id"]),
                    "channel_id": fallback_ch,
                    "plain_size": int(part["plain_size"]),
                    "stored_size": int(part.get("stored_size", part["plain_size"])),
                })
    ordered = [merged[i] for i in sorted(merged)]
    seed = {
        "name": job["name"],
        "src": target,
        "total_size": total,
        "channel_id": int(job.get("store_channel_id")
                          or os.getenv("TG_STORE_CH", "0") or 0),
        "store_channels": [int(x) for x in (job.get("store_channels") or [])],
        "chunk_bytes": chunk,
        "mime_type": "video/x-matroska" if target.lower().endswith((".mkv", ".webm")) else "video/mp4",
        "parts": ordered,
        "src_md5_full": old.get("src_md5_full"),
        "resume_sparse": bool(ordered),
        "done": len(ordered) == (total + chunk - 1) // chunk and sum(
            int(p["plain_size"]) for p in ordered) == total,
    }
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(seed, f, ensure_ascii=False, indent=1)
    os.replace(tmp, path)
    print("  RESUME manifest: %d/%d 片已在 TG，缺 %d 片" % (
        len(ordered), (total + chunk - 1) // chunk,
        max(0, (total + chunk - 1) // chunk - len(ordered))), flush=True)
    return path, merged


def download_full(job, target, expect, allow_range_fallback=True):
    range_meta_path = target + ".range.json"
    if os.path.exists(range_meta_path):
        try:
            os.remove(target)
        except OSError:
            pass
        try:
            os.remove(range_meta_path)
        except OSError:
            pass
    if os.path.exists(target) and (not expect or os.path.getsize(target) == expect):
        print("  本地完整文件已存在，跳过下载", flush=True)
        print("MEDIA=%s\nSIZE=%d" % (target, os.path.getsize(target)))
        return target
    part, meta_path = _partial_paths(job, expect)
    have = _partial_size(job, expect, part, meta_path)
    if expect and have == expect:
        os.replace(part, target)
        try:
            os.remove(meta_path)
        except OSError:
            pass
        print("MEDIA=%s\nSIZE=%d" % (target, have))
        return target
    headers = {"User-Agent": job.get("source_ua") or FIXED_UA, "Accept": "*/*"}
    # E227（2026-11-28）：lite.cn2gias.uk 的 stream 必须带 Emby 客户端身份头 +
    # MediaSourceId，否则一律 404。job 里由 gha_next3 填好，这里透传。
    headers.update(job.get("source_headers") or {})
    if have:
        headers["Range"] = "bytes=%d-" % have
        print("  本地断点续传：已有 %.2f GB" % (have / 1e9), flush=True)
    with requests.Session() as s:
        s.trust_env = False
        s.proxies.update(http_proxies())
        r = s.get(job["source_url"], headers=headers, stream=True,
                  timeout=(60, 300), allow_redirects=True, verify=False)
        if r.status_code not in (200, 206):
            try:
                _ra = float((r.headers.get("Retry-After") or "").strip() or 0)
            except ValueError:
                _ra = 0.0
            # E521：413 是「请求体太大」不是源故障 —— 同一 URL 换成有界 Range 就 206。
            # 整档/开区间被拒时直接降级到已验证的分段拉取，不再重试整档、不再判死这一集。
            if r.status_code == 413 and allow_range_fallback and int(expect or 0) > 0:
                r.close()
                if have:
                    print("  断点 %d 字节的续传 Range 也被 413，改走分段拉取（这部分重下）"
                          % have, flush=True)
                for _p in (part, meta_path):
                    try:
                        os.remove(_p)
                    except OSError:
                        pass
                print("  源站 413（%s 拒绝整档 GET）→ 分段拉取 %dMiB/段" % (
                    job.get("source_label") or "source", SOURCE_RANGE_MIB), flush=True)
                return download_missing_ranges(
                    job, target, int(expect), SOURCE_RANGE_MIB * 1024 * 1024, {})
            raise SourceHTTPError(r.status_code, _ra)
        if have and r.status_code == 200:
            have = 0
        if r.status_code == 206:
            content_range = (r.headers.get("Content-Range") or "").strip()
            if not content_range.startswith("bytes %d-" % have):
                raise SystemExit("断点 Range 不匹配：%s" % content_range[:100])
        _write_partial_meta(meta_path, {
            "name": job.get("name"),
            "source_url": job.get("source_url"),
            "source_label": job.get("source_label"),
            "total_size": int(expect or 0),
            "etag": r.headers.get("ETag") or "",
            "last_modified": r.headers.get("Last-Modified") or "",
            "updated_at": int(time.time()),
        })
        mode = "ab" if have else "wb"
        t0 = time.time()
        done = have
        start_done = have
        first = (have == 0)
        checked = False
        with open(part, mode) as f:
            for block in r.iter_content(256 * 1024):
                if not block:
                    continue
                if first:
                    if not magic_ok(block[:512]):
                        raise SystemExit("下载内容不是视频容器（magic 不符）")
                    first = False
                # 2026-11-15（E130）：**写入前必须防「超过声明大小」。**
                #
                # 实测 `辐射 S01E07`（声明 6.61GB）的 .part 写到 **26.9GB** 还在涨，
                # 直接吃到磁盘 85%：源站 206 响应的 Content-Range 起点对，
                # 但流里继续吐数据，而写入侧从不校验总长。
                # 后果不只是占盘 —— 这个文件永远不可能"下完"，lane 被它长期占住。
                #
                # 2026-11-15 补（E130b）：**第一版判据太严，把好文件也毙了。**
                # 实测 `辐射 S01E08`：declared=6769493874，最后一块写到 6769606656，
                # 只超 **112KB（0.0017%）**——那是探针与实际长度的微小差异，
                # 一 raise 就整集失败，fill lane 直接停摆（近 3h 从 45 集掉到 14 集）。
                # 真正要挡的是「数量级异常」（26.9GB vs 6.61GB）。
                # 所以：小超额 → 只写到 declared 处并结束（多余字节丢弃）；
                # 大超额（> 8MiB 或 >1%）→ 仍然 fail-fast，那才是源站/断点错乱。
                if expect and done + len(block) > int(expect):
                    _over = done + len(block) - int(expect)
                    _tol = max(8 * 1024 * 1024, int(int(expect) * 0.01))
                    if _over > _tol:
                        raise SystemExit(
                            "下载超过声明大小（declared=%d, wrote=%d+%d, over=%d）"
                            % (int(expect), done, len(block), _over))
                    f.write(block[:int(expect) - done])
                    done = int(expect)
                    print("  截断多余字节 %d（<容差 %d），按声明大小收尾"
                          % (_over, _tol), flush=True)
                    break
                f.write(block)
                done += len(block)
                checked = _speed_gate(
                    job, done, done - start_done, t0, expect, checked)
                if done // (64 * 1024 * 1024) != (done - len(block)) // (64 * 1024 * 1024):
                    print("  %.1f%% %s / %s %.2f MB/s" % (
                        done / expect * 100 if expect else 0,
                        "%.2fGB" % (done / 1e9), "%.2fGB" % (expect / 1e9) if expect else "?",
                        done / 1e6 / max(time.time() - t0, 0.1)), flush=True)
                    _write_partial_meta(meta_path, {
                        "name": job.get("name"),
                        "source_url": job.get("source_url"),
                        "source_label": job.get("source_label"),
                        "total_size": int(expect or 0),
                        "etag": r.headers.get("ETag") or "",
                        "last_modified": r.headers.get("Last-Modified") or "",
                        "updated_at": int(time.time()),
                    })
        got = os.path.getsize(part)
        if expect and got != expect:
            raise SystemExit("大小不符：下载 %d / 源 %d" % (got, expect))
        os.replace(part, target)
        try:
            os.remove(meta_path)
        except OSError:
            pass
        print("MEDIA=%s\nSIZE=%d" % (target, got))
    return target


def download_missing_ranges(job, target, total, chunk, existing):
    missing = [i for i in range(1, (total + chunk - 1) // chunk + 1) if i not in existing]
    if not missing:
        if not os.path.exists(target) or os.path.getsize(target) != total:
            with open(target, "wb") as f:
                f.truncate(total)
        try:
            os.remove(target + ".range.json")
        except OSError:
            pass
        print("NO_SOURCE_DOWNLOAD: 所有分片都已在 TG，只生成稀疏占位文件", flush=True)
        return target

    range_meta_path = target + ".range.json"
    range_meta = _read_partial_meta(range_meta_path)
    if (
        str(range_meta.get("name") or "") != str(job.get("name") or "")
        or str(range_meta.get("source_url") or "") != str(job.get("source_url") or "")
        or int(range_meta.get("total_size") or 0) != int(total)
    ):
        range_meta = {}
        done_ranges = set()
    else:
        done_ranges = set(int(x) for x in (range_meta.get("done_ranges") or []))
    if os.path.exists(target) and os.path.getsize(target) == total:
        mode = "r+b"
    else:
        if os.path.exists(target):
            os.remove(target)
        with open(target, "wb") as f:
            f.truncate(total)
        done_ranges = set()
        mode = "r+b"
    range_meta.update({
        "name": job.get("name"),
        "source_url": job.get("source_url"),
        "source_label": job.get("source_label"),
        "total_size": total,
        "chunk_bytes": chunk,
    })
    _write_partial_meta(range_meta_path, dict(range_meta, done_ranges=sorted(done_ranges)))
    headers_base = {
        "User-Agent": job.get("source_ua") or FIXED_UA,
        "Accept": "*/*",
        "Accept-Encoding": "identity",
    }
    with requests.Session() as s, open(target, mode) as f:
        s.trust_env = False
        s.proxies.update(http_proxies())
        for n, idx in enumerate(missing, 1):
            if idx in done_ranges:
                print("  RANGE part%02d 已在本地断点，跳过" % idx, flush=True)
                continue
            start = (idx - 1) * chunk
            length = min(chunk, total - start)
            end = start + length - 1
            headers = dict(headers_base, Range="bytes=%d-%d" % (start, end))
            r = s.get(job["source_url"], headers=headers, stream=True,
                      timeout=(60, 300), allow_redirects=True, verify=False)
            if r.status_code == 200:
                r.close()
                print("  ! 源不支持 Range，回退完整下载", flush=True)
                f.close()
                try:
                    os.remove(target)
                except OSError:
                    pass
                return download_full(job, target, total,
                                    allow_range_fallback=False)
            if r.status_code != 206:
                r.close()
                try:
                    _ra = float((r.headers.get("Retry-After") or "").strip() or 0)
                except ValueError:
                    _ra = 0.0
                raise SourceHTTPError(r.status_code, _ra)
            content_range = (r.headers.get("Content-Range") or "").strip()
            if content_range and not content_range.startswith(
                    "bytes %d-%d/" % (start, end)):
                r.close()
                raise SystemExit("缺片 part%02d 返回了错误的 Range：%s" % (
                    idx, content_range[:80]))
            got = 0
            t0 = time.time()
            checked = False
            for block in r.iter_content(256 * 1024):
                if not block:
                    continue
                f.seek(start + got)
                f.write(block)
                got += len(block)
                checked = _speed_gate(job, got, got, t0, length, checked)
                if got > length:
                    break
            r.close()
            if got != length:
                raise SystemExit("缺片 part%02d 大小不符：%d/%d" % (idx, got, length))
            f.flush()
            done_ranges.add(idx)
            range_meta["done_ranges"] = sorted(done_ranges)
            _write_partial_meta(range_meta_path, range_meta)
            print("  RANGE part%02d 完成 %d/%d" % (idx, n, len(missing)), flush=True)
    try:
        os.remove(range_meta_path)
    except OSError:
        pass
    return target


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--job", required=True)
    ap.add_argument("--out-dir", default=os.path.join(os.environ.get("RUNNER_TEMP", "."), "media"))
    ap.add_argument("--probe", action="store_true")
    ap.add_argument("--resume", action="store_true",
                    help="从 TG 已上传分片恢复，只下载缺失 Range")
    ap.add_argument("--skip-resume-scan", action="store_true",
                    help="新任务跳过 TG 历史扫描（Bot 会话无 GetHistory 权限时用；"
                         "有半成品分片的任务禁止使用）")
    ap.add_argument("--chunk-mib", type=int, default=512)
    ap.add_argument("--scan-limit", type=int, default=3000)
    a = ap.parse_args()
    payload = json.load(open(a.job, encoding="utf-8"))
    job = payload.get("job") if payload.get("ok") and isinstance(payload.get("job"), dict) else payload
    if not job.get("source_url"):
        # 2026-12-13（E566）：`_keep` 代传 / 预置字节的 job **没有源地址**。
        # 旧行为直接 SystemExit("没有可下载的 job") → rc=1，run_one 判
        # source_download_failed、撤 claim、exit 1 —— 本地已经完整的那一集永远传不上去。
        # 现场 14:09：slot1 领熔城 S01E09（1.70GB）KEEP_HIT 硬链接成功，
        # 下一行就 DOWNLOAD failed rc=1，白丢一整集（源站字节早已付过账）。
        # 判据：没有源可下时，**本地完整文件就是结果**；尺寸对得上就 rc=0 交棒上传。
        _t = os.path.join(a.out_dir, job.get("name") or "")
        _exp = int(job.get("size") or 0)
        try:
            _have = os.path.getsize(_t) if job.get("name") else 0
        except OSError:
            _have = 0
        if _exp and _have == _exp:
            print("本地已有完整文件，跳过下载：%s（%d 字节）"
                  % (job.get("name"), _have), flush=True)
            # 2026-12-13（E568）：**「本地已有」不等于「可以入库」**。这里必须和下载路径
            # 走同一个 probe_and_gate（画质闸 + 名称修正 + 写 actual_*），否则
            # ① gha_upload 会因缺字段在字节全传完后才失败（白传一整集）；
            # ② 假 4K / 低于地板线的字节绕过画质链。rc 语义与下载路径一致：闸拒收 = 5。
            try:
                probe_and_gate(a.job, payload, job, _t)
            except QualityRejected as e:  # noqa: BLE001
                print("QUALITY_REJECTED: %s" % e, file=sys.stderr)
                raise SystemExit(5)
            raise SystemExit(0)
        raise SystemExit("没有可下载的 job（本地 %d / 期望 %d 字节）" % (_have, _exp))
    os.makedirs(a.out_dir, exist_ok=True)
    _prune_partials()
    target = os.path.join(a.out_dir, job["name"])
    expect = int(job.get("size") or 0)

    if a.probe:
        headers = {"User-Agent": job.get("source_ua") or FIXED_UA,
                   "Accept": "*/*", "Range": "bytes=0-1048575"}
        with requests.Session() as s:
            s.trust_env = False
            s.proxies.update(http_proxies())
            r = s.get(job["source_url"], headers=headers, stream=True,
                      timeout=(60, 180), allow_redirects=True, verify=False)
            r.raise_for_status()
            head = b""
            for block in r.iter_content(1024):
                head += block
                if len(head) >= 1024:
                    break
            print("PROBE status=%s type=%s len=%s range=%s magic=%s" % (
                r.status_code, r.headers.get("Content-Type"),
                r.headers.get("Content-Length"), r.headers.get("Content-Range"),
                "OK" if magic_ok(head) else "BAD"))
            return 0 if magic_ok(head) else 2

    chunk = a.chunk_mib * 1024 * 1024
    existing = {}
    if a.resume and expect:
        if a.skip_resume_scan:
            print("SKIP_RESUME_SCAN: 新任务，跳过 TG 历史扫描", file=sys.stderr)
        else:
            try:
                existing = list_tg_parts(job, expect, chunk, a.scan_limit)
                _, existing = write_seed(job, target, expect, chunk, existing)
            except Exception as e:  # noqa: BLE001
                print("TG_RESUME_SCAN_FAILED: %r" % (e,), file=sys.stderr)
                return 4

    if not existing:
        operation = lambda: download_full(job, target, expect)
    else:
        operation = lambda: download_missing_ranges(job, target, expect, chunk, existing)

    for attempt in range(1, DOWNLOAD_RETRIES + 1):
        try:
            operation()
            target = probe_and_gate(a.job, payload, job, target)
            return 0
        except QualityRejected as e:
            print("QUALITY_REJECTED: %s" % e, file=sys.stderr)
            return 5
        except SourceTooSlow as e:
            print("SOURCE_TOO_SLOW: %s" % e, file=sys.stderr)
            return 3
        except Exception as e:  # noqa: BLE001
            if attempt >= DOWNLOAD_RETRIES:
                print("DOWNLOAD_FAILED after %d attempts: %r" % (attempt, e),
                      file=sys.stderr)
                # E581：把「为什么失败」写进退出码，别让它在下游被抹平成一种
                _rc = exc_rc(e)
                print("DOWNLOAD_FAIL_RC=%d kind=%s" % (
                    _rc, {DL_RC_SRC: "src", DL_RC_THROTTLED: "throttled",
                          DL_RC_OURS: "ours"}.get(_rc, "src")),
                    file=sys.stderr, flush=True)
                return _rc
            wait = retry_wait(attempt, e)
            print("DOWNLOAD_RETRY %d/%d in %ss: %r" % (
                attempt, DOWNLOAD_RETRIES, wait, e), file=sys.stderr, flush=True)
            time.sleep(wait)
    return 2


if __name__ == "__main__":
    sys.exit(main() or 0)

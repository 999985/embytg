#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""quality_gate.py —— 画质闸门：不是「分辨率够高」就叫好片。

## 为什么需要它

2026-11-19 用户反馈「谷雨的质量很低，都是 300-400MB」。
实测那批文件确实标着 2160p（3840x1600 HEVC），但单集只有 345-435MB ——
按 45 分钟算约 1.0-1.6 Mbps，是**压得很狠的高分辨率垃圾**。
原来所有判据只看 width/height，所以这种片一路绿灯入库。

## 两条线必须分开（2026-11-19 修订）

    STOCK 存量洗版线（宽）：2160p < 2.0 / 1080p < 0.8  → 只用来判定「这集要不要进 P1」
    ADMIT 新源准入线：2160p ≥ 2.0 / 1080p ≥ 2.0     → 新入库与洗版交付
    （2026-11-23 由 4.0 下调：源池 4K p50=3.26，4.0 不可达；且与「2160p≥2.0 达标」
      口径一致，避免新片阶段拒 3.2Mbps 的 4K、当晚 upgrade 又收进来）

把 ADMIT 用在存量上：库内 4K 码率中位只有 3.88Mbps（实测 209 集样本），
一半存量会被塞进 P1（1443 → 3000+），永远洗不完。
把 STOCK 用在新入库上：等于没有把关，谷雨那种片照样进来。

## 分辨率一律 OR 判档（不能用单一维度）

    width ≥ 3840  或  height ≥ 2160  → 2160p
    width ≥ 1920  或  height ≥ 1080  → 1080p

两个方向都会误杀，实测数据：
  * 宽银幕 4K 是 3840x1608/1606/1632（2.39:1 遮幅），只按 height 会掉到 720p —— 库里有 3400+ 集
  * 4:3 老片是 1440x1080，只按 width 会掉到 720p

## 假 4K 一票否决

2160p 但 < 2.0 Mbps：任何线都不收、不当达标（既不做首收也不做洗版交付）。

## 码率来源

台账 `resource_state.dur_sec` 全库 0 行有值（实测），不走台账。
优先级：选中 MediaSource 的 `Bitrate`（实测）> Size/RunTimeTicks > Size/估算时长。
Emby 对新入库文件的 Bitrate 有延迟：空值时**不要直接否决**，先触发探测重试，
仍无值再降级 Size ÷ 时长估算。

## 用法

    import quality_gate as QG
    QG.tier(3840, 1608)                       # -> "2160p"
    QG.judge(3840, 1608, 1.8, "stock")        # -> {"ok": False, "reason": "fake_4k", ...}
    QG.judge(1920, 1080, 2.4, "admit")        # -> {"ok": True, ...}
    QG.judge_emby_item(item, "admit", probe)  # Emby 条目直判，自动处理 Bitrate 延迟
    QG.too_low(size, dur, "2160p")            # 向后兼容：存量线，(是否太差, mbps)

自检：python3 quality_gate.py --selfcheck
"""
import fcntl
import json
import os
import sys
import time

sys.path.insert(0, "/opt/embytg/pipeline")

# ── 阈值（两条线，务必不要混用）────────────────────────────────────────────
# 2026-11-23：准入线做成环境变量可覆盖 —— 源池质量是外生的，改线不该改代码。
#   QG_ADMIT_2160=4.0  QG_ADMIT_1080=2.0  （实测源池 4K 候选 p50=3.26 / p90=3.76，
#   4.0 在当前源池几乎不可达，调低只需改这个变量，不用动 gha_next3）
def _env_float(name, default):
    try:
        return float(os.environ.get(name) or default)
    except (TypeError, ValueError):
        return float(default)


STOCK_MIN_MBPS = {"2160p": 2.0, "1080p": 0.8, "720p": 0.4}   # 低于此值 = 该洗
# ↑ **达标线（存量线）的唯一真源**（E592，2026-12-14）。任何「这档够不够」的判断都从这里取，
#   不许再抄一张表：coverage_page / library_census / lowq_replace_batch / invariant_audit /
#   webapp / stage_report / gap_report / daily_ops.bitrate_floor 已全部改成引用本表
#   （此前 10 处手抄：值一样时不痛，改一处就三处静默漂移 —— E248 抬 2.0→3.0 时只能靠人记得）。
#   已知缺口（本轮量过，**不擅自补键**）：1440p / sd 没有键 → 各消费者各自兜底：
#     judge(stock) 视为「不在政策内」（ok=False）；too_low 用 STOCK_FLOOR_DEFAULT=0.6；
#     coverage/lowq/daily_ops 兜 0.4；census 兜 0.0。
#   真库实测：1440p 12 行 0 条受影响；sd 228 行里 29 行（0.4–0.6Mbps）在 too_low 口径
#   「该洗」、在其余口径「达标」—— 补键 = 改政策，写在 BACKLOG 待拍板，不在本轮悄悄定。
STOCK_FLOOR_DEFAULT = 0.6
# 2026-11-23：2160p 准入线 4.0 → 2.0，与「2160p ≥2.0Mbps 达标」口径一致。
# 原来新片准入要 4.0，而 upgrade 收 2.0 —— 同一部 3.2Mbps 的 4K：
# 新片阶段被拒（于是落 1080p），当晚 upgrade 又把它收进来。等于自己制造返工。
ADMIT_MIN_MBPS = {"2160p": _env_float("QG_ADMIT_2160", 2.0),
                  "1440p": _env_float("QG_ADMIT_1440", 2.0),   # 2026-12-09 补：漏了这一档
                  "1080p": _env_float("QG_ADMIT_1080", 2.0)}   # 达到此值 = 可交付
# 2026-12-09：1440p 原本不在表里 → judge() 走 `need is None` 分支，**不看码率直接否**。
# 实测近 7 日 43 条 1440p（p10 2.51Mbps）全被判 below_1080p，等于这一档在准入线里被删档。
# 1440p 介于 1080p/2160p 之间，给同一条线（2.0），可用 QG_ADMIT_1440 覆盖。
# 720p/sd 仍然不设准入线（策略上不做首收首选），但 reason 改成 tier_below_policy，
# 与「1080p 但码率不够」区分开，否则统计里两种完全不同的原因混成一堆。
FLOOR_MBPS = 2.0                                              # 假 4K 一票否决线

RANK = {"2160p": 4, "1440p": 3, "1080p": 2, "720p": 1, "sd": 0}


def first_video_stream(streams, required=()):
    return next((stream for stream in streams or []
                 if str(stream.get("Type") or "").lower() == "video"
                 and not stream.get("IsAttachedPic")
                 and all(stream.get(field) for field in required)), {})


def select_media_source(item):
    """Choose a stable authoritative source by admit status, tier, then bitrate."""
    if isinstance(item, dict):
        sources = item.get("MediaSources") or [{}]
        parent_ticks = item.get("RunTimeTicks") or 0
    else:
        sources = item or [{}]
        parent_ticks = 0
    if len(sources) <= 1:
        return sources[0] or {}

    def rate(source):
        stream = first_video_stream(source.get("MediaStreams"))
        try:
            bitrate = int(stream.get("BitRate") or source.get("Bitrate") or 0)
        except (TypeError, ValueError):
            bitrate = 0
        if bitrate:
            return bitrate
        try:
            size = int(source.get("Size") or 0)
            ticks = int(source.get("RunTimeTicks") or parent_ticks or 0)
        except (TypeError, ValueError):
            size, ticks = 0, 0
        return int(size * 8 / (ticks / 1e7)) if size and ticks else 0

    def score(source):
        stream = first_video_stream(source.get("MediaStreams"))
        has_video = bool(stream)
        try:
            width = int(stream.get("Width") or source.get("Width") or 0)
            height = int(stream.get("Height") or source.get("Height") or 0)
        except (TypeError, ValueError):
            width, height = 0, 0
        bitrate = rate(source)
        verdict = judge(width, height, bitrate / 1e6 if bitrate else None)
        return int(has_video), int(verdict["ok"]), int(verdict["rank"]), bitrate

    return max(sources, key=score)


# ── 分辨率判档（OR 逻辑）──────────────────────────────────────────────────
def tier(width, height):
    """按 OR 逻辑判档 → 2160p / 1440p / 1080p / 720p / sd。

    2026-12-12（质量官，E505）：**2160p 的边界从 3840 改到 3000，并补竖屏换边。**
    病因：真 4K 片几乎都是裁切编码 —— 实测库里 MobLand S02E06 = 3832x1600、
    达顿牧场 S01E06 = 3832x1920、塔尔萨之王 S04E04 = 3832x1632，宽度只差 8 px。
    旧判据 `w>=3840 or h>=2160` 把它们判成 1440p，于是：
      ① 假 4K 一票否决（tier=="2160p" 才查 m<2.0）对这类**整体失效**；
      ② 而命名走 parse_quality（w>=3000 → 2160p），文件照样叫 `- 2160p`。
    结果就是「名字写 2160p、1.41Mbps、闸门没拦」—— 12-12 00:28 念念有词 S01E01
    的 below_admit_line 就是这么进来的（label=2160p 而 tier=1440p）。
    现在 2160p 的判定与命名规则（tgpipe.parse_quality / gha_finish.quality_from_dims /
    rename_by_measure.tier 的 w>=3000 or h>=1800）对齐：**闸门不许比它自己写的名字更松**。
    竖屏同样换边判档（2160x3840 是 4K，1080x1920 是 1080p），否则竖屏 4K 也绕过底线。
    1440p/1080p/720p 的边界本轮不动（动它会重分类 1000+ 条存量，与红线无关）。

    E592（2026-12-14）：上面那句「本轮不动」被兑现成一次真错 —— 1080p 的宽度线留在 1920
    （命名/审计已是 1800），于是 1800–1919 宽、1000–1079 行的宽银幕 1080p（真库 132 行 /
    43 种形状）被闸门判 720p：地板 0.8→0.4，名字照写 1080p（E505 的原话，换了一档）；
    720p 同理（960x718 / 1080x716 判 sd）。守护它的回归断言方向写反，所以一直绿。
    本轮把边界收成一份：**tier() 直接委托 tier_canon()**，闸门与名字永远同档。
    全库回放：需要「闸门更严」的形状 0 行；判决变化 1 行（神圣之路 1918x798/0.79 →
    needs_upgrade），落地终检账 397 条重放 0 变化。
    """
    return tier_canon(width, height)


def qual_from_dims(w, h):
    """向后兼容入口（老调用方用这个名字），返回 2160p/1080p/720p/SD。"""
    t = tier(w, h)
    return "SD" if t == "sd" else t


def tier_canon(width, height):
    """**命名与检测的唯一口径**（五档，含 1440p；竖屏换边；sd 小写）。

    E548/E555（2026-12-13）：此前同一对分辨率在五个模块里判出四种档位 ——
      · `gha_finish.quality_from_dims` / `rename_by_measure.tier`：
        1440p 用 `h>=1400 or w>=2400`；
      · `quality_gate.tier`（闸门）：1440p 用 `w>=2560 or h>=1440`；
      · `invariant_audit.tier_of`：没有 1440p 档；
      · `tgpipe.parse_quality`：纯宽度优先（1440x1080 → 720p、2880x2160 → 1080p）。
    两层后果：
      ① 2580x1080（2.39:1 宽银幕 1080p）被命名成 1440p —— 66 条「名 1440p、
         实测 1080 行」的高报在 A1 / relabel / daily_ops 三处**同时隐形**
         （M57：检测器和被检对象共用同一把错尺子）；
      ② 同一份 4:3 片在不同车道写出不同档位（同一条 M57 的第二把尺子）。

    本函数是命名与检测的唯一真源。`tier()`（闸门）保留独立、**更严**的边界
    （E505：闸门不许比它自己写的名字更松），两者关系由回归逐点断言。
    1440p 只由归一化后的高度决定（2560x1440 / 1920x1440 / 2932x1494 仍是 1440p）。
    """
    w, h = int(width or 0), int(height or 0)
    if h > w:                                  # 竖屏按短边判档
        w, h = h, w
    if w >= 3000 or h >= 1800:
        return "2160p"
    if h >= 1440:
        return "1440p"
    # E535：5:4 / 4:3 低行数不算 1080p（1280x1024 → 720p）。
    if 1000 <= h < 1050 and w < 1700:
        return "720p"
    # 1080p 的宽度线是 **1800**（不是 1700）：1728x720（2.4:1 宽银幕 720p）必须
    # 停在 720p（E444 现场：1700 会把它当 1080p，改名永远不修它），而 1916x798
    # （2.4:1 宽银幕 1080p）必须算 1080p（E219）。1800 是能同时满足两者的那条线。
    if h >= 1000 or w >= 1800:
        return "1080p"
    if h >= 700 or w >= 1200:
        return "720p"
    return "sd"


def rank_of_dims(width, height):
    """给 gha_next3._rank_dims 用的兼容入口。"""
    return RANK[tier(width, height)]


def rank_of_label(label):
    s = str(label or "").strip().lower()
    for k in ("2160p", "1440p", "1080p", "720p"):
        if s.startswith(k):
            return RANK[k]
    return RANK["sd"]


# ── 码率 ─────────────────────────────────────────────────────────────────
def mbps(size_bytes, dur_sec):
    """向后兼容：体积 + 时长 → Mbps。取不到返回 0.0。"""
    if not size_bytes or not dur_sec:
        return 0.0
    return float(size_bytes) * 8.0 / float(dur_sec) / 1e6


def mbps_or_none(size_bytes, dur_sec):
    """同上，但取不到返回 None（区分「0 码率」与「不知道」）。"""
    try:
        s, d = float(size_bytes or 0), float(dur_sec or 0)
    except (TypeError, ValueError):
        return None
    if s <= 0 or d <= 0:
        return None
    return s * 8 / d / 1e6


# 拿不到时长时的兜底估算（秒），按题材给经验值，可用环境变量覆盖
DEFAULT_DURATION = {
    "动漫": 24 * 60, "国漫": 24 * 60, "动画": 24 * 60,
    "国剧": 45 * 60, "国产剧": 45 * 60, "日韩剧": 45 * 60, "欧美剧": 45 * 60,
    "综艺": 90 * 60, "纪录": 50 * 60, "电影": 100 * 60,
}
FALLBACK_DURATION_SEC = int(os.environ.get("QG_FALLBACK_DURATION", 40 * 60))


def estimated_duration(*keys):
    for key in keys:
        if not key:
            continue
        for name, sec in DEFAULT_DURATION.items():
            if name in str(key):
                return sec
    return FALLBACK_DURATION_SEC


def bitrate_of_emby_item(item, probe=None, retries=2, delay=2.0):
    """Emby 条目 → (mbps, source)。

    Bitrate 为空/0 时先触发探测（probe 回调，通常是 POST /Items/{id}/Refresh），
    重试仍无值则降级 Size ÷ 时长。**空值不等于不达标，不许直接否决。**
    source ∈ {'emby','size/runtime','size/est','unknown'}
    """
    def _src():
        return select_media_source(item)

    ms = _src()
    br = ms.get("Bitrate") or item.get("Bitrate") or 0
    for i in range(max(0, int(retries))):
        if br:
            break
        if probe:
            try:
                probe(item)
            except Exception:            # noqa: BLE001 —— 探测失败不影响判定链
                pass
        time.sleep(delay * (i + 1))
        br = _src().get("Bitrate") or 0
    if br:
        return br / 1e6, "emby"

    size = _src().get("Size") or item.get("Size") or 0
    rt = item.get("RunTimeTicks") or _src().get("RunTimeTicks") or 0
    if size and rt:
        v = mbps_or_none(size, float(rt) / 1e7)
        if v:
            return v, "size/runtime"
    if size:
        v = mbps_or_none(size, estimated_duration(item.get("LibraryName"), item.get("Type")))
        if v:
            return v, "size/est"
    return None, "unknown"


# ── 判定 ─────────────────────────────────────────────────────────────────
def judge(width, height, mbps_val, line="admit"):
    """核心判定。

    line='admit' 新源准入：2160p≥2.0 / 1080p≥2.0（2026-11-23 起）
    line='stock' 存量洗版（宽）：低于 2160p<2.0 / 1080p<0.8 才算需要洗

    返回 dict(tier, rank, ok, reason, mbps, line)。
    """
    t = tier(width, height)
    out = {"tier": t, "rank": RANK[t], "line": line, "ok": False, "reason": "",
           "mbps": None if mbps_val is None else round(float(mbps_val), 2)}
    if mbps_val is None:
        out["reason"] = "bitrate_unknown"      # 不知道 ≠ 否决
        return out
    m = float(mbps_val)

    # 假 4K 一票否决：任何线都不接受
    if t == "2160p" and m < FLOOR_MBPS:
        out["reason"] = "fake_4k"
        return out

    if line == "stock":
        need = STOCK_MIN_MBPS.get(t)
        if need is None:
            out["reason"] = "below_1080p"
            return out
        out["ok"] = m < need                    # ok = 需要洗版
        out["reason"] = "needs_upgrade" if out["ok"] else "stock_ok"
        return out

    need = ADMIT_MIN_MBPS.get(t)
    if need is None:
        out["reason"] = "tier_below_policy"      # 720p/sd：策略上不做准入首选（≠ 码率不够）
        return out
    out["ok"] = m >= need
    out["reason"] = "" if out["ok"] else "below_admit_line"
    return out


def judge_emby_item(item, line="admit", probe=None, retries=2):
    ms = select_media_source(item)
    video = first_video_stream(ms.get("MediaStreams"))
    w = video.get("Width") or ms.get("Width") or item.get("Width") or 0
    h = video.get("Height") or ms.get("Height") or item.get("Height") or 0
    m, src = bitrate_of_emby_item(item, probe=probe, retries=retries)
    res = judge(w, h, m, line=line)
    res["bitrate_source"] = src
    return res


# ── 候选预筛（下载前，只有体积没有实测）──────────────────────────────────
def judge_candidate(size_bytes, width, height, dur_sec, line="admit"):
    return judge(width, height, mbps_or_none(size_bytes, dur_sec), line=line)


def candidate_verdict(c, item=None, line="admit"):
    """把 gha_next3 的候选 dict 喂进来（不改 c）。"""
    q = c.get("quality") or {}
    w, h = q.get("width") or 0, q.get("height") or 0
    if not (w or h):                        # 质量分级没给像素时按标签兜底
        r = rank_of_label(q.get("label"))
        w, h = {4: (3840, 2160), 3: (2560, 1440),
                2: (1920, 1080), 1: (1280, 720)}.get(r, (0, 0))
    dur = 0
    for k in ("duration", "runtime", "duration_sec"):
        try:
            dur = float((c.get("episode") or {}).get(k) or q.get(k) or c.get(k) or 0)
        except (TypeError, ValueError):
            dur = 0
        if dur:
            break
    if not dur and item:
        try:
            dur = float(item.get("runtime") or 0) * 60
        except (TypeError, ValueError):
            dur = 0
    if not dur:
        dur = estimated_duration(item.get("lib") if item else None)
    # 2026-11-20：单位护栏。Emby 的 RunTimeTicks 是 100ns（1e7/秒），
    # 一旦上游把原始 ticks 当秒传进来，码率会算出 0.00 → 真 4K 被
    # 「假 4K 一票否决」。单集/单部电影不可能超过 24 小时，
    # 所以 >86400 只可能是「不是秒」，按 ticks 换算。
    if dur > 86400:
        dur = dur / 10000000.0
    return judge_candidate(c.get("size") or 0, w, h, dur, line=line)


# ── 向后兼容：存量线（tgpipe.py / ysdq_auto.py 在用）──────────────────────
def too_low(size_bytes, dur_sec, qual):
    """(是否太差, mbps)。时长未知按「不判」处理，宁可放过不误杀。"""
    if not dur_sec:
        return False, 0.0
    m = mbps(size_bytes, dur_sec)
    return m < STOCK_MIN_MBPS.get(qual, STOCK_FLOOR_DEFAULT), m


# ── 记账 ─────────────────────────────────────────────────────────────────
def in_test_process():
    """当前进程是不是测试进程（unittest/pytest 已加载）。

    唯一实现：`_blocked_in_test` 与 `tgpipe._log_upgrade_blocked` 都调它 ——
    测试上下文判据只能有一份（M53：同一个事实两份判据会一处绿一处红）。
    """
    return "unittest" in sys.modules or "pytest" in sys.modules


def _blocked_in_test(env_key, default_path):
    """测试进程不许写生产账（2026-12-13 实测：未重定向 env 的用例每跑一遍就往
    quality_fallback.jsonl 留两行「剧 S1E5 1.8Mbps」假兜底，17 轮 34 行）。

    返回 None = 允许写；返回字符串 = 拒绝原因。判据是「跑在 unittest/pytest 里
    且没有显式把账指到别处」——显式重定向的用例照常记账（账要有真出处）。
    """
    if env_key in os.environ:
        return None
    if in_test_process():
        return ("quality_gate: 测试进程拒绝写生产账 %s（%s 未设置；用例请把 %s 指到临时文件）"
                % (default_path, env_key, env_key))
    return None


def refuse_prod_log(name, env_key, prod_path, path):
    """E675/E692（2026-12-16/17）：测试进程不许把假现场写进生产日志。

    判据（E675 四模块同口径，唯一实现）：解析后的路径 == 生产默认路径 且
    unittest/pytest 在跑 → 返回拒绝说明（同时写 stderr）；其余返回 None。
    env/模块属性 显式指到临时文件的用例照常写（E505 依赖这点）。
    """
    try:
        if os.path.abspath(str(path)) != os.path.abspath(str(prod_path)):
            return None
        if not in_test_process():
            return None
    except Exception:                                      # noqa: BLE001
        return None
    msg = ("%s: 测试进程拒绝写生产日志 %s（%s 未设置；用例请把 %s 指到临时文件）"
           % (name, path, env_key, env_key))
    try:
        sys.stderr.write(msg + "\n")
    except Exception:                                      # noqa: BLE001
        pass
    return msg


def log_reject(kind, name, size, dur, qual, mbps_val, extra=""):
    """被闸门拦下的都留痕，方便事后看「是不是误杀」。"""
    p = os.environ.get("QG_REJECT_LOG") or "/opt/embytg/pipeline/logs/quality_gate.jsonl"
    _whynot = _blocked_in_test("QG_REJECT_LOG", p)
    if _whynot:
        try:
            sys.stderr.write(_whynot + "\n")
        except Exception:                                      # noqa: BLE001
            pass
        return
    try:
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "a", encoding="utf-8") as f:
            f.write(json.dumps({"ts": int(time.time()), "kind": kind, "name": name,
                                "size": int(size or 0), "dur": round(float(dur or 0), 1),
                                "qual": qual, "mbps": round(float(mbps_val or 0), 2),
                                "note": extra}, ensure_ascii=False) + "\n")
    except Exception:                                          # noqa: BLE001
        pass


def _fb_dedup_key(rec):
    """兜底账的「同一条事实」键：同一集 + 同一车道 + 同档 + 同原因 = 一条。"""
    return "|".join([
        str(rec.get("where") or ""), str(rec.get("series") or ""),
        str(rec.get("season") or 0), str(rec.get("ep") or 0),
        str(rec.get("label") or ""), str(rec.get("reason") or ""),
    ])


def _fb_dedup_sec():
    try:
        return float(os.environ.get("QG_FALLBACK_DEDUP_SEC", "300"))
    except (TypeError, ValueError):
        return 300.0


def _fb_recent(path, key, now):
    """同一条兜底账在 QG_FALLBACK_DEDUP_SEC 窗口内只写一次。

    2026-12-14：生产账 33066 行里 **27465 行是同一条**（这是恋爱 S01E05 fill
    below_1080p），全部挤在 12-01 12 时那一小时里 —— 兜底记账写在「建 job 的
    决定」上，一个重试循环把同一条事实写了两万七千遍。后果不是磁盘（5.6MB），
    是**每一个读账的地方都要 parse 33k 行**：`load_fallback_index` 被
    daily_ops / output_quality / audit_bitrate_backfill 调用，内存索引里那条 key
    还挂着两万多个重复 mbps 值，O(N) 对账退化成 O(N×重复次数)。

    判据放写入口（用户口径：脏数据在入口挡住，别事后捞）：索引是账本旁边一个
    sidecar（`<账本>.idx.json`），flock 串行，7 天自动过期，与账本同目录因此
    env 重定向到临时文件的用例自动隔离。窗口内命中 → 不写；任何异常 → **fail
    open（照写）**，宁可多一行也不许丢账。
    """
    if _fb_dedup_sec() <= 0:
        return False
    ip = path + ".idx.json"
    try:
        with open(ip, "a+", encoding="utf-8") as fh:
            fcntl.flock(fh, fcntl.LOCK_EX)
            try:
                fh.seek(0)
                idx = json.load(fh) or {}
                if not isinstance(idx, dict):
                    idx = {}
            except Exception:                                  # noqa: BLE001
                idx = {}
            try:
                last = float(idx.get(key) or 0)
            except (TypeError, ValueError):
                last = 0.0
            if now - last < _fb_dedup_sec():
                fcntl.flock(fh, fcntl.LOCK_UN)
                return True
            idx[key] = now
            cut = now - 7 * 86400
            idx = {k: v for k, v in idx.items() if float(v or 0) >= cut}
            fh.seek(0)
            fh.truncate()
            json.dump(idx, fh, ensure_ascii=False)
            fcntl.flock(fh, fcntl.LOCK_UN)
            return False
    except OSError:
        return False


def log_fallback(where, detail):
    """无高画质源兜底入库的记账（不计入达标产出）。"""
    p = os.environ.get("QG_FALLBACK_LOG", "/opt/embytg/pipeline/logs/quality_fallback.jsonl")
    _whynot = _blocked_in_test("QG_FALLBACK_LOG", p)
    if _whynot:
        try:
            sys.stderr.write(_whynot + "\n")
        except Exception:                                      # noqa: BLE001
            pass
        return
    try:
        os.makedirs(os.path.dirname(p), exist_ok=True)
        rec = {"ts": int(time.time()), "where": where}
        if isinstance(detail, dict):
            rec.update(detail)
        if _fb_recent(p, _fb_dedup_key(rec), rec["ts"]):
            return
        with open(p, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    except Exception:                                          # noqa: BLE001
        pass


# ── 自检 ─────────────────────────────────────────────────────────────────
def _selfcheck():
    bad = []

    stats = {"n": 0}

    def chk(cond, msg):
        stats["n"] += 1
        if not cond:
            bad.append(msg)

    # 1) OR 判档：两个方向都不能误杀
    chk(tier(3840, 1608) == "2160p", "3840x1608 应判 2160p（宽银幕 4K）")
    chk(tier(1440, 1080) == "1080p", "1440x1080 应判 1080p（4:3 老片）")
    chk(tier(1920, 800) == "1080p", "1920x800 应判 1080p（遮幅）")
    chk(tier(1280, 720) == "720p", "1280x720 应判 720p")
    chk(tier(3840, 2160) == "2160p", "3840x2160 应判 2160p")

    # 2) 两条线分开
    # 2026-12-08（E422）：准入线 11-23 已由 4.0 下调到 2.0，这条断言没跟着改，
    # 自检从 11-23 起一直 FAIL（judge 是对的，测试是错的）。按现值重写并补边界。
    chk(judge(3840, 2160, 3.0, "stock")["ok"] is False, "4K@3.0 存量已达标，不该进 P1")
    chk(judge(3840, 2160, 3.0, "admit")["ok"] is True, "4K@3.0 应过准入线 2.0")
    chk(judge(3840, 2160, 2.0, "admit")["ok"] is True, "4K@2.0 边界应准入")
    chk(judge(3840, 2160, 1.99, "admit")["reason"] == "fake_4k", "4K@1.99 应判假 4K")
    chk(judge(3840, 2160, 4.5, "admit")["ok"] is True, "4K@4.5 应准入")
    chk(judge(1920, 1080, 1.0, "stock")["ok"] is False, "1080p@1.0 存量已达标（线 0.8）")
    chk(judge(1920, 1080, 1.0, "admit")["ok"] is False, "1080p@1.0 不够准入线 2.0")
    chk(judge(1920, 1080, 2.4, "admit")["ok"] is True, "1080p@2.4 应准入")
    chk(judge(1280, 720, 5.0, "admit")["ok"] is False, "720p 永不满足准入线")

    # 3) 假 4K 一票否决（两条线都一样）
    for ln in ("stock", "admit"):
        r = judge(3840, 1608, 1.8, ln)
        chk(r["ok"] is False and r["reason"] == "fake_4k", "假4K 在 %s 线必须否决" % ln)

    # 4) 码率未知不等于否决
    chk(judge(1920, 1080, None, "admit")["reason"] == "bitrate_unknown", "码率未知应标记")

    # 5) Bitrate 延迟：空 → probe 重试 → 仍空降级 Size/Runtime
    calls = {"n": 0}
    item = {"Width": 1920, "Height": 1080, "RunTimeTicks": 45 * 60 * 10_000_000,
            "MediaSources": [{"Size": 700 * 1024 * 1024}]}

    def probe(_it):
        calls["n"] += 1

    m, src = bitrate_of_emby_item(item, probe=probe, retries=2, delay=0)
    chk(calls["n"] == 2 and src == "size/runtime", "空 Bitrate 应重试 2 次再降级")
    expect = 700 * 1024 * 1024 * 8 / (45 * 60) / 1e6
    chk(m is not None and abs(m - expect) < 0.01, "降级码率计算应正确")

    m2, src2 = bitrate_of_emby_item(
        {"MediaSources": [{"Bitrate": 2500000}]}, retries=0)
    chk(m2 is not None and abs(m2 - 2.5) < 1e-6 and src2 == "emby", "有 Bitrate 时直接用实测")

    # 6) 向后兼容：too_low 走存量线，时长未知不误杀
    chk(too_low(300 * 1024 * 1024, 45 * 60, "2160p")[0] is True, "300MB/45min 的 4K 应判太差")
    chk(too_low(0, 0, "2160p")[0] is False, "时长未知不应判太差")

    if bad:
        print("selfcheck FAIL:")
        for b in bad:
            print("  -", b)
        return False
    print("selfcheck: PASS (%d 条断言)" % stats["n"])
    return True


def compact_fallback_log(path=None, dry_run=False):
    """兜底账压缩：每个 (集,车道,档,原因) 只保留「每种 mbps 的第一条 + 该 key 的最后一条」。

    语义不变：`load_fallback_index` 只关心每个 key 出现过哪些 mbps（容差匹配），
    不看行数、不看 ts 顺序，所以去重前后索引里的 mbps 集合逐 key 相等。
    这条工具只用来收拾 12-01 那个重试循环留下的 27k 行历史垃圾；
    新账由 `_fb_recent()` 在写入口挡住，不会再长回来。
    """
    p = (path or os.environ.get("QG_FALLBACK_LOG")
         or "/opt/embytg/pipeline/logs/quality_fallback.jsonl")
    rows = []
    bad = 0
    try:
        with open(p, encoding="utf-8", errors="replace") as fh:
            for ln in fh:
                ln = ln.rstrip("\n")
                if not ln.strip():
                    continue
                try:
                    j = json.loads(ln)
                except Exception:                              # noqa: BLE001
                    bad += 1
                    continue
                rows.append((ln, j))
    except OSError as e:
        return {"ok": False, "err": str(e)}
    keep = [False] * len(rows)
    last_mbps = {}
    for i, (_ln, j) in enumerate(rows):
        k = _fb_dedup_key(j)
        try:
            m = round(float(j.get("mbps") or 0), 2)
        except (TypeError, ValueError):
            m = 0.0
        if last_mbps.get(k) != m:
            keep[i] = True
            last_mbps[k] = m
    last_idx = {}
    for i, (_ln, j) in enumerate(rows):
        last_idx[_fb_dedup_key(j)] = i
    for i in last_idx.values():
        keep[i] = True
    out = [rows[i][0] for i in range(len(rows)) if keep[i]]
    st = {"ok": True, "path": p, "lines_before": len(rows), "lines_after": len(out),
          "keys": len(last_idx), "bad_lines": bad, "dry_run": bool(dry_run)}
    if dry_run:
        return st
    try:
        st["bytes_before"] = os.path.getsize(p)
    except OSError:
        st["bytes_before"] = 0
    tmp = p + ".compact.tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        for ln in out:
            fh.write(ln + "\n")
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, p)
    try:
        st["bytes_after"] = os.path.getsize(p)
    except OSError:
        st["bytes_after"] = 0
    return st


if __name__ == "__main__":
    args = sys.argv[1:]
    if args and args[0] in ("-h", "--help"):
        print(__doc__)
        sys.exit(0)
    if args and args[0] == "--compact-fallback":
        print(json.dumps(compact_fallback_log(dry_run=("--dry-run" in args)),
                         ensure_ascii=False))
        sys.exit(0)
    if args and args[0] == "--selfcheck":
        sys.exit(0 if _selfcheck() else 1)
    if len(args) >= 3 and "x" in args[0]:
        w, h = (int(x) for x in args[0].split("x", 1))
        line = args[2] if len(args) > 2 else "admit"
        print(json.dumps(judge(w, h, float(args[1]), line), ensure_ascii=False))
    else:
        sys.exit(0 if _selfcheck() else 1)

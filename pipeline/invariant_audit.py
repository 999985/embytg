#!/usr/bin/env python3
"""invariant_audit.py —— 入库不变量日检：只报「新出现」的脏数据，不让人去海里捞。

背景（2026-12-08 用户口径）：「以后千万不要我们从海量里面找错误，数据越大越难」。
靠人定期翻库找错是不可持续的，必须让机器每天自己算一遍不变量，
并且**只对新增违例报警**——存量违例在修，不重复吵。

检查项（全部基于 tg.db 台账 + 挂载点，不猜）：
    A1 画质高报   文件名标 2160p/1080p，实测宽高不是那个档
    A2 假 4K      2160p 且码率 < 2.0 Mbps
    A3 未探测      width=0（入库没跑 ffprobe）
    A4 零字节      size=0
    A5 缺 TMDB     rel 里没有 {tmdb=}
    A6 缺 NFO      挂载上没有同名 .nfo
    A7 重复键      (tmdb, kind, season, ep) 出现多个不同路径

判定：与 logs/invariant_baseline.json 里昨天的违例集合做差集，
      差集非空 = 今天有新的脏数据进来 → 写 alert + 打印明细（含落地时间）。

用法：
    python3 invariant_audit.py            # 只报告，更新基线
    python3 invariant_audit.py --no-write # 只报告，不动基线
"""
import argparse
import datetime
import json
import os
import re
import sqlite3
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)
import quality_gate as QG      # noqa: E402  E592：假 4K 线与达标线同一棵树
import identity_notes as IDN   # noqa: E402  E656：「TMDB 无此片」唯一词表
DB = os.path.join(HERE, "tg.db")
MNT = "/opt/embytg/mnt/embytg"
BASE = os.path.join(HERE, "logs", "invariant_baseline.json")
LOG_REL = "logs/invariant_audit.log"
LOG = os.path.join(HERE, LOG_REL)
RANK = {"2160p": 4, "1440p": 3, "1080p": 2, "720p": 1, "SD": 0}
FLOOR4K = QG.STOCK_MIN_MBPS["2160p"]   # E592


def _stdout_is(path):
    """stdout 是否已经被重定向到 path（systemd 的 append: 就是这种）。

    2026-12-09：告警文案写「明细见 logs/invariant_audit.log」，但只有 05:05 的
    systemd 日检把 stdout 追到这个文件；质量官/值班长临时跑的那几次，明细只留在
    进程 stdout 里，告警一到手就查无此文件（实测 18:41 那条，log 还停在 05:08）。
    现在脚本自己保证这个文件有内容：stdout 不是它，就自己追加一份。
    """
    try:
        return os.path.realpath("/proc/self/fd/1") == os.path.realpath(path)
    except Exception:                                          # noqa: BLE001
        return False


def emit(lines):
    """打印报告；stdout 没指向 LOG 时再追加到 LOG，保证告警里的指针永远有效。"""
    text = "\n".join(lines)
    print(text)
    if not _stdout_is(LOG):
        try:
            os.makedirs(os.path.dirname(LOG), exist_ok=True)
            with open(LOG, "a", encoding="utf-8") as fh:
                fh.write(text + "\n")
        except Exception as e:                                 # noqa: BLE001
            print("  (写 %s 失败: %s)" % (LOG, str(e)[:80]))


def norm_key(rel):
    """把 per-title 迁移前后的同一文件归一成同一个键。

    2026-12-09：per-title 布局把 `Movies/剧情片/旁观者 (2025) {tmdb=N} - 2160p.mp4`
    搬成 `Movies/剧情片/旁观者 (2025) {tmdb=N}/旁观者 (2025) {tmdb=N} - 2160p.mp4`，
    rel 字符串变了但文件没变 —— 直接用 rel 做差集就会把搬迁报成「新增脏数据」
    （实测 A2 新增 3 / 已修 3 精确互换，全是 11-08 的老片子）。
    规则：父目录名与文件 stem 相同（或 stem = 父目录 + " - 版本"）时，折叠成父目录形式。

    2026-12-30：movie_root 迁移又把 `Movies/<类型>/X` 搬到 `Movies/X`（去掉类型目录），
    12-26 起每天 1~3 部老片被搬一次，日检就天天报「新增 3 已修 3」P1 假告警
    （记忆大师 12-25 搬→12-26 报；小鹿斑比/旁观者 12-27 搬→12-28 报；武侠/消失的她
    12-28 搬→12-29 报；好东西/安德烈/绿皮书 12-29 搬→12-30 报，8 部全是 11-08 老片）。
    规则：电影库第二段不是 per-title 目录（不含 `{tmdb=`）时，它就是「类型目录」——
    折掉这一层，再折叠 per-title 目录。这样
      `Movies/剧情片/旁观者 (2025) {tmdb=N} - 2160p.mp4`
      `Movies/剧情片/旁观者 (2025) {tmdb=N}/旁观者 (2025) {tmdb=N} - 2160p.mp4`
      `Movies/旁观者 (2025) {tmdb=N}/旁观者 (2025) {tmdb=N} - 2160p.mp4`
    三者得到同一个键 `Movies/旁观者 (2025) {tmdb=N} - 2160p.mp4`，搬家≠新脏数据。
    """
    parts = rel.split("/")
    if len(parts) >= 3 and parts[0] == "Movies" and "{tmdb=" not in parts[1]:
        parts = [parts[0]] + parts[2:]          # 折掉类型目录 Movies/<类型>/
    if len(parts) >= 3:
        fname = parts[-1]
        stem = os.path.splitext(fname)[0]
        parent = parts[-2]
        if stem == parent or stem.startswith(parent + " - ") or re.sub(r" - .+$", "", stem) == parent:
            return "/".join(parts[:-2] + [fname])
    return "/".join(parts)


def identity_key(rel, kind, tmdb):
    """一条台账行「用户可见条目」的身份键 —— **与 Emby PUK 同口径**。

    2026-12-11（B1 判据）：以前 C6/A7 用「父目录 + SxxExx」做键，于是同目录里
    存在的第二个版本（低画质 + 高画质并存）会被当成两条重复。但 Emby 的 PUK 是
    `p-tmdb-Episode-<剧tmdb>-<季>-<集>-…`，**只由剧/季/集号决定，与文件名无关** ——
    同 PUK 的多份文件在客户端是 1 张卡片 + N 个 MediaSource（B1 实测，电影/剧集同）。
    所以身份键必须跟着 PUK 走：剧集 = (tmdb, 季, 集号)，电影 = (tmdb)。
    没有 tmdb 的剧集退回「目录 + 季 + 集号」—— 检测能力不丢，只是少认一类跨目录重复。
    """
    if kind == "movie":
        return ("tmdb", int(tmdb)) if tmdb and int(tmdb) > 0 else None
    m = re.search(r"S(\d{1,2})E(\d{1,4})", os.path.basename(rel), re.I)
    if not m:
        return None
    s, e = int(m.group(1)), int(m.group(2))
    if tmdb and int(tmdb) > 0:
        return ("tmdb", int(tmdb), s, e)
    return ("dir", os.path.dirname(rel), s, e)


COEX_SUFFIX = " HQ"          # 并存车道自己起的版本后缀（replace_movie_from_source.coexist_name）
# E531（2026-12-12 15:4x）：**同档并存有两个生产者，两种拼写。**
#   ① replace_movie_from_source.coexist_name → `… 2160p HQ.mp4`（空格）
#   ② tgpipe 洗版落地（tgpipe.py:1670）      → `… 2160p-HQ.mp4`（连字符）
# 判据只认 ① 时，② 做的每一集都被 A7/C6 判成「真重复」—— 实测 12-12 14:56 一批
# 诛仙 S01E11 / 剑来 S01E19 就是这形状（同档、码率 1.33×/1.56×，完全合法），
# A7 报 18 条新增。判据必须两种都认，否则洗版越勤、告警越红。
# E580（2026-12-13 进阶官）：**第三种拼写 `-hq`（小写）。**
#   `gha_next3.py:1969` 的 low_bitrate 同档位升级车道写的是 `… 2160p-hq.mkv`，
#   而判据只认 ` HQ` / `-HQ` → 那一对**同档并存**会被 classify_identity_group 判 dup，
#   再被 dedupe_episodes 当「真重复」删掉一份（E513 那次事故的同一形状）。
#   实测（本轮）：同样的两份 3840x1634，`… - 2160p.mp4` + `… - 2160p-hq.mkv`
#   → 判 dup；生产里已有 5 个 `-hq` 落地件（12-04/05 那批，旧片当时被 .dup 删掉，
#   所以今天还没炸）。拼写只有一个真源，生产者换了写法判据必须自动跟上（M68）。
COEX_SUFFIXES = (COEX_SUFFIX, "-HQ", "-hq")
# 同路径换字节车道的**降级侧**标记（B1 第六问，2026-12-12）：HQ 字节写回原文件名，
# 旧低画质那份改名带标记。原文件名不能动（Emby 卡片认 Path），所以高码率那份
# 拿不到 ` HQ` 后缀 —— 判据必须能对称地认出「降级侧被显式标记」这一形状，
# 否则换字节车道每做一集，旧片都会被 dedupe_episodes 当成真重复删掉。
COEX_LOW_SUFFIXES = (" 低码", " 旧")
COEX_MIN_RATIO = 1.3         # 同档并存的最小码率倍数（与 E496「有药」同一口径）


def _stem(rel):
    return os.path.splitext(os.path.basename(rel))[0]


def _line_mbps(size, dur):
    """台账行 → Mbps；缺 size/dur 返回 0（= 不可判，绝不放行）。"""
    try:
        size, dur = float(size or 0), float(dur or 0)
    except (TypeError, ValueError):
        return 0.0
    return size * 8 / 1e6 / dur if size > 0 and dur > 0 else 0.0


def _deliberate_same_tier_coexist(paths):
    """同目录**同档**两份：只有显式并存命名 + 码率显著更高才算法定多版本。

    745 集「假 4K」（2160p 但码率 1.0–2.0Mbps）的修复车道就是这个形状：
    新片也是 2160p（客户端只有一个 4K 按钮），但码率高一个身位（2–15Mbps）。
    按「同档 = 重复下载」一刀切，这条车道每修一集都会把 C6/A7 打红 —— 判据必须
    能区分「同一档的重复下载」与「同一档里换成了真 4K」。
    三条同时成立才放行（缺一条按重复算，宁可误报）：
      ① 恰好两份；
      ② 文件名里恰好一份带 COEX_SUFFIX（并存车道起的名字，重复下载不会这么叫）
         —— **或者**恰好一份带 COEX_LOW_SUFFIXES 里的降级标记（换字节车道：
         HQ 留在原名、旧片改名），两种情况互斥；
      ③ 两份都有 size/dur，高码率那份 ≥ 另一份 × COEX_MIN_RATIO。
    """
    if len(paths) != 2:
        return False
    stems = [_stem(p[0]) for p in paths]
    hq = [i for i, s in enumerate(stems) if s.endswith(COEX_SUFFIXES)]
    low = [i for i, s in enumerate(stems) if s.endswith(COEX_LOW_SUFFIXES)]
    if len(hq) == 1 and not low:
        hi, lo = hq[0], 1 - hq[0]
    elif len(low) == 1 and not hq:
        hi, lo = 1 - low[0], low[0]
    else:
        return False
    mh = _line_mbps(paths[hi][3], paths[hi][4]) if len(paths[hi]) >= 5 else 0.0
    mo = _line_mbps(paths[lo][3], paths[lo][4]) if len(paths[lo]) >= 5 else 0.0
    if mh <= 0 or mo <= 0:
        return False
    if mh >= mo * COEX_MIN_RATIO:
        return True
    # E534（2026-12-12 16:0x）：**不同剪辑的同一集，码率会被时长稀释。**
    # 实测 剑来 S01E09/15/17/19 的四组 -HQ：HQ 侧比旧侧长 360–500s（多片头/前情/预告），
    # 于是 mh/mo = 1.00–1.29（全在门槛下方），可总字节比是 1.33–1.69 —— 是本平台的
    # 洗版件（名字就是 tgpipe 自己写的 `-HQ`），不是重复下载。
    # 判据改成「码率显著更高」**或**「体积显著更大」：真重复下载两项都≈1.00，
    # 它过不了这一条；而「更长 + 体积大 30% 以上」在语义上就是另一版剪辑，按
    # 用户口径应当并存（低画质不删、高画质同存），不该每做一集就报一次重复。
    sh = float(paths[hi][3] or 0)
    so = float(paths[lo][3] or 0)
    return sh > 0 and so > 0 and sh >= so * COEX_MIN_RATIO


def classify_identity_group(paths):
    """同一身份键下的多份文件：`version`（合法多版本）还是 `dup`（真重复）。

    `paths` = [(rel, width, height[, size, dur]), …]，长度 ≥ 2。
    合法的形状（Emby 原生多版本的定义，B1 已验证）：**同一目录**，且
      · 画质档互不重复（正常洗版/升级），或
      · 同档但显式并存（`… HQ`）+ 码率 ≥1.3×（假 4K 换真 4K，见
        `_deliberate_same_tier_coexist`）。
    其余一律判重复 —— 同 Path 两条、跨目录同身份（错挂/重复下载）、同档同码率两份。
    宽高为 0（没探测出来）时档位不可信，绝不因此放行。

    E7xx（2026-12-22，画质轮）：**同档判定按档分组，不要求整组只有两份。**
    升级车道会在「老 1080p + 假 4K 2160p」之上再落一份 2160p-HQ，于是同身份键
    下是 3 份：1080p / 2160p / 2160p-hq（实测 终极笔记 E01/E20、扫毒风暴 E06、
    永夜星河 E13）。原来 `_deliberate_same_tier_coexist` 第一句 `len(paths)!=2`
    就把整组判 dup → C6 红 + A7 新增 3 条脏数据 P1 + dedupe_episodes「整组待复核」。
    现在：**只有一个档位出现多份**、且那一档内部满足显式并存判据，才算 version；
    两个以上档位各有重复、或同档两份没有 HQ/低码标记 → 照旧 dup。
    """
    rels = [p[0] for p in paths]
    if len(set(rels)) < len(rels):
        return "dup"                                   # E125 同 Path 重复条目
    if len({os.path.dirname(r) for r in rels}) > 1:
        return "dup"                                   # 跨目录同身份：真重复/错挂
    if any(int(p[1] or 0) <= 0 or int(p[2] or 0) <= 0 for p in paths):
        return "dup"                                   # 档位不可知，不放行
    by_tier = {}
    for p in paths:
        by_tier.setdefault(tier_of(int(p[1]), int(p[2])), []).append(p)
    same = [g for g in by_tier.values() if len(g) > 1]
    if not same:
        return "version"                               # 档位互不重复：正常洗版/升级
    if len(same) > 1:
        return "dup"                                   # 两个档位各自重复：不是洗版形状
    return "version" if _deliberate_same_tier_coexist(same[0]) else "dup"


VIDEO_EXT = (".mp4", ".mkv", ".ts", ".mov", ".m4v")


def a2_archived_low(keys):
    """A2 假 4K 的豁免集：换字节车道留下的**降级副本**不是假 4K。

    E537（2026-12-12 18:1x）：同路径换字节（B1 第六问）的形状是「HQ 字节写回
    原文件名、旧低画质改名带 COEX_LOW_SUFFIXES」。原文件名必须不动（Emby 卡片
    认 Path），于是这份降级副本永远停在 2160p 档、码率 <2.0 —— A2 会把车道
    **每一次施工**都记成一条新「假 4K」：745 集批量做完就凭空多 745 条存量，
    存量口径（752）和「新增 0」这条日检判据一起失真，而且这些副本永远「修不好」
    （它们本来就该低码率留着，用户红线：低画质不删）。

    豁免必须两条同时成立（缺一条照旧计）：
      ① 文件名以 COEX_LOW_SUFFIXES（` 低码` / ` 旧`）结尾 —— 只有换字节车道会起这种名；
      ② 同身份键分组被判 `version` —— 另一份是合法的高码率主版本（≥1.3×）。
    单独存在的「 低码」文件（没有主版本、或码率差不够）**照旧算假 4K**，一个都不放。

    `keys` = {身份键: [(rel, w, h, size, dur), …]}（collect() 里那份）。
    """
    out = set()
    for paths in keys.values():
        if len(paths) < 2 or classify_identity_group(paths) != "version":
            continue
        for p in paths:
            stem = _stem(p[0])
            if not stem.endswith(COEX_LOW_SUFFIXES):
                continue
            # ③ 必须有一个**同档、未带降级标记、码率 ≥1.3×** 的主版本。
            #    只靠「名字带标记」就豁免，等于给脏名字开了后门：一份孤立的
            #    ` 低码` / 跨档兄弟 / 码率没差的「副本」照旧算假 4K。
            t_low = tier_of(int(p[1] or 0), int(p[2] or 0))
            m_low = _line_mbps(p[3], p[4]) if len(p) >= 5 else 0.0
            if m_low <= 0:
                continue
            for q in paths:
                if q is p or _stem(q[0]).endswith(COEX_LOW_SUFFIXES):
                    continue
                if tier_of(int(q[1] or 0), int(q[2] or 0)) != t_low:
                    continue
                m_hi = _line_mbps(q[3], q[4]) if len(q) >= 5 else 0.0
                if m_hi >= m_low * COEX_MIN_RATIO:
                    out.add(p[0])
                    break
    return out


def a2_open_split(rows, exempt=()):
    """A2 拆两半：**待修集** vs **保留的旧 4K 副本**（E596，2026-12-14）。

    为什么要拆：A2 的存量口径是**文件级**（一行一个 rel），而用户红线是「低画质不删、
    高画质并存」。于是洗版车道每修好一集，旧的低码率 4K 仍按政策留在库里 → 文件级
    计数**只增不减**，而 BACKLOG 里 A2 项的验收写的是「七天内下降 ≥50 集」——
    修得越勤，数字越不动，下一轮就会判「没进展」并重复投入（与 M43/M75/M78 同族：
    读数没错，量的对象不对）。

    拆法（与 upgrade 队列的喂入口径一致，`build_three_queues._fake4k` 取的是「本集
    最优那份」）：
      · 待修集 = 该身份键下**最好的 2160p 也不达标**（还没有任何一份能看的 4K）；
      · 旧副本 = 该集已经有达标的 2160p，这些低码率行只是并存保留的旧版本。

    文件级集合 `bad["A2_fake4k"]` **不动**（swap_batch 的候选来自它，红线也要能数
    到文件），这里只是额外给出「还能推进多少」。

    E598（2026-12-14 06:4x，质量官）：**两半必须和 A2 用同一批文件**。
    ① `exempt` = A2 已按 E537 减掉的降级副本（` 低码`/` 旧`）norm_key 集；
       它们不是违例，也不该被算进「已修仍留的旧副本」——否则两半之和 ≠ 文件行合计
       （实测 743 + 9 = 752，而 A2 现有 748，差的就是 4 份豁免副本）。
    ② 返回第三个数 `open_files`：待修**集**是身份键去重后的集数，待修**文件行**
       可能更多（同集两份假 4K）。报「待修 X 集」时必须同时给出文件行，才能
       `open_files + legacy == 文件行合计` 恒成立（同族 M57/M91：读数没错、
       量的对象不对；单位混用会让下一轮对不上账）。

    rows = collect() 里那份 9 元组；返回 (open_keys:set, legacy_files:int, open_files:int)。
    """
    exempt = set(exempt or ())
    best4k, fake = {}, []
    for rel, w, h, size, dur, _landed, kind, _note, tmdb in rows:
        if not (w and h and size and dur):
            continue                      # 没量过宽高/时长：归 A3 未探测，不在这里判
        if tier_of(w, h) != "2160p":
            continue
        if exempt and norm_key(rel) in exempt:
            continue                      # E537 豁免的降级副本：不是 A2，两边都不算
        mbps = size * 8 / 1e6 / dur
        ik = identity_key(rel, kind or "episode", tmdb)
        if ik is None:                    # 没有 SxxExx 也没有 tmdb：退回文件自己
            ik = ("rel", norm_key(rel))
        if mbps > best4k.get(ik, 0.0):
            best4k[ik] = mbps
        if mbps < FLOOR4K:
            fake.append(ik)
    open_keys, legacy, open_files = set(), 0, 0
    for ik in fake:
        if best4k.get(ik, 0.0) < FLOOR4K:
            open_keys.add(ik)
            open_files += 1
        else:
            legacy += 1
    return open_keys, legacy, open_files


def dup_groups(rows, recent_rel=()):
    """把台账行按身份键分组并判定重复 —— C6 与 A7 的唯一实现。

    rows = [(rel, kind, tmdb, width, height[, size, dur]), …]；recent_rel = 近 30 分钟新落盘
    （改名/换片在途时新旧 rel 会同时存在，必须宽限，否则假 FAIL）。
    返回 (dup_movie, dup_episode, ver_movie, ver_episode)：
      dup_* = [[身份键, 文件数], …]            ← 真重复，必须 FAIL
      ver_* = [[身份键, [rel…]], …]            ← 合法多版本，只报数量不 FAIL
    size/dur 只用于「同档并存」的码率判据（见 `_deliberate_same_tier_coexist`），可缺。
    """
    groups = {}
    for row in rows:
        rel, kind, tmdb, w, h = row[0], row[1], row[2], row[3], row[4]
        if rel in recent_rel:
            continue
        if not (rel or "").lower().endswith(VIDEO_EXT):
            continue
        ik = identity_key(rel, kind, tmdb)
        if ik:
            groups.setdefault(ik, []).append(
                (rel, int(w or 0), int(h or 0)) + tuple(row[5:7]))
    dup_m, dup_e, ver_m, ver_e = [], [], [], []
    for ik, items in groups.items():
        if len(items) < 2:
            continue
        is_movie = len(ik) == 2
        if classify_identity_group(items) == "version":
            (ver_m if is_movie else ver_e).append([list(ik), [p[0] for p in items]])
        else:
            (dup_m if is_movie else dup_e).append([list(ik), len(items)])
    return dup_m, dup_e, ver_m, ver_e


def tier_of(w, h):
    """命名/检测唯一口径 = `quality_gate.tier_canon`（E548/E555，2026-12-13）。

    以前这里是第三份手抄表（缺 1440p 档）：2560x1440 被判成 1080p → A7 把
    「真 1440p + 1080p」的合法多版本判成重复；A1 也看不见「名 1440p 实 1080 行」。
    返回值沿用本模块惯例：sd 写作 "SD"。
    """
    import quality_gate as QG
    t = QG.tier_canon(w, h)
    return "SD" if t == "sd" else t


A8_ALIVE = []   # 本轮被 read_verify 证明「真读过」的 A8 候选，不计入脏数据（留痕用）
# E596（2026-12-14）：A2 的**集级拆解**。文件级口径（bad["A2_fake4k"]）是红线存量，
# 但它把「已经修好、只是按用户红线留着旧副本」的集也算在里面 —— 并存修好的集永远
# 减不掉，BACKLOG 的「A2 七天内下降」这条验收就永远不成立。这里给出可推进的那一半。
A2_SPLIT = {"open": 0, "open_files": 0, "legacy": 0, "files": 0}
# E616（2026-12-14）：**待修集的身份键**（a2_open_split 的 open 那一半），供喂队列用。
# 旧口径 `bad["A2_fake4k"]` 是文件级：按用户红线旧的低码率副本不删，于是「已经修好
# （已有 ≥2.0Mbps 的 2160p 并存）」的集仍留在里面 —— swap_batch 拿它当候选源，每轮
# 都会把已修好的集再探一次、并占掉一个「每剧 ≤1」的批次名额，待修数也永远不降。
# 只由 collect() 填（同一把尺子，不另写第二份判据）；没 collect 过就是 None，
# 调用方据此判断「没有真源」而不是当成「待修 0」。
A2_OPEN_KEYS = None


def _a8_split_verified(rows, verify):
    """A8 候选按「有没有真读通过」分两堆（E551）。

    2026-12-13 03:2x 实例：`航海王 S01E209 - 2160p.mkv` 50 片、消息号跨度 5642，
    A8 按「跨度 >5000」判脏、报 P1；但 read_verify 有 ok_at（02:28 实读通过），
    顺序抽读 0/200/800/1500MB 四个位置全部返回数据（慢，但字节在）。
    跨度大不等于复用旧分片 —— 同一个频道并发上传时，一个文件的分片消息号本来
    就会被别人的包插空，跨度是并发度的函数，不是死字节的证据。

    判据换成**硬证据**：read_verify 证明该文件在「最后一条分片登记之后」被完整
    读过（ok_at >= last_part 且 ok_at > fail_at），就不是脏数据。
    证明不了的一律照旧报（宁可报红，不许漏绿）。
    """
    bad, notes = set(), []
    for r in rows:
        ok_at, fail_at = verify.get(r["rel"], (0, 0))
        if ok_at and ok_at >= (r["last_part"] or 0) and ok_at >= fail_at:
            notes.append("      ✓ %s  %s（read_verify ok %s ≥ 末片登记 %s，跨度 %s）"
                         % ("%s" % r["why"], r["name"][-60:],
                            datetime.datetime.fromtimestamp(ok_at).strftime("%m-%d %H:%M"),
                            datetime.datetime.fromtimestamp(r["last_part"]).strftime("%m-%d %H:%M")
                            if r["last_part"] else "无",
                            r["sp"]))
            continue
        bad.add(r["name"])
    return bad, notes


def _read_verify_index(rels):
    """{rel: (ok_at, fail_at)}，只取这次要判的那几条（不做全表扫）。"""
    out = {}
    rels = [r for r in rels if r]
    if not rels:
        return out
    try:
        con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
        cur = con.execute("select path, ok_at, fail_at from read_verify")
        want = set(rels)
        for path, ok_at, fail_at in cur:
            if path in want:
                out[path] = (int(ok_at or 0), int(fail_at or 0))
        con.close()
    except Exception as e:                                     # noqa: BLE001
        print("  (A8 读 read_verify 失败，按未验证处理: %s)" % str(e)[:60])
    return out


def parts_anomalies():
    """A23：`file_parts` 里「同频道消息号跨度异常」或「part_no 重复」的文件。

    2026-12-09 实测：manifest 续传会复用早已被删的分片（`pc_upload.py` 命中
    total_size+chunk 相同就直接 `mani=old`），旧消息号写回去 → 读该文件恒超时。
    签名：同一文件同一频道内 message_id 跨度 >5000，或同一个 (file_id, part_no)
    出现多行。跨频道比是假象（消息号按频道各自编号），所以先按 (file_id,
    channel_id) 分组。

    E551（2026-12-13）：跨度只是**可疑**，不是定罪。同频道并发上传会把别人的
    消息号插进本文件的分片序列（实测 50 片跨 5642），跨度随并发度涨，与字节
    死活无关。所以候选还要过一道 read_verify：最后一条分片登记之后真读通过
    的，说明字节在，直接放行（日志留一行 ✓），只有「证明不了」的才计入 A8。
    """
    sql = """
with recursive s as (
  select file_id, channel_id, max(message_id)-min(message_id) as sp
  from file_parts group by file_id, channel_id
), d as (
  select file_id from file_parts group by file_id, part_no having count(*)>1
), cand as (
  select f.id, f.name, s.sp::bigint as sp, 'span'::text as why
    from s join files f on f.id = s.file_id
   where s.sp > 5000 and f.status = 'active'
  union
  select f.id, f.name, 0::bigint, 'dup'::text
    from d join files f on f.id = d.file_id
   where f.status = 'active'
), t as (
  select file_id, extract(epoch from max(created_at))::bigint as last_part
  from file_parts group by file_id
), walk(id, path, parent_id) as (
  select c.id, c.name, f0.parent_id from cand c join files f0 on f0.id = c.id
  union all
  select w.id, p.name || '/' || w.path, p.parent_id
    from walk w join files p on p.id = w.parent_id
)
select distinct c.id::text, c.name, c.sp, c.why, w.path, coalesce(t.last_part, 0)
  from cand c
  join walk w on w.id = c.id and w.parent_id is null
  join t on t.file_id = c.id
"""
    try:
        p = subprocess.run(
            ["docker", "exec", "-i", "teldrive-postgres", "psql", "-U", "teldrive",
             "-d", "teldrive", "-At", "-F", "\x1f", "-f", "-"],
            input=sql, capture_output=True, text=True, timeout=180)
        if p.returncode != 0:
            return set(), "psql rc=%s" % p.returncode
        # E551：psql 语法错时 rc 仍是 0、stdout 为空 —— 旧写法会把「没查成」
        # 当成「没有」。stderr 里有 ERROR 一律按没查成处理。
        if "ERROR" in (p.stderr or ""):
            return set(), "psql: %s" % p.stderr.strip().splitlines()[0][:70]
    except Exception as e:                                   # noqa: BLE001
        return set(), str(e)[:80]
    rows = []
    for line in p.stdout.splitlines():
        f = line.split("\x1f")
        if len(f) != 6:
            continue
        try:
            rows.append({"id": f[0], "name": f[1], "sp": int(f[2] or 0), "why": f[3],
                         "rel": f[4], "last_part": int(f[5] or 0)})
        except ValueError:
            continue
    bad, notes = _a8_split_verified(rows, _read_verify_index([r["rel"] for r in rows]))
    A8_ALIVE.extend(notes)
    return bad, ""


PROBE_GRACE = 7200          # 落地 2 小时内没探到宽高属正常（探针是异步的）
NFO_GRACE = 7200            # 落地 2 小时内没 NFO 属正常（nfo_gen 在落盘后异步跑）
                            # 2026-12-10 03:26 实例：祖宗十九代 03:15 落盘、03:26 被判 A6
                            # 报警，03:28 nfo_gen 才写出 NFO —— 纯竞态，不是脏数据。
                            # 与 A3 同一口径：只报「落地够久还缺」的，避免每部新片都报 P1。


def a6_missing_nfo(exists, nfo_exists, landed, now, mtime=0.0):
    """A6 判据：文件在、NFO 不在，且已过 NFO 宽限期（或老件无落地时间）。

    老件 landed=0 必须照报；新落地件给 nfo_gen 留 NFO_GRACE 秒。

    2026-12-10：台账行刚插入时 `landed_at` 可能还是 0（异步补写），于是
    「刚落地 13 分钟、NFO 正在生成」的片被当成老件报了 P1（祖宗十九代 03:15）。
    落地时间缺失时**回落到文件 mtime**——文件自己的时间不会骗人。
    """
    if not exists or nfo_exists:
        return False
    ref = landed or mtime
    return (not ref) or (now - ref) > NFO_GRACE


def a5_missing_tmdb(rel, note):
    """A5 缺 TMDB：路径里没有 `{tmdb=}` 且没有被人工确认为「TMDB 无此片」。

    判据只此一处（E656）：确认标记认 identity_notes 的两个值（面板写的
    identity_no_tmdb / 旧入口写的 identity_unknown）；以前只豁免后者，
    面板一标 no_tmdb 就会被当成新增脏数据报 P1。
    """
    return "{tmdb=" not in rel and not IDN.is_no_tmdb(note)


def collect():
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=30)
    rows = con.execute(
        "select rel, coalesce(width,0), coalesce(height,0), coalesce(size,0), "
        "coalesce(dur_sec,0), coalesce(landed_at,0), coalesce(kind,''), "
        "coalesce(note,''), coalesce(tmdb,0) from resource_state"
    ).fetchall()
    con.close()

    bad = {}
    keys = {}
    landed_of = {}
    pending_unprobed = set()
    now = time.time()
    for rel, w, h, size, dur, landed, kind, note, tmdb in rows:
        k = norm_key(rel)
        landed_of[k] = landed
        m = re.search(r"-\s*(2160p|1440p|1080p|720p|SD)(?=[.\s]|$)", rel)
        if size == 0:
            bad.setdefault("A4_zero_size", set()).add(k)
        # A3：只报「落地够久还是 0」的。刚落地的文件本来就没探过——
        # 实测每天 ~2700 条落地，旧逻辑每轮都会把在飞的几条报成 P1 脏数据新增，
        # 告警变成噪音（用户口径：不要从海里找错误）。
        if w == 0 and (not landed or (now - landed) > PROBE_GRACE):
            bad.setdefault("A3_unprobed", set()).add(k)
        if m and w:
            named, real = m.group(1), tier_of(w, h)
            if RANK[named] > RANK[real]:
                bad.setdefault("A1_label_over", set()).add(k)
        if tier_of(w, h) == "2160p" and dur and size:      # 竖屏不算 4K 档（E479）
            if size * 8 / 1e6 / dur < FLOOR4K:
                bad.setdefault("A2_fake4k", set()).add(k)
        # A5 只算「新出现的无 ID」：已经人工确认为无 TMDB 的（TMDB 无此片）不再计入，
        # 否则存量噪音会淹没真正的漏网（用户口径：不要从海里找错误）。
        # E656：判据走 identity_notes.is_no_tmdb —— 面板写 identity_no_tmdb、
        # 旧入口写 identity_unknown，两把尺子曾让已确认的 no-tmdb 被报成新增 P1。
        if a5_missing_tmdb(rel, note):
            bad.setdefault("A5_no_tmdb", set()).add(k)
        ik = identity_key(rel, "episode", tmdb) if kind == "episode" else None
        if ik:
            keys.setdefault(ik, []).append((rel, w, h, size, dur))
            # E530：档位未知且仍在探测宽限内 —— 这份文件的画质档还不可信，
            # 不能拿它参与 A7 的「档位是否互不重复」判定。
            if (w == 0 or h == 0) and (not landed or (now - landed) <= PROBE_GRACE):
                pending_unprobed.add(rel)
        p = os.path.join(MNT, rel)
        _exists = os.path.exists(p)
        _mt = 0.0
        if _exists:
            try:
                _mt = os.path.getmtime(p)
            except OSError:
                _mt = 0.0
        if a6_missing_nfo(_exists,
                          os.path.exists(os.path.splitext(p)[0] + ".nfo"),
                          landed, now, _mt):
            bad.setdefault("A6_no_nfo", set()).add(k)
    # A7 同身份键：只有「合法多版本形状」才放行（同目录 + 档位互不重复），
    # 其余（同 Path 重复 / 跨目录同集 / 同档两份）仍算重复键。
    bad.setdefault("A7_dup_key", set()).update(
        a7_dup_rels(keys, pending_unprobed))
    # E537：换字节车道留下的降级副本（` 低码`/` 旧`）不是假 4K —— 豁免集按
    # 「名字带降级标记 + 同身份组合法多版本」两条算，见 a2_archived_low()。
    # bad 里存的是 norm_key(rel)，所以这里同样归一后再减。
    _a2_exempt = {norm_key(r) for r in a2_archived_low(keys)}
    if _a2_exempt and "A2_fake4k" in bad:
        # 保留 key（哪怕清空）：main 只遍历 bad 的 key，pop 掉会让这批「已修」
        # 在报告里彻底消失（现有/新增/已修三列都不出现 = 观测不到）。
        bad["A2_fake4k"] = bad["A2_fake4k"] - _a2_exempt
    # E596：集级拆解（待修集 / 已修但按红线留着旧副本）—— 文件级集合不变，
    # 只是把「还能推进多少」单独报出来，让 BACKLOG 的验收有可测的数。
    _open_keys, _legacy, _open_files = a2_open_split(rows, _a2_exempt)
    A2_SPLIT.update({"open": len(_open_keys), "open_files": _open_files,
                     "legacy": _legacy,
                     "files": len(bad.get("A2_fake4k") or ())})
    # E616：待修集的**身份键**顺带交出去（喂队列的车道只许用这一半）。
    global A2_OPEN_KEYS
    A2_OPEN_KEYS = set(_open_keys)

    return bad, landed_of


def a7_dup_rels(keys, pending_unprobed=()):
    """A7 判据本体：返回该报「重复键」的 rel 集合（抽出来才能单测）。

    `keys` = {身份键: [(rel, w, h, size, dur), …]}。
    `pending_unprobed` = 档位未知且还在探测宽限内的 rel（E530）：整组只要有一份
    这样的文件，dup 结论就不成立 —— `classify_identity_group` 对 w/h=0 一律
    判 dup（保守、不放行），而升级件刚落地时探针还没量宽高，这一条会把手洗的
    合法多版本误报成重复键 P1（12-12 14:55 实测 A7 新增 6 条，其中 4 条在
    20 分钟内被探针自证为 version）。与 A3 同一口径：宽限内不判，下一轮再判。
    """
    pending = set(pending_unprobed or ())
    out = set()
    for _ik, v in keys.items():
        if len(v) < 2:
            continue
        rels = [p[0] for p in v]
        # 宽限只保护「档位未知」这一种不确定；同 Path 重复、跨目录同身份是真错挂，
        # 与探针无关，必须照报（否则会吞掉真重复）。
        if (len(set(rels)) == len(rels)
                and len({os.path.dirname(r) for r in rels}) == 1
                and any(r in pending for r in rels)):
            continue
        if classify_identity_group(v) == "dup":
            out.update(norm_key(p[0]) for p in v)
    return out


def load_base():
    try:
        d = json.load(open(BASE, encoding="utf-8"))
        return {k: set(v) for k, v in d.items() if k != "_meta"}, d.get("_meta", {})
    except Exception:                                          # noqa: BLE001
        return {}, {}


# ── A9：Episode 的 Name 就是文件名 ────────────────────────────────────
# 2026-12-10 实测：全库 82 集 Name 停在文件名（46 集 NFO 里已有真标题，
# 只是 NFO 晚于扫描写入 / 迁移后没人回写）。客户端看到的是
# 「某剧 S01E28 - 1080p」这种串。修法在 nfo_name_to_emby（唯一出口）；
# 这里只负责点名，和 A1/A2 同一套基线：存量修完自然消失，只报新增。
# 判据放在**产物**上（Emby 里用户看到的 Name），不读 NFO —— 21k 个 NFO
# 在 FUSE 上要读 2 小时，而一次 Emby 枚举只要 5 秒。
_NAME_SE_RE = re.compile(r"\sS\d{1,2}E\d{1,3}\b", re.I)
_NAME_QUAL_RE = re.compile(r"\s-\s(2160p|1080p|720p|SD)\b", re.I)


def _name_looks_like_file(name, path):
    """Name 与文件名同形：等于 stem，或带 SxxExx / ` - 1080p` 尾巴。"""
    name = (name or "").strip()
    if not name or not path:
        return False
    stem = os.path.splitext(path.rsplit("/", 1)[-1])[0]
    return (name == stem or bool(_NAME_SE_RE.search(name))
            or bool(_NAME_QUAL_RE.search(name)))


def name_is_filename():
    """返回 (违例 rel 集合, 错误串)。rel 口径与其它检查一致（去掉 /mnt/embytg/）。"""
    try:
        import nfo_name_to_emby as N       # 复用它的 libs()/episodes() 分页实现
        bad = set()
        for lib in N.libs():
            for e in N.episodes(lib["Id"]):
                if _name_looks_like_file(e.get("Name"), e.get("Path")):
                    bad.add((e.get("Path") or "").replace("/mnt/embytg/", "", 1))
        return bad, ""
    except Exception as e:                                     # noqa: BLE001
        return set(), "%s: %s" % (type(e).__name__, str(e)[:70])


def orphan_parent_files():
    """A10：active 文件挂在**非 active** 目录下 → 整条路径在树里解析不出来。

    2026-12-10（P1 复盘）：`pc_register.ensure_folder_chain` 只按 name+parent 找
    目录、不看 status，同名目录只剩一条 trashed 行时被复用 → 新上传的文件挂进
    「已删除目录」：挂载看不到、Emby 建不出条目、台账 rel 退化成裸文件名。
    实测 `无名人生 (2025)` 换片后新 1080p 就这样从库里消失（已修，见 ops-log）。
    根因已在 pc_register 堵住（只复用 active），这条负责兜底点名：
    任何工具再写出这种行，第二天日检就会报出来，而不是等用户点开发现片没了。
    """
    sql = """
select coalesce(p.name,'?') || '/' || f.name
  from files f join files p on p.id = f.parent_id
 where f.kind='file' and f.status='active' and p.status <> 'active'
"""
    try:
        p = subprocess.run(
            ["docker", "exec", "-i", "teldrive-postgres", "psql", "-U", "teldrive",
             "-d", "teldrive", "-At", "-f", "-"],
            input=sql, capture_output=True, text=True, timeout=180)
        if p.returncode != 0:
            return set(), "psql rc=%s" % p.returncode
        return set(x.strip() for x in p.stdout.splitlines() if x.strip()), ""
    except Exception as e:                                     # noqa: BLE001
        return set(), str(e)[:80]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-write", action="store_true")
    a = ap.parse_args()

    del A8_ALIVE[:]
    bad, landed = collect()
    anom, aerr = parts_anomalies()
    if anom:
        bad["A8_parts_span"] = anom
    a9, a9err = name_is_filename()
    if a9:
        bad["A9_name_is_filename"] = a9
    a10, a10err = orphan_parent_files()
    if a10:
        bad["A10_orphan_parent"] = a10
    old, meta = load_base()
    out = ["=== 不变量日检 %s ===" % datetime.datetime.now().strftime("%Y-%m-%d %H:%M")]

    new_total = 0
    detail = []
    sent_ok = True
    for k in sorted(bad):
        cur = bad[k]
        prev = old.get(k, set())
        new = cur - prev
        gone = prev - cur
        out.append("  %-14s 现有 %5d  新增 %4d  已修 %4d" % (k, len(cur), len(new), len(gone)))
        if new:
            new_total += len(new)
            for rel in sorted(new, key=lambda r: -landed.get(r, 0))[:5]:
                ts = landed.get(rel, 0)
                when = datetime.datetime.fromtimestamp(ts).strftime("%m-%d %H:%M") if ts else "未知"
                line = "      ↑ %s  %s" % (when, rel[-96:])
                out.append(line)
                detail.append("%s %s" % (k, line.strip()))

    if A2_SPLIT:
        _of = A2_SPLIT.get("open_files", A2_SPLIT.get("open", 0))
        _lf, _tot = A2_SPLIT.get("legacy", 0), A2_SPLIT.get("files", 0)
        out.append("  A2 拆解：待修 %d 集（%d 文件行，本集最好的 4K 也不达标）"
                   " + 已修仍留旧副本 %d 份 = %d 文件行（A2 现有 %d）"
                   % (A2_SPLIT.get("open", 0), _of, _lf, _of + _lf, _tot))
        if _of + _lf != _tot:
            # E598：两半与 A2 必须是同一批文件；对不上就是口径又分叉了，必须显式喊。
            out.append("  ⚠ A2 拆解口径不一致：%d + %d ≠ %d（差 %+d）——"
                       " 拆解与 A2 用的不是同一批文件" % (_of, _lf, _tot, _tot - _of - _lf))
    if new_total:
        msg = ("脏数据新增 %d 条，明细见 %s（各检查项已列出落地时间）"
               % (new_total, LOG_REL))
        out.append("  !! %s" % msg)
        try:
            import alert
            alert.alert("P1", "入库不变量", msg, {"new": new_total,
                                                "classes": {k: len(v) for k, v in bad.items()},
                                                "a2_split": dict(A2_SPLIT),
                                                "detail": detail[:20]})
        except Exception as e:                                 # noqa: BLE001
            sent_ok = False
            out.append("  (告警发送失败: %s)" % str(e)[:80])
    else:
        out.append("  没有新增违例（存量在按计划清理）")
    if A8_ALIVE:
        out.append("  A8 跨度/重号可疑但 read_verify 已实证可读（不计脏数据）: %d 条" % len(A8_ALIVE))
        out.extend(A8_ALIVE[:5])
    if aerr:
        out.append("  ⚠ A8_parts_span 没查成（%s）—— 不是「没有」，是没查" % aerr)
    if a9err:
        out.append("  ⚠ A9_name_is_filename 没查成（%s）—— 不是「没有」，是没查" % a9err)
    if a10err:
        out.append("  ⚠ A10_orphan_parent 没查成（%s）—— 不是「没有」，是没查" % a10err)

    if not a.no_write:
        # 2026-12-09（B10）：告警**没送达**时不许把这批新增吸收进基线。
        # 原来无条件 `payload = 当前集合` —— 05:08 那轮 alert 哑报后 140 条被并进基线，
        # 之后每天算差集都是 0，永久静默。现在的语义：
        #   送达成功 → 吸收（明天只报新出现的）
        #   送达失败 → 只保留「上一轮已知且现在仍在」的键，新增留到下一轮继续报
        payload: dict = {}
        if new_total and not sent_ok:
            payload = {k: sorted(old.get(k, set()) & v) for k, v in bad.items()}
            out.append("  告警未送达 → 基线不吸收 %d 条新增，下一轮继续报" % new_total)
        else:
            payload = {k: sorted(v) for k, v in bad.items()}
        payload["_meta"] = {"at": datetime.datetime.now().isoformat(timespec="seconds"),
                            "total": {k: len(v) for k, v in bad.items()},
                            "alert_sent": bool(new_total == 0 or sent_ok)}
        os.makedirs(os.path.dirname(BASE), exist_ok=True)
        json.dump(payload, open(BASE, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
        out.append("  基线已更新 → %s" % BASE)
    emit(out)
    return 0


if __name__ == "__main__":
    sys.exit(main())

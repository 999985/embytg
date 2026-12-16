#!/usr/bin/env python3
"""relabel_quality.py —— 修正「文件名画质高报」的存量（标 2160p 实为 1080p 等）。

为什么要做：文件名里的画质档位是给人看的，客户端和用户都按它判断「这是不是 4K」。
实测 2442 条高报（大量剧集整季标 2160p 实际全是 1080p），属于假 4K 的另一种形态：
不是码率不够，而是名字说谎。

判定一律用台账里的真实 width/height（`resource_state`），不看名字——名字正是被纠正的对象。
改名走唯一出口 `retitle_tmdb.py`（它负责 teldrive 行、state_key、侧车 NFO、送扫），
本脚本只负责挑对象、算新名字、控节奏。

用法：
    python3 relabel_quality.py --limit 20 --dry-run
    python3 relabel_quality.py --limit 200 --apply
"""
import argparse
import json
import os
import re
import sqlite3
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(HERE, "tg.db")
RETITLE = os.path.join(HERE, "retitle_tmdb.py")
LOG = os.path.join(HERE, "logs", "relabel_quality.log")
PROD_LOG = LOG                     # 生产默认路径（E675 测试进程守卫比较用）
LOG_ENV = "TG_RELABEL_QUALITY_LOG"          # 用例/排查把日志指到临时文件
RANK = {"2160p": 4, "1440p": 3, "1080p": 2, "720p": 1, "SD": 0}
NAME_RE = re.compile(r"-\s*(2160p|1440p|1080p|720p|SD)(?=[.\s]|$)")


def log(msg):
    line = "%s %s" % (time.strftime("%Y-%m-%d %H:%M:%S"), msg)
    print(line)
    p = os.environ.get(LOG_ENV) or LOG
    # E675（2026-12-16）：测试进程不许写生产 relabel_quality。
    # 现场：unittest 进程 import 本模块直接 log() → 每跑一遍就往生产日志追加一行
    # （本轮探针实测 4 个模块各 +36B）。口径同 E658/E655：解析结果是**生产默认路径**
    # 且 quality_gate.in_test_process() → 拒写并在 stderr 说明；
    # env/属性 显式指到临时文件的用例照常写（E505 依赖这点）。
    if p == PROD_LOG:
        try:
            import quality_gate as _QG
            if _QG.in_test_process():
                sys.stderr.write(
                    "relabel_quality: 测试进程拒绝写生产日志 %s（%s 未设置；"
                    "用例请把 %s 指到临时文件）\n" % (p, LOG_ENV, LOG_ENV))
                return
        except Exception:                                  # noqa: BLE001
            pass                                           # 守卫故障不改记账行为
    # 2026-12-12：stdout 已是这份日志时不要写第二遍（单元 StandardOutput=append 同一路径），
    # 判据同 stall_watch.py；实测同秒重复行见 test_e505_log_double_write.py。
    try:
        if os.stat(p).st_ino == os.fstat(sys.stdout.fileno()).st_ino:
            return
    except Exception:                                      # noqa: BLE001
        pass
    try:
        with open(p, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:                                          # noqa: BLE001
        pass


def tier_of(w, h):
    """画质档位 —— 与入库命名唯一口径 gha_finish.quality_from_dims 一致。

    2026-12-09（E444）：原来是三档宽度优先（w>=1700→1080p），与入库命名
    （五档、高度也参与）不一致：1720x720 在这里被当成 1080p，relabel 永远
    不修它；而 output_quality 用入库口径判「名实不符」→ daily_ops 恒红一条。
    改名脚本和判据必须同一把尺子，否则「该修的永远不修、判据天天报警」。
    """
    import rename_by_measure as _RMB
    t = _RMB.tier(w, h)
    return "SD" if str(t).lower() == "sd" else t


def _vfs_refresh(reldir):
    """改名后让 teldrive 的 VFS 立刻看到新名字（否则挂载点还是旧名，契约 C1 会掉）。

    E434（2026-12-09）：原来只发 `vfs/refresh`，而且 `recursive` 传的是 bool ——
    实测 rclone 对 bool 直接 500，响应还被吞掉，于是改名后挂载点一直显示旧名；
    Emby 依据旧名入库，契约 C1 立刻报「仅Emby / 缺Emby」各 N 条（乔家的儿女 10 对）。
    正确顺序与参数：先 `vfs/forget` 丢掉整棵目录缓存，再
    `vfs/refresh`（recursive 必须传字符串 "true"），失败要能看见。
    """
    body = json.dumps({"dir": reldir})
    try:
        subprocess.run(["curl", "-sS", "-X", "POST", "http://127.0.0.1:5572/vfs/forget",
                        "-H", "Content-Type: application/json", "-d", body],
                       capture_output=True, timeout=60)
        r = subprocess.run(["curl", "-sS", "-X", "POST", "http://127.0.0.1:5572/vfs/refresh",
                            "-H", "Content-Type: application/json",
                            "-d", json.dumps({"dir": reldir, "recursive": "true"})],
                           capture_output=True, text=True, timeout=120)
        if r.returncode != 0 or '"OK"' not in (r.stdout or ""):
            print("  ⚠ vfs refresh 未确认: %s" % ((r.stdout or r.stderr or "")[:120],))
    except Exception as e:                                      # noqa: BLE001
        print("  ⚠ vfs refresh 异常: %s" % str(e)[:100])


FLOOR_BY_TIER = {"2160p": 2.0, "1080p": 0.8, "720p": 0.4, "SD": 0.4}


def low_after_relabel(size, dur, real):
    """高报改成真实档位后，是否掉到该档位的兜底线以下。

    返回 mbps（低于线）或 None（达标/无数据）。纯函数，便于回归测试。

    2026-12-09（E444）：高报 2160p 的文件改成真实的 1080p 名字后，daily_ops 的
    「新入库质量」按**文件名档位**取兜底线（1080p→0.8Mbps）。实测圆桌派 S08
    的 0.68–0.77Mbps 文件改名后立刻变成「低于兜底·漏网」——它既不是新下载，
    也没人记兜底账（准入时按 2160p 档 2.0 线拒了，是改档后才掉下来的）。
    漏网判据本意是抓「闸门被绕过」，改名造成的掉档必须在这里记账。
    """
    try:
        size, dur = int(size or 0), float(dur or 0)
    except (TypeError, ValueError):
        return None
    if size <= 0 or dur <= 0:
        return None
    mbps = size * 8 / dur / 1e6
    floor = FLOOR_BY_TIER.get(real)
    if floor is None or mbps >= floor:
        return None
    return round(mbps, 2)


def _account_if_low(new_rel, real):
    """改名成功后，若掉到新档位兜底线以下 → 写 quality_fallback 兜底账。

    账键与 daily_ops/output_quality 一致（series, season, ep），走 quality_gate
    唯一出口；写账失败只记日志，不影响改名结果。
    """
    try:
        con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
        try:
            row = con.execute(
                "select size, dur_sec from resource_state where rel=?",
                (new_rel,)).fetchone()
        finally:
            con.close()
        if not row:
            return
        mbps = low_after_relabel(row[0], row[1], real)
        if mbps is None:
            return
        # 只有真的掉档才付 import 代价（daily_ops 很重，50 次/批不加这条会拖慢 drain）
        import quality_gate as QG
        import daily_ops as D
        series, season, ep = D.episode_key_of(new_rel)
        QG.log_fallback("relabel", {
            "series": series, "season": season, "ep": ep,
            "rel": new_rel, "label": real, "mbps": mbps,
            "reason": "below_admit_line_after_relabel"})
        log("   ↳ 掉档记账：%s %s %.2fMbps < %.1f（兜底账已写）"
            % (series, real, mbps, FLOOR_BY_TIER[real]))
    except Exception as e:                                     # noqa: BLE001
        log("   ! 掉档记账失败（不影响改名）：%s" % str(e)[:80])


def _err_tail(text, width=200):
    """失败原因要留住那句异常，而不是最后 120 个字符。

    2026-12-09（E435）：04:21/04:22 两条失败在日志里只剩
    `.rel))                  ^^^^^^^^^^^^^^^ sqlite3.OperationalError: database is locked`，
    前面「哪一句 SQL、哪个调用点」全被截掉了，复盘只能重跑。
    """
    lines = [ln.rstrip() for ln in text.splitlines() if ln.strip()]
    for ln in reversed(lines):
        if "Error" in ln or "错误" in ln or "失败" in ln:
            return ln.strip()[:width]
    return (lines[-1].strip()[:width] if lines else "")


def _collapse_quality(rel, real, ms):
    """把「连着排的一串画质标记」压成一个正确的 ` - <real>`。

    2026-12-09（10:20 巡检）：`心动的信号 S00E365 - 1080p - 2160p.mp4` 这类
    双重后缀是历次改名的残留，旧代码只看 `NAME_RE.search`（**第一个**标记=1080p），
    于是 named==real 被当成「没有高报」永远跳过，文件名里的 2160p 一直说谎，
    daily_ops 的「落地画质与实测一致 / 新入库质量」因此长期假红（6 条）。
    判据改成**最后一个标记才算标签**，并把与它首尾相连的整串标记收成一个，
    避免改成 `… - 1080p - 1080p.mp4` 这种新的脏名字。
    """
    i = len(ms) - 1
    start = ms[i].start()
    while i > 0:
        # 两个标记之间只允许空白（`… - 1080p - 2160p` 里第二段的 "-" 属于它自己的
        # match.start()，此处的 between 只有一个空格），否则那是标题里的字，不能吞。
        between = rel[ms[i - 1].end(1):ms[i].start()]
        if not re.fullmatch(r"\s*-?\s*", between):
            break
        i -= 1
        start = ms[i].start()
    return rel[:start].rstrip() + " - " + real + rel[ms[-1].end(1):]


def targets(limit):
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=30)
    rows = con.execute(
        "select rel, coalesce(width,0), coalesce(height,0) from resource_state "
        "where coalesce(width,0) > 0 and rel like '%-%'"
    ).fetchall()
    con.close()
    out = []
    for rel, w, h in rows:
        ms = list(NAME_RE.finditer(rel))
        if not ms:
            continue
        # 标签 = 文件名里**最后**一个画质标记（文件名约定 `<标题> - <画质>.ext`）
        named, real = ms[-1].group(1), tier_of(w, h)
        if RANK[named] <= RANK[real]:
            continue                       # 只修高报，低报不动（改名不改内容）
        new_rel = _collapse_quality(rel, real, ms)
        out.append({"rel": rel, "new_rel": new_rel, "named": named, "real": real})
    out.sort(key=lambda x: RANK[x["named"]] - RANK[x["real"]], reverse=True)
    return out[:limit], len(out)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=50)
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()

    todo, total = targets(a.limit)
    log("=== 高报待修 %d 条（本轮取 %d）===" % (total, len(todo)))
    ok = fail = 0
    for i, x in enumerate(todo, 1):
        log("[%d/%d] %s  标%s→实%s" % (i, len(todo), x["rel"].split("/")[-1][:56],
                                      x["named"], x["real"]))
        if not a.apply:
            continue
        env = dict(os.environ, RETITLE_KEEP_RUNNING="1")
        r = subprocess.run(
            [sys.executable, RETITLE, "--rel", x["rel"],
             "--new-name", x["new_rel"].split("/")[-1], "--apply"],
            capture_output=True, text=True, timeout=900, env=env)
        _vfs_refresh(os.path.dirname(x["new_rel"]))
        # 旧路径 Emby 条目删除 + 新路径送扫已由唯一出口 retitle_tmdb 负责（E437）：
        # 以前在这里再写一遍，等于两个入口；retitle 失败时它会自己报错。
        tail = (r.stdout or "").strip().splitlines()[-3:]
        ledger_miss = r.returncode == 0 and "rel 更新 0 行" in (r.stdout or "")
        if ledger_miss:
            # 2026-12-09（E437）：改名成功但台账没跟上 = 磁盘与台账分裂，
            # 必须算失败（以前只留一行 ! 日志，仍计成功 → 永远清零不掉）。
            log("   ✗ 台账没命中（rel 更新 0 行）：磁盘已改名而台账没跟上，C1 会报差异")
            fail += 1
        elif r.returncode == 0 and "登记" in (r.stdout or ""):
            ok += 1
            log("   ✓ %s" % " / ".join(t.strip() for t in tail)[:100])
            _account_if_low(x["new_rel"], x["real"])
        else:
            fail += 1
            log("   ✗ rc=%s %s" % (r.returncode, _err_tail(r.stderr or r.stdout or "")))
    log("=== 结束：成功 %d / 失败 %d / 本轮 %d / 待修总量 %d ===" % (ok, fail, len(todo), total))
    return 0 if fail == 0 else 1


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""dedupe_episodes.py —— 为同集重复文件生成待复核记录，保留所有原件。

口径（2026-12-12 指挥官，E513，与 C6 统一成一份判据）：
    **合法多版本不删**，只收「真重复」。判据不在这里写第二份，直接调
    `invariant_audit.classify_identity_group`（C6/A7 用的同一函数）：
      · 同目录、画质档互不相同（洗版/升级后的旧低画质 + 新高画质）→ version
      · 同目录、同档但文件名带 ` HQ` 且码率 ≥1.3×（假 4K 换真 4K）→ version
      · 同目录、同档但**降级侧**文件名带 ` 低码`/` 旧` 且另一份码率 ≥1.3×
        （同路径换字节车道：HQ 写回原文件名、旧片改名；B1 第六问）→ version
      · 其余（同档同码率两份、同 Path、档位不可知）→ dup
    以前这里「同集多文件一律删」，与 C6 的「合法并存」判据相反（E506 同型：
    同一个事实两份判据）。结果 22:29 一集刚验完的 HQ 并存，被本脚本 30 分钟后
    收掉 —— 用户口径「高画质并存、客户端默认高画质」在生产里从未成立过。

选留规则与 best_pick 一致：分辨率档 > 编解码(HEVC/AV1 优先) > 码率。
--apply 只写隔离清单，不更改媒体或台账。

用法：
    python3 dedupe_episodes.py --dry-run            # 只报告
    python3 dedupe_episodes.py --limit 20 --apply   # 先处理 20 组验证
    python3 dedupe_episodes.py --apply              # 全量
"""
import argparse
import collections
import glob
import json
import os
import re
import sqlite3
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
DB = os.path.join(HERE, "tg.db")
sys.path.insert(0, HERE)
import best_pick as BP                                        # noqa: E402
import invariant_audit as IA                                  # noqa: E402  C6 同一判据
import quality_gate as QG                                     # noqa: E402


# 「合法多版本保留」清单每 30 分钟全量重印一遍（实测 781 轮 / 16,640 行，占
# dedupe_episodes.log 97%；20 万集时合法并存的组线性增长，每轮打印 O(N) 行）。
# 2026-12-16 E657：按「与上轮相比新出现的合法组」打印一次，状态落
# cache/dedupe_legal_seen.json（原子替换、按本轮结果剪枝，组不再合法就被移出）；
# 汇总行与「处理 N 组」行照旧每轮打印。DEDUPE_PRINT_ALL=1 回旧行为。
LEGAL_SEEN = os.path.join(HERE, "cache", "dedupe_legal_seen.json")
LEGAL_SEEN_ENV = "EMBYTG_DEDUPE_LEGAL_SEEN"
_LEGAL_FALSE = ("", "0", "false", "False", "no", "off")


def legal_seen_path():
    """状态文件出口：默认 cache/dedupe_legal_seen.json，env 可覆盖。

    E655 同族守卫（实测 06:27 一个只关假 DB 的用例跑 main() 就把生产状态写成
    {"episode": []}）：测试进程不设 env 时 save 拒绝写，只走 stderr 一行。
    """
    return os.environ.get(LEGAL_SEEN_ENV) or LEGAL_SEEN


def print_all_legal():
    return os.environ.get("DEDUPE_PRINT_ALL", "") not in _LEGAL_FALSE


def _legal_id(kind, key):
    return json.dumps([kind, key], ensure_ascii=False, sort_keys=True, default=str)


def load_legal_seen():
    try:
        with open(legal_seen_path(), encoding="utf-8") as f:
            d = json.load(f)
    except Exception:                                          # noqa: BLE001
        return {}
    return d if isinstance(d, dict) else {}


def save_legal_seen(seen):
    p = legal_seen_path()
    if not os.environ.get(LEGAL_SEEN_ENV) and QG.in_test_process():
        sys.stderr.write("dedupe_episodes: 测试进程拒绝写生产状态 %s（请把 %s 指到临时文件）\n"
                         % (p, LEGAL_SEEN_ENV))
        return
    os.makedirs(os.path.dirname(p), exist_ok=True)
    tmp = p + ".tmp.%d" % os.getpid()
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(seen, f, ensure_ascii=False, sort_keys=True)
    os.replace(tmp, p)


def new_legal_keys(kind, legal, seen, all_legal=None):
    """返回 (new_keys, cur_ids, suppressed)。

    new_keys  = 上轮清单里没有的合法组（按 key 排好序）；首跑/状态缺失 = 全部。
    cur_ids   = 本轮仍合法的 id 列表（写回状态时按它剪枝，消失的组不留）。
    suppressed= 与上轮相同、本轮不重复打印的组数。
    """
    if all_legal is None:
        all_legal = print_all_legal()
    prev = set()
    if not all_legal:
        prev = set(seen.get(kind) or [])
    cur = {}
    for k in legal:
        cur[_legal_id(kind, k)] = k
    new_keys = [k for kid, k in cur.items() if kid not in prev]
    new_keys.sort()
    return new_keys, sorted(cur), len(cur) - len(new_keys)


def load():
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=25)
    rows = con.execute("select rel, size, dur_sec, width, height, vcodec, landed_at from resource_state "
                       "where kind='episode' and rel like 'TV/%' and rel like '%.mp4' "
                       "or kind='episode' and rel like 'TV/%' and rel like '%.mkv'").fetchall()
    con.close()
    groups = collections.defaultdict(list)
    for rel, size, dur, w, h, vc, la in rows:
        m = re.search(r"^(.*)/Season (\d+)/.*S\d+E(\d+)", rel)
        if not m:
            continue
        groups[(m.group(1), int(m.group(2)), int(m.group(3)))].append(
            {"rel": rel, "size": size or 0, "duration": dur or 0,
             "width": w or 0, "height": h or 0, "vcodec": vc or "",
             "landed_at": la or 0})
    return groups


# 活跃 claim 里的 (tmdb, season, ep) 一律不碰：gha_finish 的洗版流程是
# 「先落地新文件 → 再改名旧文件 → 再删」，中间有几分钟两份文件同时在台账里。
# 定时 dedupe 若撞进这个窗口，会把 job 正要改名的 old_rel 删掉 → 洗版失败重下。
DONE_STATUS = {"done", "failed", "cancelled", "canceled", "expired", "abandoned", "success"}


def active_keys():
    keys = set()
    for f in glob.glob(os.path.join(HERE, ".gha_claims", "*.json")):
        try:
            d = json.load(open(f, encoding="utf-8"))
        except Exception:                                    # noqa: BLE001
            continue
        if str(d.get("status") or "").lower() in DONE_STATUS:
            continue
        try:
            keys.add((int(d.get("tmdb") or 0), int(d.get("season") or 0),
                      int(d.get("ep") or 0)))
        except (TypeError, ValueError):
            continue
    return keys


def tmdb_of(dir_path):
    m = re.search(r"\{tmdb=(\d+)\}", dir_path)
    return int(m.group(1)) if m else 0


def unprobed(items):
    """组内「宽高/时长未知」的成员（Emby 尚未探测 / 台账探测欠账）。

    E579（2026-12-13）：刚登记的文件在 Emby 里先建条目、后填 MediaStreams。
    `classify_identity_group` 对宽高为 0 的一律判 dup（判据侧是对的：不可知不放行），
    但**删**这一侧不能拿「不可知」当「重复」—— 换字节/并存通道落地的高画质那份，
    如果 dedupe 在探测填好之前跑，就会把刚并存的 HQ 删掉（本轮实测：
    武动乾坤 S01E05 归位后 30 分钟内 dry-run 就列出「删: - 2160p HQ.mp4/1150MB」）。
    M57：不知道不判死。返回该组的未探测 rel 列表（空 = 可继续按判据处理）。
    """
    return [i["rel"] for i in items
            if not (i.get("width") or 0) or not (i.get("height") or 0)
            or not (i.get("duration") or 0)]


def label_of(it):
    return QG.tier_canon(it.get("width"), it.get("height"))


def quarantine(kind, items, keep):
    directory = os.path.join(HERE, 'logs')
    os.makedirs(directory, exist_ok=True)
    db = sqlite3.connect(os.path.join(directory, 'dedupe_review.sqlite'), timeout=5)
    try:
        with db:
            db.execute('CREATE TABLE IF NOT EXISTS pending (kind TEXT, snapshot TEXT, preferred TEXT, '
                       'first_seen INTEGER, PRIMARY KEY(kind, snapshot))')
            snapshot = json.dumps(sorted(items, key=lambda item: item['rel']), sort_keys=True, ensure_ascii=False)
            db.execute('INSERT OR IGNORE INTO pending VALUES(?,?,?,?)', (kind, snapshot, keep, int(time.time())))
    finally:
        db.close()


def safe_pair(items):
    if len(items) != 2 or unprobed(items) or any((item.get('size') or 0) <= 0 for item in items):
        return None
    if len({item['rel'] for item in items}) != 2:
        return None
    if len({os.path.dirname(item['rel']) for item in items}) != 1:
        return None
    return True


def main():
    ap = argparse.ArgumentParser()
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument("--apply", action="store_true")
    mode.add_argument("--dry-run", action="store_true")
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--min-age-min", type=int, default=30,
                    help="组内任一文件落地不足 N 分钟则跳过（默认 30，防撞正在收尾的 job）")
    a = ap.parse_args()
    print("== %s dedupe_episodes %s min_age=%d" % (
        time.strftime("%Y-%m-%d %H:%M:%S"), "--apply" if a.apply else "--dry-run", a.min_age_min))

    groups = load()
    multi = {k: v for k, v in groups.items() if len(v) > 1}
    # 口径统一（E513）：合法多版本（洗版后的高低画质并存、假 4K→真 4K 的
    # `… HQ` 并存）由 C6 的同一判据认出，**不删**；只收真重复。
    # 判据跑在分组之后、选 best_pick 之前，且计数与判定用同一份结果 ——
    # 否则表头会继续报「可删 N 个」而一个都不删（口径两处，E506 同型）。
    def _cls(items):
        return IA.classify_identity_group(
            [(i["rel"], i["width"], i["height"], i["size"], i["duration"]) for i in items])

    legal = {k: v for k, v in multi.items() if _cls(v) == "version"}
    dups = {k: v for k, v in multi.items() if k not in legal}
    print("  同集多文件 %d 组（合法多版本 %d 组保留），旧口径可删 %d 个真重复，仅待复核"
          % (len(multi), len(legal), sum(len(items) - 1 for items in dups.values())))
    seen = load_legal_seen()
    new_keys, cur_ids, suppressed = new_legal_keys("episode", legal, seen)
    if a.apply:
        seen["episode"] = cur_ids
        save_legal_seen(seen)
    for key in new_keys:
        print("  保留 %-28s E%-3d：合法多版本 %d 份（C6 同判据，不删）%s"
              % (key[0].split("/")[-1][:28], key[2], len(legal[key]),
                 "".join(" [%s]" % os.path.basename(i["rel"])[-14:] for i in legal[key][:2])))
    if suppressed:
        print("  其余 %d 组合法多版本与上轮相同，不重复打印（DEDUPE_PRINT_ALL=1 可全列）"
              % suppressed)

    busy = active_keys()
    cutoff = time.time() - max(0, a.min_age_min) * 60
    done = 0
    for key in sorted(dups, key=lambda k: -len(dups[k])):
        if a.limit and done >= a.limit:
            break
        t = tmdb_of(key[0])
        if (t, key[1], key[2]) in busy:
            print("  跳过 %s E%d：有活跃 claim（洗版/补集进行中）"
                  % (key[0].split("/")[-1][:28], key[2]))
            continue
        items = dups[key]
        unk = unprobed(items)
        if unk:
            print("  跳过 %s E%d：组内 %d 份探测欠账（宽高/时长未知，不判重复）"
                  % (key[0].split("/")[-1][:28], key[2], len(unk)))
            continue
        if cutoff and any((i["landed_at"] or 0) > cutoff for i in items):
            print("  跳过 %s E%d：组内有 %.0f 分钟内落地的文件"
                  % (key[0].split("/")[-1][:28], key[2], a.min_age_min))
            continue
        view = [dict(item, label=label_of(item)) for item in items]
        ranked = BP.rank_candidates(view) if safe_pair(items) else []
        if not ranked:
            if a.apply:
                quarantine('episode', items, None)
            print("  %s E%d：无法安全选出唯一保留路径，整组待复核" % (key[0].split("/")[-1][:24], key[2]))
            done += 1
            continue
        keep_rel = ranked[0]['rel']
        kill = [i["rel"] for i in items if i["rel"] != keep_rel]
        print("  %-28s E%-3d 建议留 %s，待复核 %d 个（%s）"
              % (key[0].split("/")[-1][:28], key[2],
                 os.path.basename(keep_rel)[-18:], len(kill),
                 ", ".join("%s/%.0fMB" % (os.path.basename(k)[-14:], next(i["size"] for i in items if i["rel"] == k) / 1e6)
                           for k in kill[:3])))
        if a.apply:
            quarantine('episode', items, keep_rel)
        done += 1
    print("  处理 %d 组%s" % (done, "" if a.apply else "（dry-run）"))
    return 0


if __name__ == "__main__":
    sys.exit(main())

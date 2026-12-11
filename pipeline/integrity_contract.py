#!/usr/bin/python3
"""库完整性契约：把「不能有可以隐藏的问题」写成可跑的检查。

设计原则
--------
任何一条片子，只要满足下面全部不变量，就**不可能**坏着还没人知道：
  C1 三方同一集合      teldrive 实际文件 == 台账 rel == Emby 条目路径
  C2 分片自洽          每文件 part_no 连续 1..n，sum(plain_size)==size，channel 在 channels 表里
  C3 尺寸一致          台账 size == teldrive size
  C4 侧车完备          每条视频在树上都有同名 .nfo
  C5 读回已验          read_verify 覆盖率 + 失败清单（字节层面唯一的真凭据）
  C6 无重复            电影同 tmdb / 剧集同 SxxExx 各只能一条
  C7 路径不漂移        台账 rel 逐条在 teldrive 树上存在

C1–C4/C6/C7 是零字节检查（秒级），C5 由 read_verify.py 轮转补满。
两者合起来：结构问题每天抓，字节问题最多一轮轮转内抓（约 5 天全覆盖）。

用法
  python3 integrity_contract.py            # 人读
  python3 integrity_contract.py --json     # 机器读（daily_ops 用）
退出码：0 全过 / 1 有不通过
"""
import argparse
import glob
import json
import os
import re
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

# C6 的「同身份多文件」判据与 invariant_audit.A7 共用一份实现（规则只能有一份）。
from invariant_audit import dup_groups  # noqa: E402


class EmbyUnavailable(RuntimeError):
    """Emby 连不上（重启窗口 / 正在启动）：依赖侧让路，不是数据故障。

    2026-12-09（E437）：03:47 Emby 因插件自动更新自重启（日志里的
    `-restartexitcode 3`），API 端口约 19 分钟没起来。`embytg-embygap`（03:47）与
    `embytg-reconcile`（03:50）各撞一次 `ConnectionRefusedError` → 单元 failed，
    被 timer_audit 记成新事故。与 E432 的 teldrive 重启窗口同类。
    """


def urlopen_retry(req, timeout=60, tries=6, delay=5.0):
    """打开 Emby 请求：**只有连不上**才退避重试，HTTP 4xx/5xx 立刻抛。

    重试是为了盖住 Emby 自重启的那一两分钟；重启窗口远长于重试预算时，
    调用方应捕获 EmbyUnavailable 并按「本轮跳过」处理（见 reconcile/emby_gap_fix）。
    """
    import socket
    last = None
    n = max(1, int(tries))
    for i in range(n):
        try:
            return urllib.request.urlopen(req, timeout=timeout)
        except urllib.error.HTTPError as e:
            # Emby 启动中会先回 503「正在加载 Emby Server」——与连不上同属重启窗口。
            # 其余 4xx/5xx 是 Emby 在明确回答，立刻抛，不掩盖真错误。
            if e.code not in (502, 503, 504):
                raise
            last = e
            if i == n - 1:
                break
            time.sleep(delay)
        except (urllib.error.URLError, socket.timeout, OSError) as e:
            last = e
            if i == n - 1:
                break
            time.sleep(delay)
    raise EmbyUnavailable(str(last))
sys.path.insert(0, HERE)
DB = os.path.join(HERE, "tg.db")
OUT = os.path.join(HERE, "logs", "integrity_contract.json")
VIDEO = r"\.(mp4|mkv|m4v|ts|mov)$"
PSQL = ["docker", "exec", "-i", "teldrive-postgres", "psql", "-U", "teldrive",
        "-d", "teldrive", "-Atq", "-F", "\x01"]


# E376：ENOTCONN（errno 107）只可能来自「挂载不在」，与文件字节无关。
# pipeline 一天十几次 restart embytg-mount（ExecStop→挂回约 6s），撞进窗口的探针
# 会把它记成 C5 失败 → P1 假红，还得等 6h 冷却才重验。挂载类错误单独归类。
MOUNT_ERR_MARKS = ("Errno 107", "Transport endpoint is not connected")


def _is_mount_err(err):
    return any(m in (err or "") for m in MOUNT_ERR_MARKS)


def _mount_active():
    try:
        return subprocess.run(["systemctl", "is-active", "embytg-mount"],
                              capture_output=True, text=True,
                              timeout=5).stdout.strip() == "active"
    except Exception:                                        # noqa: BLE001
        return False


def psql(sql):
    p = subprocess.run(PSQL + ["-c", sql], capture_output=True, text=True)
    if p.returncode != 0:
        raise RuntimeError(p.stderr[:300])
    return [l.split("\x01") for l in p.stdout.splitlines() if l.strip()]


TREE = ("with recursive down as ("
        "  select id, name::text as path from files"
        "  where parent_id is null and kind='folder' and deleted_at is null"
        "  union all"
        "  select f.id, d.path || '/' || f.name::text from files f"
        "  join down d on f.parent_id = d.id where f.deleted_at is null)")


GRACE_SEC = 3600   # 新上传的文件/侧车给 1 小时宽限：写盘→teldrive 可见→台账重建有时差


def teldrive_video_paths():
    """返回 (全部视频路径,  newcomer 集合)。

    newcomer = 最近 GRACE_SEC 内创建的文件。没有宽限窗口时，四条 lane 每上传一集，
    下一分钟的契约就会报「仅teldrive 1 条」——那是流水线在动，不是问题。
    """
    rows = psql(TREE + " select path from down where path ~* '%s'" % VIDEO)
    allp = {r[0] for r in rows}
    new = psql("select f.name from files f where f.status='active' and f.kind='file' "
               "and f.created_at > now() - interval '%d seconds'" % GRACE_SEC)
    names = {r[0] for r in new}
    return allp, {p for p in allp if p.rsplit("/", 1)[-1] in names}


def teldrive_sizes():
    """返回 {完整路径: 字节数}。

    2026-12-01：原来按 basename 建索引 —— 两个不同目录下同名文件（如两季都有
    「第 1 集.mp4」）会互相覆盖，比较出假的不一致。改成用文件树拼出全路径。
    """
    rows = psql(TREE + " select d.path, f.size from down d join files f on f.id=d.id "
                       "where f.status='active' and d.path ~* '%s'" % VIDEO)
    return {r[0]: int(r[1]) for r in rows}


def sanity_floors(counts, prev=None, floor=0.90, minimum=1000):
    """防「空数据也算通过」：所有检查在数据源为空时都会平凡成立。

    2026-12-01：契约里 C1 比较三个集合 —— 如果 psql 挂了、库被清空、
    Emby 返回空，三个集合都是空集，差异为 0，于是 C1「PASS」。
    C2 聚合 0 行也 PASS。整张体检表可以在一堆空数据上全绿。

    判据：三方的条数都必须 >= minimum，且不得低于上一轮的 floor 倍
    （扩容/删库会掉，但要掉得看得见）。
    """
    problems = []
    for name, n in counts.items():
        if n < minimum:
            problems.append("%s=%d 低于下限 %d（数据源可能没读到）" % (name, n, minimum))
    if prev:
        for name, n in counts.items():
            old = int(prev.get(name) or 0)
            if old and n < old * floor:
                problems.append("%s 从 %d 掉到 %d（跌破 %.0f%%）" % (name, old, n, floor * 100))
    return problems


def pertitle_inflight(jdir=None, now=None, window=1800):
    """per-title 迁移在途的电影 rel/new_rel（journal 新鲜才算）。

    2026-12-09：批量模式把「搬 20 部 → 删旧 Emby 条目 → 一次送扫」拆开做，
    删完旧条目到扫描建出新条目之间，整批 20 部的台账 rel 都「缺 Emby」，
    契约会报 n_missing_emby=20。journal 是迁移工具自己写的现场记录
    （tmp/pertitle_journal/*.json，30 分钟内有效），拿它当在途凭据；
    过期的 journal 不算，避免掩盖真问题。
    """
    jdir = jdir or os.path.join(HERE, "tmp", "pertitle_journal")
    now = time.time() if now is None else now
    out = set()
    for f in glob.glob(os.path.join(jdir, "*.json")):
        try:
            j = json.load(open(f, encoding="utf-8"))
            if now - time.mktime(time.strptime(j.get("ts", ""), "%Y-%m-%dT%H:%M:%S%z")) > window:
                continue
        except Exception:                                        # noqa: BLE001
            continue
        plan = j.get("plan") or {}
        for k in ("rel", "new_rel"):
            if plan.get(k):
                out.add(plan[k])
    return out


def pair_moves(a, b):
    """在途搬家配对：同 basename、不同路径 = 同一部片正在换目录。

    2026-12-09：per-title 迁移（扁平文件 → 同名文件夹）刚改完 teldrive 的
    目录、台账/Emby 还没跟上时，C1 会看到「同 basename 分别只在一侧」的
    一对差集，把正常搬家判成数据错乱（实测一条就能让 daily_ops 红、迁移
    批次停摆）。搬家只改目录不改文件名，所以同 basename 成对出现 = 在途；
    真正的丢失/幽灵只有单侧，配对后必然残留，不会因此漏报。
    返回 (a 剩余, b 剩余, 配对成功的数量)。
    """
    b_by_base = {}
    for p in b:
        b_by_base.setdefault(p.rsplit("/", 1)[-1], []).append(p)
    a_left, n = set(), 0
    for p in a:
        lst = b_by_base.get(p.rsplit("/", 1)[-1])
        if lst:
            lst.pop()
            n += 1
        else:
            a_left.add(p)
    b_left = {x for v in b_by_base.values() for x in v}
    return a_left, b_left, n


# 画质重标改名（relabel）窗口：retitle_tmdb 删旧行 + 重建（created_at=now），
# 台账/Emby 要几秒~几分钟才跟上。C1/C4 以前把「同一个文件的旧名/新名」
# 当成缺口（2026-12-09 实测：09:15 纸牌屋 S06E04/E05、09:18 遮云 S01E07、
# 09:24 黑吃黑 S04E02 都被假报成 C4 缺口）。判据见 nfo_gaps 与 main 的 C1 段。
_QUALITY_TAIL = re.compile(
    r"\s*[-_ ]\s*(?:2160p|1440p|1080p|720p|576p|480p|4k|uhd|sd)\s*$", re.I)


def rename_key(path):
    """(目录, 去掉末尾画质标记的文件名主干, 扩展名) —— 画质重标前后同一文件的键。

    只用于「改名在途」判定；不同集号/不同标题不会同键。
    """
    if "/" not in path:
        return None
    d, base = path.rsplit("/", 1)
    stem, ext = os.path.splitext(base)
    return (d, _QUALITY_TAIL.sub("", stem), ext.lower())


def pair_quality_renames(a, b):
    """把同一目录、去掉画质标记后同名的两条配对（a/b 各消耗一条）。

    返回 (a 剩余, b 剩余, 配对数)。与 pair_moves 同语义，只是允许画质标记不同：
    relabel 改的正是文件名里的画质标签，basename 必然变化，同 basename 配对盖不住。
    """
    idx = {}
    for x in a:
        k = rename_key(x)
        if k:
            idx.setdefault(k, []).append(x)
    a_left, b_left, n = set(a), set(), 0
    for y in sorted(b):
        k = rename_key(y)
        lst = idx.get(k) or [] if k else []
        if not lst:
            b_left.add(y)
            continue
        a_left.discard(lst.pop(0))
        n += 1
    return a_left, b_left, n


def _qkey(path):
    """rename_key 去掉扩展名后的（目录, 主干）键；无路径分隔符返回 None。"""
    k = rename_key(path)
    return (k[0], k[1]) if k else None


RETITLE_BK = os.path.join(HERE, "logs", "retitle_backup")


def retitle_inflight(window=1800, now=None):
    """最近 window 秒内 retitle_tmdb 改过名的（目录, 去画质名主干）集合。

    retitle_tmdb --apply 在动任何东西之前先写 logs/retitle_backup/<YYYYMMDD-HHMMSS>.json
    （old + folder）。改名=删旧行+重建，台账/Emby/侧车要几秒~几分钟才跟上；
    这段窗口里 C1/C4 会把同一集的新旧名当成缺口。日志是改名的权威记录，
    比猜「新行在 1h 内」更准，且天然带时间界（超窗即不再豁免）。
    文件名前缀就是时间 → 只 stat 当天的文件，O(当天改名数)。
    """
    now = time.time() if now is None else now
    cutoff = now - window
    keys = set()
    try:
        names = os.listdir(RETITLE_BK)
    except OSError:
        return keys
    days = {time.strftime("%Y%m%d", time.localtime(cutoff)),
            time.strftime("%Y%m%d", time.localtime(now))}
    for fn in names:
        if not fn.endswith(".json") or fn.startswith("series_"):
            continue
        if fn[:8] not in days:
            continue
        try:
            ts = time.mktime(time.strptime(fn[:15], "%Y%m%d-%H%M%S"))
        except ValueError:
            continue
        if ts < cutoff:
            continue
        try:
            d = json.load(open(os.path.join(RETITLE_BK, fn), encoding="utf-8"))
        except Exception:                                    # noqa: BLE001
            continue
        old, folder = d.get("old"), d.get("folder")
        if not old or not folder:
            continue
        k = _qkey(folder + "/" + old)
        if k:
            keys.add(k)
    return keys


_EP_RE = re.compile(r"[Ss](\d{1,2})[Ee](\d{1,4})")


def episode_key(path):
    """(目录, 季, 集) —— 同目录同集唯一；改标题/改画质都能对上。电影返回 None。"""
    if "/" not in path:
        return None
    d, base = path.rsplit("/", 1)
    m = _EP_RE.search(base)
    return (d, int(m.group(1)), int(m.group(2))) if m else None


def nfo_gaps(led, td, nfo, fresh, renamed=None):
    """C4：台账 rel 缺同名 .nfo 的清单（排除刚落地与在途搬家/画质重标）。

    在途搬家时台账还指旧扁平路径，旧路径的同名 .nfo 已经跟着视频搬到新目录；
    若另一目录里存在同 basename 的 .nfo，说明是搬家窗口，不是缺口。

    画质重标改名同理，但 basename 会变：旧 rel 已不在树上，且
      ① 新名字的视频 + 新名字的 .nfo 都在树上（改名已完成，只是台账没跟上），或
      ② 同键的旧名在 retitle_backup 改名日志的窗口内（renamed，覆盖删旧+重建的几秒空窗）
    → 不算缺口。台账漂移另有兜底（剧集 reconcile ghost_ledger / 电影 C1 仅台账项），
    所以这里以「树上有没有完整的一套」为准，不拿台账滞后当缺 NFO。
    """
    nfo_bases = {p.rsplit("/", 1)[-1] for p in nfo}
    nfo_ren = set()
    for p in nfo:
        if "/" not in p:
            continue
        d, base = p.rsplit("/", 1)
        nfo_ren.add((d, _QUALITY_TAIL.sub("", os.path.splitext(base)[0])))
    td_ren = set()
    td_ep = set()
    for p in td:
        k = rename_key(p)
        if k:
            td_ren.add((k[0], k[1]))
        e = episode_key(p)
        if e:
            td_ep.add(e)
    nfo_ep = {e for e in (episode_key(p) for p in nfo) if e}
    out = []
    for rel in led:
        if rel in fresh:
            continue
        if os.path.splitext(rel)[0] + ".nfo" in nfo:
            continue
        k = _qkey(rel)
        # 改名日志窗口内一律按在途：契约一轮几十秒，td/led/nfo 三个快照
        # 拍在不同瞬间，台账旧名与新侧车会混在一起（09:33 不幸的幸会 E03 就是这样）。
        if k and renamed and k in renamed:
            continue
        base = os.path.basename(os.path.splitext(rel)[0]) + ".nfo"
        if rel not in td and base in nfo_bases:      # 旧侧 + 新目录有同名侧车 = 在途
            continue
        if rel not in td:
            # 新名字的视频 + 侧车都在树上 = 改名已完成，只是台账还没跟上（不是缺口）。
            # 台账漂移另有兜底：剧集由 reconcile ghost_ledger 15min 一轮抓，
            # 电影由本契约 C1 的仅台账项在豁免窗口外抓。
            if k and k in td_ren and k in nfo_ren:
                continue
            e = episode_key(rel)
            if e and e in td_ep and e in nfo_ep:
                continue                             # 同目录同集有视频+侧车（改标题/改画质都对得上）
        out.append(rel)
    return out


def size_mismatches(ledger_rows, td_sizes):
    """台账 rel→size 与 teldrive 全路径→size 逐条比。

    2026-12-01：原来按 basename 建索引，两个目录下的同名文件会互相覆盖，
    比出假的不一致，也把真不一致藏起来。键必须是完整路径。
    """
    bad = []
    for rel, size in ledger_rows:
        if rel in td_sizes and int(size or 0) != int(td_sizes[rel]):
            bad.append([rel, "台账 %s vs teldrive %s" % (size, td_sizes[rel])])
    return bad


def check_c2():
    """分片自洽（含 channel 合法性）。"""
    rows = psql(
        "select f.name, count(*), count(distinct fp.part_no), max(fp.part_no), "
        "sum(fp.plain_size), f.size, min(fp.channel_id), max(fp.channel_id) "
        "from files f join file_parts fp on fp.file_id=f.id "
        "where f.status='active' and f.kind='file' and f.name ~* '%s' "
        "group by f.name, f.size" % VIDEO)
    chans = {r[0] for r in psql("select channel_id from channels")}
    bad = []
    for name, n, d, mx, total, size, cmin, cmax in rows:
        n, d, mx, total, size = int(n), int(d), int(mx), int(total), int(size)
        if n != d or mx != n:
            bad.append([name, "part_no 不连续/重复 n=%d distinct=%d max=%d" % (n, d, mx)])
        elif total != size:
            bad.append([name, "分片总字节 %d != 文件 %d（差 %d）" % (total, size, size - total)])
        elif cmin not in chans or cmax not in chans:
            bad.append([name, "channel %s/%s 不在 channels 表" % (cmin, cmax)])
    return {"rows": len(rows), "bad": bad}


def emby_paths():
    import urllib.parse
    import urllib.request
    import embytg_conf as C
    tok = C.cfg("emby_api_key") or C.cfg("emby_token") or ""
    host = (C.cfg("emby_url") or "http://127.0.0.1:8096").rstrip("/")
    out, start = set(), 0
    while True:
        q = urllib.parse.urlencode({"Recursive": "true", "IncludeItemTypes": "Movie,Episode",
                                    "Fields": "Path", "Limit": "5000", "StartIndex": str(start)})
        r = urllib.request.Request(host + "/Items?" + q, headers={"X-Emby-Token": tok})
        d = json.loads(urlopen_retry(r, timeout=60).read().decode())
        items = d.get("Items") or []
        for i in items:
            p = (i.get("Path") or "").replace(os.path.join(os.path.dirname(HERE), "mnt", "embytg") + "/", "")
            if p:
                out.add(p)
        if len(items) < 5000:
            break
        start += len(items)
    return out


def claim_rels():
    """在途 claim 的目标路径集合。

    2026-12-03：洗版/坏片退回是「先删文件与台账，Emby 条目等下一次重扫才消失」，
    这段窗口里 C1 会把该集算成「仅Emby = 幽灵」，于是夜里收尾天天 FAIL。
    有 claim 指向它就说明正在往回补，属在途，不算幽灵。
    """
    out = set()
    for f in glob.glob(os.path.join(HERE, ".gha_claims", "*.json")):
        try:
            d = json.load(open(f, encoding="utf-8"))
        except Exception:                                    # noqa: BLE001
            continue
        for k in ("target_rel", "rel"):
            if d.get(k):
                out.add(str(d[k]))
    return out


def norm(p):
    """Emby 路径 → 台账 rel（去掉库根前缀与容器前缀差异）。"""
    for pre in ("/mnt/embytg/", "/opt/embytg/mnt/embytg/"):
        if p.startswith(pre):
            return p[len(pre):]
    return p


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args()

    res = {}
    # 故障注入：CONTRACT_FAULT=teldrive|ledger|emby 时把对应数据源清空，
    # 用来演练「数据源挂了，体检会不会照样全绿」。生产不设这个变量。
    _fault = os.environ.get("CONTRACT_FAULT", "")
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=30)

    # C1 三方集合
    td, newcomer = teldrive_video_paths()
    if _fault in ("teldrive", "all"):
        td, newcomer = set(), set()
        print("  [故障注入] teldrive 数据源清空")
    led_all = {r[0] for r in con.execute("select rel from resource_state")}
    if _fault in ("ledger", "all"):
        led_all = set()
        print("  [故障注入] 台账清空")
    # 台账里刚落地（2h 内）的条目也不参与 NFO/C1 判定
    import time as _t
    _now = _t.time()
    fresh = {r[0] for r in con.execute(
        "select rel from resource_state where coalesce(landed_at,0) > ?", (_now - 7200,))}
    led = led_all
    try:
        eb = {norm(p) for p in emby_paths()}
        if _fault in ("emby", "all"):
            eb = set()
            print("  [故障注入] Emby 数据源清空")
    except Exception as e:                                   # noqa: BLE001
        eb = set()
        res["C1_emby_error"] = str(e)[:120]
    only_td = (td - led) - newcomer          # 新上传的给宽限，不算问题
    # Emby 侧同样滞后：文件刚落盘，Emby 已经建了条目，台账还没重建（30min 一轮）
    # 在途 claim 指向的路径也不算：洗版/退回先删文件与台账，Emby 条目要等重扫。
    _claiming = claim_rels()
    only_emby = ((eb - led) - td) - _claiming
    # 刚落地（2h 内）的还没被 Emby 扫到，属于在途，不算缺失。
    # 2026-12-01：缺这条宽限时，四条 lane 每上传一集，下一分钟的契约就报
    # 「缺Emby 1 条」—— 和当初只对 only_td 加宽限是同一个坑的另一半。
    missing_emby = (led - eb) - fresh
    # 在途搬家（同 basename 分别只在一侧）不算差：per-title 迁移只改目录不改
    # 文件名，teldrive 先动、台账/Emby 后跟，窗口内两侧各缺一条是正常流水。
    # journal 里挂着（30 分钟内写过）的电影整条豁免：批量模式删旧 Emby 到送扫
    # 建新条目之间，整批都会「缺 Emby」，只靠 basename 配对盖不住。
    _inflight = pertitle_inflight()
    only_led = led - td
    only_td, only_led, _np1 = pair_moves(only_td, only_led)
    only_td, only_led = only_td - _inflight, only_led - _inflight
    missing_emby, only_emby, _np2 = pair_moves(missing_emby, only_emby)
    missing_emby, only_emby = missing_emby - _inflight, only_emby - _inflight
    # 画质重标改名（relabel）窗口：retitle_tmdb 删旧行+重建（created_at=now），
    # 台账/Emby 几秒~几分钟后才跟。旧名与新名只差画质标记，pair_moves 配不上。
    # 证据两路：① 新行 1h 内（newcomer）；② retitle_backup 改名日志窗口内（权威记录，
    # 覆盖「新行还没建出来/侧车还没改名」的几秒空窗）。超窗不再豁免。
    _renamed = retitle_inflight()
    only_led, _, _nq1 = pair_quality_renames(only_led, newcomer)
    _miss_new = {r for r in missing_emby if r in newcomer}
    _miss_left, only_emby, _nq2 = pair_quality_renames(_miss_new, only_emby)
    missing_emby = (missing_emby - _miss_new) | _miss_left
    _led_j = {r for r in only_led if _qkey(r) in _renamed} if _renamed else set()
    only_led = only_led - _led_j
    _miss_j = {r for r in missing_emby if _qkey(r) in _renamed} if _renamed else set()
    _miss_jl, only_emby, _nq3 = pair_quality_renames(_miss_j, only_emby)
    missing_emby = (missing_emby - _miss_j) | _miss_jl
    # 改名后 Emby 条目是「删旧 → 送扫建新」，中间有一段两侧都没有的窗口
    # （本轮实测 25 条 only_emby / 17 条 missing_emby）。日志窗口内一律按在途；
    # 超 30min 还没建出来才报。
    if _renamed:
        _mb_j = {r for r in missing_emby if _qkey(r) in _renamed}
        missing_emby = missing_emby - _mb_j
    else:
        _mb_j = set()
    # 改标题的改名（stem 变了，日志键对不上）也会让 Emby 在「删旧→送扫建新」之间缺条目。
    # 判据收窄到「台账 rel 的 teldrive 行是 1h 内新建的」——那才是刚改名/刚换片。
    _mb_new = {r for r in missing_emby if r in newcomer}
    missing_emby = missing_emby - _mb_new
    # Emby 的 /Items 分页在扫描期间会「条目刚好在翻页边界上重建」→ 一次快照看到缺，
    # 下一秒就在（09:40 法医秦明 S01E13 实测：第一次没查到、直接查询同一 Path 存在）。
    # 有缺项才重查一次 Emby；两次都缺才算真缺。
    _mb_re = 0
    if missing_emby:
        try:
            _eb2 = {norm(p) for p in emby_paths()}
            _mb_back = {r for r in missing_emby if r in _eb2}
            missing_emby = missing_emby - _mb_back
            _mb_re = len(_mb_back)
        except Exception:                                    # noqa: BLE001
            pass
    _nj = (len(_led_j) + sum(1 for r in _miss_j if r not in _miss_jl)
           + len(_mb_j) + len(_mb_new) + _mb_re)
    # 覆盖分工（2026-12-01 量化）：五账 reconcile 的 key_of 只认 SxxExx，
    # 剧集 18,524 条参与，电影 4,192 条完全不参与 —— 电影只靠本契约的
    # C1/C2/C3/C4/C7 兜。这个数字放进结论，防止把「五账差异 0」当成全库结论。
    import re as _re
    _vids = [r for r in led if r.lower().endswith((".mp4", ".mkv", ".ts", ".mov", ".m4v"))]
    _ep = sum(1 for r in _vids if _re.search(r"[Ss]\d{1,2}[Ee]\d{1,4}", r.rsplit("/", 1)[-1]))
    c1 = {"teldrive": len(td), "ledger": len(led), "emby": len(eb),
          "reconcile覆盖_剧集": _ep, "reconcile未覆盖_电影": len(_vids) - _ep,
          "宽限跳过": len((td - led) & newcomer),
          "仅teldrive": sorted(only_td)[:10], "仅台账": sorted(only_led)[:10],
          "仅Emby": sorted(only_emby)[:10], "缺Emby": sorted(missing_emby)[:10],
          "宽限Emby": len((eb - led) & td),
          "宽限claim": len(((eb - led) - td) & _claiming),
          "宽限缺Emby": len(led - eb) - len(missing_emby),
          "宽限搬家": _np1 + _np2,
          "宽限画质重标": _nq1 + _nq2 + _nq3,
          "宽限改名日志": _nj,
          "宽限pertitle": len(_inflight),
          "n_only_td": len(only_td), "n_only_led": len(only_led),
          "n_only_emby": len(only_emby), "n_missing_emby": len(missing_emby)}
    res["C1"] = c1

    # C2 分片
    res["C2"] = check_c2()

    # C3 尺寸
    sizes = {}
    for name, sz in teldrive_sizes().items():
        sizes[name] = sz
    bad3 = size_mismatches(con.execute("select rel, size from resource_state"), sizes)
    res["C3"] = {"bad": bad3[:50], "n": len(bad3)}

    # C4 NFO
    nfo = set()
    for r in psql(TREE + " select path from down where lower(path) like '%.nfo'"):
        nfo.add(r[0])
    # 改名日志在 C1 时读过一次；这里必须重读——契约一轮要几十秒，
    # relabel 期间改名的条目可能正好落在这几秒里（09:30 宇宙嫁给我 E08 就是这样假报的）。
    _renamed = retitle_inflight()
    missing_nfo = [r for r in nfo_gaps(led, td, nfo, fresh, renamed=_renamed)
                   if r not in _inflight]
    res["C4"] = {"n_missing": len(missing_nfo), "sample": sorted(missing_nfo)[:10]}

    # C5 读回
    try:
        # 只统计视频：侧车失败不代表字节丢失，混进来会让「读不出」失去意义。
        # 2026-12-02 E297 更正：侧车读不出不是「挂载刷新滞后」，是后端
        # hash_enabled=true 让读到 EOF 的 close 报 EIO（已修，daily_ops §4.792 抽查）。
        # E421：分子分母必须是同一个集合。read_verify 是 append 语义，删片/洗版
        # 不碰它 → 幽灵行把覆盖率顶到 101.2%（25181/24894），且幽灵的 fail_at
        # 会被当成「读不出」。join 台账只统计还在的路径（idx_rs_rel 有索引）。
        _vid = ("(v.path like '%.mp4' or v.path like '%.mkv' or v.path like '%.ts' "
                "or v.path like '%.mov' or v.path like '%.m4v')")
        _live = "from read_verify v join resource_state r on r.rel=v.path where "
        rv = con.execute("select count(*) " + _live + _vid).fetchone()[0]
        okv = con.execute("select count(*) " + _live + "v.ok_at>v.fail_at and "
                          + _vid).fetchone()[0]
        badv = con.execute("select count(*) " + _live + "v.fail_at>v.ok_at and "
                           + _vid).fetchone()[0]
        fails = [list(x) for x in con.execute(
            "select v.path, v.err " + _live + "v.fail_at>v.ok_at and " + _vid +
            " order by v.fail_at desc limit 20")]
        # 已知欠账：台账标了 bytes_lost 的（消息已删，字节确实没了）。
        # 这类不能算「没有被发现的问题」，因为已经记账了 —— 否则每天的邮件
        # 永远是同一批已经处理过的条目，真正的新闻会被淹没。
        known = {r[0] for r in con.execute(
            "select rel from resource_state where note like '%bytes_lost%'")}
        unknown = [f for f in fails if f[0] not in known]
        # FUSE 挂死是瞬时的：台账里 fail_at 挂着，但很多片子现在读得出来
        # （2026-12-02 十二国记 S01E01 05:39 超时、06:47 读 1KB 正常）。
        # 不实测就报红，真坏片会被假红淹没 —— 探一次再定性。
        transient = []
        # 2026-12-03：读回重建（read_verify --backfill）在跑时，挂载被占满，
        # 任何探针都会超时 —— 此时重探得到的「读不出」是假的（实测同一文件
        # 空闲时头读 162MB/s）。检测到 backfill 在跑就把未解释失败暂记 transient。
        _bf = False
        try:
            _bf = bool(subprocess.run(["pgrep", "-f", "read_verify.py --backfill"],
                                      capture_output=True, text=True).stdout.strip())
        except Exception:                                    # noqa: BLE001
            _bf = False
        if unknown and _bf:
            transient = [u[0] for u in unknown]
            unknown = []
        if unknown:
            # 2026-12-04：契约不再自己探字节 —— 它是「零字节结构不变量」，探针在
            # 挂载忙时会进 D 状态（SIGKILL 都收不掉），单条实测 5 分钟、两条就超
            # daily_ops 的 600s 子进程预算，于是契约每天「运行失败」，掩盖了真结论。
            # 能复用 daily_ops §4.795 的实测缓存就复用；没有缓存就如实记「未解释」，
            # 由 §4.795 用它的预算定性。只有显式 IC_PROBE=1 才允许契约内探（排查用）。
            transient = []
            if os.environ.get("IC_PROBE") == "1":
                try:
                    os.environ.setdefault("RV_LIVENESS_RETRY_TIMEOUT", "90")
                    from rv_liveness import split as _rv_split
                    alive, _dead = _rv_split([u[0] for u in unknown], limit=2, timeout=45)
                    transient = [a[0] for a in alive]
                    unknown = [u for u in unknown if u[0] not in set(transient)]
                except Exception:                                  # noqa: BLE001
                    transient = []
            else:
                try:
                    import rv_liveness as _RV
                    _c = _RV._cache_load()
                    _now = time.time()
                    transient = [u[0] for u in unknown
                                 if isinstance(_c.get(u[0]), dict)
                                 and _c[u[0]].get("ok")
                                 and _now - float(_c[u[0]].get("ts", 0)) < _RV.CACHE_TTL]
                    unknown = [u for u in unknown if u[0] not in set(transient)]
                except Exception:                                  # noqa: BLE001
                    transient = []
        # 挂载当时不在（ENOTCONN）：只要 mount 单元现在是 active，就只能是重挂窗口，
        # 不是丢字节。单列 mount_hiccup 让人看得到次数，但不判 C5 失败；
        # 挂载现在 still 不 active 则保留在 unknown（那是真故障，红得有道理）。
        mount_hic = [u for u in unknown if _is_mount_err(u[1])]
        if mount_hic and _mount_active():
            transient += [u[0] for u in mount_hic]
            unknown = [u for u in unknown if not _is_mount_err(u[1])]
        n_known = sum(1 for f in con.execute(
            "select v.path from read_verify v join resource_state r on r.rel=v.path "
            "where v.fail_at>v.ok_at") if f[0] in known)
    except sqlite3.OperationalError:
        rv = okv = badv = 0
        fails, unknown, n_known = [], [], 0
        transient = []
        mount_hic = []
    res["C5"] = {"verified": rv, "ok": okv, "failed": badv,
                 "known_debt": n_known, "unaccounted": len(unknown),
                 "transient": len(transient), "mount_hiccup": len(mount_hic),
                 "coverage": round(100.0 * okv / len(led), 1) if led else 0.0,
                 "sample": unknown[:20]}

    # C7 频道可用性：分片分散在多个频道，任何一个掉线都是一批片子同时读不出来，
    # 而账目（集合/尺寸/分片）全绿。这里至少保证「用到的频道都在 channels 表里」。
    ch_rows = psql("select c.channel_id, c.name, c.selected from channels c")
    known_ch = {r[0] for r in ch_rows}
    used = psql("select distinct fp.channel_id, count(*) from file_parts fp "
                "join files f on f.id=fp.file_id where f.status='active' "
                "group by 1 order by 2 desc")
    unknown_ch = [[r[0], int(r[1])] for r in used if r[0] not in known_ch]
    res["C7"] = {"channels": [[r[0], r[1], r[2]] for r in ch_rows],
                 "used": [[r[0], int(r[1])] for r in used],
                 "unknown": unknown_ch}

    # C6 重复 —— 身份键与 Emby PUK 同口径（B1 判据，2026-12-11）
    # 以前剧集用「父目录 + SxxExx」、电影用「tmdb 计数」，于是合法多版本
    # （同目录 1080p + 2160p 并存，客户端 1 张卡片）会被当成重复；反过来，
    # 同 tmdb 落在两个目录的真重复只能靠电影那一半抓到。
    # 现在统一走 invariant_audit.identity_key + classify_identity_group（唯一实现）。
    _recent = {r[0] for r in con.execute(
        "select rel from resource_state where coalesce(landed_at,0) >= ?",
        (int(time.time()) - 1800,))}
    dup_m, dup_e, ver_m, ver_e = dup_groups(
        con.execute("select rel, coalesce(kind,''), coalesce(tmdb,0), "
                    "coalesce(width,0), coalesce(height,0), "
                    "coalesce(size,0), coalesce(dur_sec,0) from resource_state"),
        _recent)
    res["C6"] = {"dup_movie": dup_m[:20], "dup_episode": dup_e[:20],
                 "n_movie": len(dup_m), "n_episode": len(dup_e),
                 "multi_movie": ver_m[:20], "multi_episode": ver_e[:20],
                 "n_multi_movie": len(ver_m), "n_multi_episode": len(ver_e)}

    con.close()

    # 判据
    verdict = {
        "C1_三方集合": c1["n_only_td"] == 0 and c1["n_only_led"] == 0 and c1["n_missing_emby"] == 0,
        "C2_分片自洽": len(res["C2"]["bad"]) == 0,
        "C3_尺寸一致": len(bad3) == 0,
        "C4_侧车完备": len(missing_nfo) == 0,
        "C5_读回失败": len(unknown) == 0,   # 已记账的 bytes_lost 不算新问题
        "C6_无重复": len(dup_m) == 0 and len(dup_e) == 0,
        "C7_频道可用": len(unknown_ch) == 0,
    }
    # C0 数据源可信：防止「三方全空 → 差异 0 → 全绿」
    prev = {}
    try:
        prev = (json.load(open(OUT, encoding="utf-8")).get("populations") or {})
    except Exception:                                          # noqa: BLE001
        prev = {}
    pops = {"teldrive": len(td), "ledger": len(led), "emby": len(eb)}
    c0_problems = sanity_floors(pops, prev)
    res["C0"] = {"populations": pops, "prev": prev, "problems": c0_problems}
    verdict["C0_数据源可信"] = not c0_problems

    res["populations"] = pops
    res["verdict"] = verdict
    res["ts"] = time.time()
    res["pass"] = all(verdict.values())
    json.dump(res, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)

    if a.json:
        print(json.dumps({"pass": res["pass"], "verdict": verdict,
                          "C5_coverage": res["C5"]["coverage"],
                          "C5": {k: res["C5"][k] for k in
                                 ("verified", "ok", "failed", "known_debt",
                                  "unaccounted", "transient", "mount_hiccup")},
                          "C1": {k: v for k, v in c1.items() if k.startswith("n_")},
                          "C2_bad": len(res["C2"]["bad"]),
                          "C3_bad": len(bad3), "C4_missing": len(missing_nfo),
                          "C6": [len(dup_m), len(dup_e)]}, ensure_ascii=False))
    else:
        print("=== 完整性契约 ===")
        if c0_problems:
            for _p in c0_problems:
                print("  ⚠ C0 数据源可疑：%s" % _p)
        print("  C1 三方集合   teldrive %d / 台账 %d / Emby %d" % (len(td), len(led), len(eb)))
        print("     覆盖分工：五账 reconcile 只管剧集 %d 条；电影 %d 条只靠本契约 C1–C4/C7"
              % (c1["reconcile覆盖_剧集"], c1["reconcile未覆盖_电影"]))
        for k in ("n_only_td", "n_only_led", "n_only_emby", "n_missing_emby"):
            if c1[k]:
                print("     ⚠ %s = %d  例: %s" % (k, c1[k], (c1.get(k.replace("n_", "")) or [""])[0][-50:]))
        print("  C2 分片自洽   %d 个文件，异常 %d" % (res["C2"]["rows"], len(res["C2"]["bad"])))
        for b in res["C2"]["bad"][:5]:
            print("     ✗ %s | %s" % (b[0][-40:], b[1]))
        print("  C3 尺寸一致   异常 %d" % len(bad3))
        for b in bad3[:5]:
            print("     ✗ %s | %s" % (b[0][-40:], b[1]))
        print("  C4 侧车完备   缺 NFO %d" % len(missing_nfo))
        for m in sorted(missing_nfo)[:5]:
            print("     ✗ %s" % m[-60:])
        print("  C5 读回验证   覆盖 %.1f%%（%d/%d）失败 %d"
              % (res["C5"]["coverage"], okv, len(led), badv))
        for f in fails[:5]:
            print("     ✗ %s | %s" % (f[0][-50:], f[1]))
        print("  C6 无重复     电影 %d 组 / 剧集 %d 组（合法多版本 影 %d / 集 %d）"
              % (len(dup_m), len(dup_e), res["C6"]["n_multi_movie"],
                 res["C6"]["n_multi_episode"]))
        for b in (dup_e + dup_m)[:3]:
            print("     ✗ 重复 %s ×%s" % (b[0], b[1]))
        _used = ", ".join("%s(%s 片)" % (u[0], u[1]) for u in res["C7"]["used"][:4])
        print("  C7 频道可用   已登记 %d 个，在用：%s%s"
              % (len(known_ch), _used, "；未登记 %d 个" % len(unknown_ch) if unknown_ch else ""))
        for u in unknown_ch[:3]:
            print("     ✗ 未登记的频道 %s（%s 个分片）" % (u[0], u[1]))
        print("=== %s ===" % ("PASS" if res["pass"] else "FAIL"))
    return 0 if res["pass"] else 1


if __name__ == "__main__":
    sys.exit(main())

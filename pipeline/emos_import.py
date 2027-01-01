#!/usr/bin/env python3
"""emos_import.py —— 从 emos.enic65.eu.org（视频站，走 PlaybackInfo 直链）导入指定集的片源。

## 为什么要单独写（2026-11-19）

`emos.enic65.eu.org` 与其它源站不是同一套接口：
  · `/Items?SearchTerm=` 直接 502，但 `/Users/{uid}/Items?searchTerm=` 正常；
  · 条目 id 是虚拟 id（`vl-` / `ve-`），`/Videos/{id}/stream` 全 404；
  · 真正可下载的地址只在 `POST /Items/{id}/PlaybackInfo` 返回的
    选中 MediaSource 的 `DirectStreamUrl`（`/emya/video?server=emos&media_id=…`）。
实测该地址支持 Range（206），4MB/0.58s ≈ 7.2 MB/s。

内容质量（航海王 E01 实测）：2880x2160 HEVC 7.5Mbps 1.40GB，
对比库里那份 1920x1080 0.63GB，确实是更高画质。

## 用法

    python3 emos_import.py --series 航海王 --year 1999 --list            # 只列集与画质
    python3 emos_import.py --series 航海王 --year 1999 --eps 1-3 --apply  # 真导 3 集
"""
import argparse
import asyncio
import atexit
import datetime
import http.client
import json
import os
import re
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

sys.path.insert(0, "/opt/embytg/pipeline")
import gha_state as GS                                     # noqa: E402
import tgsrc_copy as TC                                    # noqa: E402  (upload/register 复用)
import quality_gate as QG                                  # noqa: E402  (E556 唯一判档口径)

BASE = "https://emos.enic65.eu.org"
UA = "Hills Windows/1.5.1 (windows; 19041.vb_release.191206-1406)"
HERE = os.path.dirname(os.path.abspath(__file__))
USER, PW = "enic", "enic"

# E715：源站偶发 5xx（2027-01-02 02:10 实测 `/Shows/vl-1159/Episodes` 返回 500，
# 同一请求 2 分钟后正常 1174 集）是瞬时故障，旧代码直接抛出 → emos_night 整轮 rc=1
# → systemd 单元 failed → wake_check 每 5 分钟叫醒。瞬时错误在请求层有界重试，
# 真持续故障仍按原样抛出（不掩盖）。
RETRY_HTTP_CODES = (500, 502, 503, 504)
RETRY_BACKOFF = (3, 10, 30)        # 首次 + 最多 3 次重试，共 4 次尝试
_sleep = time.sleep               # 测试可替换


class Emos:
    def __init__(self):
        self.tok = None
        self.uid = None

    def _req(self, path, q=None, data=None, method="GET", timeout=60, stream=False,
             _relogin=True, _retry=0):
        url = BASE + path + ("?" + urllib.parse.urlencode(q) if q else "")
        if self.tok:
            url += ("&" if q or "?" in path else "?") + "api_key=" + self.tok
        hd = {"User-Agent": UA}
        if self.tok:
            hd["X-Emby-Token"] = self.tok
        body = None
        if data is not None:
            hd["Content-Type"] = "application/json"
            body = json.dumps(data).encode()
        req = urllib.request.Request(url, data=body, headers=hd, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                if stream:
                    return r
                return json.loads(r.read())
        except urllib.error.HTTPError as ex:
            # 令牌会过期：夜间窗口一个进程能跑 6h，PlaybackInfo 往往在排队等 slot
            # 1-2h 之后才发出。旧代码只在进程启动时 login 一次，令牌过期后整集
            # 直接 401 报废（2026-11-22 E20）。401 时重登一次再重试，过期时长无关。
            if ex.code == 401 and _relogin:
                self.login()
                return self._req(path, q, data, method, timeout, stream, _relogin=False,
                                 _retry=_retry)
            if ex.code in RETRY_HTTP_CODES and not stream and _retry < len(RETRY_BACKOFF):
                wait = RETRY_BACKOFF[_retry]
                print("  源站 %d %s（第 %d 次），%ds 后重试" % (
                    ex.code, path, _retry + 1, wait), flush=True)
                _sleep(wait)
                return self._req(path, q, data, method, timeout, stream, _relogin=_relogin,
                                 _retry=_retry + 1)
            raise
        except (urllib.error.URLError, TimeoutError, ConnectionError,
                http.client.HTTPException) as ex:
            if not stream and _retry < len(RETRY_BACKOFF):
                wait = RETRY_BACKOFF[_retry]
                print("  源站请求异常 %s（第 %d 次）%s，%ds 后重试" % (
                    path, _retry + 1, str(ex)[:80], wait), flush=True)
                _sleep(wait)
                return self._req(path, q, data, method, timeout, stream, _relogin=_relogin,
                                 _retry=_retry + 1)
            raise

    def login(self):
        req = urllib.request.Request(
            BASE + "/Users/AuthenticateByName",
            data=json.dumps({"Username": USER, "Pw": PW}).encode(),
            headers={"User-Agent": UA,
                     "X-Emby-Authorization": 'MediaBrowser Client="embytg", Device="ctl", '
                                             'DeviceId="embytg-ctl-01", Version="1.0.0"',
                     "Content-Type": "application/json"},
            method="POST")
        with urllib.request.urlopen(req, timeout=30) as r:
            d = json.loads(r.read())
        self.tok, self.uid = d["AccessToken"], d["User"]["Id"]
        return self

    def find_series(self, name, year=None):
        d = self._req("/Users/%s/Items" % self.uid,
                      {"searchTerm": name, "IncludeItemTypes": "Series",
                       "Recursive": "true", "Limit": "20"})
        best = None
        for it in d.get("Items") or []:
            if it.get("Name") == name and (not year or it.get("ProductionYear") == year):
                return it
            if not best and name in (it.get("Name") or ""):
                best = it
        return best

    def episodes(self, series_id, limit=5000):
        out, start = [], 0
        while True:
            d = self._req("/Shows/%s/Episodes" % series_id,
                          {"UserId": self.uid, "StartIndex": str(start), "Limit": "200",
                           "Fields": "Path,MediaSources"})
            items = d.get("Items") or []
            out += items
            if len(out) >= (d.get("TotalRecordCount") or 0) or not items:
                break
            start += len(items)
        return out

    def direct_url(self, item_id):
        d = self._req("/Items/%s/PlaybackInfo" % item_id, {"UserId": self.uid},
                      data={}, method="POST")
        ms = QG.select_media_source(d)
        path = ms.get("DirectStreamUrl") or ""
        return (BASE + path) if path else "", ms


def quality_of(ms):
    """源站 PlaybackInfo 自报的画质：只当线索，**入库命名必须用实测分辨率**。

    2026-11-21 事故：源站把 720x576 的 DVD 花絮标成「720p」，旧代码照抄标签，
    于是 `武林外传 S01E01 - 720p.mkv` 实际是 SD，daily_ops 判「标720p实SD」。
    """
    video = QG.first_video_stream(ms.get("MediaStreams"), ("Height",))
    if video.get("Height"):
        h, w = video["Height"], video.get("Width") or 0
        return quality_from_dims(w, h), w, h
    return "SD", 0, 0


Q_ORDER = {"sd": 0, "720p": 1, "1080p": 2, "2160p": 3}
TGDB = os.path.join(HERE, "tg.db")


def quality_from_dims(w, h):
    """四档粗表（1440p 折成 1080p，属往低报；Q_ORDER 没有 1440p 键）。

    E556：判档委托唯一口径 `quality_gate.tier_canon` —— 手抄的 `w>=1700` 会把
    1728x720 当 1080p、竖屏 1080x1920 会因没换边当 2160p。
    """
    t = QG.tier_canon(w or 0, h or 0)
    return "SD" if t == "sd" else ("1080p" if t == "1440p" else t)


def q_rank(q):
    return Q_ORDER.get(str(q or "").lower(), 0)


def probe_dims(path):
    """ffprobe 实测下载文件的分辨率；读不出来返回 (0,0)。"""
    try:
        r = subprocess.run(
            ["ffprobe", "-v", "error", "-select_streams", "v:0",
             "-show_entries", "stream=width,height", "-of", "json", path],
            capture_output=True, text=True, timeout=120)
        st = (json.loads(r.stdout or "{}").get("streams") or [{}])[0]
        return int(st.get("width") or 0), int(st.get("height") or 0)
    except Exception:                                          # noqa: BLE001
        return 0, 0


def _fold_rel_dir(dirname):
    """目录名去掉年份与 {tmdb=} 锚点后的剧名。"""
    d = re.sub(r"\s*\{tmdb=\d+\}\s*$", "", dirname, flags=re.I)
    d = re.sub(r"\s*\(\d{4}\)\s*$", "", d)
    return d.strip()


def resolve_series_dir(name, tmdb=0):
    """从台账里找已存在的 **带 {tmdb=} 锚点** 的剧目录。

    为什么必须从台账反查（2026-11-21）：默认写到 `TV/国漫/<剧名>` 是无锚点、
    无 Season 目录的野目录 —— Emby 会另建一个同名剧，五账里 teldrive 有、state_key 没有，
    用户搜索看到两部「武林外传」。找不到锚点目录就拒绝入库，宁缺毋错。
    返回 (TV/lib/dir, tmdb, lib) 或 (None, 0, "")。
    """
    try:
        con = sqlite3.connect("file:%s?mode=ro" % TGDB, uri=True, timeout=20)
        try:
            rows = con.execute(
                "select rel from resource_state where kind='episode' and rel like 'TV/%'"
            ).fetchall()
        finally:
            con.close()
    except sqlite3.Error:
        return None, 0, ""
    cand = {}
    for (rel,) in rows:
        parts = (rel or "").split("/")
        if len(parts) < 4:
            continue
        m = re.search(r"\{tmdb=(\d+)\}", parts[2])
        if not m:
            continue
        if tmdb and int(m.group(1)) != int(tmdb):
            continue
        if _fold_rel_dir(parts[2]) != name and name not in _fold_rel_dir(parts[2]):
            continue
        key = "/".join(parts[:3])
        cand[key] = cand.get(key, 0) + 1
    if not cand:
        return None, 0, ""
    best = max(cand.items(), key=lambda kv: (kv[1], kv[0]))[0]
    m = re.search(r"\{tmdb=(\d+)\}", best)
    return best, (int(m.group(1)) if m else 0), best.split("/")[1]


def existing_best(tmdb, season, ep):
    """该集已有文件的最高画质（台账口径）。"""
    try:
        con = sqlite3.connect("file:%s?mode=ro" % TGDB, uri=True, timeout=20)
        try:
            rows = con.execute(
                "select rel,width,height from resource_state where kind='episode' and tmdb=?",
                (int(tmdb),)).fetchall()
        finally:
            con.close()
    except sqlite3.Error:
        return "SD"
    best = "SD"
    want = re.compile(r"S%02dE%02d" % (int(season), int(ep)), re.I)
    for rel, w, h in rows:
        if not want.search(rel or ""):
            continue
        q = quality_from_dims(w, h) if (w or h) else "SD"
        if q_rank(q) > q_rank(best):
            best = q
    return best


def register_tgdb(folders, fid, name, parts, tmdb, lib, ch="emos"):
    """上传+PG 登记之后补写 tg.db（state_key/resource_state 的锚点）。

    2026-11-21：旧代码只写 teldrive，state_key 里没有这条 → 五账对不上、
    fill 判不出「已有」、每日对账也发现不了（它只比总数）。
    """
    from embytg_conf import store_channel as _store_channel
    ch_id = 0
    try:
        ch_id = int(_store_channel())
    except Exception:                                          # noqa: BLE001
        ch_id = 0
    mani = {"name": name, "mime_type": "video/x-matroska", "channel_id": ch_id,
            "parts": [{"part_no": i, "channel_id": ch_id, "message_id": int(mid),
                       "plain_size": int(sz), "stored_size": int(sz)}
                      for i, (mid, sz) in enumerate(parts, 1)]}
    cmd = [sys.executable, os.path.join(HERE, "pc_register.py"), "--folders", folders,
           "--file-id", fid, "--tgdb", "--ch", ch, "--tmdb", str(int(tmdb)), "--lib", lib]
    try:
        r = subprocess.run(cmd, input=json.dumps(mani, ensure_ascii=False),
                           capture_output=True, text=True, timeout=180)
        out = ((r.stdout or "") + (r.stderr or "")).strip().splitlines()
        print("  tg.db 登记: %s" % (out[-1][:120] if out else "rc=%d" % r.returncode), flush=True)
        return r.returncode == 0
    except Exception as ex:                                    # noqa: BLE001
        print("  tg.db 登记失败: %s" % str(ex)[:80], flush=True)
        return False


def rs_scan_after_ingest():
    """E378：emos 只写 state_key，resource_state 全靠**别人的**全量扫描补。

    2026-12-06 实测：00:00 起的夜间 4K 补版窗口里 E141–E145 已上传+登记 state_key，
    但 resource_state 里没有它们 —— 因为 `pc_register.write_tgdb()` 只写 state_key，
    resource_state 由 `gha_finish` / `gha_orphan_finish` 跑 `resource_state.py --scan`
    重建；夜里 gha 线不一定会在这几条之后收尾，于是台账缺口一直挂着
    （05:57 时对账 5 条 unregistered，直到本轮手工 scan 才归零）。
    这里在每集入库成功后自己扫一次（15.9s 实测），台账不再依赖别的链路的时序。
    `EMOS_RS_SCAN=0` 可关（关掉就退回旧行为，缺口等下一条 gha_finish）。
    """
    if os.getenv("EMOS_RS_SCAN", "1") == "0":
        return True
    try:
        r = subprocess.run([sys.executable, os.path.join(HERE, "resource_state.py"), "--scan"],
                           capture_output=True, text=True, timeout=300)
        if r.returncode != 0:
            print("  resource_state --scan rc=%d（台账缺口留到下一轮，不影响本集入库）"
                  % r.returncode, flush=True)
            return False
        return True
    except Exception as ex:                                    # noqa: BLE001
        print("  resource_state --scan 异常: %s（台账缺口留到下一轮）" % str(ex)[:80],
              flush=True)
        return False


def write_nfo(dir_path, name, item, season=None):
    """写 NFO：标题用源站中文集名（别让 Emby 显示文件名里的英文画质标签）。"""
    import xml.sax.saxutils as su
    title = (item.get("Name") or "").strip()
    if not title:
        return
    nfo = os.path.join(dir_path, os.path.splitext(name)[0] + ".nfo")
    try:
        os.makedirs(dir_path, exist_ok=True)
        with open(nfo, "w", encoding="utf-8") as f:
            f.write('<?xml version="1.0" encoding="utf-8" standalone="yes"?>\n'
                    '<episodedetails>\n  <title>%s</title>\n  <season>%s</season>\n'
                    '  <episode>%s</episode>\n  <plot>%s</plot>\n</episodedetails>\n'
                    % (su.escape(title), season or item.get("ParentIndexNumber") or 1,
                       item.get("IndexNumber") or 0, su.escape(title)))
    except Exception as ex:
        print("  NFO 写入失败（不影响入库）: %s" % str(ex)[:60], flush=True)


def scan_one(file_path):
    """Emby 定向扫描：必须送**文件路径**；送目录只会 Refreshed，不会建新条目。"""
    try:
        import emby_scan
        r = emby_scan.scan_paths([file_path])
        # 2026-11-25（E208）：旧打印只有 Created/Refreshed/skip，PathNotFound 被藏起来 ——
        # E52 就是「Created=0 Refreshed=0」看着像正常跳过，其实是挂载上看不见文件。
        print("  送扫: Created=%s Refreshed=%s PathNotFound=%s skip=%s" % (
            r.get("Created"), r.get("Refreshed"), r.get("PathNotFound"), r.get("skipped", 0)),
            flush=True)
        return r
    except Exception as ex:
        print("  送扫失败: %s" % str(ex)[:60], flush=True)
        return {}


MNT_HOST = "/opt/embytg/mnt/embytg"
EMOS_PENDING = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".emos_pending_scan.json")


def host_path(p):
    """容器口径 /mnt/embytg/... → 宿主机口径 /opt/embytg/mnt/embytg/..."""
    return (MNT_HOST + p[len("/mnt/embytg"):]) if p.startswith("/mnt/embytg/") else p


def mount_visible(container_path, timeout=180):
    """E180/E208：teldrive 登记后字节已在 TG，但 rclone mount 的 DirCache（--dir-cache-time 10m）
    不失效 → 挂载上读不到这个文件 → ScanPath 报 PathNotFound → Emby 永远建不出条目。
    实测 2026-11-25 E52：08:39:38 登记完成、送扫 Created=0 Refreshed=0，08:50 Emby 仍无 E52，
    而 `rclone rc vfs/refresh` 之后文件立刻可见。gha_finish.wait_mount_file 已按此实现
    （每 10s vfs/forget 父目录再 readdir），这里直接复用，不再重复一遍错。
    """
    hp = host_path(container_path)
    if os.path.exists(hp):
        return True
    try:
        import gha_finish as GF
        GF.wait_mount_file(hp, timeout=timeout)
    except Exception as ex:                                    # noqa: BLE001
        print("  等挂载失败: %s" % str(ex)[:60], flush=True)
    return os.path.exists(hp)


def emby_episode(container_path, dir_rel, timeout=120):
    """按 Series 取全部 Episode 再核 Path —— `/Items?Path=` 过滤实测恒空（post_ingest 592）。

    dir_rel 是**季目录**（…/Season 01），而 Emby 的 Series.Path 是剧目录，
    不能带 /Season NN 去比（2026-11-25 E208 实测：带着季目录永远匹配不到 sid）。
    """
    hp = host_path(container_path)
    sdir = re.sub(r"/Season\s*\d+$", "", dir_rel or "")
    deadline = time.time() + max(0, timeout)
    while True:
        try:
            import gha_finish as GF
            _sid, eps = GF.emby_episode_paths({"dir": sdir})
            for p, e in eps or []:
                if p == hp:
                    return e
        except Exception as ex:                                # noqa: BLE001
            print("  回查 Emby 异常: %s" % str(ex)[:60], flush=True)
        if time.time() >= deadline:
            return None
        time.sleep(6)


def scan_and_verify(container_path, dir_rel, rounds=3):
    """送扫 + 回查：**只有 Emby 真建出这条 Episode 才算入库**（E208 根因）。"""
    for i in range(1, rounds + 1):
        if not mount_visible(container_path, timeout=90 if i == 1 else 40):
            print("  挂载仍看不到该文件（第 %d 轮），清缓存重试" % i, flush=True)
            continue
        scan_one(container_path)
        item = emby_episode(container_path, dir_rel, timeout=45)
        if item:
            return item
        print("  送扫后 Emby 仍无该条目（第 %d 轮）" % i, flush=True)
    return None


def _pending_load():
    try:
        with open(EMOS_PENDING, encoding="utf-8") as f:
            return json.load(f)
    except Exception:                                          # noqa: BLE001
        return {}


def _pending_save(d):
    try:
        with open(EMOS_PENDING, "w", encoding="utf-8") as f:
            json.dump(d, f, ensure_ascii=False, indent=1)
    except Exception:                                          # noqa: BLE001
        pass


def pending_add(container_path, dir_rel):
    d = _pending_load()
    d[container_path] = {"dir": dir_rel, "since": int(time.time())}
    _pending_save(d)


def pending_del(container_path):
    d = _pending_load()
    if d.pop(container_path, None) is not None:
        _pending_save(d)


def pending_flush(limit=10):
    """「字节已在 teldrive、Emby 没建出来」的集，下一轮开窗前重扫；字节在 TG，不必重下。"""
    d = _pending_load()
    if not d:
        return 0
    healed = 0
    for p, meta in list(d.items())[:limit]:
        if not os.path.exists(host_path(p)):
            d.pop(p, None)        # teldrive 侧也没有（登记失败/被删）→ 交下一轮重下
            continue
        if scan_and_verify(p, meta.get("dir") or "", rounds=2):
            d.pop(p, None)
            healed += 1
    _pending_save(d)
    if healed:
        print("  待扫队列自愈 %d 条" % healed, flush=True)
    return healed


def parse_eps(spec):
    out = []
    for part in spec.split(","):
        if "-" in part:
            a, b = part.split("-", 1)
            out += list(range(int(a), int(b) + 1))
        elif part.strip():
            out.append(int(part))
    return out


def _deadline():
    """夜间窗口的硬截止（epoch 秒）。无 EMOS_DEADLINE 时返回 0 = 不设限。"""
    v = os.environ.get("EMOS_DEADLINE", "").strip()
    try:
        return float(v) if v else 0.0
    except ValueError:
        return 0.0


def _remaining():
    dl = _deadline()
    return (dl - time.time()) if dl else 1e9


MANIFEST_GLOB = "/opt/embytg-runner/_manifests*/%s.json"


def _mani_parts(name):
    """这条文件已经落地的区段数（读 pc_upload 的 manifest，跨尝试单调递增）。

    探针判活必须用「本次尝试新增」而不是输出里的「已完成 N」——后者把上次已存在的
    区段也数进去（2026-11-24 实测：slot4 一个字节没传，输出仍写着「已完成 2」，
    只看它就会把死号判成活着，白等 37 分钟）。

    2026-12-16（E663）：pc_upload 的 manifest 名是**去扩展名**的 basename + ".json"
    （pc_upload.py: base = os.path.splitext(os.path.basename(src))[0]）。旧代码拿
    「xxx.mkv.json」去 glob → 永远 0 命中 → 「本次新增 0 个区段（死号）」永远误判：
    12-16 03:24 slot1 实落 8 段（_manifests/航海王 S01E245 - 2160p.json），日志却报 0。
    """
    import glob
    stem = os.path.splitext(str(name))[0]
    for p in glob.glob(MANIFEST_GLOB % stem):
        try:
            with open(p, encoding="utf-8") as f:
                return len((json.load(f) or {}).get("parts") or [])
        except Exception:                                  # noqa: BLE001
            continue
    return 0


def pool_rows():
    """{slot: (实测单 worker MB/s, 是否冷却)}，直接读上传池，不猜速度。

    2026-11-24：平滑值会滞后（slot2 表里 1.09，last_mbps 只有 0.02 —— 闸门据此算出
    「8×1.09≈8.7MB/s」很乐观，实际 18 分钟一个区段都没落地）。排序用「平滑值」和
    「最近一次实测」的较小者，避免总是先撞上已经半死的号。
    """
    out = {}
    for r in TC.pool_snapshot():
        mb = float(r.get("mbps") or 0)
        last = float(r.get("last_mbps") or 0)
        samples = [x for x in (mb, last) if x > 0]
        out[int(r["slot"])] = (min(samples) if samples else 0.0, bool(r.get("cooling")))
    return out


def slot_order(rows):
    """按实测吞吐从快到慢；冷却中的排最后（仍可兜底尝试）。"""
    # 2026-11-20：池表里的吞吐可能过期（slot1 记着 1.18，实际 0.14）。
    # 支持 EMOS_SLOTS 白名单：只在这些号里挑，避开长期被限速的号。
    allow = [int(x) for x in (os.environ.get("EMOS_SLOTS") or "").replace(" ", "").split(",")
             if x.isdigit()] or [1, 2, 3, 4]
    # 2026-12-06：全局池里的 slot3/4/5 是别的机器的凭据，本机没有 session →
    # pc_upload 直接「在本机不存在」。候选号一律先过本机 runner.env。
    try:
        _local = TC.local_slots()
    except Exception:                                          # noqa: BLE001
        _local = set()
    if _local:
        _have = [n for n in allow if n in _local]
        if _have:
            allow = _have
    return sorted([n for n in allow],
                  key=lambda n: (1 if rows.get(n, (0.0, False))[1] else 0,
                                 -rows.get(n, (0.0, False))[0], n))


RUNNER_DIR = "/opt/embytg-runner"


def _eff_jobs(mb, jobs):
    """该号「实际会用几个并发」——与 pc_upload 的 jobs_for_rate 同一口径。

    2026-12-12 夜窗事故（2/12）：闸门一律按 mb × jobs(8) 估算，把实测 0.52MB/s 的
    限速号算成 4.2MB/s 过 2.5 闸门 → 预约它 → 实际上传只有 0.56MB/s，
    1.66GB 在 900s 探针里只传 29/50 段 → 判超时/死号，整夜只落 2 集。
    限速的瓶颈是按连接分配的额度，多开连接不增加总量，只把同一份额度切碎。
    """
    try:
        if RUNNER_DIR not in sys.path:
            sys.path.append(RUNNER_DIR)
        import pc_upload as _pu                                  # noqa: WPS433
        return max(1, int(_pu.jobs_for_rate(mb, jobs)))
    except Exception:                                            # noqa: BLE001
        return max(1, int(jobs or 1))


def acquire_slot(run_id, jobs):
    """领一个「够快」的空闲号。

    先按实测吞吐从快到慢试租约，领到后再用**这个号**的实测值过闸，不够快立刻还回去。
    否则会出现「闸门看到 slot1 很快（但它被 lane 占着），实际只领到 0.23MB/s 的 slot3」
    这种自欺 —— 昨夜 7 集白烧就是这么发生的：先领号，后看速度。

    2026-11-26（E212）：**抢不到就立旗，不许轮询；等待截止由窗口推，不许写死 07:30。**
    lane 是「收尾立刻领下一集」，从释放到再 claim 只有亚秒间隙（2026-11-15 实测
    slot3 连续 30 分钟空闲率 0%）。今晨 02:10 那轮 3h43m 空转就是这么来的：E54
    的预约旗在 0 产出后撤掉，四个号全被 lane 占着，只剩「没有够快的空闲 slot，
    等 10 分钟再试」在打转，整窗 0 集 —— 而当时 slot2 实测 2.08MB/s、完全够快，
    只是被 lane 占着。旧版还把等待截止写死成 07:30（02:10 起跑 = 先空等 5h20m），
    EMOS_ALLOW_SLOW 的 best-effort 要到窗口最后 10 分钟才生效，等于永不生效。
    """
    floor = float(os.environ.get("EMOS_MIN_OVERALL_MBPS", "2.5"))
    jobs = max(1, int(jobs or 1))

    def _wait_reserved(n, tag):
        """等 lane 交班把预约号让出来（20s 一探，窗口预算不足即收手）。

        2026-12-12（今夜 2/12）：判据原来是 gha_state 的 slot 文件，可本机固定槽
        lane「一次 run 持 3h」——预约旗只让它不再领新活，文件却挂到 TTL，夜窗于是
        整晚卡在「预约号正被上一集使用，等 20s」。真正会挡住上传的是 cred_leases
        （pc_upload 的 rc=9 闸门）：它空了就能上，slot 文件拿不到也不阻塞。

        2026-12-17（E685）：fill 优先车道领同槽时会消费掉 emos-night 的预约旗
        （gha_state.slot_lease 的 _preempted_reservation 分支）且不会替我们立回来
        —— 实测 02:10 起 2h+ 旗已不在、等待循环仍在刷「正被上一集使用」，其他
        车道也因此不再让行（与「fill 可抢占、其他车道继续让行」的约定相反）。
        等待期间每轮若名下已无有效旗就重立（不碰别人持有的旗）；日志只在持有者
        变化或 10 分钟心跳时打一行。
        """
        _env = None
        _last_sig = None
        _last_print = 0.0
        while True:
            try:
                if _env is None:
                    _env = TC.load_env()
                _busy = TC._cred_busy(n, _env)
            except Exception:                                   # noqa: BLE001
                _busy = None
            if not _busy:
                try:
                    _leased = bool(GS.slot_lease(n, run_id, ttl=10800))
                except Exception:                              # noqa: BLE001
                    _leased = False
                if _leased:
                    print(tag % n, flush=True)
                    return n
                # Credential leases and gha_state slot leases protect different
                # phases. Never start a source download until both are available.
                if _remaining() < 600:
                    print("  预约号 slot%d 凭据空闲但槽位租约仍被占用，预算不足，本轮不起跑"
                          % n, flush=True)
                    return 0
                _sig = "slot_lease_busy"
            else:
                if _remaining() < 600:
                    print("  预约号 slot%d 仍被上一集占着（%s），预算不足，本轮不起跑"
                          % (n, _busy), flush=True)
                    return 0
                _sig = str(_busy)
            # 旗只拦非 fill 车道（fill 的 _reservation_allows_run 仍可抢占并撤旗）；
            # 被别人（如 tgpipe）持有的有效旗不碰，只在名下无有效旗时重立。
            try:
                if not GS._reserve_active(n) and _remaining() > 600:
                    # 2026-12-17（E690）：被 fill 抢走之后重立的旗带 hard（fill 也不许
                    # 再抢，否则整夜反复抢占永远拿不到号）；TTL 取短（900s），等待
                    # 循环每 20s 会续，进程崩了最多 15 分钟自动失效，不会长期挡 fill。
                    GS.slot_reserve(n, run_id, ttl=int(min(_remaining(), 900)),
                                    hard=True)
            except Exception:                                  # noqa: BLE001
                pass
            _now = time.time()
            if _sig != _last_sig or _now - _last_print >= 600:
                if _busy:
                    print("  预约号 slot%d 正被上一集使用（%s），等 20s" % (n, _busy),
                          flush=True)
                else:
                    print("  预约号 slot%d 凭据空闲但槽位仍被占用，等 20s" % n,
                          flush=True)
                _last_sig = _sig
                _last_print = _now
            time.sleep(20)

    def _pick(rows):
        """最优先的「够快」号（按**实际并发**折算的吞吐，不管此刻是否空闲）。"""
        for _n in slot_order(rows):
            _mb = rows.get(_n, (0.0, False))[0] or 1.5
            if _mb * _eff_jobs(_mb, jobs) >= floor:
                return _n, _mb
        return 0, 0.0

    _rsv = (os.environ.get("EMOS_RESERVED_SLOT") or "").strip()
    if _rsv.isdigit():
        return _wait_reserved(int(_rsv), "  用预约号 slot%d（本窗口已立旗）")

    # 等待截止：显式 EMOS_WAIT_DEADLINE > 由窗口硬截止推（末尾留 10 分钟）> 不限
    dl = (os.environ.get("EMOS_WAIT_DEADLINE") or "").strip()
    if dl:
        hh, mm = [int(x) for x in dl.split(":")]
        deadline = datetime.datetime.now().replace(hour=hh, minute=mm, second=0, microsecond=0)
    elif _deadline():
        deadline = datetime.datetime.fromtimestamp(_deadline() - 600)
    else:
        deadline = None

    while True:
        rows = pool_rows()
        for n in slot_order(rows):
            if not GS.slot_lease(n, run_id, ttl=7200):
                continue
            mb = rows.get(n, (0.0, False))[0] or 1.5
            _ej = _eff_jobs(mb, jobs)
            est = mb * _ej
            if est >= floor:
                print("  领到 slot%d（实测 %.2fMB/s×%d并发≈%.1fMB/s）"
                      % (n, mb, _ej, est), flush=True)
                return n
            GS.slot_release(n, run_id)
            print("  slot%d 实测 %.2fMB/s×%d并发≈%.1f < %.1f，不占它"
                  % (n, mb, _ej, est, floor), flush=True)

        # 有快号但被 lane 占着 → 立预约旗让它交班。轮询永远抢不到（见 docstring）。
        fast, fast_mb = _pick(rows)
        if fast and _remaining() > 900:
            ttl = int(min(_remaining(), 10800))
            if GS.slot_reserve(fast, run_id, ttl=ttl):
                os.environ["EMOS_RESERVED_SLOT"] = str(fast)
                # 2026-11-26（E212）：自己立的旗自己撤。父进程（emos_night）只撤它
                # 自己立的那面，子进程立的旗若没人撤，会挡 lane 到 TTL 到期。
                atexit.register(GS.slot_unreserve, fast, run_id)
                print("  没有空闲的快号 → 给 slot%d 立预约旗（实测 %.2fMB/s×%d并发≈%.1f），"
                      "等 lane 交班" % (fast, fast_mb, _eff_jobs(fast_mb, jobs),
                                       fast_mb * _eff_jobs(fast_mb, jobs)), flush=True)
                return _wait_reserved(fast, "  用预约号 slot%d（本窗口已立旗）")

        if _remaining() < 600:
            print("  窗口剩余不足 10 分钟，本轮不起跑", flush=True)
            return 0
        # 2026-12-12（今夜 2/12）：整池都被夜高峰限速（最快 0.5MB/s < 2.5 闸门）时，
        # 旧逻辑只会「等 10 分钟再试」一直空转到窗口末尾，best-effort 那 10 分钟什么都做不完。
        # 慢 ≠ 死：探针按「本次新增区段」判死号、manifest 跨轮续传不丢字节，
        # 0.5MB/s 在 330 分钟里仍能落 4-5 集。所以直接挑最快的**活号**开跑。
        if os.environ.get("EMOS_ALLOW_SLOW") == "1" and _remaining() > 1200:
            _slow_min = float(os.environ.get("EMOS_SLOW_MIN_MBPS", "0.3"))
            _cand = sorted(((rows.get(n, (0.0, False))[0], n) for n in slot_order(rows)),
                           reverse=True)
            _eligible = [(mb, n) for mb, n in _cand if mb >= _slow_min]
            for _mb, _n in _eligible:
                if GS.slot_lease(_n, run_id, ttl=7200):
                    print("  整池都慢（最快 %.2fMB/s < 闸门 %.1f）→ best-effort 用 slot%d，"
                          "慢≠死，按续传跑" % (_mb, floor, _n), flush=True)
                    return _n
            # 2026-12-16（E663）：够慢号门槛的候选被 lane 占着时，旧逻辑落到下面
            # 「等 10 分钟再试」→ 12-16 夜窗 03:40–07:30 空转 4h：slot1 实测 0.30
            # 被 lane 持着、slot2 0.03 低于门槛。按 E212 同判据给它立预约旗等交班，
            # 不再指望亚秒空隙的 slot_lease 轮询。
            if _eligible and _remaining() > 900:
                _mb, _n = _eligible[0]
                if GS.slot_reserve(_n, run_id, ttl=int(min(_remaining(), 10800))):
                    os.environ["EMOS_RESERVED_SLOT"] = str(_n)
                    atexit.register(GS.slot_unreserve, _n, run_id)
                    print("  整池都慢（最快 %.2fMB/s < 闸门 %.1f）→ 给 slot%d 立预约旗等 lane 交班"
                          % (_mb, floor, _n), flush=True)
                    _got = _wait_reserved(_n, "  用预约号 slot%d（慢池已立旗）")
                    if not _got:
                        GS.slot_unreserve(_n, run_id)
                        os.environ.pop("EMOS_RESERVED_SLOT", None)
                    return _got
        if deadline is not None and datetime.datetime.now() >= deadline:
            if os.environ.get("EMOS_ALLOW_SLOW") == "1":
                # best-effort：闸门是「别把整夜押在慢号上」，不是「宁可不跑」。
                # 探针（EMOS_PROBE_S）会在 10 分钟内判定它到底活不活。
                rows2 = pool_rows()
                for n in slot_order(rows2):
                    if GS.slot_lease(n, run_id, ttl=7200):
                        print("  没有够快的空闲 slot，best-effort 用 slot%d（实测 %.2fMB/s）"
                              % (n, rows2.get(n, (0.0, False))[0]), flush=True)
                        return n
            print("  没有够快的空闲 slot：全线 < %.1fMB/s，已过 %s，本轮不起跑"
                  % (floor, dl or "窗口末尾"), flush=True)
            return 0
        print("  没有够快的空闲 slot，等 10 分钟再试", flush=True)
        time.sleep(600)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--series", required=True)
    ap.add_argument("--year", type=int, default=0)
    ap.add_argument("--eps", default="", help="绝对集号，如 2-5,9")
    ap.add_argument("--target-dir", default="", help="teldrive 目录；缺省按台账里的 {tmdb=} 锚点目录解析")
    ap.add_argument("--tmdb", type=int, default=0)
    ap.add_argument("--season", type=int, default=1)
    ap.add_argument("--min-quality", default="720p", help="实测画质低于此档不导入（默认 720p）")
    ap.add_argument("--list", action="store_true")
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--limit", type=int, default=3)
    a = ap.parse_args()

    e = Emos().login()
    s = e.find_series(a.series, a.year or None)
    if not s:
        print("  找不到剧:", a.series); return 2
    print("  剧: %s (%s) id=%s" % (s.get("Name"), s.get("ProductionYear"), s.get("Id")))
    eps_list = e.episodes(s["Id"])
    print("  集数:", len(eps_list))

    if a.list:
        for it in eps_list[:5] + eps_list[-2:]:
            ms = QG.select_media_source(it)
            q, w, h = quality_of(ms)
            print("   E%-4s %-22s %-6s %sx%s %.2fGB" % (
                it.get("IndexNumber"), (it.get("Name") or "")[:22], q, w, h,
                (ms.get("Size") or 0) / 1e9))
        return 0

    want = set(parse_eps(a.eps)) if a.eps else set()
    todo = [it for it in eps_list if not want or int(it.get("IndexNumber") or 0) in want]
    # 2026-11-19：emos 同一部剧有「真 4K 2.1GB/14Mbps」也有「1080p remux 13.4GB/32Mbps」。
    # 后者每集 13GB，1342 集要 17TB，本机只剩 35GB 磁盘 —— 全量洗版必须设体积上限。
    # 默认 6GB：能容纳 2-4GB 的高码率 4K，挡住 remux。
    _cap = float(os.environ.get("EMOS_MAX_GB", "6"))
    _over = [it for it in todo if (QG.select_media_source(it).get("Size") or 0) / 1e9 > _cap]
    if _over:
        print("  超过 %.0fGB 上限的 %d 集已跳过（remux 不参与洗版）" % (_cap, len(_over)))
    todo = [it for it in todo
            if (QG.select_media_source(it).get("Size") or 0) / 1e9 <= _cap]
    todo = todo[: a.limit]
    print("  本次处理 %d 集" % len(todo))

    if not a.apply:
        for it in todo:
            ms = QG.select_media_source(it)
            q, w, h = quality_of(ms)
            print("   [dry] E%s %s %s %.2fGB" % (it.get("IndexNumber"), q, h, (ms.get("Size") or 0)/1e9))
        return 0

    run_id = os.environ.get("EMOS_RUN_ID") or ("emos-%d" % os.getpid())
    # 目标目录：只允许落在**台账里已存在的、带 {tmdb=} 锚点**的剧目录。
    # 旧代码缺省写到 `TV/国漫/<剧名>`，于是 Emby 另建同名剧、state_key 缺失（2026-11-21 事故）。
    if a.target_dir:
        tdir = a.target_dir.strip("/")
        m = re.search(r"\{tmdb=(\d+)\}", tdir)
        if not m or not re.search(r"/Season\s*\d+$", tdir):
            print("  拒绝：--target-dir 必须形如 TV/<库>/<剧 (年) {tmdb=N}>/Season NN：%s" % tdir)
            return 2
        tmdb = a.tmdb or int(m.group(1))
        lib = tdir.split("/")[1]
    else:
        base, tmdb0, lib = resolve_series_dir(a.series, a.tmdb)
        if not base:
            print("  拒绝：台账里找不到带 {tmdb=} 锚点的《%s》目录 —— 不允许写到无锚点野目录"
                  "（会造成同名剧/五账不平，宁缺毋错）" % a.series)
            return 2
        tmdb = a.tmdb or tmdb0
        tdir = "%s/Season %02d" % (base, a.season)
    print("  目标目录: %s（tmdb=%s lib=%s）" % (tdir, tmdb, lib), flush=True)
    jobs = int(os.environ.get("TG_UPLOAD_JOBS", "8") or 8)
    slot = acquire_slot(run_id, jobs)
    if not slot:
        # 2026-11-25（E210）：「选号闸门主动放弃」不是故障。
        # acquire_slot 的 0 只有一种含义——按设计不起跑（全线低于 floor、
        # 已过 EMOS_WAIT_DEADLINE，或预约号仍被上一集占着且预算不足）。
        # 旧代码把它 return 2，systemd 记 `status=2/INVALIDARGUMENT` +
        # `Failed with result 'exit-code'`，于是每天 09:10 那条「没快号就不跑」
        # 的正常决策变成一条 P1 单元失败，占掉告警位（11-25 08:05 就报了它）。
        # 起跑失败要看 emos_p1.log 的业务行，不要靠退出码表达「今天不跑」。
        print("  本轮不起跑（选号闸门放弃：无满足条件的空闲 slot），正常结束",
              flush=True)
        return 0
    order = slot_order(pool_rows())
    # 2026-11-24：窗口是有墙钟的（systemd TimeoutStartSec=6h）。以前一个 1.6GB 的集
    # 会挨个号硬试（每个 900–2400s 预算），4 个号烧掉 87 分钟仍 0 产出，
    # 首个集就把整夜吃掉。现在：单集最多试 EMOS_TRY_SLOTS 个号（默认不限，夜间设 2），
    # 且每次尝试前先看剩余预算，不够 300s 就不起。
    _cap = int(os.environ.get("EMOS_TRY_SLOTS", "0") or 0)
    done = 0
    attempted = 0
    try:
        env = TC.load_env()
        for it in todo:
            if _remaining() < 420:
                print("  窗口预算只剩 %ds，本轮提前收工" % max(0, int(_remaining())), flush=True)
                break
            url, ms = e.direct_url(it["Id"])
            if not url:
                print("  E%s 无直链，跳过" % it.get("IndexNumber")); continue
            ep = int(it.get("IndexNumber") or 0)
            title = (it.get("Name") or "").strip()
            if re.search(r"(花絮|预告|特典|制作特辑|Making|Trailer|NCOP|NCED)", title, re.I):
                print("  E%s 是花絮/预告（%s），不当作正片导入" % (ep, title[:24])); continue
            q, w, h = quality_of(ms)
            # 源站自报的画质只当线索：低于下限不下载，已有同档/更高档也不算升级。
            if q_rank(q) < q_rank(a.min_quality):
                print("  E%s 源侧 %s（%sx%s）低于 %s，跳过" % (ep, q, w, h, a.min_quality)); continue
            have = existing_best(tmdb, a.season, ep)
            if q_rank(have) >= q_rank(q):
                print("  E%s 已有 %s ≥ 源侧 %s，不算升级，跳过" % (ep, have, q)); continue
            # 2026-11-19 事故：上传 lane 的 run_one.sh 结束时会 rm -rf media.slotN，
            # 我们下载到 media.slotN 的文件会被它顺手删掉，表现为
            # 「下载完成 → 上传 FileNotFoundError」。改用独占目录，谁也别动。
            media_dir = os.path.join("/opt/embytg-runner", "media.emos")
            os.makedirs(media_dir, exist_ok=True)
            tmp = os.path.join(media_dir,
                               "emos_%s_S%02dE%02d.download" % (a.series, a.season, ep))
            # E253 等失败重试：完整文件和分片 manifest 已保留时，按集号+源侧大小
            # 复用本地文件，避免再次下载数 GB；pc_upload 会继续沿用 manifest。
            expected_size = int(ms.get("Size") or 0)
            reuse = None
            prefix = "%s S%02dE%02d - " % (a.series, a.season, ep)
            for _candidate in sorted(os.listdir(media_dir)):
                if not (_candidate.startswith(prefix) and _candidate.endswith(".mkv")):
                    continue
                _path = os.path.join(media_dir, _candidate)
                try:
                    if expected_size > 0 and os.path.getsize(_path) == expected_size:
                        reuse = _path
                        break
                except OSError:
                    continue
            if reuse:
                print("  复用本地完整文件 E%s（%s，跳过源下载）" % (ep, os.path.basename(reuse)), flush=True)
                tmp = reuse
            else:
                print("  下载 E%s 源侧 %s %.2fGB" % (ep, q, expected_size/1e9), flush=True)
                t0 = time.time()
                req = urllib.request.Request(url, headers={"User-Agent": UA})
                with urllib.request.urlopen(req, timeout=600) as r, open(tmp, "wb") as f:
                    while True:
                        chunk = r.read(4 * 1024 * 1024)
                        if not chunk:
                            break
                        f.write(chunk)
                el = max(time.time() - t0, 0.001)
                print("  下载完成 %.2fGB %.1f MB/s" % (os.path.getsize(tmp)/1e9,
                                                    os.path.getsize(tmp)/el/1e6), flush=True)
            # 命名/入库一律按 **ffprobe 实测**，不照抄源站标签（2026-11-21 假 720p 事故）。
            rw, rh = probe_dims(tmp)
            real_q = quality_from_dims(rw, rh) if (rw or rh) else q
            if (rw or rh) and real_q != q:
                print("  E%s 源站标 %s，实测 %s（%sx%s），按实测处理" % (ep, q, real_q, rw, rh), flush=True)
            if q_rank(real_q) < q_rank(a.min_quality):
                print("  E%s 实测 %sx%s = %s 低于 %s，丢弃（源站虚标）" % (ep, rw, rh, real_q, a.min_quality))
                os.remove(tmp); continue
            if q_rank(real_q) <= q_rank(have):
                print("  E%s 实测 %s 不优于已有 %s，丢弃" % (ep, real_q, have))
                os.remove(tmp); continue
            name = "%s S%02dE%02d - %s.mkv" % (a.series, a.season, ep, real_q)
            dest = os.path.join("/opt/embytg-runner", "media.emos", name)
            os.replace(tmp, dest)
            parts = None
            # 快的号先试；超时要换号续传（manifest 认已完成区段），不能一失败就丢集
            attempted += 1
            tries = [slot] + [x for x in order if x != slot]
            if _cap > 0:
                tries = tries[:_cap]
            ep_t0 = time.time()
            ep_cap = float(os.environ.get("EMOS_EP_MAX_S", "0") or 0)
            for try_slot in tries:
                if try_slot != slot and not GS.slot_lease(try_slot, run_id, ttl=7200):
                    continue
                for _att in range(2):        # 每号最多两次：探针（短）→ 整预算续传
                    if _remaining() < 300:
                        print("  E%s 剩余预算 < 300s，不再开新号，留到下一轮" % ep, flush=True)
                        break
                    if ep_cap and time.time() - ep_t0 > ep_cap:
                        print("  E%s 单集已耗 %ds > %ds，放弃换号，留到下一轮"
                              % (ep, int(time.time() - ep_t0), int(ep_cap)), flush=True)
                        break
                    _before = 0
                    try:
                        _before = _mani_parts(name)
                        parts = TC.upload(env, try_slot, dest)
                    except (Exception, SystemExit) as ex:
                        print("  slot%d 上传失败: %s" % (try_slot, str(ex)[:100]), flush=True)
                        # 2026-12-12：凭据被 lane 占着 = 排队，不是号死。
                        # 昨夜 E208 两次下载完 1.3GB 都在这判死，整晚 4 集 0 产出。
                        if isinstance(ex, TC.SlotBusy):
                            print("  slot%d 凭据被 lane 占着（排队，不是死号），换号不换集"
                                  % try_slot, flush=True)
                            break
                        # 探针判定用 manifest 增量：本次新增区段 = 慢但活着（续传不丢字节）；
                        # 0 新增 = 死号，换下一个。
                        _prog = _mani_parts(name) - _before
                        if _prog > 0 and _att == 0:
                            os.environ.pop("EMOS_PROBE_S", None)
                            print("  slot%d 探针新增 %d 个区段（活着），给整预算续传"
                                  % (try_slot, _prog), flush=True)
                            continue
                        print("  slot%d 本次新增 %d 个区段（%s）"
                              % (try_slot, _prog, "活着但不快" if _prog else "死号"),
                              flush=True)
                        break
                    else:
                        os.environ.pop("EMOS_PROBE_S", None)
                        break
                if try_slot != slot:
                    GS.slot_release(try_slot, run_id)   # 借来的号用完立刻还，别占 2h
                if parts:
                    break
            if not parts:
                print("  全部 slot 上传失败，保留文件: %s" % dest, flush=True)
                continue
            fid = TC.register(tdir, name, parts)
            # 旧代码只写 teldrive；不写 tg.db 就是「五账里少一本」，对账只比总数发现不了。
            if tmdb and not register_tgdb(tdir, fid, name, parts, tmdb, lib):
                print("  tg.db 登记失败：本条留在 teldrive 但不计入台账，需人工复核", flush=True)
            write_nfo(os.path.join(MNT_HOST, tdir), name, it, season=a.season)
            cpath = os.path.join("/mnt/embytg", tdir, name)
            # 2026-11-25（E208）：旧代码「送扫 → 直接删本地 → 记完成」，不看 Emby 有没有建出条目。
            # 实测 E52 送扫时挂载还看不见文件（rclone DirCache 10m），Created=0 被当成成功，
            # Emby 直到 08:50 仍无 E52，而窗口已经报「入库完成」—— 缺口永远不缩小的根因。
            item = scan_and_verify(cpath, tdir)
            os.remove(dest)                     # 字节已在 TG/teldrive，本地副本不再需要
            if not item:
                pending_add(cpath, tdir)
                print("  E%d 已进 teldrive，但 Emby 未建出条目（留待扫队列，不计完成）" % ep,
                      flush=True)
                continue
            pending_del(cpath)
            done += 1
            print("  E%d 入库完成（本轮 %d/%d，Emby=%s）" % (ep, done, attempted, item.get("Id")),
                  flush=True)
            rs_scan_after_ingest()          # E378：台账自己收口，不等别的链路扫
        if attempted and not done:
            # 以前这里无条件 return 0 → 上层把「上传全失败、库里根本没有这一集」
            # 也计成成功（2026-11-24 E43：4 个号全超时，rc=0）。
            print("  本轮 %d 集全部上传失败，0 集入库" % attempted, flush=True)
            return 3
        return 0
    finally:
        GS.slot_release(slot, run_id)


if __name__ == "__main__":
    sys.exit(main())

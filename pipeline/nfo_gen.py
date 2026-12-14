#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""NFO 前置生成器：并发直连 TMDB 为所有电影/剧集生成标准 NFO + poster。

思路（对应用户的"NFO 前置加速"方案）：
  - 文件名已带 {tmdb=ID} 锚点，无需再搜索，直接按 ID 拉 TMDB detail 中文元数据。
  - 32 线程并发直连 api.themoviedb.org（比 Emby 单线程 provider 快几十倍）。
  - 生成标准 NFO：
      电影:  <电影目录>/<电影文件名>.nfo  (与媒体文件同名)
      剧集:  <Series 目录>/tvshow.nfo  (Kodi/Emby 剧集约定文件名)
  - 下载 poster 到同目录 (poster.jpg / poster.png)。
  - 之后把 Emby 库改成只读 NFO，扫描即为纯本地，秒级完成。

用法 (在 /opt/embytg/pipeline 下):
  python3 nfo_gen.py --scan            # 只列出待生成清单，不写文件
  python3 nfo_gen.py                   # 全量并发生成
  python3 nfo_gen.py --workers 48      # 指定并发数
"""
import html, json, os, re, sys, time, urllib.request, urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed

from embytg_conf import cfg  # 统一配置真源: /opt/embytg/config.json

MOUNT = cfg("mount")
HERE_LOGS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "logs")
TMDB_API = cfg("tmdb_api")
TMDB_TK = cfg("tmdb_token")
UA = cfg("ua")
HDR = {"Authorization": "Bearer " + TMDB_TK, "User-Agent": UA, "Accept": "application/json"}

MOVIE_EXT = (".mp4", ".mkv", ".mov", ".avi", ".wmv", ".ts", ".m2ts", ".flv", ".rmvb", ".webm", ".iso")
ZERO_WIDTH_RE = re.compile(r"[\u200b\u200c\u200d\u2060\ufeff]")
IMG_EXT = (".jpg", ".jpeg", ".png", ".webp")
HAN_RE = re.compile(r"[\u4e00-\u9fff]")

TMDB_GENRES = {
    28: "动作", 12: "冒险", 16: "动画", 35: "喜剧", 80: "犯罪", 99: "纪录",
    18: "剧情", 10751: "家庭", 14: "奇幻", 36: "历史", 27: "恐怖", 10402: "音乐",
    9648: "悬疑", 10749: "爱情", 878: "科幻", 10770: "电视电影", 53: "惊悚",
    10752: "战争", 37: "西部",
}
TMDB_TV_GENRES = {
    10759: "动作冒险", 16: "动画", 35: "喜剧", 80: "犯罪", 99: "纪录", 18: "剧情",
    10751: "家庭", 10762: "儿童", 9648: "悬疑", 10763: "新闻", 10764: "真人秀",
    10765: "科幻奇幻", 10766: "肥皂剧", 10767: "脱口秀", 10768: "战争政治", 37: "西部",
}


def http_json(url):
    r = urllib.request.Request(url, headers=HDR)
    try:
        with urllib.request.urlopen(r, timeout=20) as f:
            return json.loads(f.read().decode("utf-8", "ignore"))
    except Exception:
        return {}


def gen_names(genre_ids, tv=False):
    m = TMDB_TV_GENRES if tv else TMDB_GENRES
    return [m.get(g, "") for g in (genre_ids or []) if m.get(g)]


def xml_esc(s):
    if not s:
        return ""
    return (str(s).replace("&", "&amp;").replace("<", "&lt;")
            .replace(">", "&gt;").replace('"', "&quot;"))


def clean_title(text):
    """NFO/目录名/TMDb 标题统一清洗：XML 实体、零宽字符、首尾空白。"""
    s = html.unescape(text or "")
    s = ZERO_WIDTH_RE.sub("", s)
    return s.strip()


def folder_title(dirpath):
    """从 Series 目录名提取人工维护的标题，去掉年份和 tmdb 锚点。"""
    base = os.path.basename(os.path.normpath(dirpath))
    base = re.sub(r"\s*\{tmdb=\d+\}\s*$", "", base, flags=re.I)
    base = re.sub(r"\s*\(\d{4}\)\s*$", "", base)
    return clean_title(base)


def has_han(text):
    return bool(HAN_RE.search(text or ""))


def _han_chars(s):
    return {ch for ch in (s or "") if "\u3400" <= ch <= "\u9fff"}


def _warn_identity(dirpath, tmdb_id, tmdb_name, folder):
    """把「TMDB 名与目录名毫无交集」的绑定记下来，供人工复核。

    2026-12-11（巡检）：目录 `冬城猎凶 (2026) {tmdb=1}` 拿到的是 TMDB id=1
    （冰上恋人 / Pride 2004），tvshow.nfo 被写成 `<title>冰上恋人</title>`，
    post_ingest ⑤ Series 身份直接 FAIL。判据必须在这里挡住：目录名是入库时
    确认过的身份，TMDB 名字只在「确实是同一部剧」时才能覆盖它。
    """
    rec = {"ts": time.strftime("%F %T"), "dir": dirpath, "tmdb": tmdb_id,
           "tmdb_name": tmdb_name, "folder": folder}
    try:
        os.makedirs(HERE_LOGS, exist_ok=True)
        with open(os.path.join(HERE_LOGS, "nfo_gen_identity_warns.jsonl"),
                  "a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    except OSError:
        pass


def tv_display_title(md, dirpath):
    """TMDB 中文名优先；缺中文译名时用中文目录名兜底，避免写进英文标题。

    2026-12-03（罚罪2）：TMDB 的中文名会被改成「原名+0」（实测 tv/296146 的
    zh-CN name 与 original_name 都是 `罚罪0`，而真实剧名是《罚罪2》续集）。
    0 不是合法的季号后缀，这种名字只可能是上游改坏的数据；目录名是入库时
    人工/TODB 确认过的，优先用它。判据收紧到「只差一个尾数 0」，不做模糊匹配。

    2026-12-11：再加一道「身份闸」——TMDB 名字与目录名都是中文却完全没有
    共同汉字时，判定为**绑错作品**（实测 tmdb=1 把《冰上恋人》写进了
    《冬城猎凶》的 tvshow.nfo，Emby 身份校验 FAIL）。绑定不成立时以目录名
    为准，并把这次可疑绑定写进 logs/nfo_gen_identity_warns.jsonl。
    """
    tmdb_name = clean_title(md.get("name"))
    original_name = clean_title(md.get("original_name"))
    folder = folder_title(dirpath)
    if has_han(tmdb_name):
        m = re.match(r"^(.*?[\u3400-\u9fff])0$", tmdb_name)
        if m and folder.startswith(m.group(1)) \
                and folder[len(m.group(1)):].isdigit():
            return folder
        tmdb_id = int(md.get("id") or 0)
        if has_han(folder):
            if tmdb_id and tmdb_id < 2:
                _warn_identity(dirpath, tmdb_id, tmdb_name, folder)
                return folder
            if not (_han_chars(tmdb_name) & _han_chars(folder)) \
                    and not (tmdb_name in folder or folder in tmdb_name):
                _warn_identity(dirpath, tmdb_id, tmdb_name, folder)
                return folder
        return tmdb_name
    if has_han(folder):
        return folder
    return tmdb_name or original_name or folder


def write_minimal_nfo(path, title="", year=""):
    """查无此片时的最小 NFO：只有片名/年份。

    2026-12-01：C4 契约要求「每条视频都有同名 .nfo」。TMDB 查不到的片子
    （中文库没有的冷门片，实测 10 部卡在 其他片/），fetch_movie 返回 nfo=None，
    调用方误当成功 → 侧车永远缺。这类片子仍然要能被 Emby 认出来，
    写最小 NFO（133 字节量级）比「没有 NFO」好得多。
    """
    base = os.path.splitext(path)[0]
    nfo = base + ".nfo"
    if not title:
        title = os.path.basename(base)
    rows = ['<?xml version="1.0" encoding="utf-8" standalone="yes"?>',
            "<movie>",
            "  <title>%s</title>" % xml_esc(title),
            "  <year>%s</year>" % (year or ""),
            "</movie>"]
    with open(nfo, "w", encoding="utf-8") as f:
        f.write("\n".join(rows) + "\n")
    return nfo


def write_movie_nfo(path, md):
    """电影 NFO：与媒体文件同名 .nfo。"""
    base = os.path.splitext(path)[0]
    nfo = base + ".nfo"
    # 同一分类目录下有多部电影，poster 必须与媒体文件同名，不能共用 poster.jpg
    poster = base + "-poster.jpg"
    g = gen_names(md.get("genres") and [x.get("id") for x in md.get("genres")] or [])
    rows = [
        '<?xml version="1.0" encoding="utf-8"?>',
        "<movie>",
        "  <title>%s</title>" % xml_esc(md.get("title") or md.get("original_title") or os.path.basename(base)),
        "  <originaltitle>%s</originaltitle>" % xml_esc(md.get("original_title") or ""),
        "  <year>%s</year>" % ((md.get("release_date") or "")[:4]),
        "  <releasedate>%s</releasedate>" % (md.get("release_date") or ""),
        "  <runtime>%s</runtime>" % (md.get("runtime") or ""),
        "  <plot>%s</plot>" % xml_esc(md.get("overview") or ""),  # NFO 标准字段是 plot；<overview> 会被 BaseNfoParser 的 default 分支 SkipAsync 丢弃
        "  <tagline>%s</tagline>" % xml_esc(md.get("tagline") or ""),
        "  <vote>%s</vote>" % (md.get("vote_average") or ""),
        "  <status>%s</status>" % (md.get("status") or ""),
        "  <tmdbid>%s</tmdbid>" % md.get("id"),
        "  <imdbid>%s</imdbid>" % ((md.get("imdb_id") or "").replace("tt", "")),
        "  <country>%s</country>" % xml_esc(",".join(x.get("name") or "" for x in md.get("production_countries") or [])),
    ]
    for gname in g:
        rows.append("  <genre>%s</genre>" % xml_esc(gname))
    for x in (md.get("production_companies") or [])[:3]:
        rows.append("  <studio>%s</studio>" % xml_esc(x.get("name") or ""))
    for c in (md.get("credits") and (md.get("credits").get("cast") or []))[:20] or []:
        rows.append("  <actor>")
        rows.append("    <name>%s</name>" % xml_esc(c.get("name") or ""))
        rows.append("    <role>%s</role>" % xml_esc(c.get("character") or ""))
        rows.append("    <order>%s</order>" % (c.get("order") or ""))
        rows.append("  </actor>")
    for c in (md.get("credits") and (md.get("credits").get("crew") or []))[:6] or []:
        if (c.get("job") or "").lower() in ("director", "writer", "producer"):
            rows.append("  <director>%s</director>" % xml_esc(c.get("name") or ""))
    rows.append("</movie>")
    with open(nfo, "w", encoding="utf-8") as f:
        f.write("\n".join(rows) + "\n")
    poster_path = dl_poster(md.get("poster_path"), poster)
    return nfo, poster_path


def write_tv_nfo(dirpath, md):
    """剧集 NFO：Series 目录 tvshow.nfo。"""
    nfo = os.path.join(dirpath, "tvshow.nfo")
    poster = os.path.join(dirpath, "poster.jpg")
    display_title = tv_display_title(md, dirpath)
    g = gen_names([x.get("id") for x in md.get("genres") or []], tv=True)
    rows = [
        '<?xml version="1.0" encoding="utf-8"?>',
        "<tvshow>",
        "  <title>%s</title>" % xml_esc(display_title),
        "  <originaltitle>%s</originaltitle>" % xml_esc(md.get("original_name") or ""),
        "  <year>%s</year>" % ((md.get("first_air_date") or "")[:4]),
        "  <premiered>%s</premiered>" % (md.get("first_air_date") or ""),
        "  <status>%s</status>" % (md.get("status") or ""),
        "  <runtime>%s</runtime>" % (md.get("episode_run_time") or [0])[0],
        "  <plot>%s</plot>" % xml_esc(md.get("overview") or ""),  # NFO 标准字段是 plot；<overview> 会被 BaseNfoParser 的 default 分支 SkipAsync 丢弃
        "  <vote>%s</vote>" % (md.get("vote_average") or ""),
        "  <tmdbid>%s</tmdbid>" % md.get("id"),
        "  <country>%s</country>" % xml_esc(",".join(str(x) for x in (md.get("origin_country") or []))),
    ]
    for gname in g:
        rows.append("  <genre>%s</genre>" % xml_esc(gname))
    for x in (md.get("networks") or [])[:3]:
        rows.append("  <studio>%s</studio>" % xml_esc(x.get("name") or ""))
    for c in (md.get("credits") and (md.get("credits").get("cast") or []))[:20] or []:
        rows.append("  <actor>")
        rows.append("    <name>%s</name>" % xml_esc(c.get("name") or ""))
        rows.append("    <role>%s</role>" % xml_esc(c.get("character") or ""))
        rows.append("    <order>%s</order>" % (c.get("order") or ""))
        rows.append("  </actor>")
    for c in (md.get("credits") and (md.get("credits").get("crew") or []))[:6] or []:
        if (c.get("job") or "").lower() in ("director", "producer"):
            rows.append("  <director>%s</director>" % xml_esc(c.get("name") or ""))
    rows.append("</tvshow>")
    with open(nfo, "w", encoding="utf-8") as f:
        f.write("\n".join(rows) + "\n")
    poster_path = dl_poster(md.get("poster_path"), poster)
    return nfo, poster_path


def dl_poster(poster_path, dest):
    if not poster_path:
        return None
    url = "https://image.tmdb.org/t/p/w500" + poster_path
    try:
        r = urllib.request.Request(url, headers={"User-Agent": UA})
        with urllib.request.urlopen(r, timeout=20) as f:
            data = f.read()
        with open(dest, "wb") as f:
            f.write(data)
        return dest
    except Exception:
        return None


ID_RE = re.compile(r"[{[]tmdb(?:id)?[-=](\d+)[}\]]", re.I)


def scan():
    """遍历挂载，收集 (kind, id, name, dirpath, mediafile) 清单。"""
    movies, series = [], []
    seen = set()
    # Movies
    mdir = os.path.join(MOUNT, "Movies")
    for root, dirs, files in os.walk(mdir):
        for fn in files:
            ext = os.path.splitext(fn)[1].lower()
            if ext in IMG_EXT or ext == ".nfo":
                continue
            if ext not in MOVIE_EXT:
                continue
            m = ID_RE.search(fn)
            if not m:
                continue
            mid = m.group(1)
            base = os.path.splitext(fn)[0]
            key = ("movie", mid)
            if key in seen:
                continue
            seen.add(key)
            movies.append({"kind": "movie", "id": mid, "name": base,
                           "dir": root, "media": os.path.join(root, fn)})
    # TV series (文件夹)
    tvdir = os.path.join(MOUNT, "TV")
    for root, dirs, files in os.walk(tvdir):
        # 只处理含 Season NN 子目录的 Series 文件夹
        if any(re.match(r"^Season\s*\d+", d) for d in dirs):
            m = ID_RE.search(os.path.basename(root))
            if not m:
                continue
            sid = m.group(1)
            key = ("tv", sid)
            if key in seen:
                continue
            seen.add(key)
            series.append({"kind": "tv", "id": sid,
                           "name": os.path.basename(root), "dir": root})
    return movies, series


def nfo_paths(it):
    """返回该项应有的 (nfo, poster) 路径。电影与媒体同名，剧集在 Series 根目录。"""
    if it["kind"] == "movie":
        base = os.path.splitext(it["media"])[0]
        return base + ".nfo", base + "-poster.jpg"
    return os.path.join(it["dir"], "tvshow.nfo"), os.path.join(it["dir"], "poster.jpg")


def _nfo_ok(p):
    """NFO 是否写过：**存在且非空**即可，不按字节数猜、也不读内容。

    2026-12-01：旧判据 `getsize(nfo) > 200` 把法证先锋的 tvshow.nfo（180B，
    title/year/uniqueid=4114 的最小身份锚点；目录 `{tmdb=254090}` 那个 id 在
    TMDB 已 404）判成「没写过」，于是每个 nfo_gen 进程都去 TMDB 拉 254090 →
    固定 fail 1 条，把真正的失败淹掉（E143 告警疲劳的同一课）。

    为什么不读内容确认 `<title>`：挂载是 TG 后端，open() 要真取文件；全库
    476 个 <200B 的 NFO，每轮开一遍就是几分钟的冷读。内容是否正确由
    post_ingest ④ 验收与 nfo_src_audit 负责（它们只看本次入库的少量文件），
    nfo_gen 只回答「有没有写过」。
    """
    try:
        return os.path.exists(p) and os.path.getsize(p) > 0
    except OSError:
        return False


NO_POSTER_STATE = os.path.join(HERE_LOGS, "nfo_no_poster.json")
NO_POSTER_RECHECK_SEC = int(os.environ.get("NFO_NO_POSTER_RECHECK_SEC", str(7 * 86400)))


def _no_poster_load():
    try:
        d = json.load(open(NO_POSTER_STATE, encoding="utf-8"))
        return d if isinstance(d, dict) else {}
    except Exception:                                          # noqa: BLE001
        return {}


def _no_poster_save(d):
    try:
        os.makedirs(HERE_LOGS, exist_ok=True)
        tmp = NO_POSTER_STATE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(d, f, ensure_ascii=False)
        os.replace(tmp, NO_POSTER_STATE)
    except Exception:                                          # noqa: BLE001
        pass


def note_no_poster(vid, now=None):
    """TMDB 明确回 `poster_path = null` → 记下来，别每轮都当「还没做」。"""
    d = _no_poster_load()
    d[str(vid)] = int(now or time.time())
    if len(d) > 50000:                                         # 20 万集也别无限长
        for k, _v in sorted(d.items(), key=lambda kv: kv[1])[:len(d) - 50000]:
            d.pop(k, None)
    _no_poster_save(d)


def poster_absent(vid, now=None):
    """该 id 在 TTL 内被确认「TMDB 没有海报」。过期后重新问一次（图可能会补上）。"""
    ts = _no_poster_load().get(str(vid))
    if not ts:
        return False
    return (now or time.time()) - float(ts) < NO_POSTER_RECHECK_SEC


def already_done(it):
    """E012 增量判据：NFO 与 poster 都已存在且非空 → 跳过，避免每次全量重写
    4577 个文件把 vfs cache 写爆（teldrive 每个小文件上传要发一条 TG 消息，
    1.3s/个，9147 个积压要 50-90 分钟，且下次重启会卡在 cache 恢复阶段）。"""
    nfo, poster = nfo_paths(it)
    try:
        if not _nfo_ok(nfo):
            return False
        if os.path.exists(poster) and os.path.getsize(poster) > 1000:
            return True
        # E402：TMDB 对一部分条目就是没有 poster_path（实测 6 条：头号粉丝/破暗/
        # 饥明/爱上透明的你/法医缉凶/しゃばけ，接口原样回 null）。旧判据只看
        # 「海报文件在不在」，于是这些条目**永远**是「未完成」：每跑一次 nfo_gen
        # 就重拉一次 detail、重写一次 NFO（挂载是 TG 后端，一次写=一条 TG 消息），
        # 最后还打印 `ok=6` 假装干活了。判据必须区分「还没下」与「没有可下的」。
        return poster_absent(it["id"])
    except OSError:
        return False


def overview_with_en_fallback(md, kind, mid):
    """zh-CN 无简介时按 en-US 兜底（E572），只补 overview，其余字段仍以 zh-CN 为准。

    为什么：NFO 的 <plot> 为空 = Emby 条目 Overview 为空，用户看到的是「无简介」；
    英文简介比空好，且 nfo_episodes_tmdb.py:265 的剧集标题早有同一条 en-US 兜底
    （项目内唯一先例，不是新造轮子）。失败或两边都空 → 保持空，不写盘假装完成。
    """
    if md.get("overview"):
        return md
    en = http_json("%s/%s/%s?language=en-US" % (TMDB_API, kind, mid))
    if not en or not en.get("overview"):
        return md
    md = dict(md)
    md["overview"] = en["overview"]
    return md


def fetch_movie(it):
    md = http_json("%s/movie/%s?language=zh-CN&append_to_response=credits" % (TMDB_API, it["id"]))
    if not md or not md.get("id"):
        return it, None
    md = overview_with_en_fallback(md, "movie", it["id"])
    try:
        if not md.get("poster_path"):
            note_no_poster(it["id"])
        nfo, poster = write_movie_nfo(it["media"], md)
        return it, {"nfo": nfo, "poster": poster, "name": md.get("title") or md.get("original_title")}
    except Exception as e:
        return it, {"err": str(e)[:80]}


def fetch_tv(it):
    md = http_json("%s/tv/%s?language=zh-CN&append_to_response=credits" % (TMDB_API, it["id"]))
    if not md or not md.get("id"):
        return it, None
    md = overview_with_en_fallback(md, "tv", it["id"])
    try:
        if not md.get("poster_path"):
            note_no_poster(it["id"])
        nfo, poster = write_tv_nfo(it["dir"], md)
        return it, {"nfo": nfo, "poster": poster, "name": tv_display_title(md, it["dir"])}
    except Exception as e:
        return it, {"err": str(e)[:80]}




def backfill_missing_genres(apply=False, limit=0):
    """2026-11-30（E245）：给"有 TMDB id 但 Emby 无 genres"的电影补 NFO。

    周检把 224 部（报告口径 141，之后又入库了）分成两类：
      · 有 TMDB id  → **可修**：按 id 取元数据重写 NFO（复用 fetch_movie）
      · 没有 TMDB id → **不可修**：只能靠人工/改名搜索，单独列出，不假装能修
    只重写 NFO，不动媒体文件；写完由调用方决定是否送扫。
    """
    import json as _json
    import urllib.parse as _up
    import urllib.request as _ur
    import embytg_conf as _C
    T = _C.cfg("emby_api_key") or _C.cfg("emby_token") or ""
    BASE = (_C.cfg("emby_url", "http://127.0.0.1:8096") or "").rstrip("/")
    MNT = (_C.cfg("mount", "/opt/embytg/mnt/embytg") or "").rstrip("/")
    qs = _up.urlencode({"IncludeItemTypes": "Movie", "Recursive": "true",
                        "Fields": "Genres,ProviderIds,Path", "Limit": "8000", "api_key": T})
    data = _json.load(_ur.urlopen(BASE + "/Items?" + qs, timeout=240))
    items = [i for i in (data.get("Items") or []) if not (i.get("Genres") or [])]
    fixable = [i for i in items if (i.get("ProviderIds") or {}).get("Tmdb")]
    unfixable = [i for i in items if not (i.get("ProviderIds") or {}).get("Tmdb")]
    print("  无 genres: %d 部；可修（有 TMDB id）%d；不可修（无 id）%d"
          % (len(items), len(fixable), len(unfixable)))
    for i in unfixable[:10]:
        print("     不可修: %s" % str(i.get("Name"))[:30])
    done = 0
    for it in (fixable[:limit] if limit else fixable):
        path = str(it.get("Path") or "")
        host = MNT + path[len("/mnt/embytg"):] if path.startswith("/mnt/embytg") else path
        if not os.path.exists(host):
            continue
        if not apply:
            done += 1
            continue
        _, res = fetch_movie({"id": str((it.get("ProviderIds") or {}).get("Tmdb")), "media": host})
        if res and res.get("nfo"):
            done += 1
    print("  %s：%s %d 部" % ("APPLY" if apply else "DRY", "已补" if apply else "将补", done))
    return done


USAGE = """用法（在 /opt/embytg/pipeline 下）:
  python3 nfo_gen.py --scan                 只列待生成清单，不写文件
  python3 nfo_gen.py                        增量生成（NFO+poster 已齐的跳过）
  python3 nfo_gen.py --force                全量重写
  python3 nfo_gen.py --workers 48           并发数（默认 32）
  python3 nfo_gen.py --kind tv|movie        只处理剧集/电影
  python3 nfo_gen.py --genres-only [--apply]  只补「有 TMDB id 但无 genres」的电影 NFO
"""


def _parse_args(argv):
    """E402：**未知参数一律拒绝，`-h/--help` 只打印用法。**

    事故现场：2026-12-07 09:26 我为看用法跑了 `nfo_gen.py --help`，脚本不认这个
    参数、也没在任何地方校验，直接按「无参数 = 增量生成」跑了起来（扫全库、
    32 线程写了 6 个 NFO，输出 `完成 ok=6 ...`）。`--help` 是只读语义，却做了写操作；
    同理任意拼错的参数（--scna、--frce）都会静默退化成默认行为 —— 而默认行为是
    全库写盘，代价与参数名无关。判据必须落在「参数白名单」上：不认识的直接 rc=2，
    不进 scan()、不碰挂载。
    """
    flags = {"--scan", "--force", "--genres-only", "--apply"}
    opts = {"--workers", "--kind"}
    out = {"scan": False, "force": False, "genres_only": False, "apply": False,
           "workers": 32, "kind": "all"}
    i = 0
    while i < len(argv):
        x = argv[i]
        if x in ("-h", "--help"):
            print(USAGE)
            return None
        if x in flags:
            out[x[2:].replace("-", "_")] = True
            i += 1
            continue
        if x in opts:
            if i + 1 >= len(argv):
                print("nfo_gen: %s 缺少取值\n%s" % (x, USAGE), file=sys.stderr)
                sys.exit(2)
            v = argv[i + 1]
            if x == "--workers":
                try:
                    out["workers"] = max(1, int(v))
                except ValueError:
                    print("nfo_gen: --workers 需要整数，收到 %r" % v, file=sys.stderr)
                    sys.exit(2)
            else:
                if v not in ("all", "movie", "tv"):
                    print("nfo_gen: --kind 只能是 all/movie/tv，收到 %r" % v, file=sys.stderr)
                    sys.exit(2)
                out["kind"] = v
            i += 2
            continue
        print("nfo_gen: 未知参数 %r（不认识就当默认行为跑全库写盘太危险）\n%s" % (x, USAGE),
              file=sys.stderr)
        sys.exit(2)
    return out


def main():
    args = _parse_args(sys.argv[1:])
    if args is None:                      # --help：只打印用法，不扫库、不写盘
        return 0
    scan_only = args["scan"]
    force = args["force"]
    workers = args["workers"]
    kind = args["kind"]
    movies, series = scan()
    if args["genres_only"]:
        backfill_missing_genres(apply=args["apply"])
        return
    if kind == "movie":
        series = []
    elif kind == "tv":
        movies = []
    print("# 扫描挂载 %s" % MOUNT)
    print("# 电影 %d 个 / 剧集 %d 部 (kind=%s)" % (len(movies), len(series), kind), flush=True)
    if scan_only:
        for it in movies[:5]:
            print("   movie %s  %s" % (it["id"], it["name"]))
        for it in series[:5]:
            print("   tv    %s  %s" % (it["id"], it["name"]))
        return
    # E012 增量模式：NFO+poster 都齐的直接跳过，避免每次全量重写把 vfs cache 写爆
    if not force:
        n_m, n_s = len(movies), len(series)
        movies = [m for m in movies if not already_done(m)]
        series = [s for s in series if not already_done(s)]
        skipped = (n_m - len(movies)) + (n_s - len(series))
        if skipped:
            print("# 增量：跳过已完成 %d 项，待处理 %d 项（--force 可强制全量）"
                  % (skipped, len(movies) + len(series)), flush=True)
    todo = movies + series
    if not todo:
        print("# 无待处理项，退出", flush=True)
        return
    print("# 并发 %d 线程生成 NFO+poster ..." % workers, flush=True)
    ok = fail = nposter = 0
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = {}
        for it in movies:
            futs[ex.submit(fetch_movie, it)] = it
        for it in series:
            futs[ex.submit(fetch_tv, it)] = it
        for n, f in enumerate(as_completed(futs), 1):
            it, res = f.result()
            if res and res.get("nfo"):
                ok += 1
                if res.get("poster"):
                    nposter += 1
                if n % 500 == 0:
                    print("   .. %d/%d  ok=%d poster=%d fail=%d  %.1fs" % (n, len(todo), ok, nposter, fail, time.time() - t0), flush=True)
            else:
                fail += 1
                print("   ! %s id=%s %s" % (it["kind"], it["id"], (res or {}).get("err", "no nfo")), file=sys.stderr, flush=True)
    print("# 完成 ok=%d poster=%d fail=%d / %.1fs" % (ok, nposter, fail, time.time() - t0), flush=True)


if __name__ == "__main__":
    main()

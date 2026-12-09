#!/usr/bin/env python3
"""poster_repair.py —— 补回"台账说有海报、磁盘其实没有"的片子。

2026-12-09：用户报「很多封面加载不出来」。
实测：catalog 6031 条本地海报里 12 条磁盘确实没有（改名/落地时的竞态），
而这几条恰好都是最新入库的，第一页就能看到 6 个破图，观感很差。

做法：对每条缺失项
  1. 从 catalog.poster 的路径推出所在目录 + 媒体文件名（`... - 1080p.mp4`）
  2. 用 TMDB 详情接口取 poster_path
  3. 下载到 `<媒体名>-poster.jpg`（与库内命名一致），失败则退回 `.poster.jpg`
  4. 回写 catalog.poster

用法：
    python3 poster_repair.py --dry-run
    python3 poster_repair.py --apply
"""
import argparse
import json
import os
import sqlite3
import sys
import time
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
DB = os.path.join(HERE, "tg.db")
MNT = "/opt/embytg/mnt/embytg"
LOG = os.path.join(HERE, "logs", "poster_repair.log")


def log(msg):
    line = "%s %s" % (time.strftime("%Y-%m-%d %H:%M:%S"), msg)
    print(line)
    try:
        with open(LOG, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:                                          # noqa: BLE001
        pass


def tmdb_key():
    import embytg_conf as C
    return C.cfg("tmdb_api_key") or C.cfg("tmdb_key") or ""


def tmdb_poster(tid, kind, key):
    path = "tv" if kind == "tv" else "movie"
    url = "https://api.themoviedb.org/3/%s/%d?api_key=%s&language=zh-CN" % (path, tid, key)
    try:
        with urllib.request.urlopen(url, timeout=25) as r:
            d = json.loads(r.read().decode("utf-8", "ignore"))
        return d.get("poster_path") or ""
    except Exception:                                          # noqa: BLE001
        return ""


def media_stem(reldir, tid):
    """在目录里找这条片子的媒体文件名（去掉扩展名），用来命名 poster。"""
    try:
        names = os.listdir(reldir)
    except OSError:
        return ""
    for n in sorted(names):
        if "{tmdb=%d}" % tid in n and n.lower().endswith((".mp4", ".mkv", ".m4v", ".mov")):
            return os.path.splitext(n)[0]
    return ""


def media_base(tid):
    """从台账取这部片的**媒体文件路径**（去掉扩展名），返回绝对路径。

    2026-12-09：为什么需要 —— catalog.poster 本身可能是错的（实测 让子弹飞/走私/追龙
    三条都写成 `Movies/动作片/.poster.jpg`，即分类目录级的共用海报）。旧代码拿
    「catalog.poster 的目录」当电影目录，`media_stem()` 在分类目录里找不到媒体文件 →
    退回 `分类目录/.poster.jpg` → **一部片下载的海报盖掉另一部**，而且真正存在的
    同目录侧车 `… - 1080p-poster.jpg` 被无视。所以定位必须以台账里的媒体 rel 为准。
    """
    try:
        con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=30)
        r = con.execute("select rel from resource_state where kind='movie' and tmdb=?"
                        " order by size desc limit 1", (tid,)).fetchone()
        con.close()
    except Exception:                                          # noqa: BLE001
        return ""
    if not r or not r[0]:
        return ""
    return os.path.join(MNT, os.path.splitext(r[0])[0])


def missing_rows():
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=30)
    rows = con.execute("select tmdb_id, kind, poster from catalog").fetchall()
    con.close()
    out = []
    for tid, kind, p in rows:
        p = p or ""
        if not p.startswith("local:"):
            continue
        fp = os.path.join(MNT, p[6:])
        base = media_base(tid) if kind == "movie" else ""
        # 2026-12-09：catalog.poster 指向的**不是这部片自己的侧车**（典型：分类目录级
        # `…/动作片/.poster.jpg` 被同目录几十部片共用），即使那个文件存在也是错的 ——
        # 必须按台账里的媒体 rel 修正，否则一部片的海报冒充整类片。
        if base:
            want = base + "-poster.jpg"
            if os.path.abspath(want) != os.path.abspath(fp):
                out.append({"tmdb": tid, "kind": kind, "poster": p,
                            "existing": want if os.path.exists(want) else "",
                            "fix": "repath" if os.path.exists(want) else "download"})
                continue
        if os.path.exists(fp):
            continue
        d = os.path.dirname(fp)
        hit = ""
        try:
            for f in os.listdir(d):
                if "{tmdb=%d}" % tid in f and "poster" in f.lower():
                    hit = os.path.join(d, f)
                    break
        except OSError:
            hit = ""
        if hit:
            out.append({"tmdb": tid, "kind": kind, "poster": p, "existing": hit, "fix": "repath"})
        else:
            out.append({"tmdb": tid, "kind": kind, "poster": p, "existing": "", "fix": "download"})
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--limit", type=int, default=0)
    a = ap.parse_args()

    todo = missing_rows()
    if a.limit:
        todo = todo[:a.limit]
    log("=== 海报缺失 %d 条 ===" % len(todo))
    key = tmdb_key()
    ok = fail = noart = 0
    for it in todo:
        tid, kind = it["tmdb"], it["kind"]
        fp = os.path.join(MNT, (it["poster"] or "")[6:])
        if it["fix"] == "repath":
            rel = "local:" + os.path.relpath(it["existing"], MNT).replace(os.sep, "/")
            log("  %s %s → 已在目录找到，改路径" % (tid, kind))
            if a.apply:
                con = sqlite3.connect(DB, timeout=30)
                con.execute("update catalog set poster=? where tmdb_id=? and kind=?", (rel, tid, kind))
                con.commit()
                con.close()
                ok += 1
            continue
        if not key:
            log("  %s 没有 TMDB key，跳过下载" % tid)
            noart += 1
            continue
        pp = tmdb_poster(tid, kind, key)
        if not pp:
            # 2026-12-09：TMDB 说「这部没有海报」是**上游缺图**，不是本单元的失败。
            # 旧代码把它算进 fail → 每晚 exit 1 → systemd 记 failed → timer_audit
            # 每轮报「单元新失败」→ 真失败被噪声盖住（同 E210 自激那类）。
            log("  %s %s TMDB 无海报（上游缺图）" % (tid, kind))
            noart += 1
            continue
        d = os.path.dirname(fp)
        stem = media_stem(d, tid)
        if not stem and kind == "movie":
            _b = media_base(tid)
            if _b:
                d, stem = os.path.dirname(_b), os.path.basename(_b)
        if kind == "tv":
            dest = os.path.join(d, "poster.jpg")          # 剧集：Series 根目录 poster.jpg
            stem = ""
        elif stem:
            dest = os.path.join(d, stem + "-poster.jpg")  # 电影：与媒体文件同名（nfo_gen 同规则）
        else:
            # 定位不到媒体文件时**绝不**写分类目录级 `.poster.jpg`：那会被同目录
            # 几百部片共用，一部片的海报直接盖掉另一部（2026-12-09 实测）。
            log("  %s %s 台账里定位不到媒体文件，跳过（不写共用海报）" % (tid, kind))
            fail += 1
            continue
        log("  %s %s 下载 %s → %s" % (tid, kind, pp[:28], os.path.basename(dest)))
        if not a.apply:
            continue
        try:
            u = "https://image.tmdb.org/t/p/w500" + pp
            with urllib.request.urlopen(u, timeout=40) as r:
                body = r.read()
            if len(body) < 1000:
                raise RuntimeError("图太小 %d" % len(body))
            os.makedirs(d, exist_ok=True)
            with open(dest, "wb") as f:
                f.write(body)
            rel = "local:" + os.path.relpath(dest, MNT).replace(os.sep, "/")
            con = sqlite3.connect(DB, timeout=30)
            con.execute("update catalog set poster=? where tmdb_id=? and kind=?", (rel, tid, kind))
            con.commit()
            con.close()
            ok += 1
            time.sleep(0.4)
        except Exception as e:                                 # noqa: BLE001
            log("    失败：%s" % str(e)[:80])
            fail += 1
    log("=== 结束：成功 %d / 失败 %d / 上游缺图 %d ===" % (ok, fail, noart))
    return 0 if fail == 0 else 1


if __name__ == "__main__":
    sys.exit(main())

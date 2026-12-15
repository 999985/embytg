#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""movie_source_probe.py —— 电影换片前的「供给探测」：源站到底有没有更好的版本？

为什么先探测（2026-11-30，E255）：
    全库 4,188 部电影里 3,922 部低于标准档、445 部低于兜底线，但**没人知道源站
    有没有更好的拷贝**。没有这个测量就动手建自动洗版通道，可能是空转。

判据（与剧集同一套）：
    码率 = MediaSources[0].Size / RunTimeTicks；档位按宽度优先（tgpipe.parse_quality）
    只有 新码率 ≥ 旧码率 × 1.3（同/优编码）或 × 1.8（编码不占优）才算「值得换」

用法：
    python3 movie_source_probe.py --limit 10                # 探最差的 10 部
    python3 movie_source_probe.py --rel "Movies/…/x.mkv"    # 只探一部
    python3 movie_source_probe.py --limit 10 --json out.json
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import subprocess
import sys
import time
import urllib.parse

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import best_pick as BP      # noqa: E402
import tgpipe as TP         # noqa: E402

DB = os.path.join(HERE, "tg.db")
SRC_CFG = os.path.join(HERE, "config", "sources.json")
UA = "Hills Windows/1.5.1 (windows; 19041.vb_release.191206-1406)"
_SESS = {}


def sources():
    try:
        return json.load(open(SRC_CFG, encoding="utf-8"))
    except Exception:                                      # noqa: BLE001
        return []


CLIENT_CACHE = os.path.join(HERE, "logs", "source_client.json")
COOLDOWN = os.path.join(HERE, "logs", "source_cooldown.json")


def _cool_get(lab):
    try:
        d = json.load(open(COOLDOWN, encoding="utf-8")) or {}
        return float(d.get(lab, 0))
    except Exception:                                          # noqa: BLE001
        return 0.0


def _cool_set(lab, secs=900):
    try:
        d = {}
        if os.path.exists(COOLDOWN):
            d = json.load(open(COOLDOWN, encoding="utf-8")) or {}
        d[lab] = time.time() + secs
        json.dump(d, open(COOLDOWN, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    except Exception:                                          # noqa: BLE001
        pass
CLIENT_NAMES = ["Hills Windows", "embytg", "Emby for Windows", "Emby Web", "Emby Theater"]


def _client_ok_map():
    try:
        return json.load(open(CLIENT_CACHE, encoding="utf-8")) or {}
    except Exception:                                          # noqa: BLE001
        return {}


def _save_client(lab, name):
    m = _client_ok_map()
    m[lab] = name
    try:
        os.makedirs(os.path.dirname(CLIENT_CACHE), exist_ok=True)
        json.dump(m, open(CLIENT_CACHE, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    except Exception:                                          # noqa: BLE001
        pass


def _client_for(label):
    """魔改 Emby 按 Client 名做白名单：用已知好用的那个，否则 Hills Windows。
    （lite 只认 Hills Windows；带 embytg/probe 头会 401 → 旧 _get 让存档 token
    被误判失效、每探一次就重登一次，正撞账号级登录限流。）"""
    return _client_ok_map().get(label) or "Hills Windows"


def _archived_token(label):
    """读 _archive/sources_probe.json 里已存的 token（生产链路写进去的）。"""
    try:
        d = json.load(open(os.path.join(HERE, "_archive", "sources_probe.json"), encoding="utf-8"))
        return ((d.get("by_label") or {}).get(label) or {}).get("token") or ""
    except Exception:                                          # noqa: BLE001
        return ""


def _login(src):
    """每个源只登一次；返回 (base, token) 或 None。

    2026-12-08：这些源是**魔改 Emby**，各自对 X-Emby-Authorization 里的 Client 名做白名单：
    lite 只认 "Hills Windows"，yusen6 只认 "embytg"，写死任何一个都会让另一批源 401。
    所以按候选名单逐个试，成功的那个记进 logs/source_client.json，下次直接用。
    """
    lab = src.get("label")
    # 2026-12-09（用户：lite 就是 sntp）：**别反复登录**。
    # lite / emos 都是账号级登录限流，探测脚本每次重登会把它们打到 429
    # （今天 lite 就是这样被我试到限流的）。生产链路早就把 token 存进
    # _archive/sources_probe.json 了，这里先用存档 token 探一下，能用就不登。
    if lab in _SESS:
        return _SESS[lab]
    _arch = _archived_token(lab)
    if _arch:
        _base = (src.get("urls") or [""])[0].rstrip("/")
        _proxy = _proxy_for(lab)
        code, _ = _get(_base + "/Users/Me", _arch, proxy=_proxy,
                       client=_client_for(lab))
        if code == 200:
            _SESS[lab] = (_base, _arch)
            return _SESS[lab]
        # E636：只有 401 才等于「token 失效」。403/404/500/0 是 /Users/Me 这个端点
        # 在魔改站上本身不给（cf.sfcj/yuntv/xqd=403、ct/bangumi/ibukifuko=500），
        # 拿它判 token 会把好 token 判死 → 每探一次重登一次（撞账号级登录限流）。
        # 这些码一律沿用存档 token，让真正的搜索请求去说话。
        if code != 401:
            _SESS[lab] = (_base, _arch)
            return _SESS[lab]
        # 存档 token 401 → 继续走下面的正常登录流程（不要在这里 return）
    # 429 = 被限流，别继续试（会把账号彻底锁死）：冷却 15 分钟
    if _cool_get(lab) > time.time():
        SRC_STATUS[lab] = "限流冷却中"
        return None
    base = (src.get("urls") or [""])[0].rstrip("/")
    tok = src.get("token") or ""
    if not tok and src.get("user"):
        known = _client_ok_map().get(lab) or "Hills Windows"
        order = [known] + [c for c in CLIENT_NAMES if c != known]
        proxy = _proxy_for(lab)
        for client in order:
            body = json.dumps({"Username": src["user"], str(src.get("pw_field") or "Pw"): src["pw"]}).encode()
            code, raw = _post(base + "/Users/AuthenticateByName", body,
                              proxy=proxy, client=client)
            try:
                tok = json.loads(raw).get("AccessToken") or ""
            except Exception:                                  # noqa: BLE001
                tok = ""
            if tok:
                if known != client:
                    _save_client(lab, client)
                # 2026-12-09：**拿到 token 就存档**，否则每个进程都重登一次，
                # lite/emos 这种账号级限流的源会被反复登录打到 429。
                try:
                    import src_login as _SL
                    _SL.save_token(lab, base, tok)
                except Exception:                              # noqa: BLE001
                    pass
                break
            if code == 429:
                _cool_set(lab, 900)
                SRC_STATUS[lab] = "限流冷却中"
                return None
    _SESS[lab] = (base, tok) if tok else None
    return _SESS[lab]


def _proxy_for(label):
    """源站按出口地区封禁时走本地 SOCKS（config/source_proxy.json）。"""
    try:
        d = json.load(open(os.path.join(HERE, "config", "source_proxy.json"), encoding="utf-8"))
        return (d or {}).get(label) or ""
    except Exception:                                          # noqa: BLE001
        return ""


def _curl(url, token="", body=None, proxy="", client="Hills Windows"):
    """统一走 curl：需要代理时加 --socks5-hostname；Client 名按源可换（魔改 Emby 各有白名单）。"""
    cmd = ["curl", "-sS", "--max-time", "40", "-w", "\n%{http_code}"]
    if proxy:
        cmd += ["--socks5-hostname", proxy.replace("socks5h://", "").replace("socks5://", "")]
    cmd += ["-A", UA, "-H", "Accept: application/json"]
    auth = ('MediaBrowser Client="%s", Device="Windows", DeviceId="probe", Version="1.5.1"'
            % client) + (', Token="%s"' % token if token else "")
    cmd += ["-H", "X-Emby-Authorization: " + auth]
    if token:
        cmd += ["-H", "X-Emby-Token: " + token]
    if body is not None:
        cmd += ["-X", "POST", "-H", "Content-Type: application/json", "--data-binary", "@-"]
    cmd.append(url)
    try:
        r = subprocess.run(cmd, input=(body.decode() if isinstance(body, bytes) else (body or "")),
                           capture_output=True, text=True, timeout=50)
        out = r.stdout or ""
        head, _, code = out.rpartition("\n")
        return int(code.strip() or 0), head
    except Exception as e:                                     # noqa: BLE001
        return 0, str(e)[:80]


def _post(url, body, proxy="", client="Hills Windows"):
    import urllib.request
    req = urllib.request.Request(url, data=body, method="POST", headers={
        "Content-Type": "application/json", "User-Agent": UA,
        "X-Emby-Authorization": 'MediaBrowser Client="%s", Device="Windows", '
                                'DeviceId="probe", Version="1.5.1"' % client,
    })
    if proxy or client != "Hills Windows":
        return _curl(url, body=body, proxy=proxy, client=client)
    try:
        with urllib.request.urlopen(req, timeout=25) as r:
            return r.status, r.read().decode("utf-8", "ignore")
    except Exception as e:                                 # noqa: BLE001
        return 0, str(e)[:80]


def _policy_items_path(label):
    """部分魔改站 /Items 直接 502，只认 /Users/{uid}/Items（emos 就是）。"""
    try:
        import source_policy as _POL
        return (_POL.get(label) or {}).get("items_path") or ""
    except Exception:                                          # noqa: BLE001
        return ""


def _get(url, token, proxy="", client="Hills Windows"):
    import urllib.request
    req = urllib.request.Request(url, headers={
        "User-Agent": UA, "X-Emby-Token": token,
        "X-Emby-Authorization": 'MediaBrowser Client="%s", Device="Windows", '
                                'DeviceId="probe", Version="1.5.1", Token="%s"' % (client, token),
    })
    if proxy:
        return _curl(url, token=token, proxy=proxy, client=client)
    try:
        with urllib.request.urlopen(req, timeout=40) as r:
            return r.status, r.read().decode("utf-8", "ignore")
    except Exception as e:                                 # noqa: BLE001
        return 0, str(e)[:80]


SRC_STATUS = {}


def search_movie(src, title, year):
    """在一个源里按片名搜电影，返回候选列表（已算码率）。"""
    lb = src.get("label") or "?"
    s = _login(src)
    if not s:
        SRC_STATUS[lb] = "登录失败/被拦截"
        return []
    base, tok = s
    q = urllib.parse.urlencode({
        "SearchTerm": title, "IncludeItemTypes": "Movie", "Recursive": "true",
        "Fields": "Path,MediaSources,Width,Height,ProductionYear",
        "Limit": "20",
    })
    # 2026-12-09：按源策略换入口 —— emos 的 /Items 稳定 502，只认 /Users/{uid}/Items
    _ip = _policy_items_path(lb)
    if _ip:
        _uid = ""
        c2, r2 = _get(base + "/Users/Me", tok, proxy=_proxy_for(lb),
                      client=_client_for(lb))
        if c2 == 200:
            try:
                _uid = str(json.loads(r2).get("Id") or "")
            except Exception:                                  # noqa: BLE001
                _uid = ""
        _path_prefix = _ip.replace("{uid}", _uid) if _uid else ""
    else:
        _path_prefix = ""
    code, raw = _get(base + (_path_prefix or "/Items") + "?" + q, tok, proxy=_proxy_for(lb),
                     client=_client_for(lb))
    if code != 200:
        SRC_STATUS[lb] = "搜索 HTTP %s" % code
        return []
    SRC_STATUS[lb] = "ok"
    try:
        items = json.loads(raw).get("Items") or []
    except Exception:                                      # noqa: BLE001
        return []
    out = []
    for it in items:
        py = int(it.get("ProductionYear") or 0)
        if year and py and abs(py - int(year)) > 1:
            continue
        ms = (it.get("MediaSources") or [{}])[0]
        size = int(ms.get("Size") or 0)
        ticks = int(it.get("RunTimeTicks") or ms.get("RunTimeTicks") or 0)
        dur = ticks / 1e7 if ticks else 0
        mbps = (size * 8 / dur / 1e6) if (size and dur) else 0.0
        # 分辨率在 MediaStreams 里的视频流上，不在 MediaSources 顶层
        # （实测 aaa.yusen6 的列表只给 Size/RunTimeTicks，Width/Height 全空，
        #  于是 34Mbps 的 1080p Remux 被当成 SD）。
        _vs = next((x for x in (ms.get("MediaStreams") or [])
                    if str(x.get("Type") or "").lower() == "video"), {})
        w = int(ms.get("Width") or it.get("Width") or _vs.get("Width") or 0)
        h = int(ms.get("Height") or it.get("Height") or _vs.get("Height") or 0)
        out.append({
            "source": src.get("label"), "id": it.get("Id"), "name": it.get("Name"),
            "year": py, "size": size, "dur_sec": dur, "mbps": round(mbps, 2),
            "tier": TP.parse_quality(w, h, str(it.get("Path") or "")),
            "codec": _vs.get("Codec") or ms.get("VideoCodec") or "",
            "width": w, "height": h,
            "container": str(it.get("Container") or ms.get("Container") or "").lower(),
            "url": "%s/Items/%s/Download" % (base, it.get("Id")),
        })
    return out


def detail_of(src, item_id):
    """取单个条目的真实分辨率/容器 —— 列表接口常不返回 Width/Height。

    2026-11-30：没有这一步，34Mbps 的 1080p 会被标成 SD（实测），
    换片后文件名会变成 "- SD.mkv"，比原来还糟。
    """
    s = _login(src)
    if not s:
        return {}
    base, tok = s
    q = urllib.parse.urlencode({"Fields": "Width,Height,MediaSources,Path,Container"})
    code, raw = _get("%s/Items/%s?%s" % (base, item_id, q), tok,
                     client=_client_for(src.get("label")))
    if code != 200:
        return {}
    try:
        d = json.loads(raw)
    except Exception:                                      # noqa: BLE001
        return {}
    ms = (d.get("MediaSources") or [{}])[0]
    return {"width": int(ms.get("Width") or d.get("Width") or 0),
            "height": int(ms.get("Height") or d.get("Height") or 0),
            "container": (d.get("Container") or ms.get("Container") or "").lower(),
            "path": d.get("Path") or ""}


def better_than(cur_mbps, cand):
    """新候选是否值得换（比例门槛，与 E247 同口径）。"""
    if not cand.get("mbps") or not cur_mbps:
        return False
    better_codec = str(cand.get("codec") or "").lower() in ("hevc", "h265", "av1")
    need = 1.3 if better_codec else 1.8
    return cand["mbps"] >= need * cur_mbps


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=10)
    ap.add_argument("--rel", default="")
    ap.add_argument("--json", default="")
    ap.add_argument("--sleep", type=float, default=1.6)
    a = ap.parse_args()

    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
    if a.rel:
        rows = con.execute("select rel,size,dur_sec from resource_state where rel=?",
                           (a.rel,)).fetchall()
    else:
        rows = con.execute(
            "select rel,size,dur_sec from resource_state where kind='movie' "
            "and coalesce(dur_sec,0)>0 and coalesce(size,0)>0 "
            "order by (size*8.0/dur_sec) asc limit ?", (a.limit,)).fetchall()
    con.close()

    srcs = [s for s in sources() if not s.get("disabled")]
    print("  探测 %d 部电影 × %d 个源" % (len(rows), len(srcs)))
    health = {}
    results = []
    for rel, size, dur in rows:
        cur = size * 8 / dur / 1e6
        base = os.path.basename(rel)
        title, year = base, 0
        import re
        m = re.search(r"\((\d{4})\)", base)
        if m:
            year = int(m.group(1))
            title = base[:m.start()].strip()
        cands = []
        for s in srcs:
            lb = s.get("label") or "?"
            h = health.setdefault(lb, {"ok": 0, "fail": 0, "err": ""})
            try:
                cands += search_movie(s, title, year)
                st = SRC_STATUS.get(lb, "ok")
                if st == "ok":
                    h["ok"] += 1
                else:
                    h["fail"] += 1
                    h["err"] = st
            except Exception as e:                       # noqa: BLE001
                h["fail"] += 1
                h["err"] = str(e)[:80]
            time.sleep(a.sleep)
        good = [c for c in cands if better_than(cur, c)]
        good.sort(key=lambda c: -c["mbps"])
        results.append({"rel": rel, "cur_mbps": round(cur, 2), "title": title,
                        "year": year, "candidates": len(cands), "better": good[:3]})
        print("    %-40s 现 %.2fMbps | 找到 %d | 值得换 %d %s" % (
            title[:40], cur, len(cands), len(good),
            ("→ %.2fMbps %s" % (good[0]["mbps"], good[0]["source"])) if good else ""))
    bad = {k: v for k, v in health.items() if v["fail"]}
    if bad:
        print("  ⚠ 本次探测未问成的源（它们里面的更好拷贝这次没看到；不代表源不可用）：")
        for k, v in sorted(bad.items(), key=lambda x: -x[1]["fail"]):
            print("    %-26s 失败 %d 次  %s" % (k, v["fail"], v["err"]))
    try:
        os.makedirs(os.path.join(HERE, "logs"), exist_ok=True)
        # E550：这份文件是「某一次探测的副产品」，不是源可用性快照。
        # 旧文件名 source_health.json 曾让读者把「这次没问成」当成「源挂了」（lite 被误降权）。
        # 源健康请读 logs/source_requests.log 的 label×status 分布。旧文件保留作审计、不再写。
        json.dump({"generated_at": int(time.time()),
                   "note": "本次探测没问成的源，不代表源不可用；源健康看 logs/source_requests.log",
                   "health": health},
                  open(os.path.join(HERE, "logs", "source_probe_status.json"), "w",
                       encoding="utf-8"),
                  ensure_ascii=False, indent=1)
    except Exception:                                    # noqa: BLE001
        pass
    have = sum(1 for x in results if x["better"])
    print("  有更好拷贝的电影: %d / %d" % (have, len(results)))
    if a.json:
        json.dump({"generated_at": int(time.time()), "items": results},
                  open(a.json, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
        print("  已写入 %s" % a.json)


if __name__ == "__main__":
    main()

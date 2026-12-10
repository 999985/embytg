#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""chapanda.py —— live.chapanda.sbs（YiYi-play-agent 网关 / Emby ChaPanda）查询工具。

为什么单独写
------------
这个站不是标准 Emby：它在前面套了一层网关，
  ① UA 必须含 "hills"（否则 403 client not allowed）
  ② 鉴权走 X-Emby-Token（player_ 前缀）
  ③ 条目 Id 是聚合 ID（"agg-305"），不是 Emby 的 GUID

用法：
    python3 chapanda.py stats                 # 各类型数量
    python3 chapanda.py views                 # 库/视图列表
    python3 chapanda.py list Movie 20         # 列 20 部电影
    python3 chapanda.py search 遮天           # 搜索
"""
import json
import sys
import urllib.parse
import urllib.request

ENV_FILE = "/opt/embytg/config/chapanda.env"


def _load_env():
    """凭据只从 0600 的 env 文件读，**不写进代码**（提交即泄露）。

    这个账号网页登录会被封，所以只走 API；UA 必须含 "hills"，否则 403。
    """
    d = {}
    try:
        for line in open(ENV_FILE, encoding="utf-8"):
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            d[k.strip()] = v.strip()
    except OSError:
        pass
    import os
    for k in list(d):
        if os.getenv(k):
            d[k] = os.environ[k]
    return d


_E = _load_env()
BASE = _E.get("CHAPANDA_BASE", "https://live.chapanda.sbs/emby")
UA = _E.get("CHAPANDA_UA", "Hills Windows/1.7.2")
TOKEN = _E.get("CHAPANDA_TOKEN", "")
UID = _E.get("CHAPANDA_UID", "")
AUTH = ('Emby Client="Hills Windows", Device="%s", DeviceId="%s", Version="1.7.2"'
        % (_E.get("CHAPANDA_DEVICE", "kk"), _E.get("CHAPANDA_DEVICE_ID", "")))


def api(path, **params):
    params["X-Emby-Token"] = TOKEN
    url = "%s%s?%s" % (BASE, path, urllib.parse.urlencode(params))
    req = urllib.request.Request(url, headers={
        "User-Agent": UA,
        "X-Emby-Authorization": AUTH,
        "X-Emby-Token": TOKEN,
        "Accept": "*/*",
    })
    with urllib.request.urlopen(req, timeout=40) as r:
        return json.load(r)


def stats():
    out = {}
    for t in ("Movie", "Series", "Episode", "BoxSet", "Person"):
        d = api("/Users/%s/Items" % UID, Recursive="true", IncludeItemTypes=t,
                Limit="1", EnableTotalRecordCount="true")
        out[t] = d.get("TotalRecordCount", 0)
    return out


def views():
    d = api("/Users/%s/Views" % UID)
    return [(i.get("Name"), i.get("Id"), i.get("CollectionType")) for i in d.get("Items") or []]


def listing(kind, n=20):
    d = api("/Users/%s/Items" % UID, Recursive="true", IncludeItemTypes=kind,
            Limit=str(n), SortBy="DateCreated", SortOrder="Descending",
            Fields="ProductionYear,CommunityRating,Path,MediaSources")
    return d.get("Items") or []


def search(q):
    d = api("/Users/%s/Items" % UID, Recursive="true", SearchTerm=q,
            Limit="20", IncludeItemTypes="Movie,Series")
    return d.get("Items") or []


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "stats"
    if cmd == "stats":
        for k, v in stats().items():
            print("%-8s %d" % (k, v))
    elif cmd == "views":
        for name, vid, ct in views():
            print("%-24s %-8s %s" % (name, vid, ct))
    elif cmd == "list":
        kind = sys.argv[2] if len(sys.argv) > 2 else "Movie"
        n = int(sys.argv[3]) if len(sys.argv) > 3 else 20
        for it in listing(kind, n):
            print("%-40s %s  %s" % (str(it.get("Name"))[:40], it.get("ProductionYear"),
                                    it.get("Id")))
    elif cmd == "search":
        for it in search(sys.argv[2]):
            print("%-40s %s  %-8s %s" % (str(it.get("Name"))[:40], it.get("ProductionYear"),
                                         it.get("Type"), it.get("Id")))
    else:
        print(__doc__)


if __name__ == "__main__":
    main()

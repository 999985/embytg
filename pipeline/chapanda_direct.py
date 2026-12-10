#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""chapanda_direct.py —— 给 live.chapanda.sbs 拼一个能真正取到字节的直链。

为什么必须单独一支
------------------
别的源是 `/Videos/{id}/stream?Static=true&api_key=…`，而 chapanda 是
YiYi-play-agent 网关：

  ① 条目 Id 是聚合 ID（`agg-305`），**不是**流 Id；
  ② 真正的流 Id 在 `PlaybackInfo` 返回的 `DirectStreamUrl` 里（`ep-4615`）；
  ③ 用聚合 Id 去取只会回一个 **6 秒占位片**（720p 0.08Mbps），看着像坏源；
  ④ 带 `exp`/`sig` 的完整 URL 只回 57KB 残片，**只保留路径 + 自己拼 api_key** 才给全片。

实测：`/emby/videos/ep-4615/stream.mkv?api_key=…` → 200 / video/x-matroska / 4.65GB。
"""
from __future__ import annotations

import json
import os
import ssl
import urllib.parse
import urllib.request

UA = "Hills Windows/1.7.2 (windows; 26100.ge_release.240331-1435)"
_CTX = ssl.create_default_context()
_CTX.check_hostname = False
_CTX.verify_mode = ssl.CERT_NONE
UID = os.getenv("CHAPANDA_UID") or "2826"


def _uid():
    try:
        for line in open("/opt/embytg/config/chapanda.env", encoding="utf-8"):
            if line.startswith("CHAPANDA_UID="):
                return line.split("=", 1)[1].strip()
    except OSError:
        pass
    return UID


def _get(url, token, timeout=25):
    req = urllib.request.Request(url, headers={
        "User-Agent": UA, "X-Emby-Token": token, "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout, context=_CTX) as r:
        return json.loads(r.read().decode("utf-8", "ignore") or "{}")


def direct_url(base, token, item_id):
    """item_id 是聚合 Id（agg-xxx）；返回可直接 GET 的完整直链。"""
    base = base.rstrip("/")
    q = urllib.parse.urlencode({"UserId": _uid()})
    d = _get("%s/Items/%s/PlaybackInfo?%s" % (base, item_id, q), token)
    ms = (d.get("MediaSources") or [])
    if not ms:
        raise RuntimeError("chapanda: %s 没有 MediaSource" % item_id)
    durl = str(ms[0].get("DirectStreamUrl") or "")
    if not durl:
        raise RuntimeError("chapanda: %s 没有 DirectStreamUrl" % item_id)
    path = durl.split("?")[0]                      # /emby/videos/ep-4615/stream.mkv
    # DirectStreamUrl 自带 /emby 前缀，而 st.host 已经是 .../emby —— 直接拼会出现
    # /emby/emby/videos/...（能通，但丑且容易被网关规则误伤），这里对齐一次。
    if path.startswith("/emby/") and base.endswith("/emby"):
        base = base[: -len("/emby")]
    return "%s%s?api_key=%s" % (base, path, token)

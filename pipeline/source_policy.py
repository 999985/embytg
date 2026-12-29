#!/usr/bin/env python3
"""source_policy.py —— 每个源一套策略，不搞一刀切。

用户 2026-12-09 原话：「我觉得每一个源都有不同的特点，以后不能将某一个的策略归到一起，
emos 和 sntp 我觉得还是最好用的 数量也大」。

现状问题：调度的所有判断都是全局常量 —— 同一个体积上限、同一个并发、同一个搜索方式、
同一个出口。但实测这些源根本不是一类东西：

    emos / video.emos.best   魔改 Emby，目录极大，但搜索会因为 502 抽风
    lite.cn2gias.uk          只认 Client="Hills Windows"，账号级限流，429 后要久等
    aaa.yusen6.ccwu.cc       只认 Client="Emby Theater"，大文件段卡率极高
    cf.sfcj.org              大陆直连 403，必须走 MASQUE 出口，文件站只认 Hills UA
    yuntv                    需要香港出口，播放要先建会话

一刀切的后果：好源被全局并发压死、怪源被当成坏源摘掉、大目录源的搜索被限流。

配置：config/source_policy.json（按 label 一条），字段
    tier          primary / secondary / fallback —— 排序主键
    lanes         适合的车道（new/fill/upgrade）；不在列表里的车道不主动用它
    max_hosts     本源的候选数上限（0=跟全局）
    client        X-Emby-Authorization 里的 Client 名（魔改站白名单）
    proxy         出口（socks5h://...），空=直连
    search        搜索方式：plain / hashtag / exact
    max_gb        本源的候选体积上限（GB，0=跟全局）
    notes         人读的备注

没有配置的源走 DEFAULT，行为与今天完全一致（向后兼容）。
"""
import json
import os

HERE = os.path.dirname(os.path.abspath(__file__))
PATH = os.path.join(HERE, "config", "source_policy.json")

DEFAULT = {
    "tier": "secondary",
    "lanes": ["new", "fill", "upgrade"],
    "max_hosts": 0,
    "client": "",
    "proxy": "",
    "search": "plain",
    "max_gb": 0,
    "notes": "",
}
TIER_RANK = {"primary": 0, "secondary": 1, "fallback": 2}


def load():
    try:
        return json.load(open(PATH, encoding="utf-8")) or {}
    except Exception:                                          # noqa: BLE001
        return {}


def get(label):
    d = load()
    v = dict(DEFAULT)
    v.update(d.get(label) or {})
    return v


def tier_rank(label):
    return TIER_RANK.get(get(label).get("tier"), 1)


def allows(label, lane):
    lanes = get(label).get("lanes") or DEFAULT["lanes"]
    return lane in lanes


def max_gb(label):
    try:
        return float(get(label).get("max_gb") or 0)
    except (TypeError, ValueError):
        return 0.0


def max_hosts(label):
    try:
        return int(get(label).get("max_hosts") or 0)
    except (TypeError, ValueError):
        return 0


def current_egress():
    """当前进程的出口身份：sshd 给的对端 IP（SSH_CLIENT 第一段），本机跑=local。"""
    parts = (os.environ.get("SSH_CLIENT") or "").split()
    ip = parts[0] if parts else ""
    return "local" if ip in ("", "127.0.0.1", "::1") else ip


_POL_CACHE = {"key": None, "data": {}}


def _load_cached():
    """按 (PATH, mtime) 缓存的策略表 —— eligible_sources 每个条目都会查一次。"""
    try:
        key = (PATH, os.path.getmtime(PATH))
    except OSError:
        return {}
    if _POL_CACHE["key"] != key:
        _POL_CACHE["data"] = load()
        _POL_CACHE["key"] = key
    return _POL_CACHE["data"]


def allows_egress(label, egress=None):
    """egress_allow：该源只允许从这些出口访问（缺省/空 = 所有出口都能用）。

    2026-12-29（cf.imetyou.top）：Cloudflare WAF 按出口 IP 封 —— 甲骨文本机 403、
    node2 出口 200（API 走 config/source_proxy.json 的 SOCKS 隧道，下载只能在
    node2 做）。所以**选源领活**按出口过滤：本机 lane 不去领这个源的下载单
    （否则 403 → download_throttled 单次成击会把源全局冷却，node2 也用不了）。
    """
    allow = (_load_cached().get(label) or {}).get("egress_allow") or []
    if not allow:
        return True
    ek = str(egress or "").strip() or current_egress()
    return ek in [str(x).strip() for x in allow if str(x).strip()]


def report():
    d = load()
    rows = []
    for label, v in sorted(d.items(), key=lambda kv: TIER_RANK.get(kv[1].get("tier"), 1)):
        rows.append({"label": label, **{k: v.get(k, DEFAULT[k]) for k in DEFAULT}})
    return rows


if __name__ == "__main__":
    import sys
    if "--json" in sys.argv:
        print(json.dumps(report(), ensure_ascii=False, indent=1))
    else:
        print("=== 源站策略 ===")
        for r in report():
            print("  %-26s %-9s lanes=%s max_hosts=%s max_gb=%s client=%s proxy=%s"
                  % (r["label"], r["tier"], ",".join(r["lanes"]), r["max_hosts"] or "-",
                     r["max_gb"] or "-", r["client"] or "-", r["proxy"] or "-"))

#!/usr/bin/env python3
"""src_token_refresh.py —— 续期源站 token，别让好源静默死掉。

背景（2026-12-09）：lite（用户口中的 sntp）近 7 日贡献 54%，但它的存档 token
是 11-28 的，实测 `/Users/Me` 已经 401。生产链路的规则是「401 就标 TOKEN_STALE
并跳过 12 小时」——**没有任何东西去把它换回来**，于是最好的源会安静地退出产线，
直到有人翻日志发现「今天怎么这么少」。

做法：逐个源用存档 token 探 `/Users/Me`；
  200 → 跳过（不重复登录，lite/emos 都是账号级限流）
  401 → 用策略里的 Client 名登录一次，成功后 `src_login.save_token` 落盘
  429 → 记冷却，本轮不再碰它
  其他/连不上 → 只记录，不惩罚

用法：
    python3 src_token_refresh.py               # 全量巡检
    python3 src_token_refresh.py --only lite.cn2gias.uk
    python3 src_token_refresh.py --dry-run
"""
import argparse
import json
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import movie_source_probe as P          # noqa: E402
import src_login as SL                  # noqa: E402
import source_policy as POL             # noqa: E402

LOG = os.path.join(HERE, "logs", "src_token_refresh.log")


def log(msg):
    line = "%s %s" % (time.strftime("%Y-%m-%d %H:%M:%S"), msg)
    print(line)
    try:
        with open(LOG, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:                                          # noqa: BLE001
        pass


def check(src, dry=False):
    lab = src.get("label")
    base = (src.get("urls") or [""])[0].rstrip("/")
    if not base:
        return "no_url"
    tok = P._archived_token(lab) or src.get("token") or ""
    if tok:
        code, raw = P._get(base + "/Users/Me", tok, proxy=P._proxy_for(lab))
        if code == 200:
            return "ok"
        # probe 的 _get 把 HTTPError 归一成 code=0，401 只能从错误串里认
        _unauth = (code == 401) or ("401" in str(raw)) or ("Unauthorized" in str(raw))
        if not _unauth:
            # 拿不准（这家的 /Users/Me 可能不认 token 头，或偶发 5xx）：没法验证就去登一次。
            # 只有「连不上」才跳过，避免对已挂的站反复打。
            _dead = any(k in str(raw).lower() for k in
                        ("timed out", "refused", "ssl", "certificate", "name or service"))
            if _dead:
                return "probe_%s" % code
    # 需要登录
    if not src.get("user"):
        return "no_cred"
    if dry:
        return "would_login"
    pol = POL.get(lab)
    clients = [pol.get("client")] if pol.get("client") else []
    clients += [c for c in P.CLIENT_NAMES if c not in clients]
    for cl in clients:
        body = json.dumps({"Username": src["user"], "Pw": src["pw"]}).encode()
        code, raw = P._post(base + "/Users/AuthenticateByName", body,
                            proxy=P._proxy_for(lab), client=str(cl or ""))
        if code == 429:
            P._cool_set(lab, 1800)
            return "rate_limited"
        try:
            t = json.loads(raw).get("AccessToken") or ""
        except Exception:                                      # noqa: BLE001
            t = ""
        if t:
            SL.save_token(lab, base, t)
            return "login_ok(%s)" % cl
        time.sleep(3)
    return "login_failed"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", default="")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--sleep", type=float, default=4.0)
    a = ap.parse_args()
    tgt = [s for s in P.sources() if not a.only or s.get("label") == a.only]
    log("=== token 巡检 %d 个源 ===" % len(tgt))
    for s in tgt:
        lab = s.get("label")
        try:
            st = check(s, dry=a.dry_run)
        except Exception as e:                                 # noqa: BLE001
            st = "err:%s" % str(e)[:60]
        log("  %-26s %s" % (lab, st))
        if st.startswith("login_ok"):
            time.sleep(a.sleep)
    return 0


if __name__ == "__main__":
    sys.exit(main())

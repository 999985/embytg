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
PROD_LOG = LOG                     # 生产默认路径（E675 测试进程守卫比较用）
LOG_ENV = "TG_SRC_TOKEN_REFRESH_LOG"          # 用例/排查把日志指到临时文件


def log(msg):
    line = "%s %s" % (time.strftime("%Y-%m-%d %H:%M:%S"), msg)
    print(line)
    p = os.environ.get(LOG_ENV) or LOG
    # E675（2026-12-16）：测试进程不许写生产 src_token_refresh。
    # 现场：unittest 进程 import 本模块直接 log() → 每跑一遍就往生产日志追加一行
    # （本轮探针实测 4 个模块各 +36B）。口径同 E658/E655：解析结果是**生产默认路径**
    # 且 quality_gate.in_test_process() → 拒写并在 stderr 说明；
    # env/属性 显式指到临时文件的用例照常写（E505 依赖这点）。
    if p == PROD_LOG:
        try:
            import quality_gate as _QG
            if _QG.in_test_process():
                sys.stderr.write(
                    "src_token_refresh: 测试进程拒绝写生产日志 %s（%s 未设置；"
                    "用例请把 %s 指到临时文件）\n" % (p, LOG_ENV, LOG_ENV))
                return
        except Exception:                                  # noqa: BLE001
            pass                                           # 守卫故障不改记账行为
    # 2026-12-12：stdout 已经指向这份日志时不要再写一遍。
    # 这些单元都是 StandardOutput=append:<本文件>，而 log() 又 open(LOG,'a')
    # 写一次 —— 实测同一秒同一行出现 2 遍（env_guard 49.6%、series_nfo_heal
    # 49.9%、orphan_finish 52.4% 的行是同秒重复），排障时要先分辨噪声。
    # 判据同 stall_watch.py：stdout 与日志文件同 inode 就跳过文件写入。
    try:
        if os.stat(p).st_ino == os.fstat(sys.stdout.fileno()).st_ino:
            return
    except Exception:                                      # noqa: BLE001
        pass
    try:
        with open(p, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:                                          # noqa: BLE001
        pass


def _unblock(label):
    """token 已被证明可用 → 把两处「失效/冷却」闸门一起打开。

    2026-12-10（产能官）：源被 401 判 TOKEN_STALE 后，冷却落在**两个文件**里：
    `cache/src_health.json`（src_guard 读）和 `.gha_src_budget.json`（eligible_sources
    读）。src_login.clear_stale() 只清前者；本脚本「ok 就直接 return」时两处都不清
    —— 实测 emos 03:26 被判 12h，06:26 用同一 token 探 /Users/Me 明明 200，源照样
    黑到 12:46，最快的源白停半天。

    只开 token 这道闸：health 里还有更长的 cool_until（429/5xx 打出来的）时，
    预算账本的冷却**不动** —— 换 token 解决不了限流。
    """
    try:
        import src_guard as SG
        now = time.time()
        rec = dict((SG._health_load() or {}).get(str(label)) or {})
        if float(rec.get("token_stale_until") or 0) > now:
            def _mut(r, _now):
                stale = float(r.get("token_stale_until") or 0)
                r["token_stale_until"] = 0
                # _health_fail(401) 把 cool_until 抬到 token_stale_until；相等才一起清
                if float(r.get("cool_until") or 0) <= stale + 1:
                    r["cool_until"] = 0
                return r
            SG._health_rmw(label, _mut)
        after = dict((SG._health_load() or {}).get(str(label)) or {})
        if float(after.get("cool_until") or 0) > time.time():
            return                    # 还有限流/宕机冷却：预算闸门保持关闭
    except Exception as e:                                     # noqa: BLE001
        log("  ! 清源健康表失败 %s: %s" % (label, str(e)[:80]))
        return
    try:
        import gha_state as GS
        before = GS.clear_source_cooldown(label)
        if before and float(before.get("cooldown_until") or 0) > time.time():
            log("  ✓ 预算账本冷却已清 %s（day=%s ok=%s）"
                % (label, before.get("day"), before.get("ok")))
    except Exception as e:                                     # noqa: BLE001
        log("  ! 清预算账本冷却失败 %s: %s" % (label, str(e)[:80]))


def check(src, dry=False):
    lab = src.get("label")
    base = (src.get("urls") or [""])[0].rstrip("/")
    if not base:
        return "no_url"
    tok = P._archived_token(lab) or src.get("token") or ""
    if tok:
        code, raw = P._get(base + "/Users/Me", tok, proxy=P._proxy_for(lab))
        if code == 200:
            if not dry:
                _unblock(lab)          # 200 已证明 token 可用：别让 401 留下的闸门继续拦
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
        body = json.dumps({"Username": src["user"], str(src.get("pw_field") or "Pw"): src["pw"]}).encode()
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
            SL.clear_stale(lab)        # 新 token 必须同时开闸，否则源继续黑 12h
            _unblock(lab)              # 预算账本里的冷却也要清（另一处状态）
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

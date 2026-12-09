#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""provision_pending_bots.py —— 把还没启用的下载 bot 重新送进 teldrive provisioning。

背景（2026-11-24）：新申请 8 个 bot（14-21），其中 4 个（14/16/18/20）回收了 token，
另外 4 个（15/17/19/21）token 拿到了、也加了频道管理员，但 teldrive 的
provisioning 一直失败：

    verify Telegram bot: callback: rpcDoRequest: rpc error code 500: RPC_CALL_FAIL

RPC_CALL_FAIL 是 Telegram 侧的 500，属于瞬时故障（同一晚转发也遇到过，重试即成功）。
这里做成定时重试：每次只补没启用的，全部启用就立刻退出，不打扰任何东西。

用法：
    python3 provision_pending_bots.py            # 有 pending 才动作
    python3 provision_pending_bots.py --all      # 也重试已有失败记录的
"""
import argparse
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid

API = "http://127.0.0.1:8080"
TOKENS = "/opt/embytg/.bot_tokens.json"


GUARD = "/opt/embytg/pipeline/teldrive_session_guard.py"


def session_guard():
    """E391：refreshToken 30 天到期前续期。返回 (rc, 最后一行)。

    放在这里而不是新加 timer：botprovision 每 15 分钟必跑，guard 只在
    余量 <7 天时动手，其余时候一行 SQL 就退出，等于给 refreshToken 加了
    一个自愈心跳。
    """
    try:
        r = subprocess.run([sys.executable, GUARD], capture_output=True, text=True, timeout=150)
    except Exception as e:                                  # noqa: BLE001
        return 2, "guard 异常:%s" % str(e)[:60]
    out = (r.stdout or "").strip().splitlines() or [""]
    return r.returncode, out[-1].strip()


API_SH = os.environ.get("EMBYTG_API_SH", "/opt/embytg/api.sh")
TOKEN_RETRIES = int(os.environ.get("EMBYTG_TOKEN_RETRIES", "5"))
TOKEN_RETRY_DELAY = float(os.environ.get("EMBYTG_TOKEN_RETRY_DELAY", "8"))


def api_token():
    """取 accessToken；api.sh 失败（teldrive 重启窗口/刷新瞬时错）时退避重试。

    2026-12-10 E448：00:07:56 teldrive 维护重启（46s），botprovision 恰在窗口内
    （00:08:40）跑，api.sh 连接被拒 -> 整个 job 记 FAILED；近 7 天 5 次全是这类
    1–60s 的容器自愈窗口。旧实现 `2>/dev/null` 把 api.sh 的 stderr 丢掉，失败只剩
    一句「拿不到 API token」，无法定位是连接被拒还是 refresh 失败。
    现在：最多 EMBYTG_TOKEN_RETRIES 次、间隔 EMBYTG_TOKEN_RETRY_DELAY 秒
    （默认 5×8s，可跨 ~32s 重启），并把最后一条 stderr 带进失败信息。
    """
    last = ""
    for i in range(TOKEN_RETRIES):
        try:
            r = subprocess.run(["bash", API_SH], capture_output=True, text=True, timeout=120)
            lines = (r.stdout or "").strip().splitlines()
            tok = lines[-1].strip() if lines else ""
            if r.returncode == 0 and tok and not tok.startswith("REFRESH_FAILED"):
                return tok
            err = (r.stderr or "").strip().splitlines()
            last = (err[-1] if err else ("rc=%s 无输出" % r.returncode))[:200]
        except Exception as e:                              # noqa: BLE001
            last = str(e)[:200]
        if i + 1 < TOKEN_RETRIES:
            print("api.sh 失败（第 %d/%d 次）：%s；%ss 后重试"
                  % (i + 1, TOKEN_RETRIES, last, TOKEN_RETRY_DELAY))
            time.sleep(TOKEN_RETRY_DELAY)
    print("拿不到 API token（重试 %d 次）：%s" % (TOKEN_RETRIES, last))
    return ""


def call(tok, method, path, body=None):
    h = {"Authorization": "Bearer " + tok, "Content-Type": "application/json",
         "Idempotency-Key": str(uuid.uuid4())}
    req = urllib.request.Request(API + path, method=method, headers=h,
                                 data=json.dumps(body).encode() if body is not None else None)
    with urllib.request.urlopen(req, timeout=60) as r:
        return r.status, (r.read() or b"")


def main(a):
    grc, gmsg = session_guard()
    if gmsg.startswith("RENEWED"):
        print("teldrive session 已续期：%s" % gmsg)
    if grc != 0:
        print("teldrive session 需人工：%s" % gmsg)
        return 1
    tok = api_token()
    if not tok:
        return 1
    try:
        _, body = call(tok, "GET", "/v1/bots?limit=200")
        items = (json.loads(body) or {}).get("items") or []
    except Exception as e:                                  # noqa: BLE001
        print("读 bot 列表失败: %s" % str(e)[:80])
        return 1
    pending = [b for b in items if not b.get("enabled")]
    if not pending:
        print("全部已启用（%d 个）" % len(items))
        return 0
    print("待启用 %d 个：%s" % (len(pending), [b.get("id") for b in pending]))
    ok = 0
    for b in pending:
        try:
            st, _ = call(tok, "POST", "/v1/bots/%s/provision" % b["id"], {})
            print("  provision %s → %s" % (b.get("id"), st))
            ok += 1
        except urllib.error.HTTPError as e:
            print("  provision %s → HTTP %s %s" % (b.get("id"), e.code,
                                                   (e.read() or b"")[:80].decode("utf-8", "replace")))
        except Exception as e:                              # noqa: BLE001
            print("  provision %s → %s" % (b.get("id"), str(e)[:60]))
        time.sleep(3)
    return 0 if ok else 1


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--all", action="store_true")
    sys.exit(main(ap.parse_args()))

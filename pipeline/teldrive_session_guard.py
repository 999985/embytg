#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""teldrive_session_guard.py —— 不让 30 天 refreshToken 到期才发现（E391）。

机制（teldrive 2.0.14 源码事实）：
  · 登录时 `expires := now() + RefreshTokenTTL(720h)` 写进 sessions.expires_at；
  · `Refresh()` 只轮换 refresh token 的 hash，**不延长 expires_at**；
  · `GetSessionByRefreshTokenHash` 带 `expires_at > now()`，所以一到点，
    `/v1/auth/refresh` 一律 401「authentication is required」。

2026-12-07 00:13 真实事故：session 建于 11-07 00:13，30 天整到期 →
`api.sh` 全 401、`embytg-botprovision` 每 15 分钟失败一次（"拿不到 API token"）、
daily_ops 6.56 红。业务上传走 api_key 所以没断，但 bot provisioning / 容器探针全停。

修法：到期前 TELDRIVE_SESSION_RENEW_DAYS（默认 7）天把 expires_at 顺延
TELDRIVE_SESSION_TTL_H（默认 720）小时，再跑一次 api.sh 验证（顺带轮换 token）。
只改一行元数据（expires_at），不重建 session、不动 telegram_session、不碰 token 文件。

跑法：
    python3 teldrive_session_guard.py             # 余量 >7 天时只打印一行
    python3 teldrive_session_guard.py --dry-run   # 只判定不写库
退出码：0 正常/已续期并验证；2 需人工/验证失败；3 找不到 session（只剩重登）
"""
import argparse
import hashlib
import json
import os
import shlex
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
TOKEN = os.environ.get("TDSG_TOKEN_FILE", os.path.join(ROOT, ".token.json"))
TOKEN_BAK = TOKEN + ".bak_ok"
ALERT_DEFAULT = os.path.join(HERE, "alert.py")
DB_CMD = os.environ.get("TDSG_DB_CMD", "docker exec teldrive-postgres psql -U teldrive -d teldrive -t -A -F | -c")
VERIFY_CMD = os.environ.get("TDSG_VERIFY_CMD", "bash /opt/embytg/api.sh")
TTL_HOURS = float(os.environ.get("TELDRIVE_SESSION_TTL_H", "720"))
RENEW_DAYS = float(os.environ.get("TELDRIVE_SESSION_RENEW_DAYS", "7"))
LOG = os.environ.get("TDSG_LOG", os.path.join(HERE, "logs", "teldrive_session_renew.jsonl"))


def read_token():
    """优先 .token.json，缺 refreshToken 时退回 .bak_ok（E373 的自愈习惯）。"""
    for p in (TOKEN, TOKEN_BAK):
        try:
            with open(p, encoding="utf-8") as f:
                t = (json.load(f).get("refreshToken") or "").strip()
            if t:
                return t, p
        except Exception:                                   # noqa: BLE001
            continue
    return "", ""


def hash_token(tok):
    return hashlib.sha256(tok.strip().encode()).hexdigest()


def db(sql, timeout=30):
    r = subprocess.run(shlex.split(DB_CMD) + [sql], capture_output=True, text=True, timeout=timeout)
    if r.returncode != 0:
        raise RuntimeError(((r.stderr or r.stdout or "psql rc=%d" % r.returncode).strip())[:200])
    return (r.stdout or "").strip()


def fetch(h):
    out = db("select id::text, user_id, extract(epoch from expires_at)::bigint, "
             "(revoked_at is not null)::text from sessions "
             "where encode(refresh_token_hash,'hex')='%s' order by created_at desc limit 1;" % h)
    if not out:
        return None
    p = out.split("|")
    if len(p) != 4:
        raise RuntimeError("sessions 行格式异常: %s" % out[:120])
    return {"id": p[0], "user": int(p[1]), "expires": int(p[2]),
            "revoked": p[3].strip().lower() in ("t", "true")}


def decide(expires_epoch, now_epoch, renew_days=RENEW_DAYS):
    """返回 (动作, 剩余秒)。纯函数，测试直接锁这里。"""
    left = expires_epoch - now_epoch
    return ("renew" if left <= renew_days * 86400 else "ok"), left


def renew(session_id):
    hours = int(TTL_HOURS)
    out = db("update sessions set expires_at = now() + interval '%d hours' "
             "where id='%s' and revoked_at is null "
             "returning extract(epoch from expires_at)::bigint;" % (hours, session_id))
    # psql 在 RETURNING 行之后还会吐一行命令标签（"UPDATE 1"），不能整段 int()。
    vals = [x.strip() for x in out.splitlines()
            if x.strip() and not x.strip().upper().startswith(("UPDATE", "INSERT", "DELETE"))]
    return int(vals[0]) if vals else None


def verify():
    r = subprocess.run(shlex.split(VERIFY_CMD), capture_output=True, text=True, timeout=120)
    tok = ((r.stdout or "").strip().splitlines() or [""])[-1].strip()
    return r.returncode == 0 and len(tok) > 100, r.returncode, (r.stderr or "").strip()[:120]


def notify(msg, extra=None):
    alert_py = os.environ.get("TDSG_ALERT", ALERT_DEFAULT)
    try:
        subprocess.run([sys.executable, alert_py, "--level", "P1", "--code", "teldrive_session",
                        "--msg", msg, "--json", json.dumps(extra or {}, ensure_ascii=False)],
                       capture_output=True, text=True, timeout=60)
    except Exception:                                       # noqa: BLE001
        pass


def main(a):
    tok, src = read_token()
    if not tok:
        notify("refreshToken 不存在（.token.json 与 .bak_ok 都没有）", {"token_src": src})
        print("NO_TOKEN 需要重新登录 teldrive")
        return 3
    h = hash_token(tok)
    row = None
    for attempt in (0, 1):
        row = fetch(h)
        if row:
            break
        if attempt == 0:
            # 并发 api.sh 可能刚好轮换了 hash：重读 token 文件再来一次，
            # 不把「正在轮换」误判成「session 丢了」。
            time.sleep(1.5)
            tok2, _ = read_token()
            if tok2 and hash_token(tok2) != h:
                h = hash_token(tok2)
                continue
    if not row:
        notify("按 refreshToken hash 找不到 session 行", {"hash8": h[:8]})
        print("NO_SESSION hash=%s… 需要重新登录 teldrive" % h[:8])
        return 3
    if row["revoked"]:
        notify("session 已被吊销", {"session": row["id"]})
        print("REVOKED session=%s 需要重新登录" % row["id"])
        return 3

    action, left = decide(row["expires"], int(time.time()))
    days = left / 86400.0
    if action == "ok":
        print("OK ttl_days=%.1f session=%s" % (days, row["id"][:8]))
        return 0

    if a.dry_run:
        print("WOULD_RENEW ttl_days=%.1f session=%s" % (days, row["id"][:8]))
        return 0

    old = row["expires"]
    new = renew(row["id"])
    if not new:
        notify("延长 expires_at 失败（session 行不存在或已吊销）", {"session": row["id"]})
        print("RENEW_FAILED session=%s" % row["id"])
        return 2

    ok, rc, err = verify()
    rec = {"ts": time.strftime("%F %T"), "session": row["id"], "user": row["user"],
           "old_expires": old, "new_expires": new, "old_left_days": round(days, 2),
           "new_ttl_h": int(TTL_HOURS), "verify": bool(ok), "verify_rc": rc}
    try:
        os.makedirs(os.path.dirname(LOG), exist_ok=True)
        with open(LOG, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    except Exception:                                       # noqa: BLE001
        pass
    if not ok:
        notify("已顺延 expires_at 但 api.sh 仍换不出 accessToken", rec)
        print("RENEWED_UNVERIFIED rc=%d %s" % (rc, err))
        return 2
    print("RENEWED ttl_days=%.1f session=%s verified=1" % ((new - time.time()) / 86400.0, row["id"][:8]))
    return 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true", help="只判定，不写库、不验证")
    try:
        sys.exit(main(ap.parse_args()))
    except Exception as _e:                                 # noqa: BLE001
        # 数据库/容器不可用等：必须是人能看懂的一行，而不是 traceback
        notify("session 守卫执行失败：%s" % str(_e)[:120])
        print("GUARD_ERROR %s" % str(_e)[:160])
        sys.exit(2)

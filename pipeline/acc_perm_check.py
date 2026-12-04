#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""acc_perm_check.py —— 六个上传号的**健康 + 频道权限**体检。

为什么要有它（2026-12-04 用户质问「是否还有这种情况 为什么不早点告知」）：
  账号在存储频道没有发言权，表现不是「权限不足」，而是：
    上传 → ChatAdminRequiredError → 重试 5 次 → 零进展 → ZERO_PROGRESS
  于是告警里只会看到「零进展 55 次」，看不到「谁的权限丢了」。
  同理，session 被吊销也只会表现为「上传失败」。

  这里直接把真相算出来：每个号连一次，看
    · session 是否还有效（AuthKeyDuplicated / UserDeactivated 之类）
    · 三个存储频道是否有发言权
  有任何一个不对 → P1 告警，并写进 logs/acc_perm.json 供巡检引用。

用法：
  python3 acc_perm_check.py            # 体检并告警
  python3 acc_perm_check.py --quiet    # 只写文件，不告警
"""
import argparse
import asyncio
import json
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "logs", "acc_perm.json")
ALERT = os.path.join(HERE, "alert.py")
ENV = "/opt/embytg-runner/runner.env"
CHANNELS = [4413117262, 4302394874, 4399400532]      # emby / emby-2 / emby-3
SLOTS = [(1, "TG_SESSION_STRING"), (2, "TG_SESSION_STRING_2"), (3, "TG_SESSION_STRING_3"),
         (4, "TG_SESSION_STRING_4"), (5, "TG_SESSION_STRING_5"), (6, "TG_SESSION_STRING_6")]

sys.path.insert(0, "/opt/embytg-runner")
from telethon import TelegramClient                                  # noqa: E402
from telethon.sessions import StringSession                          # noqa: E402


def load_env(path):
    d = {}
    for line in open(path, encoding="utf-8-sig"):
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            d[k] = v
    return d


def slot_env_path(slot, default):
    """每个 lane 有自己的 runner.env（/opt/embytg-runner-N/），优先用它。

    2026-12-04 踩过：AWS 上默认读 /opt/embytg-runner/runner.env，里面还是
    slot3 重登前的**废 session**，体检直接报 AuthKeyDuplicated —— 假故障。
    """
    p = "/opt/embytg-runner-%d/runner.env" % slot
    return p if os.path.exists(p) else default


async def check_slot(env, slot, key):
    # lane 自己的 env 里可能叫 TG_SESSION_STRING（不带号），也可能只有一条。
    sess = env.get(key) or env.get("TG_SESSION_STRING")
    if not sess:
        cand = [v for k, v in env.items() if k.startswith("TG_SESSION_STRING") and v.strip()]
        sess = cand[0] if len(cand) == 1 else ""
    if not sess:
        return {"slot": slot, "error": "无 session"}
    rec = {"slot": slot, "ok": True, "channels": {}}
    try:
        async with TelegramClient(StringSession(sess), int(env["TG_API_ID"]),
                                  env["TG_API_HASH"], timeout=60) as c:
            me = await c.get_me()
            rec["id"] = me.id
            rec["name"] = getattr(me, "first_name", "") or ""
            for ch in CHANNELS:
                ent = await c.get_entity(int("-100%d" % ch))
                users = {u.id: u async for u in c.iter_participants(ent, aggressive=True)}
                u = users.get(me.id)
                ar = getattr(getattr(u, "participant", None), "admin_rights", None)
                rec["channels"][str(ch)] = bool(getattr(ar, "post_messages", False))
    except Exception as e:                                           # noqa: BLE001
        rec["ok"] = False
        rec["error"] = "%s: %s" % (type(e).__name__, str(e)[:90])
    return rec


def alert(level, code, msg, extra=None):
    if not os.path.exists(ALERT):        # 客户端节点没有 alert.py，交给服务端汇总
        return
    cmd = [sys.executable, ALERT, "--level", level, "--code", code, "--msg", msg]
    if extra:
        cmd += ["--json", json.dumps(extra, ensure_ascii=False)]
    try:
        subprocess.run(cmd, capture_output=True, text=True, timeout=60)
    except Exception:                                                # noqa: BLE001
        pass


async def main_async(no_guard=False):
    base_env = load_env(ENV)
    # 号与机器绑死：远程节点的号不能在本机登录（同 session 双 IP = 废号）。
    remote = set() if no_guard else {int(x) for x in (base_env.get("TG_NODE_SLOTS", "").replace('"', "")
                               .replace(",", " ").split()) if x.isdigit()}
    out = []
    for slot, key in SLOTS:
        if slot in remote:
            out.append({"slot": slot, "ok": True, "skipped": "归属远程节点，不在本机登录",
                        "channels": {}})
            continue
        env = load_env(slot_env_path(slot, ENV))
        out.append(await check_slot(env, slot, key))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--quiet", action="store_true")
    ap.add_argument("--no-guard", action="store_true",
                    help="不校验归属（客户端节点上它的 lane 全是本机的）")
    ap.add_argument("--slots", default="",
                    help="只查这些 slot（逗号分隔）。**必须按机器归属分开跑**——"
                         "在甲骨文上用 AWS 的号登录会造成 AuthKeyDuplicated。")
    a = ap.parse_args()

    global SLOTS
    if a.slots:
        want = {int(x) for x in a.slots.split(",") if x.strip()}
        SLOTS = [x for x in SLOTS if x[0] in want]
    res = asyncio.run(main_async(a.no_guard))
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    if not os.path.isdir(os.path.dirname(OUT)):
        # 客户端节点上没有 pipeline/logs，跳过落盘（结果由调用方收集）
        print("  %s" % ("全部正常" if not any(not r.get("ok") or any(not v for v in (r.get("channels") or {}).values()) for r in res) else "有异常"))
        return 0
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    old = {}
    try:
        old = json.load(open(OUT, encoding="utf-8")).get("slots_by_machine") or {}
    except Exception:                                        # noqa: BLE001
        old = {}
    old[os.uname().nodename.split(".")[0]] = res
    json.dump({"ts": int(time.time()), "slots": res, "slots_by_machine": old},
              open(OUT, "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)

    bad = []
    for r in res:
        if not r.get("ok"):
            bad.append("slot%s 不可用（%s）" % (r["slot"], r.get("error", "")[:60]))
            continue
        miss = [c for c, ok in (r.get("channels") or {}).items() if not ok]
        if miss:
            bad.append("slot%s(%s) 在 %s 无发言权"
                       % (r["slot"], r.get("name", ""), ",".join(miss)))

    for r in res:
        if r.get("skipped"):
            print("  slot%-2s 跳过（%s）" % (r["slot"], r["skipped"]))
            continue
        if r.get("ok"):
            print("  slot%-2s %-10s %s" % (
                r["slot"], (r.get("name") or "")[:10],
                " ".join("%s=%s" % (c, "OK" if v else "NO") for c, v in
                         (r.get("channels") or {}).items())))
        else:
            print("  slot%-2s ✗ %s" % (r["slot"], r.get("error", "")[:70]))

    if bad and not a.quiet:
        alert("P1", "acc_perm", "账号异常：" + "；".join(bad),
              {"count": len(bad), "detail": bad})
    print("  %s" % ("全部正常" if not bad else "异常 %d 项（已告警）" % len(bad)))
    return 0 if not bad else 1


if __name__ == "__main__":
    sys.exit(main())

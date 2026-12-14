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
import glob
import json
import os
import re
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
# 写入路径可覆盖：M98（证据面）的规矩 —— 测试会走到写账的模块，必须能显式指到临时目录，
# 否则回归测试会把生产 logs/acc_perm.json / 账号台账写成夹具（同一个坑不许再踩）。
OUT = os.getenv("EMBYTG_ACCPERM_OUT", os.path.join(HERE, "logs", "acc_perm.json"))
ALERT = os.path.join(HERE, "alert.py")
ENV = "/opt/embytg-runner/runner.env"
ACCOUNTS = os.getenv("EMBYTG_ACCOUNTS", os.path.join(HERE, "config", "accounts.json"))
CHANNELS = [4413117262, 4302394874, 4399400532]      # emby / emby-2 / emby-3
# E602（2026-12-14）：槽清单不许写死。原来这里是 SLOTS=[(1..6)]，12-12 新加的 slot7
# 从没被体检过（`--slots 3,4,5,6,7` 只是在写死清单里挑，认不出的 7 被静默丢掉），
# 号被 AuthKeyDuplicated 作废时只会表现成「上传失败」。现在由 discover_slots() 现算。
SLOTS = []

# 2026-12-05 E367：计划内离线的号不算「异常」。
# 事故：slot5 被 AuthKeyDuplicated 吊销、slot6 被冻结，lane_ctl 已在节点上写下
# `.lane_offline`（待人工），可体检仍把「离线标记 + 已知封号错误」计入 bad：
# 每 6h 一次 P1、unit 每次 exit 1 → `systemctl --failed` 常红，
# timer_audit 的「新增单元失败」也被这几条噪音灌满，真坏号反而看不出来。
# 判据：有离线标记 **且** 错误是已知的封号/session 类 → 待人工（不告警、rc=0）；
# 有标记但错误不是封号类（脚本坏了/网络/依赖缺失）→ 照报，别让标记掩盖新故障。
AUTH_BLOCK = ("AuthKeyDuplicated", "FrozenMethodInvalid", "UserDeactivated",
              "SessionRevoked", "SessionExpired", "AUTH_KEY_UNREGISTERED",
              "AuthKeyUnregistered", "无 session")


def offline_marker(slot, env_path=None):
    """返回 (标记路径, 内容)；没有标记返回 ("", "")。"""
    cands = []
    if env_path:
        d = os.path.dirname(env_path)
        cands += [os.path.join(d, ".lane_offline"),
                  os.path.join(d, ".lane_offline.%d" % slot)]
    cands += ["/opt/embytg-runner-%d/.lane_offline" % slot,
              "/opt/embytg-runner/.lane_offline.%d" % slot]
    for p in cands:
        if os.path.exists(p):
            try:
                with open(p, encoding="utf-8", errors="replace") as f:
                    txt = f.read().strip()
            except OSError:
                txt = ""
            return p, (txt or "planned offline (lane_ctl stop)")[:160]
    return "", ""


def offline_reason(slot, env_path=None):
    """lane_ctl stop 时写的标记文件内容；没有标记返回空串。"""
    return offline_marker(slot, env_path)[1]


def marker_uid(text):
    """标记里记的是**哪个号**的停机（E603）。

    新格式带 `uid=NNN`；老格式只有正文里的号 id。解析不出唯一 id 时返回 0
    （= 不知道），调用方不许拿「不知道」当「不是这个号」。
    """
    m = re.search(r"uid=(\d+)", text or "")
    if m:
        return int(m.group(1))
    ids = {int(x) for x in re.findall(r"(?<!\d)(\d{8,11})(?!\d)", text or "")}
    return ids.pop() if len(ids) == 1 else 0


def classify(res):
    """三档：bad=真异常（告警、rc=1）/ expected=计划内待人工 / recover=号已恢复。

    2026-12-05 E367：分档逻辑单独成函数，便于单测；也保证「离线标记」只能
    **降噪已知封号**，不能吞掉权限丢失、脚本崩溃这类新问题。
    """
    bad, expected, recover = [], [], []
    for r in res:
        if r.get("skipped"):
            continue
        err = r.get("error", "") or ""
        miss = [c for c, ok in (r.get("channels") or {}).items() if not ok]
        if r.get("ok") and not miss:
            if r.get("offline"):
                recover.append(r)          # 标记还在但号已经好了 → 可以 start
            continue
        if r.get("ok"):                    # 在线却没发言权 = 权限丢了，必须报
            bad.append("slot%s(%s) 在 %s 无发言权"
                       % (r["slot"], r.get("name", ""), ",".join(miss)))
            continue
        if r.get("offline") and (not err or any(k in err for k in AUTH_BLOCK)):
            expected.append(r)
            continue
        bad.append("slot%s 不可用（%s）" % (r["slot"], err[:60]))
    return bad, expected, recover

sys.path.insert(0, "/opt/embytg-runner")
from telethon import TelegramClient                                  # noqa: E402
from telethon.sessions import StringSession                          # noqa: E402


def load_env(path):
    d = {}
    try:
        fh = open(path, encoding="utf-8-sig")
    except OSError:
        # E407：远程节点没有共享 BASE 的 runner.env（每个 lane 一份），体检脚本
        # 在那边跑时不能因为读不到这个文件就崩；--no-guard 本来也不需要它。
        return d
    with fh:
        for line in fh:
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


def slot_key(slot):
    """槽号 → runner.env 里的 session 键名（1 号不带后缀，其余带 _N）。"""
    return "TG_SESSION_STRING" if int(slot) == 1 else "TG_SESSION_STRING_%d" % int(slot)


def _env_slots(env):
    out = set()
    for k, v in (env or {}).items():
        if not str(v or "").strip():
            continue
        if k == "TG_SESSION_STRING":
            out.add(1)
            continue
        m = re.fullmatch(r"TG_SESSION_STRING_(\d+)", k)
        if m:
            out.add(int(m.group(1)))
    return out


def discover_slots(base_env=ENV):
    """本机该体检哪些槽 = 身份台账 ∪ BASE env ∪ 各独占 runner.env-N。

    E602：加一个号只改 config/accounts.json / runner.env 就该自动进体检，
    不许再回来改这个文件。三处都没有时退回 1 号（查不到 session 会打成 ✗，
    响亮地失败，而不是像旧版那样静默少查几个号）。
    """
    slots = set()
    try:
        with open(ACCOUNTS, encoding="utf-8") as fh:
            acc = (json.load(fh) or {}).get("accounts") or {}
        slots |= {int(k) for k in acc if str(k).strip().isdigit()}
    except (OSError, ValueError, AttributeError):
        pass
    slots |= _env_slots(load_env(base_env))
    for p in glob.glob("/opt/embytg-runner-[0-9]*/runner.env"):
        try:
            slots.add(int(os.path.basename(os.path.dirname(p)).rsplit("-", 1)[1]))
        except (IndexError, ValueError):
            continue
    if not slots:
        slots.add(1)
    return [(n, slot_key(n)) for n in sorted(slots)]


def _pick_session(env, key, dedicated=False):
    """E407：共享 env 的 TG_SESSION_STRING 是 slot1 的号，别的槽不许回退。

    旧写法 `env.get(key) or env.get("TG_SESSION_STRING")` 会让没有任何 session
    的槽（如 slot6）拿 1 号号去体检，输出「slot6 Shadrach OK」——一个根本没配
    的槽被报成健康，真出问题时没人看得见。独占 BASE（/opt/embytg-runner-N）
    仍允许无号 key 回退：那里的 TG_SESSION_STRING 就是本槽的号（E382 同口径）。
    """
    sess = env.get(key)
    if not sess and (dedicated or key == "TG_SESSION_STRING"):
        sess = env.get("TG_SESSION_STRING")
    if not sess and dedicated:
        cand = [v for k, v in env.items()
                if k.startswith("TG_SESSION_STRING") and v.strip()]
        sess = cand[0] if len(cand) == 1 else ""
    return sess or ""


async def check_slot(env, slot, key, dedicated=False):
    # lane 自己的 env 里可能叫 TG_SESSION_STRING（不带号），也可能只有一条。
    sess = _pick_session(env, key, dedicated)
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


def _record_ok(res):
    """号现在真的能用 → 写进账号台账（accounts.json 只在控制面存在）。

    E602：台账里 slots 3-7 的 last_ok_at 一直是 0，等于「从没验过」这种可回答问题
    在账上答不出来。只记**三频道全有发言权**的成功，缺一个都不算 ok。
    """
    if not os.path.exists(ACCOUNTS):
        return
    sys.path.insert(0, HERE)
    try:
        import accounts as acc_mod
    except Exception:                                                # noqa: BLE001
        return
    for r in res:
        ch = r.get("channels") or {}
        if not ch or any(not v for v in ch.values()):
            continue
        try:
            acc_mod.record_event(r["slot"], "ok")
        except Exception:                                            # noqa: BLE001
            pass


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
        env_path = slot_env_path(slot, ENV)
        env = load_env(env_path)
        dedicated = os.path.realpath(env_path) != os.path.realpath(ENV)
        rec = await check_slot(env, slot, key, dedicated=dedicated)
        mpath, mtext = offline_marker(slot, env_path)
        rec["offline"] = mtext
        # E603：槽是锁槽、号是流动的。标记属于**上一个号**时（slot6 的
        # `.lane_offline.6` 写着已被冻结的 9169138902，而槽现在是 ccone），
        # 这条停机理由对新号不成立，留着只会每 6 小时喊一次「可 lane_ctl start」
        # —— 那个动作会打断正在跑的 lane。
        if mpath and rec.get("ok") and rec.get("id"):
            mu = marker_uid(mtext)
            if mu and mu != int(rec["id"]):
                try:
                    os.remove(mpath)
                    rec["stale_marker"] = {"path": mpath, "uid": mu, "now": int(rec["id"])}
                    rec["offline"] = ""
                except OSError:
                    pass
        out.append(rec)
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
        # 点名要查的槽一律真查：不在 env 里就报「无 session」，不许静默跳过（E602）
        want = sorted({int(x) for x in re.split(r"[,\s]+", a.slots.strip())
                       if x.strip().isdigit()})
        SLOTS = [(n, slot_key(n)) for n in want]
    else:
        SLOTS = discover_slots()
    if not SLOTS:
        print("  ✗ 没有可体检的槽（accounts.json / runner.env 都没有）")
        return 2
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

    bad, expected, recover = classify(res)

    exp_ids = {id(x) for x in expected}
    rec_ids = {id(x) for x in recover}
    for r in res:
        if r.get("skipped"):
            print("  slot%-2s 跳过（%s）" % (r["slot"], r["skipped"]))
            continue
        if r.get("ok"):
            print("  slot%-2s %-10s %s" % (
                r["slot"], (r.get("name") or "")[:10],
                " ".join("%s=%s" % (c, "OK" if v else "NO") for c, v in
                         (r.get("channels") or {}).items())))
        elif id(r) in exp_ids:
            print("  slot%-2s 待人工（计划内离线）：%s" % (r["slot"], r.get("offline", "")[:70]))
        else:
            print("  slot%-2s ✗ %s" % (r["slot"], r.get("error", "")[:70]))
        if id(r) in rec_ids:
            print("           ↑ 离线标记仍在但 session 已有效，可 lane_ctl start %d" % r["slot"])
        if r.get("stale_marker"):
            sm = r["stale_marker"]
            print("           ↑ 已清除过期停机标记（标记属 uid=%d，本槽现在是 uid=%d）：%s"
                  % (sm["uid"], sm["now"], sm["path"]))

    if bad and not a.quiet:
        alert("P1", "acc_perm", "账号异常：" + "；".join(bad),
              {"count": len(bad), "detail": bad})
    if recover and not a.quiet:
        slots = ",".join(str(r["slot"]) for r in recover)
        alert("P2", "acc_perm_recover",
              "slot%s 的 session 已恢复（离线标记仍在），可 lane_ctl start" % slots,
              {"slots": [r["slot"] for r in recover]})
    if bad:
        print("  异常 %d 项（已告警）" % len(bad))
    elif expected:
        print("  全部正常（计划内待人工 %d：slot%s）" % (
            len(expected), ",".join(str(r["slot"]) for r in expected)))
    else:
        print("  全部正常")
    _record_ok(res)
    # 机器可读结果（E602）：调用方用它把远端槽的 last_ok_at 写回台账，
    # 不再靠人眼数「这一行是今天还是上周的」。
    print("ACCPERM_JSON " + json.dumps(
        [{"slot": r.get("slot"), "ok": bool(r.get("ok")),
          "skipped": r.get("skipped", ""), "error": r.get("error", ""),
          "channels": r.get("channels") or {}} for r in res],
        ensure_ascii=False, separators=(",", ":")))
    return 0 if not bad else 1


if __name__ == "__main__":
    sys.exit(main())

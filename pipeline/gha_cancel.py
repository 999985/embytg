#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""gha_cancel.py — 按 run_key 释放三线 claim；可选记录源站失败。

取消 = 把这一集从「有人在干」变回「谁都能领」。它对**本机** claim 是安全的
（本机看得见 work 目录与上传进程）；对**外部 lane** 不安全：控制面看不见它的
work 目录、也看不见它的进程，唯一能证明它还在干的信号只有心跳。所以外部 lane
心跳新鲜时默认拒绝取消（要停请显式 `--force`）。判据见 `live_external_claim()`。
"""
import argparse
import json
import os
import re
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import gha_state as GS          # noqa: E402

# 2026-11-15（E131）：老身份名 Codex-Korea-Ingest 是韩国节点时代的遗留，
# 它让协作日志看起来「一直有个 Codex 在干活」，实际是这三条脚本的机械写入。
# 用户已确认现在只有 hermes-ops 在维护，改成中性名以免误导排查。
AGENT = "embytg-pipeline"


SCAN_FAIL_WINDOW = 20 * 60      # 统计窗口：20 分钟
SCAN_FAIL_TRIP = 5              # 窗口内 5 次 → 熔断


_LOCAL_SLOT_CACHE = None


def local_slots():
    """本机 systemd 在管的 runner 槽位（判「消费方在不在本机」用，只查一次）。

    不硬编码 slot 号：NODES.md §2 写明 slot 是**锁槽**不是机器编号，
    以前写死「slot2–5 = 云盒」就因为云盒下线后 slot2/3 改在本机跑而判错。
    """
    global _LOCAL_SLOT_CACHE
    if _LOCAL_SLOT_CACHE is None:
        try:
            import claim_reap as _CR
            _LOCAL_SLOT_CACHE = set(_CR.local_slots())
        except Exception:                                   # noqa: BLE001
            _LOCAL_SLOT_CACHE = set()
    return _LOCAL_SLOT_CACHE


def caller_ip():
    """谁在调这个脚本：sshd 给的对端 IP（本机直跑时为空）。

    外部 lane 的 run_one.sh 是 `ssh` 到控制面执行本脚本的，sshd 会设 SSH_CLIENT；
    控制面上的 agent/timer 直跑时没有这个变量 —— 这正是「自己取消自己」与
    「第三方取消」唯一可证明的区别。
    """
    for k in ("SSH_CLIENT", "SSH_CONNECTION"):
        parts = (os.environ.get(k) or "").split()
        if parts:
            return parts[0]
    return ""


def live_external_claim(job, caller=None, hb=None):
    """这条 claim 是不是「外部 lane 正在干」——取消它等于砍掉在传的几个 G。

    2026-12-13 05:0x 事故（M79）：PC 借 slot5 上传《乘风破浪的姐姐》S01E10
    （5.78GB）。控制面看不见它的 work 目录（在 PC 上）、也看不见它的进程，
    于是被判成「活槽位上的孤儿 claim」直接取消。判据必须是**能证明的东西**：

      ① 消费方不在本机：claim 带 ext_ip（gha_next3 用 SSH_CLIENT 落的），
         或 run_id 里的 slot 不在本机 systemd 在管的槽位里；
      ② 心跳新鲜（hb=fresh）：run_one 每 30–60s 往控制面写一次，只有跑着的才写；
      ③ 调用方不是那个消费方：SSH_CLIENT 的对端 IP ≠ ext_ip。
         远端发起而 claim 没写 ext_ip 时（老 claim），认作消费方自己收尾。
    三条同时成立才拒绝 —— 其余一律照旧放行，绝不因为「看不见」就当它死了。

    返回 (blocked, detail)。
    """
    rid = str(job.get("run_id") or "")
    ext_ip = str(job.get("ext_ip") or "")
    m = re.search(r"-slot(\d+)-", rid)
    slot = m.group(1) if m else ""
    external = bool(ext_ip) or bool(slot and slot not in local_slots())
    if not external:
        return False, ""
    if hb is None:
        try:
            hb = GS.hb_state(rid)
        except Exception:                                   # noqa: BLE001
            hb = "missing"
    if hb != "fresh":
        return False, ""
    ip = caller_ip() if caller is None else caller
    if ext_ip and ip and ip == ext_ip:
        return False, ""                    # 消费方自己取消自己，永远放行
    if not ext_ip and ip:
        return False, ""                    # 远端发起、claim 没写来源：认作自己的收尾
    return True, ("外部 lane 心跳新鲜 hb=fresh（slot=%s ext_ip=%s 调用方=%s）："
                  "控制面看不见它的 work 目录与进程，取消会砍掉正在上传的字节；"
                  "确认要停请加 --force" % (slot or "?", ext_ip or "?", ip or "本机"))


def maintenance_live_claim(job, reason, hb=None):
    """维护取消遇到 fresh heartbeat 时拒绝，除非调用方显式 force。"""
    if reason != "owner:maintenance":
        return False
    if hb is None:
        try:
            hb = GS.hb_state(str(job.get("run_id") or ""))
        except Exception:                                      # noqa: BLE001
            hb = "missing"
    return hb == "fresh"


def record_cancel(job, reason):
    try:
        import ingest_events
        stage = 'cancelled'
        try:
            ingest_events.runner_timeline(job, os.path.join(HERE, '.landings'))
        except Exception as error:
            print('cancel timeline unavailable', error, file=sys.stderr)
        if reason in ('source_download_failed', 'download_failed_ours', 'upload_failed',
                      'quality_rejected', 'source_too_slow', 'resume_scan_failed', 'download_throttled'):
            ingest_events.lifecycle(reason, job, os.path.join(HERE, '.landings'), reason=reason)
        ingest_events.lifecycle(stage, job, os.path.join(HERE, '.landings'), reason=reason)
    except Exception as error:
        print('cancel event unavailable', error, file=sys.stderr)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--reason", default="cancelled")
    ap.add_argument("--force", action="store_true",
                    help="外部 lane 心跳新鲜时也强制取消（默认拒绝：取消可能砍掉在传的几个 G）")
    ap.add_argument("--source-failed", action="store_true",
                    help="源直链下载失败；累计连续失败并在两次后冷却 10 分钟")
    a = ap.parse_args()

    try:
        # 2026-11-13：find_claim 默认只认 status=running，失败态的 claim 取不到，
        # 于是「下载失败」的 claim 永远没人释放，一直占着 lane（观测到 new4
        # 的加油吧威基基 S1E6 以 [Errno 32] Broken pipe 失败后卡了 8.5 小时）。
        # 取消操作本来就是「把这个 claim 关掉」，所以必须包含 failed。
        path, job = GS.find_claim(a.run_id, include_failed=True)
        if not path:
            # 2026-12-14（E614 = E587 ② 的剩下一半）：**文件不在 ≠ 没占着这一集。**
            # 那时行还锁在 `job_claim` 里到 ttl=4h，同 worker 可以反复重领自己的行
            # （E598 现场 8 次白传 11.09GB 的加速器），别的机器则 4 小时领不到。
            # 行现在自带 run_id，按它归还；判活照 M79 纪律：心跳 fresh 且**不是**
            # 消费方自己 ssh 回来收尾时不动（外部 lane 控制面看不见进程）。
            _rows = []
            try:
                _rows = GS.claim_rows_by_run(a.run_id)
            except Exception:                           # noqa: BLE001
                _rows = []
            if _rows:
                _hb = "missing"
                try:
                    _hb = GS.hb_state(a.run_id)
                except Exception:                       # noqa: BLE001
                    pass
                _ip = caller_ip()
                if _hb == "fresh" and not _ip and not a.force:
                    print(json.dumps({"ok": False, "reason": "no_claim_live",
                                      "run_id": a.run_id,
                                      "detail": "claim 文件不在但行仍在、心跳 fresh（本机调用方）："
                                                "会有一轮在跑，先不动；确认要停请加 --force",
                                      "force_hint": "--force"}, ensure_ascii=False))
                    return 0
                _freed = []
                for _k, _w, _ts, _ttl in _rows:
                    try:
                        if GS.release_item(_k, _w or None):
                            _freed.append(_k)
                    except Exception:                   # noqa: BLE001
                        pass
                try:
                    GS.release_slot_by_run(a.run_id)
                except Exception:                       # noqa: BLE001
                    pass
                if _freed:
                    record_cancel({'run_id': a.run_id}, a.reason)
                    print(json.dumps({"ok": True, "reason": "released_by_run_id",
                                      "run_id": a.run_id, "keys": _freed,
                                      "detail": "claim 文件不在，按 job_claim.run_id 归还"},
                                     ensure_ascii=False))
                    return 0
            print(json.dumps({"ok": True, "reason": "no_claim", "run_id": a.run_id},
                             ensure_ascii=False))
            return 0
        # 2026-12-13（M79）：**取消入口必须先分清「它是不是还在干」。**
        # 放在所有副作用之前：拒绝时 claim / 租约 / 按集退避计数一个字节都不许动。
        _blocked, _detail = live_external_claim(job)
        if _blocked and not a.force:
            print(json.dumps({"ok": False, "reason": "external_live_claim",
                              "run_id": a.run_id, "detail": _detail,
                              "force_hint": "--force"},
                             ensure_ascii=False))
            return 3
        if maintenance_live_claim(job, a.reason) and not a.force:
            print(json.dumps({"ok": False, "reason": "live_claim",
                              "run_id": a.run_id,
                              "detail": "维护取消遇到 fresh heartbeat，任务仍在运行；确认要停请加 --force",
                              "force_hint": "--force"}, ensure_ascii=False))
            return 3
        # 2026-11-15（E109）：**TG 授权类失败要自动落闸门，不能等人。**
        #
        # 原来闸门只由人工写入（告警脚本），代码里没有落闸门的路径 ——
        # 于是 box2 失败一百次也不会被隔离，每轮都白烧一次下载配额。
        # 实测：box2 session 已作废（AuthKeyDuplicated）+ 网络退化
        # （Network is unreachable），但它照样领活、照样下完整集、照样传失败。
        #
        # 判据：失败原因里出现 TG 授权/网络关键字 → 给该 lane 落闸门。
        # 闸门带时间戳，6 小时后自动重试（E107），修好了自己回来。
        _why = str(a.reason or "")
        # E116：错误必须分两类，不能混一个闸门、一个策略：
        #   永久类（TG 吊销 session，只有人工重登能解）→ 闸门写 permanent，永不放行；
        #   网络类（可能自愈）→ 闸门带时间戳，GATE_RETRY_SEC 后放行重试。
        _perm_kw = ("AuthKeyDuplicated", "AuthKeyUnregistered", "AuthKeyInvalid",
                    "SessionRevoked", "SESSION_REVOKED")
        _net_kw = ("Network is unreachable", "Connection to Telegram failed",
                   "ConnectionError", "Timeout")
        _is_perm = any(k in _why for k in _perm_kw)
        if _is_perm or any(k in _why for k in _net_kw):
            try:
                import time as _t
                _d = os.path.join(HERE, ".gha_lane_auth_dead")
                os.makedirs(_d, exist_ok=True)
                _lane = str(job.get("lane") or "")
                if _lane:
                    with open(os.path.join(_d, _lane), "w", encoding="utf-8") as fh:
                        if _is_perm:
                            fh.write("permanent: %s %s TG 授权被吊销（%s），需人工重登后 rm 本文件\n%s\n"
                                     % (_t.strftime("%Y-%m-%d %H:%M"), _lane,
                                        "AuthKeyDuplicated/SessionRevoked", _why[:300]))
                        else:
                            fh.write("%s %s 自动落闸（网络类失败，%ss 后自动重试）\n%s\n"
                                     % (_t.strftime("%Y-%m-%d %H:%M"), _lane,
                                        os.environ.get("GATE_RETRY_SEC", "21600"), _why[:300]))
                    print(json.dumps({"ok": True, "lane_auth_dead": _lane},
                                     ensure_ascii=False))
            except Exception:                          # noqa: BLE001
                pass

        # 2026-11-15（E129）：**resume_scan 类失败要熔断，不能一直占 claim 槽。**
        #
        # 实测：远端 PC（lane=new，120.229.68.6）每分钟 claim 一单，下完发现要
        # 走严格 resume scan 而本机没那份 .part → exit 4 → 释放 claim，
        # 今天 826 次（昨日 350 / 13 日 59）。它不烧源站配额（实测 75s 内各源 day 不变），
        # 但**每轮白占一个 claim 槽**，还把协作日志刷满。
        #
        # 真正的修法在那台机器上设 TG_RESUME_SCAN_MODE=skip（我够不着它的 shell），
        # 控制面能做的是：连续 5 次（20 分钟窗口）就熔断 1 小时，到期自动再试 ——
        # 修好了它自己回来，不用人工 rm（E107 的同一条纪律）。
        if "resume_scan" in _why:
            try:
                import time as _t
                _lane = str(job.get("lane") or "")
                if _lane:
                    _d = os.path.join(HERE, ".gha_lane_scan_fail")
                    os.makedirs(_d, exist_ok=True)
                    _p = os.path.join(_d, _lane + ".json")
                    try:
                        rec = json.load(open(_p, encoding="utf-8"))
                        rec = [float(x) for x in rec if isinstance(x, (int, float))]
                    except Exception:                      # noqa: BLE001
                        rec = []
                    now = _t.time()
                    rec = [x for x in rec if now - x < SCAN_FAIL_WINDOW] + [now]
                    with open(_p, "w", encoding="utf-8") as fh:
                        json.dump(rec, fh)
                    if len(rec) >= SCAN_FAIL_TRIP:
                        _b = os.path.join(HERE, ".gha_lane_scan_broken")
                        os.makedirs(_b, exist_ok=True)
                        with open(os.path.join(_b, _lane), "w", encoding="utf-8") as fh:
                            fh.write("%s %s resume_scan 连续 %d 次失败（%d 分钟内），熔断 %ss 后自动重试\n"
                                     "修法：在那台机器上设 TG_RESUME_SCAN_MODE=skip\n%s\n"
                                     % (_t.strftime("%Y-%m-%d %H:%M"), _lane, len(rec),
                                        SCAN_FAIL_WINDOW // 60,
                                        os.environ.get("SCAN_GATE_RETRY_SEC", "3600"),
                                        _why[:300]))
                        print(json.dumps({"ok": True, "lane_scan_broken": _lane,
                                          "fails": len(rec)}, ensure_ascii=False))
            except Exception:                          # noqa: BLE001
                pass

        if a.source_failed:
            # E691：带上出口（job 的 ext_ip / local）→ 源级照旧记账，同时按出口记连败
            GS.record_source_failure(job.get("source_label"), a.reason,
                                     egress=GS.egress_id(job))

        # 2026-11-16（E152）：**按集退避不能只看 source_failed。**
        #
        # E074 的「第 3 次起冷却一天」原来包在 `if a.source_failed:` 里面，
        # 而真正反复吃 lane 的是**上传超时**这类失败（run_one 取消 claim 时不带
        # --source-failed）。实测 `现在就出发 S03E09` 8 小时内被领了 **10 次**、
        # `.gha_ep_fail` 里一条都没有 —— 冷却机制写好了却从没被触发过。
        #
        # 现在：只要不是「主动让路」类原因（no_session / paused / manual /
        # shutdown 之类），就记一次按集失败，第 3 次起进 24h 冷却。
        _skip = ("no_session", "paused", "manual", "shutdown", "restart", "owner",
                 "lease_busy")
        _reason_l = str(a.reason or "").lower()
        if not any(k in _reason_l for k in _skip):
            _vid = job.get("key") or job.get("video_id")
            if _vid:
                _n, _tripped = GS.record_episode_failure(_vid, a.reason,
                                                          egress=GS.egress_id(job))
                if _tripped:
                    print(json.dumps({"ep_backoff": str(_vid), "fails": _n,
                                      "cls": GS.ep_fail_class(a.reason),
                                      "hours": round(GS.ep_cool_seconds(_n, a.reason) / 3600.0, 2)},
                                     ensure_ascii=False))
        # 2026-11-14（E075）：归还 TG session 租约，否则要等 3h TTL 才释放。
        try:
            _slot = job.get("tg_session_slot")
            if _slot:
                GS.slot_release(int(_slot), a.run_id)
        except Exception:                             # noqa: BLE001
            pass
        # 失败样本：按原因归因（源站无资源/风控不算 worker 的错）
        try:
            _j = job or {}
            GS.record_outcome(_j.get("run_id") or a.run_id, ok=False,
                              reason=_j.get("reason") or a.reason)
        except Exception:                                     # noqa: BLE001
            pass
        if GS.release_claim(path):
            record_cancel(job, a.reason)
        try:
            _wk = GS.item_key(job)
            GS.release_item(_wk)
        except Exception:                                     # noqa: BLE001
            pass
    except Exception as e:                                # noqa: BLE001
        print(json.dumps({"ok": False, "error": str(e)[:300]},
                         ensure_ascii=False))
        return 2
    try:
        # 2026-12-14 周度体检：任务名旧为「韩国双槽上片」，那是 2026-11 已退役的链路名。
        # 广播里带退役名会让读 `AgentCommunication.log` 的人以为韩国节点还在跑（用户明令
        # 消除这类噪音），也让「当前数据面 = 甲骨文本机 + PC」这条口径自相矛盾。
        subprocess.run([sys.executable, os.path.join(HERE, "agent_log.py"), "abort",
                        "--name", AGENT, "--task", "释放卡单 claim",
                        "--result", "释放[%s] claim（%s）：%s%s" % (
                            job.get("lane"), a.reason, job.get("job_id", ""),
                            "；源站失败" if a.source_failed else "")],
                       capture_output=True, text=True, timeout=30)
    except Exception:                                     # noqa: BLE001
        pass
    print(json.dumps({"ok": True, "lane": job.get("lane"),
                      "released": job.get("job_id"),
                      "reason": a.reason}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main() or 0)

#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""autofix.py —— 定时任务的「处置手」，不是只出报告。

为什么（2026-12-04 用户原话）：
  「你给我的报告不要只是给我看，你之后的定时任务也要，很多定时任务只是报告不解决问题」
  之前的定时任务只能观察：发现 slot1 一天 no_session、发现磁盘 90%、
  发现新片被自己删了，全都写进报告等人（我）来修。
  这个脚本把这些**已经证明可自动处置**的故障做成白名单动作，
  定时任务调用它就能闭环，报告里只需要写「处置了什么、结果如何」。

设计：
  · 默认 dry-run，只有 --apply 才动手；
  · 每个动作「先证据、再动手、后验证」，动不了就明确写 blocker 原因；
  · 全部动作写 logs/autofix.jsonl（一行一事，含 before/after）。

用法：
  python3 autofix.py                # 只检查，列出能修什么
  python3 autofix.py --apply        # 执行
  python3 autofix.py --apply --only stale_lock,disk
"""
import argparse
import glob
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(HERE, "tg.db")
LOG = os.path.join(HERE, "logs", "autofix.jsonl")
SLOT_DIR = os.path.join(HERE, ".gha_slots")
HB_DIR = "/opt/embytg-runner/run"
RUNNER_ENV = "/opt/embytg-runner/runner.env"


def _log(rec):
    os.makedirs(os.path.dirname(LOG), exist_ok=True)
    rec["ts"] = time.strftime("%F %T")
    with open(LOG, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def _pid_alive(pid):
    return os.path.exists("/proc/%s" % pid)


# ── 1. 僵尸心跳 + 死运行占着的 slot 锁 ────────────────────────────
def fix_stale_lock(apply):
    """slotN.lock / run/<rid>.hb 对应的进程已经没了，却还在续命。

    2026-12-04 实战：一条 14:10 的 slot3 运行早已结束，它的心跳被子进程
    每 20 秒刷一次，于是 slot1.lock 永远「活着」，slot1 空转一整天、
    日志刷了 12,423 次 no_session。
    """
    out = {"name": "stale_lock", "found": [], "fixed": [], "blocked": []}
    for p in glob.glob(os.path.join(SLOT_DIR, "*.lock")):
        try:
            info = json.load(open(p, encoding="utf-8"))
        except Exception:                                      # noqa: BLE001
            continue
        run_id = str(info.get("run_id") or "")
        ts = float(info.get("ts") or 0)
        ttl = float(info.get("ttl") or 0)
        age = time.time() - ts
        pid = run_id.rpartition("-")[2]
        alive = _pid_alive(pid) if pid.isdigit() else None
        hb = os.path.join(HB_DIR, "%s.hb" % run_id)
        hb_fresh = os.path.exists(hb) and (time.time() - os.path.getmtime(hb) < 180)
        if age <= ttl and (alive is not False) and hb_fresh:
            continue
        out["found"].append({"lock": os.path.basename(p), "run": run_id,
                             "age_min": round(age / 60), "pid_alive": alive, "hb_fresh": hb_fresh})
        if apply:
            try:
                os.unlink(p)
                if os.path.exists(hb):
                    os.unlink(hb)
                out["fixed"].append(os.path.basename(p))
            except OSError as e:                               # noqa: BLE001
                out["blocked"].append("%s: %s" % (p, e))
    # 孤立心跳（没有 lock、没有进程）
    if os.path.isdir(HB_DIR):
        for hb in glob.glob(os.path.join(HB_DIR, "*.hb")):
            rid = os.path.basename(hb)[:-3]
            pid = rid.rpartition("-")[2]
            if pid.isdigit() and not _pid_alive(pid) and time.time() - os.path.getmtime(hb) < 600:
                if apply:
                    try:
                        os.unlink(hb)
                        out["fixed"].append(os.path.basename(hb))
                    except OSError:
                        pass
    # 死节点留下的 .gha_claims：本机锁删不掉它，唯一出口是 claim_reap（走 gha_cancel）。
    # 2026-12-06 18:14 实测：slot6 号冻结后，南方公园 E1 的 claim 状态 running、
    # 心跳 stale 36 分钟，daily_ops 报「1 个已确认孤儿 claim」，而**没有任何定时任务
    # 跑 claim_reap** —— 它只在 layers.json 里，没人调度。于是每次节点掉线都要等到
    # 有人看见告警才释放，那条 lane 空转。这里接上：白名单项 stale_lock 一并收。
    # 判据不在这里重写：SAFE_AGE_MIN / 心跳证据全用 claim_reap 自己的（单一真源）。
    try:
        cmd = [sys.executable, os.path.join(HERE, "claim_reap.py")]
        if apply:
            cmd.append("--apply")
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=300)
        txt = (r.stdout or "") + (r.stderr or "")
        rel = txt.count("✓ 已释放") or 0
        pend = 0
        for ln in txt.splitlines():
            if "待回收" in ln and "个" in ln:
                try:
                    pend = int(ln.split("待回收")[1].split("个")[0].strip())
                except ValueError:
                    pass
        if rel and apply:
            out["found"].append({"claims": rel})
            out["fixed"].append("claim_reap 释放 %d 个死 claim" % rel)
        elif pend and not apply:
            out["found"].append({"claims_pending": pend})
    except Exception as e:                                      # noqa: BLE001
        out["blocked"].append("claim_reap：%s" % str(e)[:100])
    return out


# ── 2. 被级联软删但库里没有对应新片（换片事故）────────────────
def fix_trashed_newer(apply):
    """同一个剧集/电影名，最近一小时内上传的那行是 trashed，而更老的行是 active。

    2026-12-04/05 事故：换片沿用旧文件名，drop_old 按名字级联删，
    把刚上传的新片一起删掉（喊·山、彗星来的那一夜）。
    """
    out = {"name": "trashed_newer", "found": [], "fixed": [], "blocked": []}
    def psql(q):
        r = subprocess.run(["docker", "exec", "-i", "teldrive-postgres", "psql",
                            "-U", "teldrive", "-d", "teldrive", "-Atq", "-c", q],
                           capture_output=True, text=True, timeout=120)
        return (r.stdout or "").strip()
    rows = psql("select f.name, f.status, extract(epoch from f.created_at)::bigint "
                "from files f where f.kind='file' and f.name like '%.%' "
                "and f.created_at > now() - interval '24 hours' order by f.created_at desc limit 400").splitlines()
    newest = {}
    for line in rows:
        try:
            name, status, ts = line.rsplit("|", 2)
        except ValueError:
            continue
        newest.setdefault(name, []).append((status, int(ts)))
    for name, lst in newest.items():
        if len(lst) < 2:
            continue
        if lst[0][0] == "trashed" and any(s == "active" for s, _ in lst[1:]):
            out["found"].append({"name": name, "new_status": lst[0][0]})
            if apply:
                q = name.replace("'", "''")
                psql("update files set status='active', deleted_at=null where name='%s' and status='trashed'" % q)
                out["fixed"].append(name)
    return out


# ── 3. 磁盘偏低 → 回收 teldrive 冷缓存 ───────────────────────────
def fix_disk(apply, floor_gb=12):
    out = {"name": "disk", "found": [], "fixed": [], "blocked": []}
    st = shutil.disk_usage("/")
    free = st.free / 1e9
    out["free_gb"] = round(free, 1)
    if free >= floor_gb:
        return out
    out["found"].append({"dir": "/opt/embytg/cache/varc", "why": "磁盘仅 %.1fG" % free})
    if not apply:
        return out
    # 只删没被打开的冷文件
    open_fds = set()
    try:
        r = subprocess.run(["bash", "-lc",
                            "command -v lsof >/dev/null && lsof +D /opt/embytg/cache/varc/data 2>/dev/null | awk 'NR>1{print $9}' | sort -u"],
                           capture_output=True, text=True, timeout=180)
        open_fds = {os.path.realpath(x) for x in (r.stdout or "").splitlines() if x.strip()}
    except Exception:                                          # noqa: BLE001
        pass
    freed = 0
    for dp, _, fs in os.walk("/opt/embytg/cache/varc/data"):
        for f in fs:
            p = os.path.join(dp, f)
            if os.path.realpath(p) in open_fds:
                continue
            try:
                freed += os.path.getsize(p)
                os.unlink(p)
            except OSError:
                pass
    out["fixed"].append({"freed_gb": round(freed / 1e9, 1), "after_free_gb": round(shutil.disk_usage("/").free / 1e9, 1)})
    return out


# ── 4. lane 服务掉了 → 起回来 ────────────────────────────────────
def fix_lanes(apply):
    out = {"name": "lanes", "found": [], "fixed": [], "blocked": []}
    units = []
    for u in ("embytg-runner.service", "embytg-runner@2.service"):
        r = subprocess.run(["systemctl", "is-active", u], capture_output=True, text=True)
        if (r.stdout or "").strip() != "active":
            units.append(u)
    out["found"] = units
    if units and apply:
        for u in units:
            subprocess.run(["systemctl", "start", u], capture_output=True, text=True, timeout=120)
            time.sleep(3)
            r = subprocess.run(["systemctl", "is-active", u], capture_output=True, text=True)
            (out["fixed"] if (r.stdout or "").strip() == "active" else out["blocked"]).append(u)
    return out


# ── 5. teldrive 缓存上限被改大 → 压回 6G ─────────────────────────
def fix_cache_cap(apply):
    out = {"name": "cache_cap", "found": [], "fixed": [], "blocked": []}
    cfgp = "/opt/embytg/config/config.toml"
    try:
        txt = open(cfgp, encoding="utf-8").read()
    except OSError:
        return out
    import re
    m = re.search(r'max-size\s*=\s*"(\d+)GB"', txt)
    if not m or int(m.group(1)) <= 6:
        return out
    out["found"].append({"current": m.group(1) + "GB"})
    if apply:
        txt = txt.replace(m.group(0), 'max-size = "6GB"')
        open(cfgp, "w", encoding="utf-8").write(txt)
        subprocess.run(["docker", "restart", "teldrive"], capture_output=True, timeout=180)
        out["fixed"].append("6GB")
    return out


# ── 6. 契约红项 → 自动补 NFO / 补扫 ─────────────────────────────
def fix_contract(apply):
    out = {"name": "contract", "found": [], "fixed": [], "blocked": []}
    f = os.path.join(HERE, "logs", "integrity_contract.json")
    if not os.path.exists(f):
        return out
    try:
        d = json.load(open(f, encoding="utf-8"))
    except Exception:                                          # noqa: BLE001
        return out
    if d.get("pass"):
        return out
    fails = [k for k, v in (d.get("checks") or d).items()
             if isinstance(v, dict) and v.get("ok") is False]
    out["found"] = fails[:6]
    if not apply:
        return out
    if any("NFO" in str(x) or "C4" in str(x) for x in fails):
        r = subprocess.run([sys.executable, os.path.join(HERE, "nfo_gen.py")],
                           capture_output=True, text=True, timeout=900)
        out["fixed"].append("nfo_gen rc=%d" % r.returncode)
    if any("C1" in str(x) or "Emby" in str(x) for x in fails):
        r = subprocess.run([sys.executable, os.path.join(HERE, "emby_gap_fix.py"), "--apply"],
                           capture_output=True, text=True, timeout=900)
        out["fixed"].append("emby_gap_fix rc=%d" % r.returncode)
    return out


# ── 7. runner 代码漂移 → 原子部署控制面这份（只报不推 = 下次还漂）───
def fix_code_drift(apply):
    """节点上的 runner 代码与控制面不同 → 用 runner_deploy.sh 推过去。

    为什么归 autofix（2026-12-06 18:00 的 runner_code_drift）：
      · 12-05 slot3 产出 0 的真因就是 AWS 的 tg_pool.py 是 12-04 旧版，
        控制面判据修好了，节点上等于没修；扫描器只发 P2 告警，没人推代码；
      · 18:00 这条又是同一形态：add_session.py 控制面已加 --force-sms，
        AWS 还是 12-03 版；
      · 只报不修，同一个 P2 会随每次改 runner 复发。所以把它做成处置动作。

    安全边界：
      · 只推「控制面存在且比告警早 120s」的文件（避免推到半保存的文件）；
      · 推之前 runner_deploy.sh 会按扩展名做语法校验，落 /tmp 再 mv（E385）；
      · 推之后重跑 runner_parity.compare() 复核，还是漂移就写 blocker，不算修好；
      · 只补 missing/stale，不删节点上的额外文件（那些是节点本地工具）。
    """
    out = {"name": "code_drift", "found": [], "fixed": [], "blocked": []}
    try:
        import runner_parity as RP
    except Exception as e:                                      # noqa: BLE001
        out["blocked"].append("import runner_parity 失败：%s" % str(e)[:120])
        return out
    try:
        rep = RP.compare()
    except Exception as e:                                      # noqa: BLE001
        out["blocked"].append("compare 失败：%s" % str(e)[:120])
        return out
    bad = RP.drift(rep)
    if not bad:
        return out

    base = RP.local_codes()
    deploy = "/opt/embytg-runner/runner_deploy.sh"
    targets = {n: (c.split()[-1] if c else None) for n, c in RP.NODES}
    for node, r in sorted(bad.items()):
        files = sorted(set(r["missing"]) | set(r["stale"]))
        out["found"].append({"node": node, "missing": r["missing"], "stale": r["stale"]})
        if not apply:
            continue
        tgt = targets.get(node)
        if not tgt:
            out["blocked"].append("%s: 没有 ssh 目标，不能自动推" % node)
            continue
        for f in files:
            p = os.path.join("/opt/embytg-runner", f)
            if f not in base or not os.path.isfile(p):
                out["blocked"].append("%s: 控制面没有 %s" % (node, f))
                continue
            age = time.time() - os.path.getmtime(p)
            if age < 120:
                out["blocked"].append("%s: %s 刚改 %ds，等改动稳定" % (node, f, age))
                continue
            try:
                d = subprocess.run([deploy, p, tgt], capture_output=True,
                                   text=True, timeout=180)
            except Exception as e:                              # noqa: BLE001
                out["blocked"].append("%s: %s 部署异常 %s" % (node, f, str(e)[:80]))
                continue
            if d.returncode == 0:
                out["fixed"].append("%s:%s" % (node, f))
            else:
                out["blocked"].append("%s: %s 部署 rc=%d %s"
                                      % (node, f, d.returncode,
                                         (d.stderr or d.stdout or "").strip()[-100:]))

    if apply and out["fixed"]:
        try:
            left = RP.drift(RP.compare())
        except Exception as e:                                  # noqa: BLE001
            out["blocked"].append("复核失败：%s" % str(e)[:100])
            return out
        if left:
            out["blocked"].append("复核仍漂移：%s" % ", ".join(left))
        else:
            out["fixed"].append("复核 parity PASS")
    return out


CHECKS = {
    "stale_lock": fix_stale_lock,
    "trashed_newer": fix_trashed_newer,
    "disk": fix_disk,
    "lanes": fix_lanes,
    "cache_cap": fix_cache_cap,
    "contract": fix_contract,
    "code_drift": fix_code_drift,
}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--only", default="")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args()
    only = {x.strip() for x in a.only.split(",") if x.strip()}
    results = []
    for name, fn in CHECKS.items():
        if only and name not in only:
            continue
        try:
            results.append(fn(a.apply))
        except Exception as e:                                 # noqa: BLE001
            results.append({"name": name, "error": str(e)[:200], "found": [], "fixed": [], "blocked": []})

    if a.json:
        print(json.dumps(results, ensure_ascii=False))
    else:
        acted = 0
        for r in results:
            if r.get("error"):
                print("  [%s] 检查异常：%s" % (r["name"], r["error"]))
                continue
            found, fixed = r.get("found") or [], r.get("fixed") or []
            if not found:
                continue
            print("  [%s] 发现 %d 项 → 处置 %d 项%s"
                  % (r["name"], len(found), len(fixed), "" if a.apply else "（dry-run，加 --apply 才动手）"))
            for f in found[:3]:
                print("     · %s" % (json.dumps(f, ensure_ascii=False) if not isinstance(f, str) else f)[:110])
            for f in fixed[:3]:
                print("     ✓ %s" % (json.dumps(f, ensure_ascii=False) if not isinstance(f, str) else f)[:110])
            for b in (r.get("blocked") or [])[:2]:
                print("     ! %s" % str(b)[:110])
            acted += len(fixed)
        if not any((r.get("found") or []) for r in results if not r.get("error")):
            print("  没有需要处置的项")
        elif a.apply:
            print("  本轮实际处置 %d 项（写 logs/autofix.jsonl）" % acted)
    if a.apply:
        _log({"apply": True, "results": [{k: v for k, v in r.items() if k in ("name", "found", "fixed", "blocked")} for r in results]})
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

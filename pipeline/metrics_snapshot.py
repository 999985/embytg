#!/usr/bin/env python3
"""metrics_snapshot.py —— 指挥官的度量与值班检查（no_agent cron，静默）。

为什么需要它：挂机本身不会让项目变好。只有当每一轮都有「可测的数字」时，
才知道是在变好还是在空转。这个脚本做两件事：

1) 每轮写一行快照到 logs/metrics.jsonl（趋势可查）
2) 值班检查：下列任一不满足就输出一行（cron 会把它发出来），否则静默

   迁移在跑但 30 分钟没进展        → 卡住
   C1 三方不相等                   → 数据可能错乱
   契约文件取不到 / 超过 2h 未更新   → C1 已无监测（看不到 ≠ 正常）
   磁盘剩余 < 8G                   → 将满
   Emby 不可达                     → P0
   告警队列有未处理 P1             → 需人看
"""
import json
import os
import sqlite3
import subprocess
import sys
import time

HERE = "/opt/embytg/pipeline"
DB = os.path.join(HERE, "tg.db")
OUT = os.path.join(HERE, "logs", "metrics.jsonl")
CONTRACT = os.path.join(HERE, "logs", "integrity_contract.json")
EMBY = "http://127.0.0.1:8096"
# 契约文件由 autoops 每 30 分钟重写一次；超过这个年龄 = 契约链自己停了，C1 已无监测。
# 1 小时以内只「不判 C1」（避免拿化石判据报警），超过才报「看不到」。
CONTRACT_MAX_AGE = int(os.environ.get("EMBYTG_CONTRACT_MAX_AGE", "7200"))


def sh(cmd, timeout=60):
    try:
        r = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=timeout)
        return (r.stdout or "").strip()
    except Exception:                                          # noqa: BLE001
        return ""


def flat_count():
    try:
        c = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
        n = c.execute("""select count(*) from resource_state where kind='movie'
            and rel like 'Movies/%'
            and (length(rel)-length(replace(rel,'/','')))=2""").fetchone()[0]
        tot = c.execute("select count(*) from resource_state").fetchone()[0]
        c.close()
        return n, tot
    except Exception:                                          # noqa: BLE001
        return -1, -1


def migrate_count():
    """问迁移器自己还剩几部可迁（0 = 只剩 skip 名单，属设计内静止）。

    2026-12-09 10:12 假 P1：旧实现拿 flat_count()（SQL 数扁平电影）当「剩余」，
    但 A1 收尾后那 12 部全在 pertitle_skip.txt 里按设计不迁，flat 永远是 12；
    再叠加 `"active" in "inactive"` 的子串误判，服务明明没跑也报「迁移 30 分钟无进展」。
    """
    out = sh("/usr/bin/python3 %s/pertitle_migrate.py --count" % HERE, timeout=120)
    try:
        return int((out or "").strip().splitlines()[-1])
    except Exception:                                          # noqa: BLE001
        return -1


def c1_problem(d, now=None):
    """从契约 JSON 判 C1，返回 (是否需要告警, 展示文本)。

    2026-12-09 04:48 假 P1：旧实现从 C1 文本行里用正则抓数字，把标题「C1」
    里的 1 也当成计数，三方全等 25058/25058/25058 照样报「不相等」。
    现在判据只认契约 verdict（已含新落地/claim/在途搬家宽限）；
    计数只用于展示，且「文件缺失/超过 1 小时」时不判，避免拿化石告警。
    """
    if not isinstance(d, dict) or "C1" not in d:
        return False, "取不到", "P1"
    c = d["C1"]
    text = "C1 三方集合   teldrive %s / 台账 %s / Emby %s" % (
        c.get("teldrive", 0), c.get("ledger", 0), c.get("emby", 0))
    now = time.time() if now is None else now
    try:
        stale = now - float(d.get("ts") or 0) > 3600
    except Exception:                                              # noqa: BLE001
        stale = True
    if stale:
        return False, text, "P1"
    bad = not bool((d.get("verdict") or {}).get("C1_三方集合", True))
    # 小偏差降级：台账 30 分钟一轮、Emby 扫描有延迟，三方差 ≤3 基本都是在飞状态，
    # 下一次复核就自愈（2026-12-09：一天 3 次 P1 全是这种）。
    # 只降级别不丢信息 —— 仍然发出去，但不再当 P1 叫人起床。
    try:
        t, l, e = (int(c.get("teldrive", 0)), int(c.get("ledger", 0)),
                   int(c.get("emby", 0)))
        _d = max(abs(t - l), abs(e - l))
        # 注意：计数**完全相等**但契约红 = 集合层面不一致（改名/错位），不是在飞差，
        # 那种必须保持 P1。只有「有小差值」才降级。
        small = 0 < _d <= 3
    except Exception:                                          # noqa: BLE001
        small = False
    return bad, text, ("P2" if bad and small else "P1")


def contract_stale_problem(age, max_age=None):
    """契约文件太旧/取不到 = C1 已经没有监测。返回问题文本，正常时返回 None。

    2026-12-10 10:2x：c1_problem 的「取不到/过期」分支原来返回 2 元组，而 main()
    按 3 元组解包 → ValueError 被 except 吞掉 → c1_ok 保持 True。等于契约链一停、
    C1 断了也没人知道（「观测不到」被写成了「正常」，CRON_COMMON §三 明令禁止）。
    """
    if age is None:
        return "契约取不到（C1 无监测）"
    limit = CONTRACT_MAX_AGE if max_age is None else max_age
    if age > limit:
        return "契约 %.1fh 未更新（C1 无监测）" % (age / 3600.0)
    return None


def _alert(level, code, msg):
    sys.path.insert(0, HERE)
    import alert
    alert.alert(level, code, msg)


def main():
    now = time.time()
    flat, total = flat_count()
    remain = migrate_count()
    disk = sh("df --output=avail -BG / | tail -1 | tr -dc '0-9'") or "0"
    emby = sh("curl -s -o /dev/null -w '%{http_code}' --max-time 10 " + EMBY + "/System/Info/Public")
    svc = sh("systemctl is-active embytg-pertitle embytg-pertitle-parallel 2>/dev/null | tr '\\n' ','")
    c1, c1_ok, c1_level, c1_age = "取不到", True, "P1", None
    try:
        with open(CONTRACT, encoding="utf-8") as _f:
            _d = json.load(_f)
        _bad, c1, _lv = c1_problem(_d)
        c1_ok = not _bad
        c1_level = _lv
        c1_age = now - float(_d.get("ts") or 0)
    except Exception:                                          # noqa: BLE001
        c1_age = None
    row = {"ts": now, "flat": flat, "total": total, "remain": remain, "disk_gb": int(disk or 0),
           "emby": emby, "svc": svc, "c1": c1}
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "a", encoding="utf-8") as f:
        f.write(json.dumps(row, ensure_ascii=False) + "\n")

    # ---- 值班检查 ----
    problems = []
    if emby != "200":
        problems.append("Emby 不可达（HTTP %s）" % emby)
    if int(disk or 0) < 8:
        problems.append("磁盘剩余 %sG < 8G" % disk)
    if not c1_ok:
        problems.append("C1 不相等：%s" % c1.strip()[:60])
    _stale = contract_stale_problem(c1_age)
    if _stale:
        problems.append(_stale)
    # 迁移是否卡住：服务确实 active + 迁移器自己说还有可迁的 + 30 分钟没降。
    # running 必须按逗号分段精确比对：`"active" in "inactive,inactive,"` 恒为真（10:12 假 P1）。
    running = any(p.strip() == "active" for p in svc.split(","))
    if running and remain > 0:
        try:
            lines = [json.loads(x) for x in open(OUT, encoding="utf-8").read().splitlines()[-12:]]
            old = [x for x in lines if now - x["ts"] > 1800]
            if old and old[-1].get("remain", old[-1].get("flat")) == remain:
                problems.append("迁移 30 分钟无进展（可迁剩 %d 部）" % remain)
        except Exception:                                      # noqa: BLE001
            pass
    if problems:
        print("值班异常：" + "；".join(problems))
        # 契约过期只是「看不到」，不是数据错乱 → 单独出现时 P2；其余仍 P1。
        level = c1_level if not c1_ok else ("P2" if len(problems) == 1 else "P1")
        try:
            _alert(level, "commander_watch", "；".join(problems))
        except Exception:                                      # noqa: BLE001
            pass
    return 0


if __name__ == "__main__":
    sys.exit(main())

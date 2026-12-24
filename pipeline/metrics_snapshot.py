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
   闸门读不到账（BUDGET_UNKNOWN 增量） → P2（额度实际无人守）
"""
import hashlib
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
# 出口额度闸门的 stderr（run_one.sh 把 budget_gate 的 stderr 落在这里）。
# E477：闸门「读不到账」时 rc=0 放行（拦了就是全停，这是刻意的），只把
# `BUDGET_UNKNOWN db=… err=…` 写进 stderr —— 在这之前没有任何任务读它，
# 控制面 tg.db 坏掉/被删时额度可以一路无人守地跑下去。
BUDGET_ERR = os.environ.get("EMBYTG_BUDGET_ERR",
                            "/opt/embytg-runner/logs/budget_gate.err")
BUDGET_ERR_STATE = os.environ.get("EMBYTG_BUDGET_ERR_STATE",
                                  os.path.join(HERE, "logs", ".budget_gate_err_state.json"))


def sh(cmd, timeout=60):
    try:
        r = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=timeout)
        return (r.stdout or "").strip()
    except Exception:                                          # noqa: BLE001
        return ""


def flat_count():
    """Return layout-neutral movie counters for telemetry compatibility."""
    try:
        c = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
        legacy = c.execute("select count(*) from resource_state where kind='movie' and rel like 'Movies/%/%/%'").fetchone()[0]
        root = c.execute("select count(*) from resource_state where kind='movie' and rel like 'Movies/%/%' and rel not like 'Movies/%/%/%'").fetchone()[0]
        total = c.execute("select count(*) from resource_state").fetchone()[0]
        c.close()
        return legacy + root, total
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


def _count_budget_unknown(buf):
    """从一段字节里数「行首为 BUDGET_UNKNOWN」的行，返回 (条数, 首行样本)。

    只认行首：budget_gate 每轮每 lane 还会往同一文件写 `# 日额度自动：…`
    说明行（实测占 100% 行数），把它当故障就是纯噪音。
    """
    n = 0
    sample = ""
    for line in buf.split(b"\n"):
        if line.startswith(b"BUDGET_UNKNOWN"):
            n += 1
            if not sample:
                sample = line.decode("utf-8", "replace").strip()[:160]
    return n, sample


def budget_unknown_problem(path=None, state_path=None):
    """「闸门读不到账」的**增量**判据：返回问题文本，正常/无新增返回 None。

    为什么用增量而不是「近 1 小时」：budget_gate.err 的每行都没有时间戳，
    而说明行每轮都写 → 文件 mtime 永远是新的，「一小时窗口」从文件内容里
    根本算不出来。增量口径正好是用户要的「只报增量违例」：上次快照之后
    又出现了 BUDGET_UNKNOWN 才算新问题，持续失明不会每 30 分钟吵一次。

    三个坑：
      ① 首行/残缺行：只认完整行（以 \n 结尾），offset 只推进到最后一个
         \n —— 否则写到一半的行会被下轮重复计数；
      ② 轮转/截断：size 变小、inode 变了、或**前 256 字节变了** = copytruncate/
         新文件（第三种是最阴的：体积还能长得跟原来差不多），此刻文件里的内容
         全是新的，从 0 读；轮转后残留的 BUDGET_UNKNOWN 是真新增；
      ③ 文件不存在 = 这条 lane 还没跑过（远端节点不落本地），不是故障，
         返回 None 且不写 state（下次真出现才知道是新的）。
    """
    p = BUDGET_ERR if path is None else path
    sp = BUDGET_ERR_STATE if state_path is None else state_path
    try:
        st = os.stat(p)
    except OSError:
        return None
    prev = {}
    try:
        with open(sp, encoding="utf-8") as f:
            prev = json.load(f) or {}
    except Exception:                                          # noqa: BLE001
        prev = {}
    # 轮转的第三种形态（2026-12-11 03:3x 踩到）：copytruncate 把文件重写成**体积
    # 相近**的新内容，inode 不变、size 也没变小，只是 offset 之前的内容全变了。
    # 只看 (inode, size) 会从旧 offset 往后读 → 整段新内容静默丢失（那时一条
    # BUDGET_UNKNOWN 就是这么消失的）。状态里再存「前 256 字节的 sha1」，
    # 头部变了就当新文件从 0 读。
    try:
        with open(p, "rb") as f:
            head = hashlib.sha1(f.read(256)).hexdigest()
    except OSError:
        return None
    # 头部指纹只在「上次读到的位置已经超过 256 字节」时可比：文件更短时，
    # 前 256 字节包含整份内容，任何追加都会改变它 —— 那样等同于每轮从 0 读，
    # 增量口径就废了（E477 的「同一条只报一次」会红）。
    prev_off = int(prev.get("offset") or 0) if prev.get("path") == p else -1
    head_ok = bool(prev.get("head")) and prev_off >= 256 and st.st_size >= 256
    offset = 0
    if (prev.get("path") == p and prev.get("inode") == st.st_ino
            and 0 <= prev_off <= st.st_size
            and (not head_ok or prev.get("head") == head)):
        offset = prev_off
    try:
        with open(p, "rb") as f:
            f.seek(offset)
            buf = f.read(st.st_size - offset)
    except OSError:
        return None
    # 只消费到最后一个换行：残行留到下一轮，避免重复计数
    cut = buf.rfind(b"\n")
    n, sample = (0, "")
    if cut >= 0:
        n, sample = _count_budget_unknown(buf[:cut + 1])
        offset += cut + 1
    try:
        os.makedirs(os.path.dirname(sp), exist_ok=True)
        tmp = sp + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"path": p, "inode": st.st_ino, "offset": offset,
                       "head": head}, f)
        os.replace(tmp, sp)
    except OSError:
        pass
    if n <= 0:
        return None
    return ("闸门读不到账：%s 新增 %d 行 BUDGET_UNKNOWN（%s）—— 出口额度失去约束"
            % (os.path.basename(p), n, sample or "无样本"))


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
    _bu = budget_unknown_problem()
    if _bu:
        problems.append(_bu)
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

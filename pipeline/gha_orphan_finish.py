#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""gha_orphan_finish.py —— 「清单已 done、服务端没登记」的收尾孤儿清扫器。

## 为什么需要它

上传完成后，**是客户端 SSH 回控制面**调 `gha_finish.py` 做登记/刮削/Emby 通知
（见 `/opt/embytg-runner/run_one.sh` 第 615 行）。只要客户端在上传完成之后死掉
——云盒 11-15 全下线、PC 关机、SSH 断、systemd 超时——就会出现：

  - `_gha_manifests/<run>.json` 里 `done=True`、所有分片 message_id 都在
  - teldrive `files` 表**没有**这条记录
  - `tg.db.state_key` / `resource_state` 没有这集
  - Emby 搜不到

字节已经花掉（占 TG 配额），用户永远看不到 —— 2026-11-14 的 new5 lane 就留下
4 集、10.3 GiB 这种孤儿（钻石王牌 E01 / 少年包青天 E02 / 偶像大师 E07 /
恋爱药的魔女 E06），直到 11-17 巡检才发现。

## 判据（缺一不动，全部可证明）

1. manifest `done is True`、`parts` 非空、`actual_width/height > 0`
2. 画质标签与实测分辨率一致（复用 gha_finish 的 quality_from_dims）
3. `target_rel/folders/key/name` 齐全且互相自洽（复用 align 的同一套校验口径）
4. manifest mtime 老于 `--min-age-min`（默认 20 分钟，避开正在收尾的单）
5. **没有**活动 claim 指向同一 run_id / key / target_rel
6. **没有**进程 argv 含该 run_id
7. teldrive 没有该 rel、tg.db 没有该 state_key、resource_state 没有该 rel
8. 不是洗版单（`old_rel` 为空）——洗版要动旧文件改名，只走 gha_finish 原路径
9. 来自本机客户端清单（`_manifests.slotN/`，E486）时再加一道：文件名不在任何进程
   argv 里（上传进程还活着就说明它自己会收尾）；窗口只认 24h，且已收尾的静默忽略

## 流程

`pc_register.py`（复用 gha_finish.register_from_manifest）→ `tdprobe` 直读探测
→ 等 rclone 挂载可见 → `post_ingest.py`（NFO/Name/Emby 严格验收）
→ `verify_actual_emby`（分辨率对齐）→ `resource_state.py --scan`（台账）。

**探测失败就回滚自己刚写的那行**（`files.deleted_at = now()`），绝不留
「PG 有行、Emby 看不到」的鬼记录；不做任何删除 TG 消息的动作。

## 用法

```
python3 gha_orphan_finish.py                 # 只报告（默认）
python3 gha_orphan_finish.py --apply --max 2 # 真收尾，单轮最多 2 个
python3 gha_orphan_finish.py --json          # 机器读
```

journal：`.gha_orphan_journal/<run_id>.json`；日志：`logs/orphan_finish.log`
"""
import argparse
import glob
import json
import os
import re
import sqlite3
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import gha_finish as F            # noqa: E402  复用已验证的登记/探测/验收逻辑
import autoingest as A            # noqa: E402
import gha_state as GS            # noqa: E402
import best_pick as BP            # noqa: E402  E569：地板唯一真源（best_pick.FLOOR）

MANIFEST_DIR = (os.getenv("TG_MANIFEST_DIR")
                or os.path.join(HERE, "_gha_manifests"))
# 2026-11-18（规模护栏）：清单目录**只增不减**（每单一份 ~3.5KB，实测 7 天 1118 份），
# 而 candidates() 以前把目录里每个 json 都 open+parse 一遍 —— 1118 份 0.45s，
# 按 20 万集推算就是每次巡检几分钟的纯 I/O 浪费，且随入库线性变慢（SCALING 九原则第 2 条）。
# 收尾孤儿只在「刚跑完、客户端没来得及登记」这个窗口里有意义，因此只扫最近 N 小时。
ORPHAN_WINDOW_H = os.getenv("TG_ORPHAN_WINDOW_H", "168")
# 2026-12-11（E486）：客户端清单也要扫。控制面目录只收得到「scp 之后」的清单；
# 客户端死在「上传 40/40 完成 → scp 之前」时清单只在本机 `_manifests.slotN/`，
# 字节已在 TG、三处全缺，42 分钟无人收（E485 手工搬运才补上）。
# 客户端清单**文件名是片名、没有 run_id**，且成功后不删除（每个 slot 只增不减），
# 所以窗口比控制面短得多：只认 24h 内、且必须过下面三道闸门才动。
CLIENT_WINDOW_H = os.getenv("TG_CLIENT_WINDOW_H", "24")
CLIENT_DIRS_GLOB = (os.getenv("TG_CLIENT_MANIFEST_GLOB")
                    # 节点多 lane 时 BASE 可能不是 /opt/embytg-runner（node2-qwen 上是
                    # -3/-4/-5 三个根），所以匹配所有 runner 根；本机只有 /opt/embytg-runner。
                    or "/opt/embytg-runner*/_manifests.slot*")
# 2026-12-11（E486-b）：E486 只扫**本机**客户端清单；node2-qwen 的 slot3/4/5 在另一台机器
# （`/opt/embytg-runner:{,-3,-4,-5}/_manifests.slotN`，实测 24h 内 240 份），控制面一份也看不到，
# 那边死在收尾窗口时仍然是「字节在 TG、三处全缺、无人收」—— 同一个洞换了一台机器。
# 做法：每轮用 node_registry 的 ssh 参数把窗口内的清单**镜像**回来（`_gha_manifests.remote/<node>/…`），
# 判据复用同一个 `_scan_one()`；`TG_REMOTE_MANIFEST=off` 可关。
REMOTE_ON = (os.getenv("TG_REMOTE_MANIFEST", "on") or "").strip().lower() not in (
    "off", "0", "none", "no")
REMOTE_MIRROR = (os.getenv("TG_REMOTE_MANIFEST_DIR")
                 or os.path.join(HERE, "_gha_manifests.remote"))
REMOTE_GLOB = (os.getenv("TG_REMOTE_MANIFEST_GLOB")
               or "/opt/embytg-runner*/_manifests.slot*")
REMOTE_STATE = (os.getenv("TG_REMOTE_MANIFEST_STATE")
                or os.path.join(HERE, "logs", "remote_manifest_index.json"))
REMOTE_SSH_TIMEOUT = int(os.getenv("TG_REMOTE_SSH_TIMEOUT", "45"))
# 单轮最多拉多少份（防一次 ssh 卡住把巡检拖死；正常量级 24h 240 份/节点）
REMOTE_MAX_PULL = int(os.getenv("TG_REMOTE_MAX_PULL", "400"))
CLAIM_DIR = os.path.join(HERE, ".gha_claims")
JOURNAL_DIR = os.path.join(HERE, ".gha_orphan_journal")
PROD_LOG_PATH = os.path.join(HERE, "logs", "orphan_finish.log")
LOG_PATH = PROD_LOG_PATH             # 模块属性可改（E505/E621 的用例改它重定向，不算生产写）
ORPHAN_LOG_ENV = "TG_ORPHAN_LOG"     # 用例/排查把日志指到临时文件（E658）
DEAD_LEDGER = os.path.join(HERE, "logs", "td_dead_files.jsonl")
PSQL = ["docker", "exec", "-i", "teldrive-postgres", "psql",
        "-U", "teldrive", "-d", "teldrive", "-Atq"]


def _log_path():
    """日志路径：env 优先，其次模块属性 LOG_PATH（默认生产 logs/orphan_finish.log）。"""
    return os.environ.get(ORPHAN_LOG_ENV) or LOG_PATH


def log(msg):
    line = "%s %s" % (time.strftime("%F %T"), msg)
    print(line, flush=True)
    p = _log_path()
    # E658（2026-12-16）：测试进程不许写生产 orphan_finish.log。
    # 现场：全量回归里 test_e569 用临时 claim `fill.x.json` 调 `_claim_backfill`，
    # 那函数是库函数却直接 log() → 每跑一遍全量就往生产日志追加
    # 「清单缺 … → 从 claim fill.x.json 补齐」3 行（12-13..12-16 累计 600 行，
    # 日志里那个 fill.x.json 根本不存在，读日志的人会被骗）。
    # 与 E655/E584 同一口径：解析结果是**生产默认路径** + 测试进程 → 拒绝写，
    # stderr 说明；env/属性 显式指到临时文件的用例照常写（E505/E621 依赖这点）。
    if p == PROD_LOG_PATH:
        try:
            import quality_gate as _QG
            if _QG.in_test_process():
                sys.stderr.write(
                    "gha_orphan_finish: 测试进程拒绝写生产日志 %s（%s 未设置；"
                    "用例请把 TG_ORPHAN_LOG 指到临时文件）\n" % (p, ORPHAN_LOG_ENV))
                return
        except Exception:                                      # noqa: BLE001
            pass                                               # 守卫故障不改记账行为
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
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except OSError:
        pass


def read_json(path):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


CLAIM_YOUNG_MIN = 10          # 刚写下的 claim 可能还没写第一份心跳，给 10 分钟宽限


def _claim_live(d, ps):
    """这份 claim 的 run 是否还活着。判据与 claim_reap 同源（E569）。

    2026-12-13 现场：`熔城 S01E09` 两份 9 小时前的 `from_keep` 死单（清单里没有
    status 字段）。claim_reap 的第一行就是 `if status != "running": continue`
    → 这两份**永远不会被清**；而本函数原来只看「文件在不在」，把它们当活动 claim
    → 回拉成功的 1.70GB 永远收不了尾。两个模块对同一批文件给出相反结论，是 bug。

    三态判活（和 claim_reap 一致，只是方向相反）：
      · 心跳 fresh        → 活（run_one 每 30s 写 run/<run_id>.hb）
      · 进程 argv 有 run_id → 活（看不到心跳时的第二证据）
      · claim 不到 10 分钟  → 活（刚写下、心跳还没落盘的竞态，保守）
      其余一律当死单，不再永久挡路。
    """
    rid = str(d.get("run_id") or d.get("job_id") or "")
    try:
        if rid and GS.hb_state(rid) == "fresh":
            return True
    except Exception:                                        # noqa: BLE001
        pass
    if rid and ps and rid in ps:
        return True
    try:
        return (time.time() - os.path.getmtime(
            os.path.join(CLAIM_DIR, "%s.json" % rid)) if rid else 0) < CLAIM_YOUNG_MIN * 60
    except OSError:
        return False


def claim_guard():
    """所有**还活着**的 claim 的 (run_id, key, target_rel) 集合。"""
    runs, keys, rels = set(), set(), set()
    try:
        ps = process_guard()
    except Exception:                                        # noqa: BLE001
        ps = ""
    for p in glob.glob(os.path.join(CLAIM_DIR, "*.json")):
        if "lost+found" in p:
            continue
        d = read_json(p)
        if not isinstance(d, dict):
            continue
        if not _claim_live(d, ps):
            continue
        if d.get("run_id"):
            runs.add(str(d["run_id"]))
        if d.get("key"):
            keys.add(str(d["key"]))
        if d.get("target_rel"):
            rels.add(str(d["target_rel"]))
    return runs, keys, rels


def process_guard():
    """正在跑的 runner/上传进程 argv 拼成的字符串（判 run_id 是否还活着）。"""
    try:
        out = subprocess.run(
            ["ps", "-eo", "args"], capture_output=True, text=True, timeout=20)
        return out.stdout or ""
    except (OSError, subprocess.SubprocessError):
        return ""


def parse_rel(target_rel, key):
    """从 target_rel + state_key 还原 job 的 lib/dir/tmdb/season/ep。"""
    parts = str(target_rel).split("/")
    if len(parts) < 5 or parts[0] != "TV":
        raise RuntimeError("target_rel 不是 TV 四段结构：%s" % target_rel)
    lib, sdir = parts[1], parts[2]
    m = re.search(r"\{tmdb=(\d+)\}", sdir)
    if not m:
        raise RuntimeError("剧目录缺 tmdb 标：%s" % sdir)
    km = re.match(r"tv\|id:(\d+)\|\((\d+),\s*(\d+)\)\|(.+)$", str(key))
    if not km:
        raise RuntimeError("state_key 格式不认识：%s" % key)
    if int(km.group(1)) != int(m.group(1)):
        raise RuntimeError("key 与目录 tmdb 不一致：%s vs %s" % (key, sdir))
    return {
        "lane": "new",
        "lib": lib,
        "dir": sdir,
        "tmdb": int(km.group(1)),
        "season": int(km.group(2)),
        "ep": int(km.group(3)),
        "quality": km.group(4),
    }


_TD_CACHE = {}


def _td_file_keys():
    """一次取全 teldrive (文件名, 父目录名)，含软删。逐个 docker exec 查
    1057 个 manifest 要 90 秒，一次读完只要 1 秒。"""
    if "keys" in _TD_CACHE:
        return _TD_CACHE["keys"]
    sql = ("SET search_path TO teldrive,public; "
           "SELECT f.name, d.name FROM files f JOIN files d ON d.id=f.parent_id "
           "WHERE f.kind='file';")
    r = subprocess.run(PSQL, input=sql.encode(), capture_output=True, timeout=120)
    if r.returncode != 0:
        raise RuntimeError("查 teldrive 文件表失败：%s"
                           % (r.stderr or b"").decode()[:200])
    keys = set()
    for line in (r.stdout or b"").decode("utf-8", "replace").splitlines():
        if "|" in line:
            n, d = line.split("|", 1)
            keys.add((n, d))
    _TD_CACHE["keys"] = keys
    return keys


def td_rel_state(rel):
    """teldrive 里有没有该路径的行：True / False / **None=查不到**（三态，E573-1）。

    None 与 False 必须分开：查不到时若当成「没有」，收尾会去登记一份可能重复的行；
    若当成「有」，pc_upload 孤儿就永远收不了尾（本轮修的正是后者被写成「已收尾」）。
    """
    try:
        return (os.path.basename(rel),
                os.path.basename(os.path.dirname(rel))) in _td_file_keys()
    except (OSError, RuntimeError, subprocess.SubprocessError):
        return None


def td_has_rel(rel):
    """teldrive 里是否已有该路径（文件名 + 父目录名，含软删）。

    未知一律按「有」处理（宁可不动，也不制造重复）—— 只有控制面清单用这个口径；
    客户端/远程镜像来源改用 `td_rel_state`，因为「teldrive 有行、tg.db 无登记」
    恰恰是它们要收尾的形状（E573-1）。
    """
    return td_rel_state(rel) is not False


def qt(s):
    return "'" + str(s).replace("'", "''") + "'"


_DB_CACHE = {}


def _db_sets():
    """一次性把 state_key / resource_state 的键读进内存（1057 个 manifest 逐个
    开库要 90 秒；一次读完是毫秒级）。"""
    if _DB_CACHE:
        return _DB_CACHE
    keys, rels = set(), set()
    con = sqlite3.connect("file:%s?mode=ro" % A.TGDB, uri=True, timeout=30)
    try:
        keys = {r[0] for r in con.execute("select k from state_key")}
        rels = {r[0] for r in con.execute("select rel from resource_state")}
    finally:
        con.close()
    _DB_CACHE.update(keys=keys, rels=rels)
    return _DB_CACHE


def db_has_key(key, rel):
    try:
        d = _db_sets()
        return key in d["keys"] or rel in d["rels"]
    except sqlite3.Error:
        return True      # 读不到库就保守跳过


def rollback_sql(fid):
    """回滚用的 SQL（单独拿出来是为了能被回归测试锁住约束语义）。"""
    return ("SET search_path TO teldrive,public; UPDATE files "
            "SET status='trashed', deleted_at=now(), updated_at=now() "
            "WHERE id=%s AND kind='file';" % qt(fid))


def rollback_file_row(fid):
    """探测失败时撤掉自己刚写的 teldrive 行（软删，字节不动）。

    2026-12-09（E448）：这里以前只 `SET deleted_at=now()`，而 teldrive 的
    `files_deleted_at_check` 要求 **status 与 deleted_at 必须同生同死**
    （active ⇔ deleted_at IS NULL）。UPDATE 每次都被约束拒绝，而
    `subprocess.run` 的返回码没人看 —— 回滚静默失败，死文件一直挂在
    teldrive 里当 active。实测：七九河开 S01E30 的尾部 part 读不出来，
    收尾每轮 register→probe 超时→「回滚」→ 行还活着 → 下一轮再收尾，
    30 分钟一圈，顺带每圈制造一次 A3/A6 脏数据告警。
    现在按约束写成 trashed + deleted_at，并把失败打出来（不再吞）。
    """
    sql = rollback_sql(fid)
    try:
        r = subprocess.run(PSQL, input=sql.encode(), capture_output=True, timeout=60)
    except (OSError, subprocess.SubprocessError) as e:
        log("  !! 回滚 %s 失败（psql 起不来）：%s" % (fid, str(e)[:120]))
        return False
    err = (r.stderr or b"").decode("utf-8", "replace").strip()
    if r.returncode != 0 or err:
        log("  !! 回滚 %s 失败：%s" % (fid, err[:200] or ("rc=%d" % r.returncode)))
        return False
    return True


def _bump_dead(item, detail):
    """探测失败计数：连续 3 次即标记 dead，停止每 30 分钟重复登记同一坏件。

    2026-12-09 实测：七九河开 S01E30 的 6 个分片尾部读超时，16:06/18:07/18:36
    三次「登记→探测失败→回滚」；质量巡检把坏件行硬删后，本脚本下一轮又会把它
    重新登记（td_has_rel=False）→ 死循环。写进 manifest 的 dead 标记是唯一的
    per-run 判据：同一 run 只死一次，重新上传会是新的 run_id，不受影响。
    """
    p = item["path"]
    d = item["manifest"]
    n = int(d.get("probe_fails") or 0) + 1
    d["probe_fails"] = n
    d["last_probe_error"] = str(detail)[:200]
    d["last_probe_ts"] = time.strftime("%F %T")
    if n >= 3:
        d["dead"] = True
        d["dead_reason"] = "probe_fail_x%d: %s" % (n, str(detail)[:120])
    tmp = p + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(d, f, ensure_ascii=False, indent=1)
        os.replace(tmp, p)
    except OSError:
        pass


SIDECAR_SUFFIXES = (".nfo", "-poster.jpg", "-thumb.jpg", "-fanart.jpg")
# 拒收回滚时等挂载上 Path 消失的上限（vfs/forget 之后通常 1–3 秒）
PATH_GONE_TIMEOUT = float(os.getenv("TG_ORPHAN_PATH_GONE_S", "90") or 90)


def sidecar_names(name):
    """同一 stem 的侧车文件名 —— post_ingest 按视频名写 .nfo / 图，回滚要一起撤。"""
    stem = os.path.splitext(str(name))[0]
    return [stem + s for s in SIDECAR_SUFFIXES]


def _active_file_ids(names):
    """按名字取 active 文件行 id（只读；用于把这一轮写的侧车一起软删）。"""
    if not names:
        return []
    sql = ("SET search_path TO teldrive,public; select id from files "
           "where kind='file' and status='active' and name in (%s);"
           % ",".join(qt(n) for n in names))
    try:
        r = subprocess.run(PSQL, input=sql.encode(), capture_output=True, timeout=60)
    except (OSError, subprocess.SubprocessError) as e:
        log("  !! 侧车行查询失败：%s" % str(e)[:120])
        return []
    out = (r.stdout or b"").decode("utf-8", "replace")
    return [ln.strip() for ln in out.splitlines()
            if re.fullmatch(r"[0-9a-fA-F-]{36}", ln.strip())]


def _vfs_forget_dir(dir_rel):
    d = "/" + str(dir_rel).strip("/")
    for ep in ("vfs/forget", "vfs/refresh"):
        try:
            subprocess.run(["rclone", "rc", ep, "dir=" + d],
                           capture_output=True, timeout=90)
        except (OSError, subprocess.SubprocessError) as e:
            log("  ⚠ %s %s 失败：%s" % (ep, d, str(e)[:100]))


def _wait_path_gone(path_abs, timeout=None, step=2.0):
    deadline = time.time() + (PATH_GONE_TIMEOUT if timeout is None else timeout)
    while time.time() < deadline:
        if not os.path.exists(path_abs):
            return True
        time.sleep(step)
    return not os.path.exists(path_abs)


def _drop_ledger_rows(rel, key):
    """撤掉本集在台账/state_key 里的残留行（这轮 scan 之前一般 0 行）。"""
    n = 0
    try:
        con = sqlite3.connect(A.TGDB, timeout=30)
        try:
            with con:
                n += con.execute("delete from resource_state where rel=?", (rel,)).rowcount
                if key:
                    n += con.execute("delete from state_key where k=?", (key,)).rowcount
        finally:
            con.close()
    except sqlite3.Error as e:
        log("  !! 台账回滚失败（%s）：%s" % (rel, str(e)[:120]))
        return None
    return n


def _mark_dead(manifest_path, d, reason):
    """manifest 标 dead —— 确定性拒收不重试（candidates() 见 dead 即跳过）。"""
    d["dead"] = True
    d["dead_reason"] = str(reason)[:200]
    d["last_probe_ts"] = time.strftime("%F %T")
    tmp = manifest_path + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(d, f, ensure_ascii=False, indent=1)
        os.replace(tmp, manifest_path)
        return True
    except OSError:
        return False


def rollback_quality_reject(item, fid, detail):
    """画质终检拒收的回滚 —— 把这一轮写下的东西全部撤掉，**字节不动**。

    E559 把落地终检从 shadow 转成 block_fake4k 后，孤儿收尾（本脚本）没有回滚路径：
    `recover()` 里 `verify_actual_emby` 抛 QualityReject 会直接冒泡出 `recover()`，
    进程带着「teldrive 行 + 侧车 + Emby 条目都在、台账没有」的现场退出 —— 一次拒收
    就是一个 C1 差值。所以先有回滚，才谈让本脚本吃同一策略（见 --floor-mode）。

    顺序不可换：
      ① 软删 teldrive 行（媒体 + 同 stem 侧车，只置 trashed，不删 TG 消息）
      ② vfs/forget 让 Path 从挂载消失
      ③ 确认 Path 真的不在了，才按精确 Path 删 Emby 条目
      ④ 清台账/state_key 残留行
      ⑤ manifest 标 dead
    ③ 的前提不成立时**不动 Emby**：Emby 的 DELETE 会尝试删 Path 指向的文件，
    路径还在就等于删字节（不可逆）。此时把差值留在账上并打日志，绝不假装修好。
    """
    d, name, rel = item["manifest"], item["name"], item["target_rel"]
    target = F.target_abs(rel)
    res: dict = {"action": "orphan_finish_quality_reject", "detail": str(detail)[:200]}
    names = [name] + sidecar_names(name)
    ids = [x for x in _active_file_ids(names) if x]
    if fid and fid not in ids:
        ids.insert(0, fid)
    res["trashed"] = len([x for x in ids if rollback_file_row(x)])
    res["expect_rows"] = len(ids)
    _vfs_forget_dir(os.path.dirname(rel))
    res["path_gone"] = _wait_path_gone(target)
    if res["path_gone"]:
        try:
            res["emby_deleted"] = F.forget_emby_items_at(target)
        except Exception as e:                                 # noqa: BLE001
            res["emby_error"] = str(e)[:160]
            log("  !! Emby 条目删除失败 %s：%s" % (rel, res["emby_error"]))
    else:
        res["emby_deleted"] = None
        log("  !! 拒收回滚：%s 仍在挂载上，未删 Emby 条目（留 C1 差值，等人看）" % rel)
    res["ledger_rows"] = _drop_ledger_rows(rel, item.get("key"))
    res["dead"] = _mark_dead(item["path"], d, "quality_reject: %s" % str(detail)[:120])
    try:
        os.makedirs(os.path.dirname(DEAD_LEDGER), exist_ok=True)
        with open(DEAD_LEDGER, "a", encoding="utf-8") as f:
            f.write(json.dumps({
                "ts": time.strftime("%F %T"), "file_id": fid, "name": name,
                "target": target, "tmdb": item.get("tmdb"),
                "season": item.get("season"), "ep": item.get("ep"),
                "detail": str(detail)[:300],
                "action": "orphan_finish_quality_reject",
                "path_gone": res["path_gone"],
                "emby_deleted": res["emby_deleted"],
            }, ensure_ascii=False) + "\n")
    except OSError:
        pass
    return res


def write_journal(run_id, obj):
    try:
        os.makedirs(JOURNAL_DIR, exist_ok=True)
        with open(os.path.join(JOURNAL_DIR, run_id + ".json"), "w",
                  encoding="utf-8") as f:
            json.dump(obj, f, ensure_ascii=False, indent=1)
    except OSError:
        pass


def manifest_paths(window_h=None):
    """只返回窗口内的清单路径（按 mtime 升序），并给出被窗口排除的份数。

    为什么不是 glob 全目录：目录只增不减，全量 open+parse 会随入库线性变慢；
    而 7 天前的清单即使 done 也早已被登记（或在 teldrive 有字节），继续扫不出新结论。
    参数 window_h：小时；None → 读 ORPHAN_WINDOW_H；<=0 → 不限（旧行为，排查用）。
    """
    try:
        win_h = float(ORPHAN_WINDOW_H if window_h is None else window_h)
    except (TypeError, ValueError):
        win_h = 168.0
    cutoff = (time.time() - win_h * 3600.0) if win_h > 0 else 0.0
    out, excluded = [], 0
    try:
        with os.scandir(MANIFEST_DIR) as it:
            for e in it:
                if not e.name.endswith(".json"):
                    continue
                try:
                    st = e.stat()
                except OSError:
                    continue
                if st.st_mtime < cutoff:
                    excluded += 1
                    continue
                out.append((st.st_mtime, e.path))
    except OSError:
        return [], 0
    out.sort()
    return [p for _, p in out], excluded


def client_manifest_dirs():
    """本机上还没搬走的客户端清单目录（`_manifests.slotN/`）。

    TG_CLIENT_MANIFEST_GLOB=off（或空）→ 关闭这一路，退回到只看控制面。
    """
    g = (CLIENT_DIRS_GLOB or "").strip()
    if not g or g.lower() in ("off", "0", "none"):
        return []
    out = []
    for d in sorted(glob.glob(g)):
        if not os.path.isdir(d):
            continue
        if os.path.abspath(d) == os.path.abspath(MANIFEST_DIR):
            continue
        out.append(d)
    return out


def client_manifest_paths(window_h=None):
    """窗口内的客户端清单：[(mtime, path, tag)]，tag=slotN（目录名去掉前缀）。

    客户端目录**成功后不删**（每单一份，slot1 已 2000 份），所以：
    · 只扫最近 CLIENT_WINDOW_H（默认 24h），比控制面 168h 短；
    · 只认 `.json`，`.tmp/.bak/.chunk*` 这些半成品一律不碰（文件名是片名，
      例句见 E485：`11号队员：新一代 S01E05 - 1080p.json.chunk71303168.bak`）。
    """
    win_h = CLIENT_WINDOW_H if window_h is None else window_h
    try:
        win_h = float(win_h) if float(win_h) > 0 else 24.0
    except (TypeError, ValueError):
        win_h = 24.0
    cutoff = time.time() - win_h * 3600.0
    out, excluded = [], 0
    for d in client_manifest_dirs():
        tag = os.path.basename(d.rstrip("/")).split("_manifests.", 1)[-1] or "client"
        try:
            it = os.scandir(d)
        except OSError:
            continue
        with it:
            for e in it:
                n = e.name
                if not n.endswith(".json") or any(
                        x in n for x in (".tmp", ".bak", ".chunk")):
                    continue
                try:
                    st = e.stat()
                except OSError:
                    continue
                if st.st_mtime < cutoff:
                    excluded += 1
                    continue
                out.append((st.st_mtime, e.path, tag))
    out.sort()
    return out, excluded


# --------------------------------------------------------------------------
# E486-b：远程节点清单镜像（node2-qwen slot3/4/5）
# --------------------------------------------------------------------------
def remote_nodes():
    """活跃非本机节点（node_registry 是唯一直源；退役节点永不返回）。"""
    try:
        import node_registry as NR
    except Exception:                                  # noqa: BLE001
        return []
    return [n for n in NR.nodes() if not n.get("local") and n.get("ssh")]


def remote_list(node, window_h=None, ssh_run=None):
    """远端窗口内的清单：[(mtime, size, 绝对路径)]。失败抛异常（调用方决定是否放弃该节点）。

    一条 `find` 搞定（比逐目录 ls 少 10 次往返）；`%T@` 是 epoch，`%s` 字节数。
    """
    win = CLIENT_WINDOW_H if window_h is None else window_h
    try:
        win_h = float(win) if float(win) > 0 else 24.0
    except (TypeError, ValueError):
        win_h = 24.0
    cmd = ("find %s -maxdepth 1 -type f -name '*.json' -mmin -%d "
           "-printf '%%T@\\t%%s\\t%%p\\n' 2>/dev/null"
           % (REMOTE_GLOB, int(round(win_h * 60))))
    run = ssh_run or _ssh_run
    out = run(node, cmd)
    rows = []
    for line in (out or "").splitlines():
        f = line.split("\t")
        if len(f) != 3:
            continue
        p = f[2].strip()
        if not p.endswith(".json") or any(
                x in os.path.basename(p) for x in (".tmp", ".bak", ".chunk")):
            continue
        try:
            rows.append((float(f[0]), int(f[1]), p))
        except ValueError:
            continue
    rows.sort()
    return rows


def _ssh_run(node, cmd, timeout=None):
    """在节点上跑一条命令，返回 stdout（失败抛 RuntimeError，调用方按「取不到」处理）。"""
    args = str(node["ssh"]).split() + [cmd]
    try:
        r = subprocess.run(args, capture_output=True, text=True,
                           timeout=timeout or REMOTE_SSH_TIMEOUT)
    except (OSError, subprocess.SubprocessError) as e:
        raise RuntimeError("ssh 失败：%s" % str(e)[:120])
    if r.returncode != 0:
        raise RuntimeError("ssh rc=%d %s" % (r.returncode, (r.stderr or "")[:160]))
    return r.stdout or ""


def remote_mirror_dir(node_name):
    return os.path.join(REMOTE_MIRROR, node_name)


def _mirror_target(node_name, remote_path):
    """远端绝对路径 → 镜像里的本地路径（保留 -3/-4/-5 三个 runner 根，互不覆盖）。"""
    rel = remote_path.lstrip("/")
    return os.path.join(REMOTE_MIRROR, node_name, rel)


def remote_pull(node, rows, ssh_run=None, popen=None):
    """把 rows 里的清单一次 tar 流拉回镜像目录，保留远端 mtime。返回 (拉取数, 失败列表)。

    用 tar 而不是逐份 scp：240 份 = 240 次往返，而 tar 是 1 条 ssh。
    文件名（片名）含空格/中文，所以路径走 stdin 的 `-T -`，一行一个，不做 shell 引用。
    """
    if not rows:
        return 0, []
    rows = rows[:REMOTE_MAX_PULL]
    rels = [p.lstrip("/") for _, _, p in rows]
    cmd = "tar -cf - -C / -T - 2>/dev/null"
    args = str(node["ssh"]).split() + [cmd]
    started = time.time()
    P = popen or subprocess.Popen
    proc = P(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
             stderr=subprocess.DEVNULL)
    try:
        proc.stdin.write(("\n".join(rels) + "\n").encode())
        proc.stdin.close()
    except OSError:
        pass
    ok, bad = 0, []
    import tarfile
    try:
        with tarfile.open(fileobj=proc.stdout, mode="r|") as tf:
            for m in tf:
                if not m.isfile():
                    continue
                name = m.name.lstrip("/")
                if ".." in name.split("/"):
                    bad.append(name)
                    continue
                dest = os.path.join(REMOTE_MIRROR, node["name"], name)
                try:
                    os.makedirs(os.path.dirname(dest), exist_ok=True)
                    fh = tf.extractfile(m)
                    if fh is None:
                        bad.append(name)
                        continue
                    data = fh.read()
                    tmp = dest + ".tmp"
                    with open(tmp, "wb") as w:
                        w.write(data)
                    os.replace(tmp, dest)          # 原子：扫描器不会读到半份
                    ok += 1
                except OSError:
                    bad.append(name)
    except Exception as e:                             # noqa: BLE001
        bad.append("tar:%s" % str(e)[:120])
    try:
        proc.wait(timeout=30)
    except subprocess.SubprocessError:
        try:
            proc.kill()
        except OSError:
            pass
    # tar 只带内容，不带 mtime 口径（python 侧写文件用的是当下时间）——
    # 「太新 20 分钟」这道闸必须按**远端写入时刻**判，否则刚拉回来的孤儿要再等 20 分钟。
    for mt, _sz, rp in rows:
        dest = _mirror_target(node["name"], rp)
        if os.path.exists(dest):
            try:
                os.utime(dest, (mt, mt))
            except OSError:
                pass
    log_slow = time.time() - started
    if log_slow > 20:
        log("镜像 %s：%d 份耗时 %.0fs（ssh/tar 偏慢，检查隧道）"
            % (node["name"], ok, log_slow))
    return ok, bad


def _read_state():
    d = read_json(REMOTE_STATE)
    return d if isinstance(d, dict) else {}


def _write_state(st):
    try:
        os.makedirs(os.path.dirname(REMOTE_STATE), exist_ok=True)
        tmp = REMOTE_STATE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(st, f, ensure_ascii=False)
        os.replace(tmp, REMOTE_STATE)
    except OSError:
        pass


def remote_sync(window_h=None, quiet=False, ssh_run=None):
    """把各远程节点窗口内的清单镜像到 REMOTE_MIRROR，并清掉窗口外的旧镜像。

    返回 {node: {listed, fetched, removed, error}}。ssh 取不到时**不删**该节点的镜像
    （删了就等于把证据也扔了），只是本轮不新增。
    """
    summary = {}
    if not REMOTE_ON:
        return summary
    state = _read_state()
    for node in remote_nodes():
        name = node["name"]
        ent = state.setdefault(name, {})
        try:
            rows = remote_list(node, window_h, ssh_run=ssh_run)
        except Exception as e:                          # noqa: BLE001
            summary[name] = {"error": str(e)[:160], "listed": 0,
                             "fetched": 0, "removed": 0}
            if not quiet:
                log("远程镜像 %s：取不到清单（%s），本轮跳过（镜像保留）"
                    % (name, str(e)[:100]))
            continue
        want = {p.lstrip("/"): (round(mt, 3), sz) for mt, sz, p in rows}
        todo = [(mt, sz, p) for mt, sz, p in rows
                if ent.get(p.lstrip("/")) != [round(mt, 3), sz]]
        fetched, bad = remote_pull(node, todo)
        for p in want:
            ent[p] = list(want[p])
        # 清理：远端已不在窗口内的镜像文件（只删镜像目录内部）
        removed = 0
        root = remote_mirror_dir(name)
        if os.path.isdir(root):
            for dirpath, _dirs, files in os.walk(root):
                for fn in files:
                    full = os.path.join(dirpath, fn)
                    rel = os.path.relpath(full, os.path.join(REMOTE_MIRROR, name))
                    if rel not in want:
                        try:
                            os.remove(full)
                            removed += 1
                        except OSError:
                            continue
                        ent.pop(rel, None)
        summary[name] = {"listed": len(rows), "fetched": fetched,
                         "removed": removed, "dedup": len(rows) - len(todo),
                         "error": None}
        if bad and not quiet:
            log("远程镜像 %s：%d 份没拉成功（%s）" % (name, len(bad), bad[:3]))
    _write_state(state)
    return summary


def remote_manifest_paths(window_h=None, quiet=True):
    """镜像目录里的清单：[(mtime, path, tag)]，tag=`<node>:<slot>`。

    与客户端清单同一套窗口（24h），tag 供 `_scan_one` 区分「本机客户端」与「远程节点」。
    """
    win = CLIENT_WINDOW_H if window_h is None else window_h
    try:
        win_h = float(win) if float(win) > 0 else 24.0
    except (TypeError, ValueError):
        win_h = 24.0
    cutoff = time.time() - win_h * 3600.0
    out, excluded = [], 0
    if not REMOTE_ON or not os.path.isdir(REMOTE_MIRROR):
        return out, excluded
    try:
        with os.scandir(REMOTE_MIRROR) as it:
            nodes = [e.name for e in it
                     if e.is_dir() and not e.name.startswith(".")]
    except OSError:
        return out, excluded
    for node in sorted(nodes):
        root = os.path.join(REMOTE_MIRROR, node)
        for dirpath, dirnames, filenames in os.walk(root):
            rel = os.path.relpath(dirpath, root)
            level = 0 if rel == "." else rel.count(os.sep) + 1
            # 远端结构是 <node>/opt/embytg-runner[-3]/-_manifests.slotN/ 四层，
            # 但节点的 runner_root 可改，所以不写死层数：走到「目录名像清单目录」就收，
            # 再深就不进了（清单目录下面没有子目录）。
            if level >= 4:
                dirnames[:] = []
            base = os.path.basename(dirpath)
            if not base.startswith("_manifests.slot"):
                continue
            dirnames[:] = []
            tag = "%s:%s" % (node, base.split("_manifests.", 1)[-1])
            for fn in filenames:
                if not fn.endswith(".json") or any(
                        x in fn for x in (".tmp", ".bak", ".chunk")):
                    continue
                full = os.path.join(dirpath, fn)
                try:
                    st = os.stat(full)
                except OSError:
                    continue
                if st.st_mtime < cutoff:
                    excluded += 1
                    continue
                out.append((st.st_mtime, full, tag))
    out.sort()
    return out, excluded


def remote_process_guard(node_name, ssh_run=None):
    """该节点的 `ps -eo args`（判「进程还活着」）。取不到返回 None —— 不许当成「没进程」。"""
    try:
        import node_registry as NR
    except Exception:                                  # noqa: BLE001
        return None
    node = NR.by_name(node_name)
    if not isinstance(node, dict) or node.get("local") or not node.get("ssh"):
        return None
    try:
        run = ssh_run or _ssh_run
        return run(node, "ps -eo args 2>/dev/null") or ""
    except Exception:                                  # noqa: BLE001
        return None


CLAIM_DIR = os.path.join(HERE, ".gha_claims")


def _claim_backfill(d):
    """清单缺目标元数据时，从**同一份上传留下的 claim 文件**里补齐（E569）。

    2026-12-13 现场：`from_keep` 路径（本地已有整集字节、下载期不探针、不写目标路径）
    产出的清单只有 name/src/parts；gha_download 正常路径会写 target_rel/folders/key，
    所以这类孤儿在 `_scan_one` 的第二道判据「manifest 缺 name/target_rel/folders/key」
    就死了 —— 回拉工具（本文件的立项理由）跑成功了也注不进库（熔城 S01E09：13 片
    1.70GB、md5 全对、PROBE 2160p 14.48Mbps，仍然 0 登记）。

    补的是**同一 run 的既有事实**，不猜：`fill.<ts>-slotN-fill-<id>.json` 就是上传时
    写下的那份 claim，里面有 name/target_rel/folders/key/quality/size。判据用
    (name, size) 同时相等，且只填**缺的字段**，已有的一个字不改。
    """
    need = [k for k in ("target_rel", "folders", "key", "quality") if not d.get(k)]
    if not need:
        return d
    name, size = str(d.get("name") or ""), int(d.get("total_size") or
                                              sum(int(x.get("plain_size") or 0)
                                                  for x in (d.get("parts") or [])))
    if not name or not size:
        return d
    try:
        files = [os.path.join(CLAIM_DIR, f) for f in os.listdir(CLAIM_DIR)
                 if f.endswith(".json")]
    except OSError:
        return d
    best = None
    for fp in files:
        try:
            c = json.load(open(fp, encoding="utf-8"))
        except Exception:                                   # noqa: BLE001
            continue
        if not isinstance(c, dict) or c.get("name") != name:
            continue
        if int(c.get("size") or 0) != size:
            continue
        if not (c.get("target_rel") and c.get("key")):
            continue
        if best is None or os.path.getmtime(fp) > best[0]:
            best = (os.path.getmtime(fp), c, fp)
    if not best:
        return d
    _, c, fp = best
    filled = []
    for k in need:
        if c.get(k):
            d[k] = c[k]
            filled.append(k)
    # claim 里的 target_rel/folders 是**相对库根**的（"国产剧/熔城 …/Season 01/x.mp4"），
    # 而台账/挂载口径带库前缀（"TV/国产剧/…"）。不归一就直接拿去登记，文件会挂到
    # 不存在的 TV 外目录（A10 orphan_parent 的同一个坑）。判据只看 key 的 tv 前缀，
    # 不猜：电影单 key 是 `movie|…`，不会走到这里。
    if str(d.get("key") or "").startswith("tv|"):
        for k in ("target_rel", "folders"):
            v = str(d.get(k) or "")
            if v and not v.startswith("TV/"):
                d[k] = "TV/" + v
    if filled:
        log("清单缺 %s → 从 claim %s 补齐" % ("/".join(filled), os.path.basename(fp)))
    return d


def _scan_one(p, run_id, source, min_age_min, now, runs, keys, rels, ps):
    """对一份清单跑判据：返回 (item, reason)。

    reason is None → 可收尾；item is None → 与收尾无关（没 done / 读不出）。
    source=<slotN> 表示来自客户端目录：额外加「文件名还在进程 argv 里」这道闸。
    source=<node>:<slotN> 表示来自**远程节点**镜像：argv 闸用该节点的 ps，
    取不到 ps（ps=None）就不裁决 —— 「看不见进程」不等于「没有进程」。
    """
    d = read_json(p)
    if not isinstance(d, dict) or not d.get("done"):
        return None, None
    _claim_backfill(d)                 # E569：缺目标的清单先按 (name,size) 回查 claim
    item = {"run_id": run_id, "path": p, "manifest": d}
    if source:
        item["source"] = source
    try:
        if source:
            # 客户端清单先过「是不是早就收尾过」这一道：目录里 6000+ 份历史清单，
            # 已登记的直接静默（否则每轮都会以「画质不符」之类的理由刷一遍 skipped）。
            _n, _rel = str(d.get("name") or ""), str(d.get("target_rel") or "")
            _k = str(d.get("key") or "")
            if not (_n and _rel and _k):
                return None, None            # 半成品（upload 前写的），静默
            # E573-1（2026-12-13）：这里原来还有 `td_has_rel(_rel) or …`，于是
            # 「teldrive 有行、tg.db 无登记」（pc_upload 传完就死、收尾没跑）被判
            # 「tg.db 已登记」→ 落进 ALREADY_DONE_REASONS 静默忽略，孤儿永远收不了尾。
            # 「已收尾」的唯一判据是台账：tg.db 登记了才算收过尾。
            if db_has_key(_k, _rel):
                raise RuntimeError("tg.db 已登记")
            if td_rel_state(_rel) is None:
                # 查不到 teldrive 就不能区分「没传」和「传了没登记」，不裁决。
                raise RuntimeError("teldrive 探测不可用，不裁决")
            if ps is None:
                # 远程节点镜像：判活只能靠那台机器的 ps。取不到就不动（宁可晚一轮，
                # 也不跟正在收尾的进程抢同一单）。
                raise RuntimeError("取不到节点进程表（ssh 失败），不裁决")
        if d.get("dead"):
            raise RuntimeError("已标记 dead（probe_fails=%s）" % d.get("probe_fails"))
        age_min = (now - os.path.getmtime(p)) / 60.0
        item["age_min"] = round(age_min, 1)
        if age_min < min_age_min:
            raise RuntimeError("太新（%.0f < %d 分钟）" % (age_min, min_age_min))
        if d.get("old_rel"):
            raise RuntimeError("洗版单，留给 gha_finish 原路径")
        if not (d.get("parts") or []):
            raise RuntimeError("manifest 没有 parts")
        w, h = int(d.get("actual_width") or 0), int(d.get("actual_height") or 0)
        if w <= 0 or h <= 0:
            raise RuntimeError("manifest 缺实测分辨率")
        actual = F.quality_from_dims(w, h)
        declared = str(d.get("quality") or "").strip().lower()
        if declared:
            if declared != actual:
                raise RuntimeError("画质与实测不符：%s != %s"
                                   % (d.get("quality"), actual))
        else:
            # E569（2026-12-13）：`from_keep`（本地已有整集字节、下载期不探针）写出的清单里
            # **没有 quality 字段**——而本工具的立项理由正是「分片全在 TG、清单缺实测画质」。
            # 旧判据 `None != 2160p` 恒真，于是这类孤儿永远收不了尾（熔城 S01E09 回拉成功、
            # md5 通过、PROBE 2160p 14.48Mbps，仍被 `画质与实测不符：None != 2160p` 挡住）。
            # 声明缺失时以实测为准，但**不放松入口闸**：按实测档位过 best_pick 地板，
            # 假 4K / 低码率照样拒（E505：闸门不许比自己写出的名字更松）。
            dur = float(d.get("actual_duration") or 0)
            size = sum(int(p["plain_size"]) for p in d["parts"])
            mbps = size * 8.0 / dur / 1e6 if dur > 0 else 0.0
            floor = float(BP.FLOOR.get(actual, 0) or 0)
            if dur <= 0 or mbps < floor:
                raise RuntimeError("清单无声明画质：实测 %s %.2fMbps < 地板 %.1f"
                                   % (actual, mbps, floor))
            d["quality"] = actual          # 回填声明，之后的轮次走正常比对
            log("清单无声明画质 → 以实测 %s（%.2fMbps ≥ 地板 %.1f）为准：%s"
                % (actual, mbps, floor, os.path.basename(p)))
        name, rel = str(d.get("name") or ""), str(d.get("target_rel") or "")
        folders, key = str(d.get("folders") or ""), str(d.get("key") or "")
        if not (name and rel and folders and key):
            raise RuntimeError("manifest 缺 name/target_rel/folders/key")
        if os.path.basename(rel) != name:
            raise RuntimeError("name 与 target_rel 不一致")
        if os.path.dirname(rel).replace("\\", "/") != folders:
            raise RuntimeError("folders 与 target_rel 不一致")
        item.update(parse_rel(rel, key))
        item.update(name=name, target_rel=rel, folders=folders, key=key,
                    size=sum(int(p["plain_size"]) for p in d["parts"]))
        if run_id in runs:
            raise RuntimeError("有活动 claim 指向该 run_id")
        if key in keys:
            raise RuntimeError("有活动 claim 指向该 state_key")
        if rel in rels:
            raise RuntimeError("有活动 claim 指向该 target_rel")
        if run_id in ps:
            raise RuntimeError("仍有进程在跑该 run_id")
        if source and name in ps:
            raise RuntimeError("仍有进程在跑该文件（argv 含 %s）" % name)
        # E573-1：只有控制面清单把「teldrive 有行」当已收尾（它必是 scp 成功的那份，
        # 收尾由 gha_finish 原路径做）；客户端/远程镜像来源看到 teldrive 有行 =
        # 「字节到了、收尾没跑」，交给 recover() 复用那一行补登记（register_from_manifest
        # 按 rel 精确取既有 file_id，不会再建一行）。
        if source is None and td_has_rel(rel):
            raise RuntimeError("teldrive 已有该文件")
        if db_has_key(key, rel):
            raise RuntimeError("tg.db 已登记")
        return item, None
    except Exception as e:                       # noqa: BLE001
        return item, str(e)


# 这些理由说明「本来就已经收尾过了」，不是异常 —— 客户端清单成功后不删除，
# 每轮都会再看见一次，打进 skipped 会刷屏（slot1 有 2000 份）。
ALREADY_DONE_REASONS = ("teldrive 已有该文件", "tg.db 已登记")


def candidates(min_age_min, window_h=None, quiet=True, remote=True,
               ssh_run=None):
    """返回 (可收尾清单, 跳过清单)，每项含 run_id/path/manifest/reason。

    三个来源：控制面 `_gha_manifests/`（168h）+ 本机客户端 `_manifests.slotN/`（24h）
    + 远程节点清单镜像 `_gha_manifests.remote/<node>/…`（24h，E486-b）。
    同一 (key, target_rel) 只裁决一次，控制面清单优先（它是 scp 成功的那份）。
    remote=False 只看本机（排查/单测用）。

    quiet 默认 True：这是库函数，命令行之外的调用方（巡检/agent）不该往生产
    orphan_finish.log 写现场行 —— 2026-12-14 实测一次库调用就追加 4 行，
    巡检每轮多点几次就把日志淹没（同一行同秒重复 384 行/天）。
    CLI main() 显式传 quiet=a.json，非 json 定时器的现场行照旧。
    """
    runs, keys, rels = claim_guard()
    ps = process_guard()
    now = time.time()
    ok, skipped = [], []
    paths, excluded = manifest_paths(window_h)
    if excluded and not quiet:
        log("清单窗口：扫描 %d 份，跳过 %d 份（>%sh，TG_ORPHAN_WINDOW_H 可调）"
            % (len(paths), excluded, ORPHAN_WINDOW_H if window_h is None else window_h))
    seen = set()                     # (key, target_rel) 已裁决
    client_done = 0                  # 客户端清单里「本来就已收尾」的份数
    _NO_PS = object()                # 「没给 override」≠「override 是 None」

    def take(p, run_id, source, ps_override=_NO_PS):
        nonlocal client_done
        item, reason = _scan_one(p, run_id, source, min_age_min, now,
                                 runs, keys, rels,
                                 ps if ps_override is _NO_PS else ps_override)
        if item is None:
            return
        pair = (item.get("key"), item.get("target_rel"))
        if pair[0] and pair[1]:
            if pair in seen:
                return
            seen.add(pair)
        if reason:
            if source and str(reason).startswith(ALREADY_DONE_REASONS):
                client_done += 1
                return
            item["reason"] = reason
            skipped.append(item)
        else:
            ok.append(item)

    for p in paths:
        take(p, os.path.basename(p)[:-5], None)
    cpaths, cexcluded = client_manifest_paths(window_h)
    if cexcluded and not quiet:
        log("客户端清单窗口：扫描 %d 份，跳过 %d 份（>%sh，TG_CLIENT_WINDOW_H 可调）"
            % (len(cpaths), cexcluded, CLIENT_WINDOW_H if window_h is None else window_h))
    for _, p, tag in cpaths:
        take(p, "%s__%s" % (tag, os.path.basename(p)[:-5]), tag)
    if remote:
        rpaths, rexcluded = remote_manifest_paths(window_h)
        if rpaths or rexcluded:
            if not quiet:
                log("远程清单镜像：扫描 %d 份，跳过 %d 份（>%sh）"
                    % (len(rpaths), rexcluded,
                       CLIENT_WINDOW_H if window_h is None else window_h))
            node_ps = {}
            for _, p, tag in rpaths:
                node = tag.split(":", 1)[0]
                if node not in node_ps:
                    node_ps[node] = remote_process_guard(node, ssh_run=ssh_run)
                take(p, "%s__%s" % (tag.replace(":", "_"),
                                    os.path.basename(p)[:-5]), tag,
                     ps_override=node_ps[node])
    if client_done and not quiet:
        log("客户端清单：%d 份已收尾（teldrive/tg.db 已在），忽略" % client_done)
    return ok, skipped


def _ledger_rows(key, rel):
    con = sqlite3.connect("file:%s?mode=ro" % A.TGDB, uri=True, timeout=30)
    try:
        key_row = con.execute("select 1 from state_key where k=?", (key,)).fetchone()
        resource_row = con.execute(
            "select stage,scraped_at from resource_state where rel=?", (rel,)).fetchone()
        return key_row, resource_row
    finally:
        con.close()


def recover(item):
    """登记 + 探测 + 刮削 + Emby 验收。返回 dict 结果。"""
    d, rel, key = item["manifest"], item["target_rel"], item["key"]
    name, lib, tmdb = item["name"], item["lib"], item["tmdb"]
    job = {
        "lane": "new",
        "lib": lib,
        "dir": item["dir"],
        "tmdb": tmdb,
        "season": item["season"],
        "ep": item["ep"],
        "quality": item["quality"],
        "key": key,
        "name": name,
        "target_rel": rel,
        "folders": item["folders"],
        "size": sum(int(p["plain_size"]) for p in d["parts"]),
        "recovered_from_manifest": item["run_id"],
    }
    res = {"run_id": item["run_id"], "rel": rel, "name": name,
           "tmdb": tmdb, "season": item["season"], "ep": item["ep"],
           "size": job["size"]}
    with F.finish_lock(600):
        try:
            fid = F.register_from_manifest(job, d)
        except Exception as e:                                 # noqa: BLE001
            # 2026-12-31：pc_register 读回失败（rc=3）时 files/file_parts 行已经写进 PG，
            # 以前直接抛出 → 行留在 teldrive(active) + read_verify 常红 + P1 每 10 分钟
            # 一条，要等 01:40 的 deadrequeue 才退（风雨送春归 S01E21 实测挂 1h50m）。
            # 与探测失败同口径：只回滚「自己刚建、台账里还没有」的那一行，软删不动字节。
            if "登记失败 rc=3" in str(e):
                try:
                    _fid = F.td_file_id(rel, force=True)
                    if _fid and not F._ledger_has(rel):
                        rollback_file_row(_fid)
                except Exception:                              # noqa: BLE001
                    pass
            raise
        res["file_id"] = fid
        log("  REGISTERED %s file_id=%s" % (name, fid))
        import tdprobe
        okp, det = tdprobe.probe_file(fid, ext=os.path.splitext(name)[1])
        if not okp:
            rollback_file_row(fid)
            try:
                os.makedirs(os.path.dirname(DEAD_LEDGER), exist_ok=True)
                with open(DEAD_LEDGER, "a", encoding="utf-8") as f:
                    f.write(json.dumps({
                        "ts": time.strftime("%F %T"), "file_id": fid,
                        "name": name, "target": F.target_abs(rel),
                        "tmdb": tmdb, "season": item["season"],
                        "ep": item["ep"], "detail": det,
                        "action": "orphan_finish_rollback"}, ensure_ascii=False) + "\n")
            except OSError:
                pass
            _bump_dead(item, det)
            res.update(ok=False, stage="probe", detail=det)
            return res
        res["probe"] = det
        target = F.target_abs(rel)
        F.wait_mount_file(target, 180)
        r = F.run([sys.executable, os.path.join(HERE, "post_ingest.py"),
                   "--tmdb", str(tmdb), "--wait-emby", "20", "--sample", "5",
                   "--verify-file", name, "--strict-emby"], timeout=1800)
        nfo = os.path.splitext(target)[0] + ".nfo"
        # 2026-11-24：rc=3 = 本集文件/NFO 已就绪，只差 Emby 枚举。绝不能因此回滚
        # 刚写入的 teldrive 行（那会把好文件变回孤儿），交给 reconcile 补可见性。
        _pending = (r.returncode == F.P.PENDING_EXIT)
        if r.returncode not in (0, F.P.PENDING_EXIT):
            res.update(ok=False, stage="post_ingest", rc=r.returncode)
            return res
        if not os.path.exists(nfo):
            res.update(ok=False, stage="nfo", detail=nfo)
            return res
        try:
            F.verify_actual_emby(job, int(d["actual_width"]), int(d["actual_height"]),
                                 timeout=180, allow_missing=_pending)
        except F.QualityReject as qr:
            # E561：孤儿收尾现在也会吃落地终检（--floor-mode）。被拒时必须先回滚
            # 自己刚写的行/侧车/Emby 条目，再记账 —— 否则一次拒收留一个 C1 差值。
            res.update(ok=False, stage="quality", detail=str(qr)[:200],
                       floor_mode=os.environ.get("QG_FLOOR_ENDCHECK") or "shadow",
                       rollback=rollback_quality_reject(item, fid, str(qr)))
            log("  REJECT %s %s" % (name, str(qr)[:140]))
            return res
        if _pending:
            res["emby_pending"] = True
        F.run([sys.executable, os.path.join(HERE, "resource_state.py"), "--scan"],
              timeout=1800)
        k, r2 = _ledger_rows(key, rel)
        if not k or not r2 or not r2[1]:
            _missing = F.wait_sidecars_in_td(job, timeout=120)
            if not _missing:
                log("  ↻ scraped_at 为空：sidecar 已进树，补扫一次")
                _scan = F.run([sys.executable, os.path.join(HERE, "resource_state.py"),
                               "--scan"], timeout=1800)
                if _scan.returncode == 0:
                    k, r2 = _ledger_rows(key, rel)
            else:
                log("  ⚠ ledger 重试时 sidecar 仍未进 teldrive：%s"
                    % ", ".join(_missing)[:160])
        if not k or not r2 or not r2[1]:
            res.update(ok=False, stage="ledger", state_key=bool(k), row=r2)
            return res
        res.update(ok=True, stage="emby", resource_stage=r2[0])
        return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true", help="真收尾（默认只报告）")
    ap.add_argument("--max", type=int, default=2, help="单轮最多收尾几个（默认 2）")
    ap.add_argument("--min-age-min", type=int, default=20,
                    help="manifest 至少多旧才动（默认 20 分钟）")
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--window-h", type=float, default=None,
                    help="只扫最近 N 小时的清单（默认读 TG_ORPHAN_WINDOW_H=168；"
                         "0=不限，仅排查时用）")
    ap.add_argument("--no-remote", action="store_true",
                    help="不连远程节点拉清单镜像（只看本机；node_registry 读不到时也自动如此）")
    ap.add_argument("--floor-mode", choices=["off", "shadow", "block", "block_fake4k"],
                    default=None,
                    help="落地终检策略（E561）。默认不覆盖 = shadow；取值与 gha_finish "
                         "同口径。本脚本不 source runner.env，所以这里显式给，"
                         "**不要**写进 systemd unit 的 Environment")
    a = ap.parse_args()
    if a.floor_mode:
        os.environ["QG_FLOOR_ENDCHECK"] = a.floor_mode

    rsum = {}
    if REMOTE_ON and not a.no_remote:
        try:
            rsum = remote_sync(a.window_h, quiet=a.json)
        except Exception as e:                          # noqa: BLE001
            # 镜像失败不许挡住本机扫描（本机孤儿比远程更常见）
            log("远程清单镜像失败：%s（继续扫本机）" % str(e)[:200])
            rsum = {"error": str(e)[:200]}
    ok, skipped = candidates(a.min_age_min, a.window_h, quiet=a.json)
    if a.json:
        _excluded = manifest_paths(a.window_h)[1]
        print(json.dumps({
            "window_h": (ORPHAN_WINDOW_H if a.window_h is None else a.window_h),
            "window_excluded": _excluded,
            "client_window_h": (CLIENT_WINDOW_H if a.window_h is None
                                else a.window_h),
            "client_dirs": client_manifest_dirs(),
            "client_window_excluded": client_manifest_paths(a.window_h)[1],
            "remote_sync": rsum,
            "remote_mirror": REMOTE_MIRROR if REMOTE_ON else None,
            "remote_scanned": len(remote_manifest_paths(a.window_h)[0]),
            "orphans": [{k: v for k, v in i.items() if k != "manifest"}
                        for i in ok],
            "skipped": [{k: v for k, v in i.items() if k != "manifest"}
                        for i in skipped if "teldrive 已有该文件" not in
                        str(i.get("reason")) and "已登记" not in str(i.get("reason"))],
        }, ensure_ascii=False, indent=1))
        return 0
    log("== 收尾孤儿扫描：可收尾 %d，跳过 %d ==" % (len(ok), len(skipped)))
    if rsum and not a.json:
        for _n, _s in sorted(rsum.items()):
            if not isinstance(_s, dict):
                continue
            if _s.get("error"):
                log("远程镜像 %s：取不到（%s）" % (_n, str(_s.get("error"))[:80]))
            else:
                log("远程镜像 %s：清单 %d 份，新拉 %d，清理 %d，未变 %d"
                    % (_n, _s.get("listed", 0), _s.get("fetched", 0),
                       _s.get("removed", 0), _s.get("dedup", 0)))
    for i in ok:
        log("  CAND %s %.1fGiB age=%.0fmin %s"
            % (i["name"], i["size"] / 2 ** 30 if i.get("size") else
               sum(int(p["plain_size"]) for p in i["manifest"]["parts"]) / 2 ** 30,
               i["age_min"], i["target_rel"]))
    if not a.apply:
        return 0
    n = 0
    for i in ok:
        if n >= a.max:
            break
        n += 1
        log("  -> 收尾 %s" % i["name"])
        try:
            res = recover(i)
        except Exception as e:                          # noqa: BLE001
            # E573-1：客户端来源现在会走到「teldrive 已有行 → 复用 id 补登记」这条路，
            # register_from_manifest 的 verify_td 片数/频道不符会 raise。以前这条路
            # 不可达，raise 会打崩整轮扫描（后面排队的孤儿一个都不收）。记一次失败、
            # 计数三振出局，下一轮继续收别人。
            res = {"ok": False, "stage": "exception",
                   "detail": str(e)[:300], "run_id": i["run_id"]}
            try:
                _bump_dead(i, res["detail"])
            except Exception:                           # noqa: BLE001
                pass
        write_journal(i["run_id"], res)
        if res.get("ok"):
            log("  OK %s stage=%s probe=%s" % (i["name"], res.get("stage"),
                                               str(res.get("probe"))[:80]))
        else:
            log("  FAIL %s stage=%s %s" % (i["name"], res.get("stage"),
                                           str(res)[:300]))
    return 0


if __name__ == "__main__":
    sys.exit(main())

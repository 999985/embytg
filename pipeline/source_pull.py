#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""source_pull.py —— 从第三方 Emby 源服按「入库预算 + 访问规则」拉取单个视频

规则来源
--------
- 伪装/节流/负载均衡/审计：`docs/SOURCE_SERVERS.md`（一律经 `src_guard.Guard`）
- 流量预算：`docs/SOURCE_SERVERS.md §7`（`ingest_quota.py`，日 300GB / 月 10T·安全线 9T）

用法
----
    # 只看能不能拉（不发下载请求）
    python3 source_pull.py --series "小丑回魂：欢迎来到德里镇" --season 1 --ep 3 --dry

    # 真拉（默认存 /opt/embytg/tmp，默认不限速，断点续传）
    python3 source_pull.py --series "小丑回魂：欢迎来到德里镇" --season 1 --ep 3 --apply

    # 拉完直接替换库里的截断文件（旧文件移到 _trash_<ts>/，不删除）
    python3 source_pull.py ... --apply --install "/opt/embytg/mnt/embytg/TV/欧美剧/xxx/Season 01/xxx S01E03 - 尽显端倪 - 2160p.mp4"

设计要点
--------
1. **先问预算**：拉之前用 `ingest_quota.usage()` 算剩余，`need > 剩余` 直接退出（码 3）。
2. **断点续传**：写 `<out>.part`，重跑带 `Range: bytes=<已有>-`，同一源最多 3 次重试。
3. **多源择优**：默认按 `src_guard` 的负载均衡顺序找第一个有该集的源；`--host` 可指定。
4. **装库不删旧**：`--install` 时旧文件 `rename` 到 `_trash_<ts>/`（可恢复），新文件 `.part → rename` 原子落位；
   同名 `.nfo` 不动（标题不变）。
5. **限速**：用户 2026-11-11 明确取消“正常观看节奏”人为限速；
   `--limit-mbps 0`（默认）表示不限速。仍保留 Hills UA、只 GET、单源并发 1、
   ≥1.6s 元数据间隔、单会话 ≤12 次和连续失败熔断。
"""
import argparse
import difflib
import json
import os
import re
import shutil
import sqlite3
import sys
import time
import urllib.parse
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import src_guard as SG          # noqa: E402
import ingest_quota as Q        # noqa: E402
try:
    import source_index as SI   # noqa: E402  tmdb→(源,sid) 索引：免搜索直取
except Exception:               # noqa: BLE001
    SI = None

TMP = "/opt/embytg/tmp"
CHUNK = 262144

# 搜索缓存（2026-11-13）：见 search_series() 的 docstring。
# 键 = (源label, 归一化剧名)；值 = (时间戳, items, 是否命中)
_SEARCH_CACHE = {}
# 找到：3 天。
#
# 2026-11-14 改（原 6 小时）：
# 队列里 1467 部是「库里完全没有」的新剧，一部新剧要下载几十集、跨好几天。
# 正向缓存的键是「源 + 剧名 → Series Id」，而 **Series Id 在一个剧的生命周期里不变**。
# 用 6 小时意味着同一部剧每天被重搜 4 次、3 天被重搜 12 次，全是白烧。
# 改成 3 天 ≈ 覆盖一部剧的下载周期；真的变了（源站重建库）也只是多试一次。
# 负结果仍然保持 6 小时不动 —— 那是"这部剧源站有没有"，可能会新增，必须短。
_SEARCH_TTL_HIT = 3 * 86400
# 没找到：6 小时后再问。
#
# 2026-11-14 改（原来是 45 分钟，这是 3% 命中率的直接原因）：
# 队列里有 288 部剧在任何源上都搜不到（`no_source_probe`），而 series 级冷却语义
# 本来就是 **12 小时**（gha_next3: mark_new_done(days=0.5)）。两层保护互相打架：
# 冷却说"12 小时内别再试"，缓存却说"45 分钟后就重新搜"——于是每 45 分钟把 9 个源
# 全重搜一遍，日配额（2700 次）几乎全烧在"注定找不到"的搜索上，真实命中率掉到 3%。
#
# 取 6 小时的理由：① 与 12h 冷却同量级，冷却到期后仍会重新探测（不会把新上架的剧
# 永久挡掉）；② 源站"新增一整部剧"是低频事件，半天不查没有实际损失；
# ③ 比正缓存（6h）不更短，避免"找到了却立刻忘掉"的抖动。
_SEARCH_TTL_MISS = 6 * 3600
# L2：**磁盘**缓存。这是关键——`gha_next3.py` 每个周期是一个新进程，只处理一个决策，
# 所以进程内字典跨不了周期，等于没做。真正省配额的是这个 SQLite 表。
_SEARCH_DB = os.environ.get("EMBYTG_SRC_CACHE_DB") or os.path.join(
    os.path.dirname(os.path.abspath(__file__)), ".src_search_cache.db")


def human(n):
    return "%.2f GB" % (n / 1e9) if n >= 1e9 else "%.1f MB" % (n / 1e6)


def _norm_title(s):
    return re.sub(r"[\s\-—–－_·:：!！?？.,，'\"“”‘’（）()\[\]【】]+", "",
                  (s or "").strip()).lower()


def _series_identity_conflict(item, year=0, tmdb=0):
    """源站搜到的这部剧，是否有**证据**说明它其实是另一部剧。

    2026-12-02（E299）事故：TODB 里「大长今」有两条 —— 2003 真人版(tmdb=333)
    与 2005 动画版(tmdb=2276)。新建队列的两个条目都只带中文名「大长今」，
    源站搜「大长今」只返回真人版(ProductionYear=2003)。原来的代码按名字相等
    排第一、不校验年份，于是**动画版条目把真人版 E01 又下一遍**，写进
    `大长今 (2005) {tmdb=2276}` 目录：同一集两套字节（1.3GB 白烧），
    Emby 多一个剧，C2 分片自洽也红（同 name 两份 part 合集）。

    这里只拦「有确凿证据不是同一部」的情况，避免误伤改名的源：
      · ProviderIds.Tmdb 有值且 ≠ 任务 tmdb（最硬的证据）
      · 两边年份都有值且相差 > 1 年（源站把 2003 标成 2003、任务却是 2005）
    名字不同**不算**冲突 —— 源站改名前缀/繁简/别名很常见，交给排序处理。
    """
    sy = int(item.get("ProductionYear") or 0)
    if year and sy and abs(sy - int(year)) > 1:
        return True
    pid = (item.get("ProviderIds") or {}).get("Tmdb")
    try:
        pid = int(pid or 0)
    except (TypeError, ValueError):
        pid = 0
    if tmdb and pid and pid != int(tmdb):
        return True
    return False


# ---- 列集缓存（2026-11-14）----
# 实测列集请求涨到 218 次/小时，而每小时只出 4 集：同一部剧的同一季，每次决策都重列一遍。
# 按「完整请求路径」缓存最稳（同请求 → 同响应），TTL 15 分钟：
# 新集上传是小时级事件，15 分钟不会漏；而一次下载会话内会反复列同一季，缓存直接命中。
# 2026-11-14 二次修正：15 分钟太短。
# 实测当天 548 次列集请求只对应 **97 个不同的 (源,SID)** —— 同一部剧被列了最多 46 次，
# 而重复跨了好几小时（15 分钟窗口覆盖不到）。若 TTL 覆盖全天，可省 82% 的列集请求。
# 取 4 小时的理由：剧集列表只在"新一集上传"时变化，日更剧一天一次、
# 周更剧一周一次；4 小时的滞后完全在容忍范围内（一天有 24 小时去捡）。
# 2026-11-14（E102）：4h → 24h。
# 实测今日 3592 次请求里 **列集占 2706 次（75%）**，而 ep_cache 只有 3 条记录 ——
# 缓存等于没生效。原因是同一部剧的决策周期跨越好几个小时（排队、重试、冷却），
# 4 小时窗口覆盖不到，每次决策都重新列一遍。
# 剧集列表是「一天变一次」（日更剧）甚至「一周变一次」（周更剧），
# 24 小时滞后对入库没有任何实际影响 —— 一天有 24 小时去捡。
_EP_TTL = 24 * 3600
# 2026-11-19（E184）：负缓存。列集失败（超时 / 5xx / 429）以前**不缓存**，于是
# 同一部剧、同一个源、同一条 URL 被同一轮决策反复重试：实测 11-18 一天 168 次
# 失败列集里 120 次是重复（48 个不同键），aaa.yusen6 一条 25s 超时 2 分钟内重打 5 次
# ——单键一天白烧 125 秒 + 5 次配额。失败结果按 (源,路径) 记 10 分钟，
# 窗口内**照旧抛同样的异常**给上层（语义不变：仍然失败），只是不再打源站。
_EP_ERR_TTL = int(float(os.getenv("EMBYTG_EP_ERR_TTL", "600")))
_EP_CACHE = {}


def _stat(kind):
    """2026-11-14（E102）：缓存命中率必须可观测。

    之前只能靠「ep_cache 有几条」猜缓存有没有生效，那是结果不是命中率。
    只记一行累计计数，开销可忽略；`python3 source_pull.py --cache-stats` 可看。
    """
    try:
        c = _l2_conn()
        try:
            c.execute("CREATE TABLE IF NOT EXISTS cache_stat(kind TEXT PRIMARY KEY, n INTEGER)")
            c.execute("INSERT INTO cache_stat(kind,n) VALUES(?,1) "
                      "ON CONFLICT(kind) DO UPDATE SET n=n+1", (kind,))
            c.commit()
        finally:
            c.close()
    except Exception:                                       # noqa: BLE001
        pass


def cache_stats():
    out = {}
    c = None
    try:
        c = _l2_conn()
        c.execute("CREATE TABLE IF NOT EXISTS cache_stat(kind TEXT PRIMARY KEY, n INTEGER)")
        for k, n in c.execute("SELECT kind,n FROM cache_stat").fetchall():
            out[k] = int(n)
        # 2026-11-19（E184）：**活行数**要跟命中率一起看。
        # 之前只看「命中 5115 / 未命中 5174」会以为缓存健康，而表里只有 6 行 ——
        # 命中数掩盖了「写入没落地」。现在一条命令同时给出行数与写入错误计数。
        try:
            out["ep_rows"] = int(c.execute(
                "SELECT count(*) FROM ep_cache WHERE k NOT LIKE '!err%'").fetchone()[0])
            out["ep_err_rows"] = int(c.execute(
                "SELECT count(*) FROM ep_cache WHERE k LIKE '!err%'").fetchone()[0])
        except Exception:                                        # noqa: BLE001
            pass
        # 2026-12-02（E301）：列集结果记忆必须可观测，否则「源被沉到 cold」无从解释。
        try:
            out["list_mem_ok"] = int(c.execute(
                "SELECT count(*) FROM list_mem WHERE rows > 0").fetchone()[0])
            out["list_mem_empty"] = int(c.execute(
                "SELECT count(*) FROM list_mem WHERE rows = 0").fetchone()[0])
        except Exception:                                        # noqa: BLE001
            pass
        # 2026-11-20：源能力记忆必须可观测（学没学到决定还烧不烧配额）。
        try:
            for label, sb, lim, sok in c.execute(
                    "SELECT label, shows_bad, limit_ok, series_ok FROM src_caps ORDER BY label"):
                out["cap:%s" % label] = "shows_bad=%d limit=%d series_ok=%s" % (
                    1 if sb else 0, int(lim or 0), int(sok if sok is not None else -1))
        except Exception:                                        # noqa: BLE001
            pass
    except Exception:                                            # noqa: BLE001
        pass
    finally:
        if c is not None:
            c.close()
    return out


def _ep_l2_get(k, now):
    try:
        c = _l2_conn()
        c.execute("CREATE TABLE IF NOT EXISTS ep_cache(k TEXT PRIMARY KEY, ts REAL, body TEXT)")
        try:
            row = c.execute("SELECT ts, body FROM ep_cache WHERE k=?", (k,)).fetchone()
        finally:
            c.close()
        if not row:
            _stat("ep_miss")
            return None
        ts, body = row
        if now - float(ts) >= _EP_TTL:
            _stat("ep_expired")
            return None
        _stat("ep_hit")
        return (float(ts), json.loads(body or "null"))
    except Exception:                                       # noqa: BLE001
        return None


def _ep_l2_put(k, rec):
    """写 L2。失败**必须可见**：原来 except: pass 让「缓存写了 5000 次只留下 6 行」
    这种事故静默了四天（2026-11-19 排查实录）。现在失败计入 cache_stat。"""
    c = None
    try:
        ts, data = rec
        now = time.time()
        c = _l2_conn()
        c.execute("CREATE TABLE IF NOT EXISTS ep_cache(k TEXT PRIMARY KEY, ts REAL, body TEXT)")
        c.execute("INSERT OR REPLACE INTO ep_cache VALUES(?,?,?)",
                  (k, ts, json.dumps(data, ensure_ascii=False)))
        # 2026-11-19（E184）：清理基准原本是**记录自己的 ts** —— 任何一条时间单位错的
        # 记录（ms / 0 / 未来时间）都会一次性清空整张表，而异常被吞掉，没人看得见。
        # 改成当前墙钟做基准；一次删超过 50 条记成 ep_purge_bulk，把「整表被抹」变成
        # 可观测事件（本次排查就是因为这个盲区多花了一小时）。
        c.execute("CREATE TABLE IF NOT EXISTS cache_stat(kind TEXT PRIMARY KEY, n INTEGER)")
        cur = c.execute("DELETE FROM ep_cache WHERE k NOT LIKE '!err%' AND ts < ?",
                        (now - _EP_TTL * 4,))
        if (cur.rowcount or 0) > 50:
            c.execute("INSERT INTO cache_stat(kind,n) VALUES('ep_purge_bulk',1) "
                      "ON CONFLICT(kind) DO UPDATE SET n=n+1")
        # 2026-11-28（E228）：**库文件大小闸门。** lite 一部 1615 集的剧单条缓存就好几 MB，
        # ep_cache 已 521MB/4045 条；20 万集时无闸门会把根分区吃掉（本机可用 24G）。
        # 超限就按 ts 从旧到新删 500 条 —— 只删行不 VACUUM，新数据复用空闲页，文件稳定在闸门附近。
        try:
            _cap_mb = float(os.getenv("EMBYTG_EP_CACHE_MAX_MB", "1500") or 0)
        except (TypeError, ValueError):
            _cap_mb = 1500.0
        if _cap_mb > 0 and os.path.getsize(_SEARCH_DB) > _cap_mb * 1024 * 1024:
            c.execute("DELETE FROM ep_cache WHERE k IN "
                      "(SELECT k FROM ep_cache ORDER BY ts ASC LIMIT 500)")
            _stat("ep_purge_size")
        c.commit()
        c.close()
    except Exception as e:                                       # noqa: BLE001
        try:
            if c is not None:
                c.close()
        except Exception:                                        # noqa: BLE001
            pass
        _stat("ep_put_err:" + type(e).__name__)


# ---- 列集负缓存（2026-11-19 / E184）----
# 失败也记一笔：同一 (源,路径) 在 _EP_ERR_TTL 内直接抛同样的错，不再打源站。
_EP_ERR_PREFIX = "!err\x1f"


def _ep_err_get(k, now):
    try:
        c = _l2_conn()
        c.execute("CREATE TABLE IF NOT EXISTS ep_cache(k TEXT PRIMARY KEY, ts REAL, body TEXT)")
        try:
            row = c.execute("SELECT ts, body FROM ep_cache WHERE k=?",
                            (_EP_ERR_PREFIX + k,)).fetchone()
        finally:
            c.close()
        if not row:
            return None
        ts, body = row
        if now - float(ts) >= _EP_ERR_TTL:
            return None
        _stat("ep_err_hit")
        return (json.loads(body or "{}") or {}).get("err") or "cached failure"
    except Exception:                                            # noqa: BLE001
        return None


def _ep_err_put(k, msg):
    c = None
    try:
        now = time.time()
        c = _l2_conn()
        c.execute("CREATE TABLE IF NOT EXISTS ep_cache(k TEXT PRIMARY KEY, ts REAL, body TEXT)")
        c.execute("INSERT OR REPLACE INTO ep_cache VALUES(?,?,?)",
                  (_EP_ERR_PREFIX + k, now,
                   json.dumps({"err": str(msg)[:200]}, ensure_ascii=False)))
        c.execute("DELETE FROM ep_cache WHERE k LIKE '!err%' AND ts < ?", (now - _EP_ERR_TTL,))
        c.commit()
        c.close()
    except Exception:                                            # noqa: BLE001
        try:
            if c is not None:
                c.close()
        except Exception:                                        # noqa: BLE001
            pass


# ---- 源能力记忆（2026-11-20）----
# 症状：lite.cn2gias.uk 每天 73 次 400（7 天 501 次），全是同一个**已知事实**的重复发现——
# 它没实现 `/Shows/{id}/Episodes`，且 `Limit>500` 必 400。代码里这条事实只写在 docstring，
# 没有记忆，于是每次列集都要从「错端点 + 错上限」重新试 4~6 次才落到能用的组合：
#   00:37:02 /Shows/233000/Episodes?...&Limit=10000 -> 400
#   00:37:04 同上 Limit=500 -> 400
#   00:37:05 同上 Limit=200 -> 400
#   00:37:07 同上 Limit=100 -> 400
#   00:37:09 /Items?SeriesId=233000...&Limit=10000   -> 400
#   00:37:15 /Items?SeriesId=233000...&Limit=500     -> 200  ← 6 次请求换来 1 次可用
# 按源记一次能力（端点是否可用 / 最大可用 Limit），下次**第一次**就打对的组合。
# 量级：14 行常量级，O(1) 读写，与 20 万集无关；TTL 7 天，到期重新探测（源站升级后能自愈）。
_CAP_TTL = int(float(os.getenv("EMBYTG_SRC_CAP_TTL", str(7 * 86400))))
# E595（2026-12-14 03:3x）：**「列集能力不可用」是一次观测的结论，不能凭它把源摘 7 天。**
# 实证：02:30 手工探一个源里不存在的 sid(3791389) → /Items?ParentId= 404 →
# shows_bad=1(12-12 的 400) + series_ok=0(忽略 SeriesId) + parent_ok=-1 → `_cap_dead` 恒真 →
# 最大库 lite(28740 部) 整源退出轮转；而它退出后不再被请求，这份记忆 7 天不会更新（自锁）。
# 现在「判死」只在 _DEAD_RETRY 内有效：过期放回来试一次。真死源 = 2 请求/6h，误判 = 6h 自愈。
_DEAD_RETRY = int(float(os.getenv("EMBYTG_SRC_DEAD_RETRY", str(6 * 3600))))
_CAP_MEM = {}          # label -> (ts, dict|None)；60s 进程内 memo，_cap_put 主动失效


def _cap_get(label, now):
    """返回 {'shows_bad', 'limit_ok', 'series_ok'}；过期/不存在返回 None。

    进程内 memo 60s：`_ordered_sources()` 每轮对每个源调一次，14 个源不该开 14 次连接。
    `_cap_put()` 会主动失效，所以「刚学到」立刻可见（测试与生产都是同一语义）。
    """
    memo = _CAP_MEM.get(label)
    if memo and now - memo[0] < 60:
        return memo[1]
    try:
        c = _l2_conn()
        c.execute("CREATE TABLE IF NOT EXISTS src_caps("
                  "label TEXT PRIMARY KEY, ts REAL, shows_bad INT, limit_ok INT, "
                  "series_ok INT DEFAULT -1)")
        # 2026-11-28（E228）：新增 parent_ok（ParentId 两级列集可用）。老库没有这一列，
        # 不 ALTER 就会 SELECT 失败 → 整份能力记忆退化成「无记忆」，14 个源每轮重新试错。
        try:
            c.execute("ALTER TABLE src_caps ADD COLUMN parent_ok INT DEFAULT 0")
        except Exception:                                        # noqa: BLE001
            pass
        try:
            row = c.execute("SELECT ts, shows_bad, limit_ok, series_ok, parent_ok "
                            "FROM src_caps WHERE label=?", (label,)).fetchone()
        finally:
            c.close()
        if not row:
            _CAP_MEM[label] = (now, None)
            return None
        ts, shows_bad, limit_ok, series_ok, parent_ok = row
        if now - float(ts or 0) >= _CAP_TTL:
            return None
        out = {"shows_bad": bool(shows_bad), "limit_ok": int(limit_ok or 0),
               "series_ok": -1 if series_ok is None else int(series_ok),
               "parent_ok": int(parent_ok or 0),
               # E595：判死要能过期，调用方得看见这条记忆的年龄
               "ts": float(ts or 0)}
        _CAP_MEM[label] = (now, out)
        return out
    except Exception:                                            # noqa: BLE001
        return None


def _cap_put(label, shows_bad=None, limit_ok=None, series_ok=None, parent_ok=None):
    """只更新传入的字段，其余保留（读-改-写，一行，O(1)）。"""
    _CAP_MEM.pop(label, None)          # 刚学到的事实必须立刻可见
    try:
        c = _l2_conn()
        c.execute("CREATE TABLE IF NOT EXISTS src_caps("
                  "label TEXT PRIMARY KEY, ts REAL, shows_bad INT, limit_ok INT, "
                  "series_ok INT DEFAULT -1)")
        try:
            c.execute("ALTER TABLE src_caps ADD COLUMN parent_ok INT DEFAULT 0")
        except Exception:                                        # noqa: BLE001
            pass
        old = c.execute("SELECT shows_bad, limit_ok, series_ok, parent_ok "
                        "FROM src_caps WHERE label=?", (label,)).fetchone() or (0, 0, -1, 0)
        sb = old[0] if shows_bad is None else shows_bad
        lim = old[1] if limit_ok is None else limit_ok
        sok = old[2] if series_ok is None else series_ok
        pok = old[3] if parent_ok is None else parent_ok
        try:
            c.execute("INSERT OR REPLACE INTO src_caps VALUES(?,?,?,?,?,?)",
                      (label, time.time(), int(bool(sb)), int(lim or 0), int(sok), int(pok or 0)))
            c.commit()
        finally:
            c.close()
    except Exception:                                            # noqa: BLE001
        pass


def _items_match_series(data, sid):
    """`/Items?SeriesId=` 的返回是否真的属于这部剧。

    2026-11-20 实测 lite.cn2gias.uk **完全忽略 SeriesId 过滤**：
      /Items?SeriesId=265683&IncludeItemTypes=Episode&Limit=5
      → 「少女☆歌剧」(256268)、「团子大家族」(256421)、「蓝猫淘气三千问」(256621)…
        TotalRecordCount=345357（整个库的集数，不是这部剧的）
    而 resolve_series_season 只按 IndexNumber 建表，**不看返回项的 SeriesId** ——
    照收就会把别的剧的「第 N 集」挂到目标剧上，下载到错的片，入库即数据错乱。
    源不返回 SeriesId 时无法判定，保持原行为（接受）。
    """
    items = (data or {}).get("Items") or [] if isinstance(data, dict) else []
    seen = [it.get("SeriesId") for it in items if isinstance(it, dict) and it.get("SeriesId")]
    if not seen:
        return True
    return all(str(s) == str(sid) for s in seen)


# ---- 源级布尔标志（2026-12-07）----
# 与 src_caps 分开存：src_caps 用的是 INSERT OR REPLACE VALUES(?,?,?,?,?,?) 位置式写入，
# 加列就会打死那条语句；布尔开关单独一张表，加新开关不改老表结构。
_FLAG_TTL = int(float(os.getenv("EMBYTG_SRC_FLAG_TTL", str(7 * 86400))))
_FLAG_MEM = {}


def _flag_get(label, flag):
    """返回 True/False；没有记录返回 None（= 未验证过）。"""
    memo = _FLAG_MEM.get((label, flag))
    if memo and time.time() - memo[0] < 60:
        return memo[1]
    try:
        c = _l2_conn()
        c.execute("CREATE TABLE IF NOT EXISTS src_flags("
                  "label TEXT, flag TEXT, val INT, ts REAL, PRIMARY KEY(label, flag))")
        try:
            row = c.execute("SELECT val, ts FROM src_flags WHERE label=? AND flag=?",
                            (label, flag)).fetchone()
        finally:
            c.close()
        if not row:
            return None
        val, ts = row
        if time.time() - float(ts or 0) >= _FLAG_TTL:
            return None
        _FLAG_MEM[(label, flag)] = (time.time(), bool(val))
        return bool(val)
    except Exception:                                            # noqa: BLE001
        return None


def _flag_put(label, flag, val):
    _FLAG_MEM.pop((label, flag), None)
    try:
        c = _l2_conn()
        c.execute("CREATE TABLE IF NOT EXISTS src_flags("
                  "label TEXT, flag TEXT, val INT, ts REAL, PRIMARY KEY(label, flag))")
        try:
            c.execute("INSERT OR REPLACE INTO src_flags VALUES(?,?,?,?)",
                      (label, flag, int(bool(val)), time.time()))
            c.commit()
        finally:
            c.close()
    except Exception:                                            # noqa: BLE001
        pass


# 整库级「过滤被忽略」的护栏：lite 的 /Items?SeriesId= 实测回 345357 条整库集。
_PARENT_RECUR_MAX = int(float(os.getenv("EMBYTG_PARENT_RECUR_MAX", "8000")))


def _ep_by_parent_recursive(g, st, sid, fields, lim, want_season):
    """① 单请求列集：`/Items?ParentId=<series>&Recursive=true&IncludeItemTypes=Episode`。

    2026-12-07 实测 lite.cn2gias.uk（Hills UA、串行）：
        ParentId=3754639&Recursive=true → 52 集，TotalRecordCount=52，SeriesId 全为该剧
        ParentId=334720&Recursive=true  → 52 集，ParentIndexNumber=(1,1)..(1,6) 完整
    而两级「季→集」探测同一部剧要 1(季列表) + N(逐季列集) 次请求：今日 lite 977 次
    ParentId 请求里 793 次是逐季列集（平均每部 4.3 季）——纯季数开销。

    返回 (ok, data)：
      (True, dict)  这个源可用，data 与 /Shows/{id}/Episodes 同构
      (True, None)  可用但这部剧确实没集
      (False, None) 这个源忽略 ParentId/Recursive（回整库或他剧）→ 调用方退回季枚举并记负标志
    """
    out = []
    start = 0
    while True:
        p = ("/Items?ParentId=%s&Recursive=true&IncludeItemTypes=Episode"
             "&Fields=%s&Limit=%d&StartIndex=%d"
             % (sid, urllib.parse.quote(fields), lim, start))
        d = g.get(st, p)
        if not isinstance(d, dict):
            return False, None
        items = [e for e in (d.get("Items") or []) if isinstance(e, dict)]
        total = int(d.get("TotalRecordCount") or 0)
        # 过滤器被忽略的两种表现：条目不属于该剧，或总数远超单剧规模。
        if not _items_match_series(d, sid):
            return False, None
        if start == 0 and total > _PARENT_RECUR_MAX:
            return False, None
        for e in items:
            if e.get("IndexNumber") is None:
                continue
            # 与季枚举保持同一口径：Season 0（导视/特典）不参与，PN<=0 一律丢弃。
            # 实测 245472：Recursive 会多回 7 条 Season 0，季枚举从不返回 —— 不丢就会
            # 凭空多出 S00 集，与「本剧集表」对不上。
            try:
                pn = int(e.get("ParentIndexNumber"))
            except (TypeError, ValueError):
                continue
            if pn <= 0 and want_season != pn:
                continue
            if not e.get("SeriesId"):
                e["SeriesId"] = sid
            out.append(e)
        start += len(items)
        if not items or len(items) < lim or (total and start >= total):
            break
        if start > _PARENT_RECUR_MAX:
            break
    if want_season is not None:
        out = [e for e in out
               if int(e.get("ParentIndexNumber") or -1) == want_season]
    if not out:
        return True, None
    return True, {"Items": out, "TotalRecordCount": len(out)}


def _cap_learn(label, original, used):
    """一次成功调用后固化「端点 + 上限」。只在成功路径上调用，失败不写（失败另有负缓存）。

    E595（2026-12-14 03:4x）：**小于 100 的 Limit 不许写进能力记忆。**
    实证：02:29 一次手工探片用 `Limit=50` 成功，`limit_ok` 被写成 50；之后
    `_ep_by_parent` 的整剧分页就按 50 走 —— 一部 2379 集的剧要 48 次请求 × 2.5s
    ≈ 2 分钟（Limit=500 实测 200/0.51s，5 次请求）。50/5 这种是**调用方自己的探测页大小**，
    不是端点上限的证据；代码自己的降级阶梯最低只到 100，所以 <100 一律不学。
    """
    kw = {}
    m = _LIMIT_RE.search(used or "")
    if m and int(m.group(2)) >= 100:
        kw["limit_ok"] = int(m.group(2))
    if _SHOWS_EP_RE.match(original or ""):
        # 原始要的是 /Shows，最终用 /Items 成功 = 该源没有 Shows 前缀；反之则确认可用。
        kw["shows_bad"] = 0 if _SHOWS_EP_RE.match(used or "") else 1
    if kw:
        _cap_put(label, **kw)


def _is_cooling(e):
    """源级熔断（跨进程）——与「这条路径 400 / 这部剧 404」是两码事，不能写负缓存。"""
    return bool(getattr(e, "src_cooling", False)) or "熔断中" in str(e)


def _is_bad_answer(e):
    """源回 200 但 body 不是 JSON（走错镜像/登录页）——同样是源级事实，不是这条路径的。"""
    return bool(getattr(e, "bad_answer", False)) or "非 JSON" in str(e)


_PARENT_SEASON_MAX = int(os.getenv("EMBYTG_PARENT_SEASON_MAX", "80"))


def _ep_by_parent(g, st, label, path, cap=None):
    """③ ParentId 两级列集：季 → 集。

    2026-11-28（E228）实测 lite.cn2gias.uk：
        /Shows/3086841/Episodes                       -> 400（端点没实现）
        /Items?SeriesId=3086841&IncludeItemTypes=Episode -> 200 但**忽略过滤**，346375 条
        /Items?ParentId=3086841&IncludeItemTypes=Season  -> 14 季
        /Items?ParentId=3087556&IncludeItemTypes=Episode -> 81 集，SeriesId 正确
    也就是说这个源**能列集**，只是要按 ParentId 两级走。旧代码只认前两种端点，
    于是把它判成「列集能力不可用」整源摘除 —— 28740 部的大库 0 集产出。
    返回与 `/Shows/{id}/Episodes` 同构的 dict（Season 号由季的 IndexNumber 补上，
    因为 ParentId 列的集不一定回填 ParentIndexNumber）。
    """
    m = _SHOWS_EP_RE.match(path or "")
    if not m:
        m = re.match(r"^/Items\?(?:.*&)?SeriesId=([^&]+)", path or "")
    if not m:
        return None
    sid = m.group(1)
    q0 = urllib.parse.parse_qs(urllib.parse.urlparse(path or "").query)
    fields = (q0.get("Fields") or ["MediaSources,RunTimeTicks,ProviderIds"])[0]
    lim = int((cap or {}).get("limit_ok") or 0) or 500
    # 调用方可能点名只要某一季（`/Shows/{id}/Episodes?Season=2`）。两级列集必须
    # 自己尊重这个过滤 —— 否则会把别的季的集返回给「按季调用」的调用方，
    # 上游按 IndexNumber 建表就会季错位（E012 那类脏号）。
    want_season = None
    if q0.get("Season"):
        try:
            want_season = int(q0["Season"][0])
        except (TypeError, ValueError):
            want_season = None
    # 2026-12-07 [self-improve]：先试「单请求列全集」，失败再走季枚举。
    # 判据不是「省几次请求」而是**每次探测的请求数**：单请求=1，季枚举=1+N。
    if _flag_get(st.label, "parent_recur") is not False:
        _per_show_404 = False
        try:
            ok, dr = _ep_by_parent_recursive(g, st, sid, fields, lim, want_season)
        except Exception as e:                                   # noqa: BLE001
            # 端点级 400 = 这个源根本不支持这种形状，记下来，别每部剧重撞；
            # E595：404 是 per-show（sid 不存在），不能关掉整源的快路径（lite 实测被关 7 天）。
            # 网络/429 不记账，上抛给调用方重试（与季枚举的异常语义一致）。
            if "400" in str(e):
                _flag_put(st.label, "parent_recur", False)
                ok, dr = False, None
            elif "404" in str(e):
                ok, dr = False, None
                _per_show_404 = True
            else:
                raise
        if ok:
            return dr
        # ok=False = 这个源忽略 ParentId/Recursive（回整库/他剧）：记负数再退回季枚举，
        # 否则每部新剧都要先白烧一次请求才退回（今日 lite 每部剧 1 次 × 上千部 = 配额黑洞）。
        if not _per_show_404:
            _flag_put(st.label, "parent_recur", False)
        # 退回下面的季枚举（本剧照常取数）
    try:
        seas = g.get(st, "/Items?ParentId=%s&IncludeItemTypes=Season&Recursive=false"
                         "&Fields=IndexNumber,Name&Limit=%d" % (sid, lim))
    except Exception:                                            # noqa: BLE001
        # 源级/网络异常必须上抛：调用方据此判「这次没取到」（可重试），
        # 绝不能记成「ParentId 不可用」—— 一个 429 不该把源判死 7 天。
        raise
    sitems = []
    for s in (seas.get("Items") or []):
        if not isinstance(s, dict):
            continue
        try:
            if int(s.get("IndexNumber") or 0) <= 0:
                continue
        except (TypeError, ValueError):
            continue
        if s.get("Id"):
            if want_season is None or int(s.get("IndexNumber") or 0) == want_season:
                sitems.append(s)
    if not sitems:
        return None
    out = []
    for s in sitems[:_PARENT_SEASON_MAX]:
        season_no = int(s.get("IndexNumber") or 0)
        season_id = str(s.get("Id"))
        start = 0
        while True:
            p = ("/Items?ParentId=%s&IncludeItemTypes=Episode&Recursive=false"
                 "&Fields=%s&Limit=%d&StartIndex=%d"
                 % (season_id, urllib.parse.quote(fields), lim, start))
            try:
                d = g.get(st, p)
            except Exception:                                    # noqa: BLE001
                break
            batch = [e for e in (d.get("Items") or []) if isinstance(e, dict)]
            total = int(d.get("TotalRecordCount") or 0)
            for e in batch:
                if e.get("IndexNumber") is None:
                    continue
                if not e.get("SeriesId"):
                    e["SeriesId"] = sid
                if e.get("ParentIndexNumber") is None:
                    e["ParentIndexNumber"] = season_no
                out.append(e)
            start += len(batch)
            if not batch or len(batch) < lim or (total and start >= total):
                break
    if not out:
        return None
    return {"Items": out, "TotalRecordCount": len(out)}


def _ep_get(g, st, path):
    """带缓存的 Episodes 请求。缓存异常一律退回直接请求（缓存不能成为故障源）。

    2026-11-14：`lite.cn2gias.uk` 对**过大的 Limit 返回 HTTP 400**，和 E056 里
    `list_source` 遇到的是同一件事（那个函数早已加了降级阶梯，这条路径没有）。
    实测同一个真实 SeriesId=256159：
        /Items?SeriesId=256159&...&Limit=50    -> 200，50 条
        /Items?SeriesId=256159&...&Limit=10000 -> 400
        /Shows/256159/Episodes?...             -> 400/404（该源没实现 Shows 前缀）
    该源目录 28684 部（14 源里最大），却因一个分页参数**全量取不到集**：
    今日 113 次请求 105 次 400，报表显示成"白烧配额"。E057 的 hint 直取
    走 `/Shows/{id}/Episodes`，对 lite 必然失败。
    修法：400/404 时先按 Limit 降级重试，再按 `/Items?SeriesId=` 改写重试。
    前者覆盖"参数太大"，后者覆盖"端点没实现"——两种都实测存在。
    """
    key = (getattr(st, "label", "?"), path)
    now = time.time()
    hit = _EP_CACHE.get(key)
    if hit and now - hit[0] < _EP_TTL:
        return hit[1]
    k = key[0] + "\x1f" + key[1]
    l2 = _ep_l2_get(k, now)
    if l2 is not None:
        _EP_CACHE[key] = l2
        return l2[1]
    # 2026-11-19（E184）：近期失败过就直接抛，不再打源站（负缓存 10 分钟）。
    err = _ep_err_get(k, now)
    if err is not None:
        raise RuntimeError("源 %s 列集近 %ds 内失败过（负缓存）：%s"
                           % (key[0], _EP_ERR_TTL, err))
    # 2026-11-20：用「已知能力」把起点直接修正到可用组合。
    # lite 的实测链路是 /Shows(Limit=10000)→400→500→200→100→全 400，
    # 再换 /Items(Limit=10000)→400→500→200，6 次请求才拿到数据；
    # 记住后第一次就是 `/Items?SeriesId=...&Limit=500`，1 次命中。
    base = path
    cap = _cap_get(key[0], now)
    if cap:
        # 2026-11-28（E228）：ParentId 两级可用就直接走它，别再撞两个已知失败的端点。
        if cap.get("shows_bad") and cap.get("series_ok") == 0 \
                and int(cap.get("parent_ok") or 0) != -1:
            try:
                d4 = _ep_by_parent(g, st, key[0], path, cap)
            except Exception as _e4:                            # noqa: BLE001
                # 2026-11-29：只有**端点级**失败才是源级事实。
                # E595（2026-12-14）：404 是 **per-show**（这个 sid 在源里不存在/已删），
                # 不是端点形状 —— 实测 02:30 一个不存在的 sid 就把 lite 判死 7 天。
                # 只有 400（请求形状被端点拒绝）才是源级事实；404/网络/429 一律不写 -1。
                if "400" in str(_e4):
                    _cap_put(key[0], parent_ok=-1)
                raise
            if d4 is not None:
                _cap_put(key[0], parent_ok=1)
                rec = (now, d4)
                _EP_CACHE[key] = rec
                _ep_l2_put(k, rec)
                return d4
            # 2026-11-29 根因：**「这部剧没有可列的季」是 per-show 事实，
            # 不是「这个源的 ParentId 不可用」。** 旧代码在这里写 parent_ok=-1，
            # 于是随便一部特典/无季剧就能把整源摘掉：lite 实测 shows_bad=1 +
            # series_ok=0 + parent_ok=-1 → `_cap_dead` 恒真 → 1050 条队列条目
            # （new 队 35%）每 29 分钟空转、0 次源请求、new 可扫量掉到 43/3000。
            # 判据：季列表为空 ≠ 端点不支持；只有阶段「取季」本身报 400/404 才算。
            _ep_err_put(k, RuntimeError("该剧无可列季（per-show）"))
            raise RuntimeError("源 %s 的这部剧没有 IndexNumber>0 的季（per-show，不记源级账）"
                               % key[0])
        if cap.get("shows_bad") and cap.get("series_ok") == 0:
            raise RuntimeError("源 %s 列集能力不可用（/Shows 400，/Items 忽略 SeriesId，"
                               "ParentId 也取不到），跳过（能力记忆 %dd）"
                               % (key[0], _CAP_TTL // 86400))
        if cap.get("shows_bad") and _SHOWS_EP_RE.match(base):
            base = _shows_to_items_path(base) or base
        if cap.get("limit_ok"):
            base = _rewrite_limit(base, cap["limit_ok"]) or base
    data = None
    try:
        data = g.get(st, base)
        _cap_learn(key[0], path, base)
    except Exception as e:                                          # noqa: BLE001
        if _is_cooling(e):
            raise                     # 源级熔断：不是这条路径的错，冷却结束自然恢复
        if _is_bad_answer(e):
            raise                     # 镜像回 HTML：来源级事实，不能写成「这条路径失败」
        if not any(s in str(e) for s in ("400", "404")):
            _ep_err_put(k, e)
            raise
        # 只从「成功路径」学习端点能力（_cap_learn）；但 400 是**端点级**事实
        # （这个源没实现 /Shows 前缀），当场记下，不必等改写成功。
        # 404 不记：那可能只是这一部剧在该源不存在，是 per-show 事实。
        if "400" in str(e) and _SHOWS_EP_RE.match(base or ""):
            _cap_put(key[0], shows_bad=1)
        # ① Limit 降级：同一路径换成后端能接受的分页大小
        for lim in ("500", "200", "100"):
            p2 = _rewrite_limit(base, lim)
            if p2 is None:
                break
            try:
                data = g.get(st, p2)
                _cap_learn(key[0], path, p2)
                break
            except Exception as e2:                                 # noqa: BLE001
                if _is_cooling(e2):
                    raise
                if _is_bad_answer(e2):
                    raise
                if not any(s in str(e2) for s in ("400", "404")):
                    _ep_err_put(k, e2)
                    raise
        # ② 端点改写：没实现 /Shows/{id}/Episodes 的源走 /Items?SeriesId=
        if data is None:
            alt = _shows_to_items_path(base)
            last = None
            _ignore_sid = False
            for lim in ((None, "500", "200", "100") if alt is not None else ()):
                p3 = alt if lim is None else _rewrite_limit(alt, lim)
                if p3 is None:
                    continue
                try:
                    d3 = g.get(st, p3)
                except Exception as e3:                             # noqa: BLE001
                    last = e3
                    if _is_cooling(e3):
                        raise
                    if _is_bad_answer(e3):
                        raise
                    if not any(s in str(e3) for s in ("400", "404")):
                        _ep_err_put(k, e3)
                        raise
                    continue
                # 2026-11-20：改写端点后必须校验 SeriesId，不能「200 就收」。
                # lite 实测忽略 SeriesId 返回全库集（TotalRecordCount=345357），
                # 上层只按 IndexNumber 建表 → 会把别的剧的集挂到目标剧上。
                m_sid = _SHOWS_EP_RE.match(path or "") or _SHOWS_EP_RE.match(base or "")
                sid = m_sid.group(1) if m_sid else ""
                if sid and not _items_match_series(d3, sid):
                    _cap_put(key[0], series_ok=0)
                    _ignore_sid = True
                    break
                data = d3
                _cap_put(key[0], series_ok=1)
                _cap_learn(key[0], path, p3)
                break
            if data is None:
                # ③ 2026-11-28（E228）：ParentId 两级。前两种端点都失败时，
                # 这个源仍可能「按季列得出集」（lite 实测 14 季 / 每季 81 集）。
                try:
                    d4 = _ep_by_parent(g, st, key[0], path, cap)
                except Exception as _e4:                        # noqa: BLE001
                    # E595：404 = per-show，不写源级 -1（见上一处注释）
                    if "400" in str(_e4):
                        _cap_put(key[0], parent_ok=-1)
                    raise
                if d4 is not None:
                    _cap_put(key[0], parent_ok=1)
                    data = d4
                elif _ignore_sid:
                    # 2026-11-29：与上面同一根因 ——「这部剧没季」不能写成
                    # 「这个源列不了集」。只拒这一条路径（10 分钟负缓存），
                    # 不写源级 parent_ok=-1。
                    _ep_err_put(k, RuntimeError("该剧无可列季（per-show）"))
                    raise RuntimeError("源 %s 的 /Items 忽略 SeriesId 过滤（返回他剧），"
                                       "且这部剧没有可列季（per-show，不记源级账）"
                                       % st.label)
                elif alt is None:
                    raise
                elif last is not None:
                    _ep_err_put(k, last)
                    raise last
                else:
                    raise RuntimeError("源 %s 改写端点后仍无可用返回" % st.label)
    rec = (now, data)
    _EP_CACHE[key] = rec
    _ep_l2_put(k, rec)
    return data


_SHOWS_EP_RE = re.compile(r"^/Shows/([^/]+)/Episodes(?:\?(.*))?$")
_LIMIT_RE = re.compile(r"([?&]Limit=)(\d+)")


def _rewrite_limit(path, limit):
    """把路径里的 `Limit=N` 换成 `Limit=<limit>`；没有 Limit 参数返回 None。"""
    if not path or "Limit=" not in path:
        return None
    return _LIMIT_RE.sub(lambda m: m.group(1) + str(limit), path, count=1)


def _shows_to_items_path(path):
    """`/Shows/{id}/Episodes?q` -> `/Items?SeriesId={id}&IncludeItemTypes=Episode&q`

    `/Shows/{id}/Episodes?Fields=A,B&Season=2` 里 Season 是独立语义，
    Emby 的 `/Items` 也认 `ParentIndexNumber`，但不同后端对 Season 的容忍度不同；
    这里保留原 query 原样追加，Season 若被忽略由上层按季分组逻辑兜住。
    """
    m = _SHOWS_EP_RE.match(path or "")
    if not m:
        return None
    sid, query = m.group(1), (m.group(2) or "")
    base = "/Items?SeriesId=%s&IncludeItemTypes=Episode" % sid
    return base + ("&" + query if query else "")


def _cached_hit(label, series):
    """该源是否**已知**有这部剧（来自 L2 搜索缓存，命中才算）。"""
    k = "%s\x1f%s" % (label, re.sub(r"[\s\-—–－_]+", "", (series or "").strip().lower()))
    r = _l2_get(k, time.time())
    return bool(r and r[2])


# ---- 列集结果记忆（2026-12-02，E301）----
# `_prefer_cached` 原来只信「搜索缓存里有这部剧」，但**搜到名字 ≠ 列得出集**：
# emos.enic65.eu.org 的目录是 6 万条 `vl-*` 虚拟库条目，其中大量条目
# `/Shows/{id}/Episodes` 返回 200 + 0 集（2026-12-02 随机抽 5 个 id 全是 0 行；
# 当天该源 999 次列集只落地 29 集，2.9%）。搜索命中后源被当成 hot 排到队首，
# 每次决策白付一次列集请求，然后被当成「源没这一集」。
#
# 这里把「列集结果」单独记一份，按 (源, 剧名)：
#   rows > 0 → 这个源对这部剧是能列出集的 → 保持 hot（3 天）
#   rows = 0 → 答了话但一集没有 → 沉到 cold（2 天），不再占队首
# 负记忆只 2 天：源站补目录/修条目是周级事件，且过期后自动回到原排序，
# 不会像「permanent 拉黑」那样把源锁死（E104 自封死锁的教训）。
_LIST_MEM_TTL_OK = float(os.getenv("EMBYTG_LIST_MEM_TTL_OK_H", "72")) * 3600
_LIST_MEM_TTL_EMPTY = float(os.getenv("EMBYTG_LIST_MEM_TTL_EMPTY_H", "48")) * 3600

# 2026-12-07（E401）：**「200 + 0 集」是源的目录质量，不是这部剧的结论。**
#
# emos.enic65.eu.org 的目录是 6 万条 vl-* 虚拟条目，97% 的列集应答是 0 集
# （见上）；而 new 队列又是按它的目录建的 → 每条都点名问它 → 200+0 →
# E233 判「这部剧没有」→ 6h 后 7 天停泊。实测 11-29~12-02 四天写了 7,500 条
# 这样的停泊记录，占停泊表 73%，其中 2,622 条是同一源在几分钟内的连续空应答
# （12-02 06:32–06:34 三分钟 711 条）—— 这不是 711 部剧没集，是这个源坏了。
# 这些剧在别的源上大都能列出来，却因为「点名只问那一个源」被停了一周。
#
# 判据落在**源**上：24h 窗口内列集样本 ≥20 且 0 集占比 ≥90% → 判「目录不可信」。
# 后果两条：① 不再拿它的空应答当「这部剧没有」；② 点名它的队列条目降级成普通
# 候选，按剧名走多源（宁可多一次搜索，也别丢一部剧）。
_LIST_STAT_MIN = int(os.getenv("EMBYTG_LIST_EMPTY_MIN_SAMPLES", "20"))
_LIST_STAT_RATIO = float(os.getenv("EMBYTG_LIST_EMPTY_RATIO", "0.9"))
_LIST_STAT_TTL = float(os.getenv("EMBYTG_LIST_EMPTY_TTL_H", "24")) * 3600


def _list_mem_norm(series):
    return re.sub(r"[\s\-—–－_]+", "", (series or "").strip().lower())


def _list_mem_key(label, series):
    """键 = 归一化剧名 \x1f 源。**把剧名放前面**，一部剧的所有源能一次前缀查出来。"""
    return "%s\x1f%s" % (_list_mem_norm(series), label)


def _list_mem_get(label, series):
    """返回 (ts, rows)；rows==0 表示上次列集答了话但**一集都没有**。"""
    try:
        now = time.time()
        c = _l2_conn()
        c.execute("CREATE TABLE IF NOT EXISTS list_mem("
                  "k TEXT PRIMARY KEY, ts REAL, rows INT)")
        try:
            row = c.execute("SELECT ts, rows FROM list_mem WHERE k=?",
                            (_list_mem_key(label, series),)).fetchone()
        finally:
            c.close()
        if not row:
            return None
        ts, rows = float(row[0]), int(row[1] or 0)
        ttl = _LIST_MEM_TTL_OK if rows > 0 else _LIST_MEM_TTL_EMPTY
        if now - ts >= ttl:
            return None
        return (ts, rows)
    except Exception:                                       # noqa: BLE001
        return None


def _list_mem_for(series):
    """一部剧的 {源: rows} —— **一次**前缀范围查询，不做 N 次单键查。

    `_prefer_cached` 每次决策要判 11 个源；逐个 `_list_mem_get` 就是 11 次
    SQLite 连接（fill 每天上千次决策）。前缀范围查询（不用 LIKE）是 O(log n)。
    """
    out = {}
    try:
        now = time.time()
        p = _list_mem_norm(series) + "\x1f"
        c = _l2_conn()
        c.execute("CREATE TABLE IF NOT EXISTS list_mem("
                  "k TEXT PRIMARY KEY, ts REAL, rows INT)")
        try:
            for k, ts, rows in c.execute(
                    "SELECT k, ts, rows FROM list_mem WHERE k >= ? AND k < ?",
                    (p, p + "\uffff")):
                rows = int(rows or 0)
                ttl = _LIST_MEM_TTL_OK if rows > 0 else _LIST_MEM_TTL_EMPTY
                if now - float(ts) < ttl:
                    out[k[len(p):]] = rows
        finally:
            c.close()
    except Exception:                                       # noqa: BLE001
        pass
    return out


def _list_mem_put(label, series, rows):
    if not series:
        return
    c = None
    try:
        now = time.time()
        c = _l2_conn()
        c.execute("CREATE TABLE IF NOT EXISTS list_mem("
                  "k TEXT PRIMARY KEY, ts REAL, rows INT)")
        c.execute("INSERT OR REPLACE INTO list_mem VALUES(?,?,?)",
                  (_list_mem_key(label, series), now, int(rows or 0)))
        c.execute("DELETE FROM list_mem WHERE ts < ?",
                  (now - max(_LIST_MEM_TTL_OK, _LIST_MEM_TTL_EMPTY) * 2,))
        _list_stat_bump(c, label, rows, now)
        c.commit()
    except Exception:                                       # noqa: BLE001
        pass
    finally:
        # 2026-12-07（E401）：异常路径也必须关连接 —— 未关闭的连接会攥着写事务，
        # 下一个 `_l2_conn()` 的 CREATE TABLE 要等满 timeout=8s（实测 8.009s）。
        if c is not None:
            try:
                c.close()
            except Exception:                               # noqa: BLE001
                pass


def _list_stat_bump(c, label, rows, now):
    """按源累加「列集应答」样本（24h 滚动窗口）。与 list_mem 同一事务，O(1)。"""
    c.execute("CREATE TABLE IF NOT EXISTS list_stat("
              "label TEXT PRIMARY KEY, ts REAL, listed INT, empty INT)")
    row = c.execute("SELECT ts, listed, empty FROM list_stat WHERE label=?",
                    (label,)).fetchone()
    is_empty = 1 if int(rows or 0) <= 0 else 0
    if not row or now - float(row[0] or 0) > _LIST_STAT_TTL:
        listed, empty = 1, is_empty
    else:
        listed, empty = int(row[1] or 0) + 1, int(row[2] or 0) + is_empty
    c.execute("INSERT OR REPLACE INTO list_stat VALUES(?,?,?,?)",
              (label, now, listed, empty))


def _empty_unreliable_labels(now=None):
    """目录不可信的源集合：24h 内列集样本 ≥N 且 0 集占比 ≥R。

    一次读出全部源（≤15 行），供 `_ordered_sources` 与 `resolve_series_all`
    共用 —— 不要在每个源上各开一次连接（E377：每次 CREATE TABLE 都是写锁）。
    """
    out = set()
    try:
        now = now or time.time()
        c = _l2_conn()
        try:
            # 只读：表由 `_list_stat_bump`（写路径）创建。读路径不写生产库，
            # 否则每次决策都多一次 CREATE TABLE（E377 的写锁教训）。
            for label, ts, listed, empty in c.execute(
                    "SELECT label, ts, listed, empty FROM list_stat"):
                listed, empty = int(listed or 0), int(empty or 0)
                if (now - float(ts or 0) <= _LIST_STAT_TTL
                        and listed >= _LIST_STAT_MIN
                        and empty / float(max(listed, 1)) >= _LIST_STAT_RATIO):
                    out.add(label)
        finally:
            # list_stat 还没建出来（首次运行）时 execute 会抛 "no such table"，
            # 上面的 except 吞掉异常，但连接必须在这里关（每轮决策都调本函数）。
            c.close()
    except Exception:                                       # noqa: BLE001
        return set()
    return out


def _prefer_cached(order, series):
    """把"已知列得出这个剧"的源稳定前移，其余保持原相对顺序。

    2026-11-13：实测每天 832 次「列集」请求只换来 109 集（每集走 7.6 个源）。
    缓存已经知道哪个源有这部剧，却还按固定轮转顺序盲试 —— 明明第一个源就能命中。
    稳定排序（hot + cold）保证：① 命中率高的源先试；② 组内仍按 claimer 给的
    预算/轮转顺序，不打乱公平性；③ order_labels 被显式指定为空时不放行任何源。

    2026-12-02（E301）：判据从「搜索命中」升级为「上一次列集有没有集」。
    有列集记忆就只信它（0 集 → cold），没有才回落到搜索缓存。
    """
    if not series:
        return order
    hot, cold = [], []
    mem = _list_mem_for(series)           # 一次查全这部剧的列集记忆
    for st in order:
        label = getattr(st, "label", "")
        if label in mem:
            (hot if mem[label] > 0 else cold).append(st)
        else:
            (hot if _cached_hit(label, series) else cold).append(st)
    return hot + cold


def _cap_dead(label, now):
    """这个源是否已被判定「列集能力不可用」。

    2026-11-28（E228）：**判据必须包含 parent_ok。**
    lite.cn2gias.uk 实测：`/Shows/{id}/Episodes` → 400，`/Items?SeriesId=` 忽略过滤
    返回全库 346375 条 —— 于是这里判「列集能力不可用」，把整个源从轮转里摘掉。
    但 ParentId 两级**能拿到集**（实测 14 季 / 每季 81 集，SeriesId 也正确）。
    旧判据只看了两种端点，把「最大库（28740 部）可用」误判成「不可用」：
    队列里 1050 条（35%）每 29 分钟空转一轮、0 次源请求、0 集产出。
    现在只有 ParentId 也失败（parent_ok=0）才算死。
    """
    cap = _cap_get(label, now)
    if not cap:
        return False
    if now - float(cap.get("ts") or 0) >= _DEAD_RETRY:
        # E595：判死过期 → 放回轮转试一次（成功会立刻把 parent_ok/series_ok 写正）
        return False
    return bool(cap.get("shows_bad") and cap.get("series_ok") == 0
                and int(cap.get("parent_ok") or 0) == -1)


def _ordered_sources(g, exclude=None, max_hosts=0, order_labels=None, host_pref=None,
                     series=""):
    """Return a bounded source order.

    ``order_labels`` is produced by the claimer's cross-process budget/rotation
    layer.  An explicit empty list means "no source is allowed", never "fall
    back to all sources".
    """
    exclude = set(exclude or ())
    _now = time.time()
    # E401：近期 90% 列集都是 0 集的源（emos 那类虚拟目录），排在队里只会
    # 白付请求 + 把「源没目录」写成「剧没集」。整轮摘掉，样本回正后自动回来。
    _unreliable = _empty_unreliable_labels(_now)
    order = [s for s in g.order()
             if s.label not in exclude
             and s.label not in _unreliable
             and not _cap_dead(s.label, _now)
             and (not host_pref or s.label.startswith(host_pref))]
    if order_labels is not None:
        rank = {label: i for i, label in enumerate(order_labels)}
        order = [s for s in order if s.label in rank]
        order.sort(key=lambda s: rank[s.label])
    order = _prefer_cached(order, series)
    # 2026-11-15（E132）：**max_hosts 不能在这里截断源列表。**
    #
    # 原来 `order = order[:max_hosts]` 把「最多试几个源」实现成了
    # 「只保留优先级最高的 N 个源」。实测 fill lane 因此**永久饿死**：
    # eligible 顺序是 nhk → 39.96 → ct.cdn → goemby → emby.bangumi.ca，
    # try_fill 传 max_hosts=2，于是只搜前两个；而真正出片的主力是
    # emby.bangumi.ca（排第 5），**从来轮不到**。
    # 症状：fill 队列 14 条、missing 79 集，全部 `no_valid_source`，
    # 近 3 小时产出从 45 集掉到 14 集。
    # 正确语义：max_hosts 限制的是「拿到几个源的候选」（见 resolve_candidates 的计数），
    # 而不是「允许看几个源」。顺序照旧保留，供上游按优先级试。
    # 2026-12-08：按源站效能加权排序（成功率 70% + 码率 30%），并留 0.15 随机探索，
    # 避免低权重源再也拿不到样本、权重被永久冻死。
    try:
        import random as _rnd
        import source_stats as _SS
        _w = _SS.weights()
        if _w and len(order) > 1:
            order.sort(key=lambda s: -(_w.get(s.label, 0.5) + _rnd.uniform(0, 0.15)))
    except Exception:
        pass
    # 2026-12-09（用户：每个源特点不同，不能一刀切）：按 source_policy 的 tier 分主次。
    # 车道过滤不放这里 —— 这个函数不知道车道；由调用方用 order_labels 传进来。
    try:
        import source_policy as _SP2
        import source_stats as _SS3
        _tw = _SS3.weights()
        order.sort(key=lambda s: (_SP2.tier_rank(s.label),
                                  -(_tw.get(s.label, 0.5))))
    except Exception:
        pass
    return order


def best_ms(episode):
    """从一个 episode 的多个 MediaSource 里挑码率最高的那个（2026-12-10）。

    lite.cn2gias.uk 等源同一集暴露多个版本（喜羊羊 E56：v0 1.21Mbps/137MB、
    v1 2.63Mbps/286MB）。旧代码 `(episode['MediaSources'] or [{}])[0]` 恒取第一个，
    恰好是低码率版 → 判 below_admit_line、还按低画质入库。用户指出后改为
    按码率挑最高的版本，且评分/拼直链/续传都用它，保证决策一致。
    码率优先用 MS.Bitrate，缺失则用 Size/RunTimeTicks 估算。
    """
    mss = episode.get("MediaSources") or [{}]
    if len(mss) == 1:
        return mss[0]

    def _rate(ms):
        br = int(ms.get("Bitrate") or 0)
        if br:
            return br
        sz = int(ms.get("Size") or 0)
        ticks = int(ms.get("RunTimeTicks") or 0)
        return int(sz * 8 / (ticks / 1e7)) if (sz and ticks) else 0

    def _tier_ok(ms):
        """这个版本的**档位**是否达到该档地板（2160p≥3.0 / 1080p≥1.5 / 720p≥0.6）。

        2026-12-13 用户口径：「每个源可能存在多版本，记得考虑」+「画质要高」。
        纯按码率挑会把 2160p 丢掉（源里常有 2160p 6Mbps + 1080p 8Mbps 并存的集，
        按码率会选 1080p，等于白不要 4K 版）；纯按档位挑又会把
        「标 2160p 实际 1.5Mbps 的假 4K」当最优，被质量闸一票否决后整集没候选。
        所以判定顺序是：**先看档位是否达标 → 再看档位高低 → 最后看码率**。
        假 4K 档位不达标，自然让位给达标的 1080p。
        """
        try:
            v = next((s for s in (ms.get("MediaStreams") or [])
                      if s.get("Type") == "Video"), {})
            h = int(v.get("Height") or 0)
            w = int(v.get("Width") or 0)
            mb = _rate(ms) / 1e6 if ms.get("Bitrate") else (
                (int(ms.get("Size") or 0) * 8 / (int(ms.get("RunTimeTicks") or 1) / 1e7) / 1e6)
                if ms.get("Size") and ms.get("RunTimeTicks") else 0.0)
            if h >= 1800 or w >= 3000:
                floor, rank = 3.0, 4
            elif h >= 1000 or w >= 1800:
                floor, rank = 1.5, 3
            elif h >= 700:
                floor, rank = 0.6, 2
            else:
                floor, rank = 0.15, 1
            return (1 if mb >= floor else 0), rank
        except Exception:                                      # noqa: BLE001
            return 0, 0

    return max(mss, key=lambda ms: _tier_ok(ms) + (_rate(ms),))


def quality_of(episode):
    """Return real stream quality, not the release name.

    Source Emby exposes MediaStreams only when Fields=MediaSources is requested.
    Highest-bitrate MediaSource is authoritative; filename is only a last resort.
    """
    ms = best_ms(episode)
    streams = ms.get("MediaStreams") or []
    video = next((s for s in streams if s.get("Type") == "Video"), {})
    width = int(video.get("Width") or 0)
    height = int(video.get("Height") or 0)
    size = int(ms.get("Size") or episode.get("Size") or 0)
    # 2026-11-20 根因修复：Emby 的 RunTimeTicks 是 **100ns 单位**（1e7/秒），
    # 不是秒。以前把原始 ticks 直接写进 quality["runtime"]，下游
    # quality_gate.candidate_verdict 把它当秒算码率 →
    # 3.4GB 的 2160p 单集算出 0.00 Mbps → 判 fake_4k 一票否决。
    # 实测今日 1792 条候选被误杀（全部 dur=ticks、mbps=0.0），
    # 单集请求数从 3.14 涨到 20.07，源日配额 06:40 就烧光。
    # 这里统一换成秒，并保留 runtime_ticks 供需要原始单位的调用方使用。
    runtime_ticks = int(episode.get("RunTimeTicks") or ms.get("RunTimeTicks") or 0)
    runtime = int(round(runtime_ticks / 10000000.0)) if runtime_ticks else 0
    bitrate = int(video.get("BitRate") or ms.get("Bitrate") or 0)
    if not bitrate and size and runtime_ticks:
        bitrate = int(size * 8 / (runtime_ticks / 10000000.0))
    name = "%s %s" % (episode.get("Name") or "", ms.get("Path") or ms.get("Name") or "")
    # E548/E555：这里曾是第八份手抄表（1440p `h>=1400 or w>=2400`）。库存表的
    # 档位必须与收尾/审计/命名同一把尺子，否则「有药/没药」和「名==实」各说各话。
    label, rank = "sd", 0
    if width or height:
        import quality_gate as QG
        label = QG.tier_canon(width, height)
        rank = QG.RANK[label]
    elif not width and not height:
        low = name.lower()
        if "2160p" in low or "4k" in low:
            label, rank = "2160p", 4
        elif "1080p" in low:
            label, rank = "1080p", 2
        elif "720p" in low:
            label, rank = "720p", 1
    codec = str(video.get("Codec") or "").lower()
    hdr = 1 if str(video.get("VideoRange") or "").upper() in ("HDR", "HDR10", "HLG") else 0
    codec_pref = 1 if (rank >= 4 and codec in ("hevc", "h265")) else (
        1 if (rank <= 2 and codec in ("h264", "avc")) else 0)
    return {
        "label": label, "rank": rank, "width": width, "height": height,
        "bitrate": bitrate, "codec": codec, "hdr": hdr,
        "size": size, "runtime": runtime, "runtime_ticks": runtime_ticks,
        "codec_pref": codec_pref,
        "score": (rank, bitrate, hdr, codec_pref),
    }


def title_variants(series):
    """片名尾部的 - / — / 全角括号等在源站很常见；只做保守归一化。"""
    s = (series or "").strip()
    normalized = re.sub(r"[\s\-—–－_]+", " ", s).strip()
    compact = re.sub(r"[\s\-—–－_]+", "", s)
    out = []
    for value in (
        s,
        s.strip(" -—–－_"),
        normalized,
        compact,
    ):
        if value and value not in out:
            out.append(value)
    return out[:5]


# 2026-12-12（用户口径「画质能选就选最好的，多版本可以共存」）：
# 同一个 IndexNumber 在源站可能有多条记录。emo 实测 198 组全是同集号不同标题
# （错号），bangumi 109 组是同标题多版本、其中 35 组第一条 720p、后面有 1080p。
# 旧逻辑 `e = hit[0]` 既会漏掉后面的高画质，也可能把错号集当成正片。
_TGDB_PATH = (os.environ.get("EMBYTG_TGDB")
              or os.path.join(os.path.dirname(os.path.abspath(__file__)), "tg.db"))
_CANON_TITLE_CACHE = {}
_CANON_CON = None


def _canonical_ep_title(tmdb, season, ep):
    """catalog_ep 里的 TMDB 规范集标题；查不到返回空串（调用方回退第一条）。"""
    try:
        tmdb, season, ep = int(tmdb or 0), int(season), int(ep)
    except Exception:                                      # noqa: BLE001
        return ""
    if tmdb <= 0:
        return ""
    key = (tmdb, season, ep)
    if key in _CANON_TITLE_CACHE:
        return _CANON_TITLE_CACHE[key]
    global _CANON_CON
    title = ""
    try:
        if _CANON_CON is None:
            _CANON_CON = sqlite3.connect(
                "file:%s?mode=ro" % _TGDB_PATH, uri=True, timeout=5)
        row = _CANON_CON.execute(
            "select name from catalog_ep where tmdb_id=? and season=? and ep=? limit 1",
            key).fetchone()
        if row and row[0]:
            title = str(row[0])
    except Exception:                                      # noqa: BLE001
        title = ""
    _CANON_TITLE_CACHE[key] = title
    return title


def _title_key(text):
    return re.sub(r"[…、；;]+", "", _norm_title(text))


def _title_sim(a, b):
    a, b = _title_key(a), _title_key(b)
    if not a or not b:
        return 0.0
    if a == b:
        return 1.0
    if a in b or b in a:
        return 0.95
    return difflib.SequenceMatcher(None, a, b).ratio()


def _best_episode_version(hit, tmdb=0, season=0, ep=0, label=""):
    """同集号多条：先按标题锁定正确那一集，再在同标题里选最高画质。

    标题以 catalog_ep 的 TMDB 规范标题为准；查不到时以第一条标题为参照。
    标题全部对不上时保留第一条（通常是正片），绝不拿错号集充高画质。
    设 EMBYTG_RESOLVE_BEST=0 可回退旧行为（hit[0]）。
    """
    if not hit:
        return None
    if len(hit) <= 1 or os.environ.get("EMBYTG_RESOLVE_BEST", "1") == "0":
        return hit[0]
    canon = _canonical_ep_title(tmdb, season, ep)
    ref = canon or str(hit[0].get("Name") or "")
    if not ref:
        return hit[0]
    scored = []
    for e in hit:
        q = quality_of(e)
        scored.append((_title_sim(ref, e.get("Name") or ""),
                       int(q.get("rank") or 0), int(q.get("bitrate") or 0),
                       int(q.get("size") or 0), q.get("label") or "?",
                       int(q.get("size") or 0), e))
    matched = [x for x in scored if x[0] >= 0.6]
    if not matched:
        # 2026-12-13 用户口径：「每个源可能存在多版本，记得考虑」。
        # 原来这里直接 `return hit[0]` —— 标题全对不上就取**列表第一条**，
        # 而源站的顺序跟画质无关（常见 1080p 排在 2160p 前面），
        # 等于白扔同源里更好的那份。改成：先取「相似度最高」的那一档
        # （仍不许拿低相似的杂项顶正片），再在档内按 档位→码率→体积 取最优。
        _top = max(x[0] for x in scored)
        matched = [x for x in scored if x[0] == _top]
    best = max(matched, key=lambda x: (x[1], x[2], x[3]))
    chosen = best[6]
    if chosen is not hit[0]:
        try:
            print("  ↻ %-20s S%dE%d 同集号 %d 条 -> %s %sMB" % (
                label, int(season), int(ep), len(hit), best[4],
                int(best[5] / 1e6)), file=sys.stderr)
        except Exception:                                  # noqa: BLE001
            pass
    return chosen


def _l2_conn():
    import sqlite3
    c = sqlite3.connect(_SEARCH_DB, timeout=8)
    try:
        c.execute("PRAGMA journal_mode=WAL")
        c.execute("CREATE TABLE IF NOT EXISTS search_cache("
                  "k TEXT PRIMARY KEY, ts REAL, hit INT, items TEXT)")
    except BaseException:
        # 探测失败（撞锁/只读/磁盘满）必须关掉再抛：缓存是热路径，
        # 每轮漏一个 fd 会随重试次数线性涨。
        c.close()
        raise
    return c


def _l2_get(k, now):
    """返回 (ts, items, is_hit) 或 None。任何异常都当作未命中（缓存不能成为故障源）。"""
    try:
        c = _l2_conn()
        try:
            row = c.execute("SELECT ts, hit, items FROM search_cache WHERE k=?",
                            (k,)).fetchone()
        finally:
            c.close()
        if not row:
            return None
        ts, hit, blob = row
        ttl = _SEARCH_TTL_HIT if hit else _SEARCH_TTL_MISS
        if now - float(ts) >= ttl:
            return None
        return (float(ts), json.loads(blob or "[]"), bool(hit))
    except Exception:                                       # noqa: BLE001
        return None


def _l2_put(k, rec):
    try:
        ts, items, hit = rec
        c = _l2_conn()
        try:
            c.execute("INSERT OR REPLACE INTO search_cache VALUES(?,?,?,?)",
                      (k, ts, 1 if hit else 0, json.dumps(items, ensure_ascii=False)))
            # 顺手清过期（每写一次顺手做，成本 O(1) 索引扫描）
            c.execute("DELETE FROM search_cache WHERE ts < ?",
                      (ts - max(_SEARCH_TTL_HIT, _SEARCH_TTL_MISS) * 2,))
            c.commit()
        finally:
            c.close()
    except Exception:                                       # noqa: BLE001
        pass


def search_series(g, st, series):
    """返回 Series 搜索结果；空结果只表示搜索没命中，不据此断言无此剧。

    ## 按 (源, 剧名) 缓存（2026-11-13，配额黑洞修复）

    实测今日 2308 次源站请求里 **1476 次是搜索（64%）**，而只出了 287 集 ——
    平均每集要搜 5.1 次。原因是 `resolve_all()` 对**每一集**都要把全部源搜一遍：
    一部 20 集的剧，同一部剧名会被重复搜 20 次 × 8 个源，每次还要试最多 5 个片名变体。

    但「这个源有没有这部剧、它的 Series Id 是多少」在几小时内是**稳定的**，
    完全没有必要每集都问一遍。所以按 `(源label, 归一化剧名)` 缓存：
      · 命中（找到了）：TTL 6 小时 —— Series Id 不会凭空变
      · 未命中（没这部剧）：TTL 45 分钟 —— 比命中短得多，因为源站可能刚补上；
        若用 6 小时会让新上架的剧被忽略半天，那是真的少出片。

    收益：搜索请求从「每集 × 每源 × 最多5变体」降到「每剧 × 每源 × 最多5变体」，
    一部 20 集的剧省下约 95% 的搜索请求。省下来的配额直接变成可扫的剧数。
    """
    key = (getattr(st, "label", "?"),
           re.sub(r"[\s\-—–－_]+", "", (series or "").strip().lower()))
    now = time.time()
    k = key[0] + "\x1f" + key[1]
    cached = _SEARCH_CACHE.get(key)
    if cached:
        ts, items, is_hit = cached
        if now - ts < (_SEARCH_TTL_HIT if is_hit else _SEARCH_TTL_MISS):
            return items

    # L2 磁盘缓存（跨进程）
    l2 = _l2_get(k, now)
    if l2 is not None:
        _SEARCH_CACHE[key] = l2
        return l2[1]

    prefix = SG.ITEMS_PREFIX.get(st.label, "")
    items = []
    for query in title_variants(series):
        d = g.get(st, prefix + "/Items?" + urllib.parse.urlencode(
            {"SearchTerm": query, "Recursive": "true",
             "IncludeItemTypes": "Series", "Limit": 3,
             "Fields": "ProviderIds,ProductionYear"}), search=True)
        if not isinstance(d, dict):
            # 2026-11-22：兜底。get() 现在把「200 非 JSON」当 SourceBadAnswer 抛出，
            # 正常走不到这里；但任何一个未来路径若再返回字符串，也绝不能让
            # AttributeError 冒到上层被当成「源站没这部剧」（那会落 6h 集级冷却）。
            raise SG.SourceBadAnswer("源 %s 搜索应答不是 JSON（%s）"
                                     % (st.label, str(d)[:40].replace("\n", " ")))
        got = d.get("Items") or []
        if got:
            items = got
            break
    rec = (now, items, bool(items))
    _SEARCH_CACHE[key] = rec
    _l2_put(k, rec)
    return items


def _idx_sid(tmdb, label, year=0):
    if not SI or not tmdb or not label:
        return ""
    try:
        return SI.sid_for(tmdb, label, year)
    except Exception:                                          # noqa: BLE001
        return ""


def _idx_prefer(order, tmdb):
    if not SI or not tmdb or not order:
        return order
    try:
        return SI.prefer(order, tmdb)
    except Exception:                                          # noqa: BLE001
        return order


def _idx_bad(tmdb, label):
    if not SI or not tmdb:
        return
    try:
        SI.mark_bad(tmdb, label)
    except Exception:                                          # noqa: BLE001
        pass


def _tmdb_by_title(series, year=0):
    """只有剧名时，从目录反查 tmdb（重名/重拍返回 0，调用方据此放弃否定判定）。"""
    if not SI:
        return 0
    try:
        v = SI.tmdb_for_name(series, year)
    except Exception:                                          # noqa: BLE001
        return 0
    return int(v) if str(v or "").isdigit() else 0


def _catalog_absent(tmdb, label, series):
    """目录**证明**这个源没有这部剧 → True（调用方可零请求跳过搜索）。

    判据全在 source_index.lacks()：目录整库列全 + 新鲜 + tmdb 覆盖够，
    且既没有这个 tmdb、也没有任何同名候选。任何一条不满足都返回 False
    （等于照旧去搜，宁可多一次请求也不误判）。
    """
    if not SI or not tmdb:
        return False
    try:
        return bool(SI.lacks(tmdb, label, title_variants(series)))
    except Exception:                                          # noqa: BLE001
        return False


def _source_season(g, st, series, season, tmdb=0, year=0, strict=False):
    """取一个源某一季的集：**优先 tmdb→sid 索直取，索引 sid 失效时同轮回落搜索**。

    返回 (eps, err, meta)：
      eps  列集结果（空列表 = 源答了「这一季没集」）；失败是 None
      err  "catalog_absent" / search_fail / series_search_empty / series_filtered
           / ep_list_fail
      meta {via, sid, name, year, provider_ids}

    为什么回落要在**同一轮**做：sid 过期（源站重建条目）时若直接 `continue`，
    这一轮就白丢一个源；下一轮又是 29 分钟后。同轮回落只多花一次搜索。

    2026-12-06：源目录（cache/source_catalog）已经整库列全时，**「这个源没有
    这部剧」就不需要再发一次搜索去确认**。今日实测 810 次搜索里 638 次
    （79%）是「搜一个目录里根本没有的源」——纯烧配额。判定见
    ``_catalog_absent``，任何不确定的情况都回落搜索。
    """
    label = getattr(st, "label", "")
    if not tmdb:
        tmdb = _tmdb_by_title(series, year)     # 只有剧名时也能判定，重名则放弃
    if tmdb and _catalog_absent(tmdb, label, series):
        if os.environ.get("EMBYTG_SOURCE_INDEX_VERBOSE"):
            print("  · %-24s 目录无此剧（tmdb=%s），跳过搜索" % (label, tmdb))
        return None, "catalog_absent", {"via": "catalog"}
    sid = _idx_sid(tmdb, label, year)
    q = urllib.parse.urlencode({"Season": season,
                                "Fields": "MediaSources,RunTimeTicks,ProviderIds"})
    if sid:
        try:
            eps = _ep_get(g, st, "/Shows/%s/Episodes?%s" % (sid, q)).get("Items", [])
            if os.environ.get("EMBYTG_SOURCE_INDEX_VERBOSE"):
                print("  · %-24s 索引直取 %s（免搜索）" % (label, sid))
            return eps, "", {"via": "index", "sid": sid, "name": series, "year": 0,
                             "provider_ids": {"Tmdb": str(tmdb)}}
        except Exception as e:                                 # noqa: BLE001
            _idx_bad(tmdb, label)      # 本进程内不再信这个 sid
            print("  ! %-24s 索引 sid %s 列集失败（%s），回落搜索"
                  % (label, sid, str(e)[:40]))
    try:
        items = search_series(g, st, series)
    except Exception as e:                                     # noqa: BLE001
        print("  × %-24s 搜索失败 %s" % (label, str(e)[:40]))
        return None, "search_fail", {}
    if not items:
        return None, "series_search_empty", {}
    if strict:
        target_norm = _norm_title(series)
        items.sort(key=lambda x: (
            0 if _norm_title(x.get("Name")) == target_norm else 1,
            abs(int(x.get("ProductionYear") or 0) - int(year or 0)) if year else 0,
            str(x.get("Id") or ""),
        ))
        # 2026-12-02（E299）：有证据表明是另一部剧就不算「源有这部剧」。
        items = [x for x in items if not _series_identity_conflict(x, year, tmdb)]
        if not items:
            return None, "series_filtered", {}
    chosen = items[0]
    sid = chosen["Id"]
    try:
        eps = _ep_get(g, st, "/Shows/%s/Episodes?%s" % (sid, q)).get("Items", [])
    except Exception:                                          # noqa: BLE001
        return None, "ep_list_fail", {}
    return eps, "", {"via": "search", "sid": sid,
                     "name": chosen.get("Name") or series,
                     "year": int(chosen.get("ProductionYear") or 0),
                     "provider_ids": chosen.get("ProviderIds") or {}}


def resolve_all(g, series, season, ep, host_pref=None, tmdb=0, year=0):
    """返回**所有**提供该集的源 [(st,item,size)]，按负载均衡顺序。
    改进#1（2026-11-10 自审）：原先只取第一个源，一旦该源直链 404 就整单失败；
    自动入库实测 6 次里 5 次是这种 404 → 改成"拿到候选列表，失败换下一个源"。

    2026-12-05：tmdb 已知时用 source_index 的 tmdb→sid 直取（跳过搜索请求）。
    """
    out = []
    order = [s for s in g.order() if (not host_pref or s.label.startswith(host_pref))]
    order = _prefer_cached(order, series)
    order = _idx_prefer(order, tmdb)
    for st in order:
        eps, _err, _meta = _source_season(g, st, series, season, tmdb=tmdb, year=year)
        if eps is None:
            continue
        _list_mem_put(st.label, series, len(eps))          # E301：记住这个源列不列得出集
        hit = [x for x in eps if x.get("IndexNumber") == ep]
        if not hit:
            continue
        e = _best_episode_version(hit, tmdb, season, ep, label=st.label)
        ms = (e.get("MediaSources") or [{}])[0]
        size = ms.get("Size") or 0
        print("  ✓ %-24s 命中 E%d  %s  %s" % (st.label, ep, human(size), e.get("Name")))
        out.append((st, e, size))
    return out


def resolve_candidates(g, series, season, ep, exclude=None, max_hosts=0, year=0,
                         order_labels=None, stats=None, skip_pairs=None, tmdb=0):
    """Return candidate episodes with real quality, capped by source count.

    This is for the upgrade/new lanes, which must compare quality.  Fill uses
    resolve(), preserving the project's "first valid source" rule.

    ``stats``（可选 dict）会被填上 ``sources`` / ``errors``：
    上层用它区分「所有源都搜过、确实没有这一集」与「所有源这一轮都失败/坏应答」。
    后者绝不能给整集落 6h 冷却 —— 那是把源站故障记成缺片。
    """
    order = _ordered_sources(g, exclude, max_hosts, order_labels, series=series)
    order = _idx_prefer(order, tmdb)
    out = []
    _hosts_with_hit = 0          # E132：真正「贡献了候选」的源数
    _errs = 0                    # 搜索/列集抛异常的源数（坏应答、超时、401…）
    # 2026-11-28（E234）：**「源说没有」和「这次没取到」必须分开。**
    # 实测 955 次 0 产出请求里，一部分是源真的没这一集（该冷 6h），
    # 另一部分是「列集成功了但候选被 size=0 过滤掉」（下一轮就能出片，
    # 冷 6h 等于白等半天）。加两个计数给上层判据。
    _listed = 0                  # 列集成功的源数（答过话）
    _empty = 0                   # 列集成功但这一集没命中的源数
    _parked = 0                  # E239：因 (剧, 源) 负缓存直接跳过的源数
    _idx_hits = 0                # 2026-12-05：索引直取（免搜索）的源数
    _cat_skip = 0                # 2026-12-06：目录已证没有此剧而零请求跳过的源数
    for st in order:
        # 2026-11-30（E239）：这个源对这一部剧已明确"没有集"（E233 停泊过），
        # 到期前不必再搜一次 —— 零请求跳过。
        if skip_pairs and tmdb and (str(tmdb), str(getattr(st, "label", ""))) in skip_pairs:
            _parked += 1
            continue
        # 2026-12-05：索引直取（tmdb 相等即同一部剧）→ 命中就不发搜索请求。
        eps, _why, _meta = _source_season(g, st, series, season, tmdb=tmdb,
                                          year=year, strict=True)
        if eps is None:
            if _why in ("search_fail", "ep_list_fail"):
                _errs += 1
            elif _why in ("series_filtered", "series_search_empty"):
                _empty += 1
            elif _why == "catalog_absent":
                # 目录已证这个源没有这部剧：算「源答了没有」（不是源故障），
                # 且不占请求。这样 listed/empty 的判据不会被它带偏。
                _empty += 1
                _cat_skip += 1
            continue
        if _meta.get("via") == "index":
            _idx_hits += 1
        sid = _meta.get("sid")
        provider = _meta.get("provider_ids") or {}
        src_name = _meta.get("name") or series
        src_year = int(_meta.get("year") or 0)
        _listed += 1
        _list_mem_put(st.label, series, len(eps))          # E301：列集结果记忆
        hit = [x for x in eps if x.get("IndexNumber") == ep]
        if not hit:
            _empty += 1
            continue
        e = _best_episode_version(hit, tmdb, season, ep, label=st.label)
        quality = quality_of(e)
        # 2026-11-15（E132b）：**size=0 的候选既不能用、也不该占源名额。**
        # 实测 ibukifuko.tech / xqd 的 Episodes 不带 MediaSources（返回空数组），
        # 于是 quality.size=0 —— 这种候选永远过不了 fill_target 的 min_bytes，
        # 却会被计入 max_hosts 的「已拿到几个源」，把真正的源挤掉。
        # 而 `_prefer_cached()` 会把「缓存里有结果」的源排到前面，
        # 恰好把这两个脏源顶到队首 → 连续两个 size=0 → 直接 break → 整条 lane 饿死。
        if int(quality.get("size") or 0) <= 0:
            continue
        out.append({
            "st": st, "episode": e, "size": int(quality["size"] or 0),
            "series_id": sid, "series_name": src_name,
            "year": src_year,
            "provider_ids": provider, "quality": quality,
        })
        _hosts_with_hit += 1
        if max_hosts and _hosts_with_hit >= int(max_hosts):
            break
        # 2026-12-09（用户：「资源多看几个，别第一个满足就不看其他源」）
        # 原来：拿到 rank>=4（**任何** 2160p）就 break —— 3.0Mbps 的 4K 会挡住后面
        # 11Mbps 的 4K，同为 4K 时码率/HDR 完全不比。以前还有 upgrade 车道兜第二次，
        # 现在洗版已关闭（入库一次到位），一次选差就是永久。
        # 现在：只有「达到标准档」才提前收工（2160p 11.6 / 1080p 4.5 / 720p 2.0 Mbps），
        # 没到标准档就继续问后面的源；源数量上限仍由 max_hosts 兜（配额护栏）。
        try:
            import best_pick as _BP
            _mb = float(quality.get("bitrate") or 0) / 1e6 or _BP.estimate_mbps(
                quality.get("size") or 0, quality.get("runtime") or 0)
            # 2026-12-13 用户口径：「我要一次性最好」。原来只要**达到标准档**
            # （2160p 11.6）就收工，于是第 7 个源那份 20Mbps 的永远轮不到。
            # 查询是毫秒级、下载是分钟级，不该在这里省。改成只有「远超标准档」
            # （默认 2 倍，EMBYTG_PICK_STD_BREAK_X 可调）才提前收工。
            try:
                _x = float(os.environ.get("EMBYTG_PICK_STD_BREAK_X", "2.0"))
            except (TypeError, ValueError):
                _x = 2.0
            if _mb >= _x * float(_BP.STD.get(_BP.tier_of(quality.get("label") or ""), 1e9)):
                break
        except Exception:                                      # noqa: BLE001
            if int(quality.get("rank") or 0) >= 4:             # 兜底：老行为
                break
    if stats is not None:
        try:
            stats["sources"] = len(order)
            stats["errors"] = _errs
            stats["listed"] = _listed
            stats["empty"] = _empty
            stats["parked_skip"] = _parked
            stats["index_hit"] = _idx_hits
            stats["catalog_skip"] = _cat_skip
        except Exception:                                      # noqa: BLE001
            pass
    return out


def resolve_series_season(g, series, season, exclude=None, max_hosts=0, year=0,
                           order_labels=None, tmdb=0):
    """Resolve a whole season once for the new-series lane.

    Returns source-series dicts with the episode list and real quality.  This
    avoids one search per episode when filling a newly discovered series.
    """
    order = _ordered_sources(g, exclude, max_hosts, order_labels, series=series)
    out = []
    for st in order:
        try:
            items = search_series(g, st, series)
        except Exception as e:                                     # noqa: BLE001
            print("  × %-24s 搜索失败 %s" % (st.label, str(e)[:40]))
            continue
        if not items:
            continue
        target_norm = _norm_title(series)
        items.sort(key=lambda x: (
            0 if _norm_title(x.get("Name")) == target_norm else 1,
            abs(int(x.get("ProductionYear") or 0) - int(year or 0)) if year else 0,
            str(x.get("Id") or ""),
        ))
        # 2026-12-02（E299）：有证据表明是另一部剧就不算「源有这个源有这集」。
        items = [x for x in items if not _series_identity_conflict(x, year, tmdb)]
        if not items:
            continue
        chosen = items[0]
        sid = chosen["Id"]
        try:
            q = urllib.parse.urlencode({
                "Season": season,
                "Fields": "MediaSources,RunTimeTicks,ProviderIds",
            })
            eps = _ep_get(g, st, "/Shows/%s/Episodes?%s" % (sid, q)).get("Items", [])
        except Exception:                                          # noqa: BLE001
            continue
        _list_mem_put(st.label, series, len(eps))          # E301：列集结果记忆
        rows = []
        for e in eps:
            ep = e.get("IndexNumber")
            if ep is None:
                continue
            rows.append({
                "ep": int(ep), "episode": e, "size": int(
                    ((e.get("MediaSources") or [{}])[0].get("Size") or 0)),
                "quality": quality_of(e),
            })
        if rows:
            out.append({
                "st": st, "series_id": sid,
                "series_name": chosen.get("Name") or series,
                "year": int(chosen.get("ProductionYear") or 0),
                "provider_ids": chosen.get("ProviderIds") or {},
                "episodes": sorted(rows, key=lambda x: x["ep"]),
            })
    return out


def resolve_series_all(g, series, exclude=None, max_hosts=0, year=0,
                       order_labels=None, hint=None, stats=None, tmdb=0):
    """Resolve all seasons of a new series in one Episodes request per source.

    Emby's ``/Shows/{id}/Episodes`` endpoint returns the show's episodes and
    each row carries ``ParentIndexNumber``.  This avoids one season request per
    season while keeping exactly the same Guard/UA/throttle rules as
    ``resolve_series_season``.

    ``stats``（可选 dict）区分「源成功列集但一部集都没有」与「这次没取到」：
    前者是**明确结论**（源站目录里的电影/未上映剧），后者才值得 30 分钟后重试。
    2026-11-29：new 队列 1017 条卡在 hint_fetch_failed 里 29 分钟一轮空转，
    全是因为这两种情况被写成同一个 reason。
    """
    if stats is not None:
        stats.setdefault("listed", 0)          # 成功列集的源数
        stats.setdefault("empty", 0)           # 列集成功但 0 集（明确没有）
    # 2026-11-14：队列条目带着 source_label + source_series_id（建队列时从源站目录就知道了）。
    # 原来这两个字段只用来分片；解析时丢掉 ID 去按剧名重搜，
    # 搜不到就被判 no_source_probe 冷藏 3 天。实测今日新停泊 255 部全是这个原因，
    # 而那些剧正是从那个源的目录里拿到的。
    # 现在：有 hint 就直接 GET /Shows/{id}/Episodes，省掉一次搜索。
    hint_label, hint_sid = (hint or (None, None))
    # 2026-12-07（E401）：**目录不可信的源，它的「0 集」不能当结论。**
    # 点名 = 只问那一个源（见下）；emos 那类虚拟目录 97% 回 0 集，于是整批
    # 队列条目被 E233 按「这部剧没有」停泊 6h→7d。这里把点名降级成普通候选，
    # 按剧名走多源：宁可多一次搜索，也别把一部别的源明明有的剧停一周。
    _unrel = _empty_unreliable_labels()
    if hint_label and hint_label in _unrel:
        if stats is not None:
            stats["hint_untrusted"] = 1
        hint_label, hint_sid = (None, None)
    # 2026-11-14：**先把可选源限制成点名源，再去排序**。
    # `_ordered_sources` 会先截断到 max_hosts 个源；如果点名源不在这 3 个里，
    # 后面再怎么"提到最前"也没用 —— 它根本不在列表里。
    # 结果就是去别家按剧名搜、搜不到 → hint_fetch_failed。
    # 实测：07:51 那轮 attempts=12，**12 次全是 hint_fetch_failed**。
    if hint_label and order_labels and hint_label in list(order_labels):
        order_labels = [hint_label]
    order = _ordered_sources(g, exclude, max_hosts, order_labels, series=series)
    if hint_label:
        order = sorted(order, key=lambda _s: 0 if _s.label == hint_label else 1)
        # 2026-11-14：**有点名 ID 就只试那一个源**。
        # 队列是从那个源的目录建的，它没有就是真没有；
        # 继续去别家按剧名搜既贵又不可靠（名字对不上），
        # 实测 new3 一轮 30 次尝试里 15 次走的就是这条贵路。
        # 失败后 30 分钟重试（hint_fetch_failed）比换源重搜更对。
        _hinted = [x for x in order if x.label == hint_label]
        if _hinted:
            order = _hinted
    out = []
    for st in order:
        chosen = None
        sid = str(hint_sid) if (hint_label and st.label == hint_label and hint_sid) else None
        if sid is None:
            try:
                items = search_series(g, st, series)
            except Exception as e:                                 # noqa: BLE001
                print("  × %-24s 搜索失败 %s" % (st.label, str(e)[:40]))
                continue
            if not items:
                continue
            target_norm = _norm_title(series)
            items.sort(key=lambda x: (
                0 if _norm_title(x.get("Name")) == target_norm else 1,
                abs(int(x.get("ProductionYear") or 0) - int(year or 0)) if year else 0,
                str(x.get("Id") or ""),
            ))
            # 2026-12-02（E299）：证据表明是另一部剧（年份/ProviderIds.Tmdb 冲突）
            # 就整源跳过，不要拿同名但不同剧的目录当这部来列集。
            items = [x for x in items if not _series_identity_conflict(x, year, tmdb)]
            if not items:
                continue
            chosen = items[0]
            sid = chosen["Id"]
        try:
            q = urllib.parse.urlencode({
                "Fields": "MediaSources,RunTimeTicks,ProviderIds",
                "Limit": "10000",
            })
            _resp = _ep_get(g, st, "/Shows/%s/Episodes?%s" % (sid, q))
            eps = _resp.get("Items", [])
        except Exception:                                          # noqa: BLE001
            continue
        # 只有「应答形状对得上」才算源站给了答复：既没有 Items 也没有
        # TotalRecordCount 的 200 是畸形应答，不能当「明确没有」处理。
        _shaped = isinstance(_resp, dict) and ("Items" in _resp or "TotalRecordCount" in _resp)
        if _shaped:
            _list_mem_put(st.label, series, len(eps))          # E301：列集结果记忆
        if stats is not None and _shaped:
            stats["listed"] += 1
        rows = []
        for e in eps:
            ep = e.get("IndexNumber")
            season = e.get("ParentIndexNumber")
            if ep is None or season is None:
                continue
            if int(season) <= 0 or int(ep) <= 0:
                continue
            rows.append({
                "season": int(season), "ep": int(ep), "episode": e,
                "size": int(((e.get("MediaSources") or [{}])[0].get("Size") or 0)),
                "quality": quality_of(e),
            })
        if rows:
            out.append({
                "st": st, "series_id": sid,
                # hint 路径没有搜索结果，直接用队列条目自带的剧名/年份。
                # （2026-11-14：第一版，没定义 chosen 就引用，NameError。）
                "series_name": (chosen.get("Name") if chosen else None) or series,
                "year": int((chosen.get("ProductionYear") if chosen else 0) or year or 0),
                "provider_ids": (chosen.get("ProviderIds") if chosen else None) or {},
                "episodes": sorted(rows, key=lambda x: (x["season"], x["ep"])),
            })
            # 2026-11-14：这个源已经有 2160p，就不必再问下一个源。
            # 和 resolve_candidates 同一个理由：rank=4 是画质上限，继续列集只是烧配额。
            # 实测每个决策走 3 个源、每次响应 100-300 KB，列集占请求量的 40%。
            if any(int((r.get("quality") or {}).get("rank") or 0) >= 4 for r in rows):
                break
        elif stats is not None and _shaped:
            # 成功列集（200 + 解析得到 0 集）——这是源的明确答复，不是「这次没取到」。
            # E401：但「明确答复」只对**目录可信**的源成立；目录不可信的源回 0 集
            # 是常态（emos 97%），按集结论停泊就是拿源的病当剧的判决。
            if st.label in _unrel:
                stats["empty_unreliable"] = int(stats.get("empty_unreliable") or 0) + 1
            else:
                stats["empty"] += 1
    return out


def resolve(g, series, season, ep, host_pref=None, exclude=None, notes=None,
            order_labels=None, tmdb=0, year=0):
    """兼容旧调用：只返回第一个候选。

    notes：可选列表，逐源记录未命中原因
    （series_missing / ep_missing / ep_list_fail / search_fail）。
    调用方据此区分「所有源都没有这部剧」与「有剧但缺这一集」——
    前者是系列级问题，逐集重试纯属浪费（11-10 实测 24 集连撞同一堵墙）。

    2026-12-05：tmdb 已知时索引直取（tmdb→源 sid），跳过搜索请求。
    """
    order = _ordered_sources(g, exclude, 0, order_labels, host_pref, series=series)
    order = _idx_prefer(order, tmdb)
    for st in order:
        eps, _why, _meta = _source_season(g, st, series, season, tmdb=tmdb, year=year)
        if eps is None:
            if notes is not None:
                notes.append((st.label, _why or "search_fail"))
            if _why == "series_search_empty":
                print("  - %-24s 搜索无命中（未判定无此剧；可能是别名/类型/权限）" % st.label)
            continue
        hit = [x for x in eps if x.get("IndexNumber") == ep]
        if not hit:
            print("  - %-24s 该季 %d 集，无 E%d" % (st.label, len(eps), ep))
            if notes is not None:
                notes.append((st.label, "ep_missing"))
            continue
        e = _best_episode_version(hit, tmdb, season, ep, label=st.label)
        ms = (e.get("MediaSources") or [{}])[0]
        size = ms.get("Size") or 0
        print("  ✓ %-24s 命中 E%d  %s  %s" % (st.label, ep, human(size), e.get("Name")))
        return st, e, size
    return None, None, 0


def no_source_verdict(notes):
    """resolve 全部未命中时，判断是「整部剧都不在源上」还是「源有剧但缺这一集」。

    搜索空结果不是「无此剧」的**强**证据：源站可能使用别名、类型不同或
    当前 token 看不到条目。但它是**可用**证据 —— 只要多个源同时搜不到、
    且没有任何一个源见过这部剧（没有 ep_missing / ep_list_fail），
    就可以按系列级处理。

    ## 为什么必须把 series_search_empty 算进来（2026-11-15 根因）

    旧判据只认 `series_absent_confirmed`，而这个 key **全仓库从来没有被写入过**
    （`resolve()` 里搜索空结果记的是 `series_search_empty`）。于是 `absent` 恒为 0，
    函数恒返回 `no_source_episode`，返回码 6 / `no_source_series` 那条分支是死代码。
    实测后果：`.autoingest_failed.json` 里 4 部剧 40 集（射雕/山神/尚公主/当星光坠入花海）
    明明多个源都「无此剧」，却按集级判 7 天冷却；7 天到期后再逐集撞墙，
    每轮继续消耗源配额 —— 正是「重复扫描烧配额」的老问题换了个壳。

    判据同时要求「无任何源见过此剧」：只要有一个源返回了 ep_missing / ep_list_fail，
    说明剧在源上、只是缺集 → 必须留在集级（30 天集级记忆 + 继续等新集）。
    """
    absent = sum(1 for _, k in notes
                 if k in ("series_absent_confirmed", "series_search_empty"))
    present = sum(1 for _, k in notes if k in ("ep_missing", "ep_list_fail", "search_fail"))
    if absent >= 2 and present == 0:
        return "no_source_series"
    return "no_source_episode"


def pull(g, st, item, out, limit_mbps):
    # 2026-12-10：多版本源选码率最高的版本，续传判据 Size 与评分/直链一致
    ms = best_ms(item)
    total = ms.get("Size") or 0
    url = "%s/Videos/%s/stream?Static=true&api_key=%s" % (st.host, item["Id"], st.token)
    have = os.path.getsize(out + ".part") if os.path.exists(out + ".part") else 0
    if total and have >= total:
        print("  已有完整文件，跳过下载")
        return True
    for attempt in range(1, 4):
        try:
            headers = {"User-Agent": st.ua}
            if have:
                headers["Range"] = "bytes=%d-" % have
            req = urllib.request.Request(url, headers=headers)
            t0 = time.time()
            done = have
            with urllib.request.urlopen(req, timeout=120, context=SG._ctx) as r, open(out + ".part", "ab") as f:
                while True:
                    b = r.read(CHUNK)
                    if not b:
                        break
                    f.write(b)
                    done += len(b)
                    if limit_mbps:
                        expect = len(b) / (limit_mbps * 1024 * 1024)
                        spent = time.time() - t0
                        if spent < expect:
                            time.sleep(expect - spent)
                    if int(time.time() - t0) % 15 < 1:
                        pct = (done / total * 100) if total else 0
                        print("    %.1f%%  %s / %s  %.1f MB/s" % (pct, human(done), human(total),
                                                                  (done - have) / 1e6 / max(time.time() - t0, .1)),
                              flush=True)
            got = os.path.getsize(out + ".part")
            if total and got < total:
                # 2026-11-13 修：日志原来打 `human(got)/human(total)`，两个数四舍五入后
                # 完全一样（"5.35 GB / 5.35 GB"），根本看不出差多少。改成打**精确差值**。
                # 这个 bug 的真相就是差值小到看不见：源的 MediaSources.Size 比实际流大
                # 约 5 MB，于是 got 永远差一截，而下一轮 Range 从 got 开始必然 416。
                print("  ! 未完成 %s / %s（差 %s），重试 %d"
                      % (human(got), human(total), human(max(1, total - got)), attempt))
                have = got
                time.sleep(5)
                continue
            os.replace(out + ".part", out)
            print("  ✓ 下载完成 %s（%.0fs）" % (human(got), time.time() - t0))
            return True
        except Exception as e:                                     # noqa: BLE001
            code = getattr(e, "code", 0)
            if code == 416:
                # 2026-11-13 修：416 = "你请求的 offset 已在 EOF 之后" = **服务器那边我们
                # 已经拿全了**。这跟 `total`（源声明的 Size）没有关系——源经常虚报大小。
                # 旧代码要求 `got >= total` 才收尾，于是"源虚报 5MB"就变成永远失败：
                # 5.35GB 白下、重试 3 次全 416、最后判"下载失败"，还占掉源配额。
                # 实测案例：pull_e3.log（5.35GB 卡 91.9%）、pull_e8.log（10.44GB 卡 96.7%）。
                got = os.path.getsize(out + ".part") if os.path.exists(out + ".part") else 0
                if got > 0:
                    os.replace(out + ".part", out)
                    print("  ✓ 下载完成（416 收尾，源声明 %s / 实得 %s）"
                          % (human(total or 0), human(got)))
                    return True
            print("  × 第 %d 次失败：%s" % (attempt, str(e)[:60]))
            have = os.path.getsize(out + ".part") if os.path.exists(out + ".part") else 0
            time.sleep(5)
    return False


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--series", required=True)
    ap.add_argument("--season", type=int, default=1)
    ap.add_argument("--ep", type=int, required=True)
    ap.add_argument("--host", help="源标签前缀，如 goemby / aaa.yusen6")
    ap.add_argument("--out", help="输出文件路径（默认 /opt/embytg/tmp/<剧>-SxxExx.mkv）")
    ap.add_argument("--install", help="下载后替换到这个库内路径（旧文件移到 _trash_<ts>/）")
    ap.add_argument("--limit-mbps", type=float, default=0.0,
                    help="0=不限速（默认）；>0 时按 MB/s 限速")
    ap.add_argument("--apply", action="store_true",
                    help="真正下载；不加 --apply 就是干跑（--dry 为兼容别名）")
    ap.add_argument("--dry", action="store_true", help="干跑（等同不加 --apply）")
    a = ap.parse_args()

    os.makedirs(TMP, exist_ok=True)
    g = SG.Guard()
    print("== 解析源 ==")
    notes = []
    # 命中即止：先找第一个可用源；只有下载失败才排除它再找下一个。
    # 不能像旧版 resolve_all 那样为了拿候选列表把 8 个源全部搜一遍。
    st, item, size = resolve(g, a.series, a.season, a.ep, a.host, notes=notes)
    if not st:
        # 区分两种「没源」：整部剧都不在任何源（系列级，逐集重试无意义）
        # vs 源有这部剧但缺这一集（集级，30 天后再试）。
        verdict = no_source_verdict(notes)
        if verdict == "no_source_series":
            print("所有源都没有这部剧")
            print("RESULT=no_source_series")
            return 6
        print("没有源提供这一集")
        print("RESULT=no_source_episode")
        return 4
    if a.limit_mbps and a.limit_mbps > 0:
        limit_mbps = a.limit_mbps
    else:
        limit_mbps = 0

    # E397：判定口径 = 本机出口（budget_gate），台账只做展示。
    # 2026-12-12：预算快照必须另用变量 —— 旧代码 `g = Q.gate_snapshot()`
    # 把源 Guard 覆盖成 dict，后面 pull/resolve 重试和收尾 g.summary() 全都会炸。
    left = Q.left_gb()
    gate = Q.gate_snapshot()
    need = size / 1e9
    if gate is not None:
        print("\n== 预算（本机出口）==\n  今日 %.1f/%.0f GB  本月 %.1f/%.0f GB  剩 %.1f GB  本次需要 %.2f GB"
              % (gate["used_today_gb"], gate["daily_gb"], gate["used_month_gb"], gate["safety_gb"], left, need))
    else:
        print("\n== 预算（台账兜底）==\n  剩 %.1f GB  本次需要 %.2f GB" % (left, need))
    if size <= 0:
        print("  ⚠ 源未返回 Size，无法预检单文件上限；落地后按实际大小记账")
    if need > left:
        print("  ⛔ 超限，停止（换 1080p 或等次日）")
        print("RESULT=budget_blocked")
        return 3

    out = a.out or os.path.join(TMP, "%s-S%02dE%02d.mkv" % (a.series.replace("/", "-"), a.season, a.ep))
    print("  输出 %s" % out)
    if not a.apply:
        print("\n[干跑] 未下载。确认后加 --apply。")
        return 0

    ok = False
    excluded = set()
    for idx in range(3):
        if idx:
            st, item, size = resolve(g, a.series, a.season, a.ep, a.host, excluded)
            if not st:
                break
            print("  ↻ 换源重试：%s（%s）" % (st.label, human(size)))
            left2 = Q.left_gb()
            if size / 1e9 > left2:
                print("  ⛔ 换源后大小 %.2fGB 超过剩余 %.1fGB，停止" % (size / 1e9, left2))
                break
        if pull(g, st, item, out, limit_mbps):
            ok = True
            break
        if os.path.exists(out + ".part"):
            os.remove(out + ".part")     # 换源前清半截，避免下一个源 Range 越界
        excluded.add(st.label)
    if not ok:
        print("所有源都失败（直链不可用）")
        print("RESULT=direct_link_fail")
        return 5

    if a.install:
        ts = time.strftime("%Y%m%d_%H%M%S")
        trash = os.path.join("/opt/embytg/pipeline", "_trash_%s" % ts)
        os.makedirs(trash, exist_ok=True)
        if os.path.exists(a.install):
            old = os.path.join(trash, os.path.basename(a.install))
            os.rename(a.install, old)
            print("  旧文件 → %s" % old)
        os.makedirs(os.path.dirname(a.install), exist_ok=True)
        shutil.copyfile(out, a.install + ".part")
        os.replace(a.install + ".part", a.install)
        print("  ✓ 已装入 %s" % a.install)
        # 装在 teldrive 挂载内的文件会由 resource_state --scan 记账，
        # 再写 .ingest_manual.jsonl 会与 tg.db 重复计费（历史 15.657GB 重复已证实）。
        # 只有落到挂载外的临时/人工路径才写 manual 账。
        if not a.install.startswith("/opt/embytg/mnt/embytg/"):
            try:
                try:
                    real = os.path.getsize(a.install)
                except OSError:
                    real = 0
                gb_rec = round((real if real > 0 else size) / 1e9, 3)
                with open("/opt/embytg/pipeline/.ingest_manual.jsonl", "a", encoding="utf-8") as lf:
                    lf.write(json.dumps({"ts": time.strftime("%F %T"), "gb": gb_rec,
                                         "what": "%s S%02dE%02d" % (a.series, a.season, a.ep),
                                         "src": st.label}, ensure_ascii=False) + "\n")
            except Exception:                                      # noqa: BLE001
                pass
        else:
            print("  teldrive 内落地：由 resource_state 记账，跳过 manual 账本")
        os.remove(out)
        print("  临时文件已清理")
    print("\n%s" % g.summary())
    print("RESULT=ok")
    return 0


if __name__ == "__main__":
    if "--cache-stats" in sys.argv:
        st = cache_stats()
        hit = st.get("ep_hit", 0)
        miss = st.get("ep_miss", 0)
        tot = hit + miss
        print("列集缓存：命中 %d / 未命中 %d / 命中率 %.1f%%"
              % (hit, miss, (100.0 * hit / tot) if tot else 0.0))
        print("  活行数 %s / 负缓存行 %s / 写入错误 %s / 批量清理 %s"
              % (st.get("ep_rows", "?"), st.get("ep_err_rows", "?"),
                 sum(v for k, v in st.items() if k.startswith("ep_put_err:")),
                 st.get("ep_purge_bulk", 0)))
        caps = {k[4:]: v for k, v in st.items() if k.startswith("cap:")}
        if caps:
            print("  源能力记忆 %d 个：" % len(caps))
            for label in sorted(caps):
                print("    %-24s %s" % (label, caps[label]))
        for k in sorted(st):
            if not k.startswith("ep_") and not k.startswith("cap:") \
                    and k not in ("ep_rows", "ep_err_rows"):
                print("  %s: %d" % (k, st[k]))
        sys.exit(0)
    sys.exit(main())

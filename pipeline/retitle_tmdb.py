"""按给定 tmdb id 改名（纠正挂错的 id / 错的年份）。

用法：
  python3 retitle_tmdb.py --rel "<旧 rel>" --tmdb 816960 [--year 2021] [--apply]

做四件事：拿分片 → 备份 → 删旧行 → 用新名字重新登记 → 更新台账 + 补 NFO。
teldrive 禁止 SQL 改名（断挂载），所以必须删行重登，这是既有唯一路径。
"""
import argparse
import json
import os
import re
import sqlite3
import subprocess
import sys
import time

import tgstore
import identity_notes as IDN   # E656：「TMDB 无此片」唯一词表

HERE = "/opt/embytg/pipeline"
BK = os.path.join(HERE, "logs", "retitle_backup")
PSQL = ["docker", "exec", "-i", "teldrive-postgres", "psql", "-U", "teldrive", "-d", "teldrive", "-Atq", "-F", "\t"]
CH = 4413117262


def parse_parts(text):
    """psql 行（part_no/channel_id/message_id/plain_size/stored_size）→ 分片清单。

    2026-12-09（E446）：channel_id 必须逐条保留。旧码 SELECT 不含 channel_id，
    一律写主频道 CH —— 分片在 emby-2/emby-3 的文件改名后，teldrive 拿主频道号
    去取消息，读请求永久挂死（水星领航员 S01E05 实测）。
    """
    parts = []
    for line in (text or "").splitlines():
        if not line.strip():
            continue
        no, ch, mid, plain, stored = line.split("\t")
        parts.append({"part_no": int(no), "channel_id": int(ch),
                      "message_id": int(mid),
                      "plain_size": int(plain), "stored_size": int(stored)})
    return parts


def manifest_parts(parts):
    """分片清单 → pc_register manifest 的 parts（channel_id 原样带走）。"""
    return [{"part_no": p["part_no"], "channel_id": p["channel_id"],
             "message_id": p["message_id"], "plain_size": p["plain_size"],
             "stored_size": p["stored_size"]} for p in parts]


def update_ledger(c, rel, new_rel, tmdb=0, drop_id=False):
    """台账 rel 迁移：**只改调用方明确指定的列**，没指定的一律原样保留。

    2026-12-09（E435）：原来是 `set rel=?, tmdb=?, note=?` 无条件覆盖。
    relabel_quality 批处理只传 `--rel/--new-name`（不带 --tmdb），a.tmdb 默认 0，
    于是每改一条名就把该行 tmdb 清成 0、note 清成空串 —— 判重键正是 tmdb id
    （见 MISTAKES：判重不用文件名），清掉后到下一轮 rsscan 从目录名重算之前，
    同一部片会被当成「无 id」；identity_unknown 的标记也会被无声抹掉。
    """
    sets, vals = ["rel=?"], [new_rel]
    if drop_id:
        sets += ["tmdb=NULL", "note='%s'" % IDN.NO_TMDB_NOTE]
    elif tmdb:
        sets += ["tmdb=?", "note=''"]
        vals.append(tmdb)
    vals.append(rel)
    return c.execute("update resource_state set %s where rel=?" % ", ".join(sets),
                     tuple(vals)).rowcount


def _backfill_emby_item(new_rel, ids):
    """把送扫拿到的新条目 id 写回台账（emby_item/emby_at），返回命中行数。

    E548b（2026-12-13）：改名 = 删旧条目 + 建新条目，**id 必然变**。以前只做
    删/建不写回，台账就永远指着那个已被删除的 id；C1 只比 rel 集合，看不见
    id 漂移，于是一批「按 id 取条目」的调用方（PlaybackInfo / 海报 / 卡片）
    全部 404，症状看起来像「文件坏了」。只改这两列，不碰 rel/宽高（那是 step1 的活）。
    """
    ids = [str(x) for x in (ids or []) if x]
    if not ids or not new_rel:
        return 0
    n = _tg_write(lambda c: c.execute(
        "update resource_state set emby_item=?, emby_at=? where rel=?",
        (ids[-1], int(time.time()), new_rel)))
    if n:
        print("  台账：emby_item → %s" % ids[-1])
    else:
        print("  台账：emby_item 未命中（该 rel 不在 resource_state）：%s"
              % os.path.basename(new_rel)[:40])
    return n


def _tg_write(body):
    """tg.db 的每次写都走 tgstore._write_tx（BEGIN IMMEDIATE 排队 + 有界重试）。

    2026-12-09（E435）：relabel_quality 04:21/04:22 两轮各丢 1 条改名，日志只有
    `sqlite3.OperationalError: database is locked`。根因是本文件自己开一条
    DEFERRED 连接发裸 UPDATE：并发写者（reconcile / 4 条 lane / pc_register）
    提交后，升级写锁变成 SQLITE_BUSY_SNAPSHOT，busy_timeout 完全不生效
    （E237 同一类；台账重建 E417 就是改成走 tgstore._write_tx 才不丢轮）。
    """
    c = tgstore._get_conn()
    try:
        return tgstore._write_tx(c, body)
    except sqlite3.OperationalError as e:
        if not tgstore._is_locked(e):
            raise
        print("  ! tg.db 写锁等不到：%s；持有者 %s"
              % (str(e)[:60], ", ".join(tgstore.lock_holders()) or "未知"))
        raise


def psql(sql):
    return subprocess.run(PSQL + ["-c", sql], capture_output=True, text=True).stdout.strip()


def _active_folder_exists(name):
    """同名 active 目录是否已存在。查不到就当「存在」——宁可不动目录。"""
    try:
        return bool(psql("select id from files where status='active' and kind='folder' "
                         "and name='%s' limit 1" % name.replace("'", "''")))
    except Exception:                                            # noqa: BLE001
        return True


def _anchor_folder(rel, new_name, tmdb, drop_id, exists=None):
    """per-title 目录缺 `{tmdb=}` 时，把目录名补成与文件名同形。

    M_file_not_matching_folder 的根因（2026-12-10 实测 7 部）：retitle_tmdb 只给
    **文件**改名/换目录，父目录若是 `片名 (年)`（没有 tmdb 锚点），就永远差一个
    锚点 —— 每做一次认片改名就多一条命名违例。返回新目录 rel；不该动时返回 ""
    （调用方回落到原目录，行为不变）。

    只在 `Movies/` 下、父目录形如 `片名 (年)` 且无 `{tmdb=` 时动手：
      · TV 的 `Season 01` / 题材库根目录（扁平片）都不匹配，不碰；
      · `--drop-id`（内容与 TMDB 不符）不锚；
      · 目标目录已存在 active 行时不锚（绝不把两部片并进同一个 per-title 目录）。
    """
    if drop_id:
        return ""
    d, _, _ = rel.rpartition("/")
    if not d.startswith("Movies/"):
        return ""
    up, _, parent = d.rpartition("/")
    if "{tmdb=" in parent or not re.match(r"^.+ \(\d{4}\)$", parent):
        return ""
    m = re.search(r"\{tmdb=(\d+)\}", new_name)
    tid = int(tmdb or 0) or (int(m.group(1)) if m else 0)
    if not tid:
        return ""
    base = re.sub(r" - .+$", "", os.path.splitext(new_name)[0])
    if base == parent:
        return ""
    if (exists or _active_folder_exists)(base):
        return ""
    return up + "/" + base


def _migrate_state_key(old_name, new_name, tmdb=0, season=0, ep=0,
                       to_quality="", from_quality=""):
    """改名必须同步 dedupe 的 state_key。

    E437（2026-12-09）：relabel 批量改画质名只改了 teldrive + 台账，state_key 仍是
    `…|2160p`。判重键是 tmdb id + 画质（MISTAKES：判重不用文件名），于是
    `…|1080p` 查不到 → 下一轮 fill/upgrade 认为这集还没有 1080p，白下一份。

    **只能按 (tmdb, 季, 集) 定位**：分片 message_id 只在频道内唯一，不同剧会撞
    同一批 id（实测 14845 同时属于 耀眼 S01E15 / 1883 S01E05），按 id 匹配会改错
    别人的 key。tmdb + SxxExx 是全集内唯一的。
    """
    import autoingest
    old_q = from_quality or autoingest.qual_of(old_name)
    new_q = to_quality or autoingest.qual_of(new_name)
    if not old_q or not new_q or old_q == new_q:
        return []
    st = tgstore.load_state()
    # E440（2026-12-09）：season=0 是合法的 Season 00（总台/综艺特别篇），
    # 不能当「没解析到季」。旧判据 `tmdb and season and ep` 让 S00 走按文件名
    # 兜底，而 state_key 里登记的是不带标题的短名（全库 22303 条如此），
    # 与磁盘文件名不同 → 兜底永远匹配不上，每修一集特别篇就留一条幽灵档位键
    # （实测 心动的信号 S00E244/S00E251 两条 2160p 幽灵）。判重键是
    # tmdb + 季 + 集，只要 ep 解析到就走精确键。
    if tmdb and ep:
        cands = ["tv|id:%d|(%d, %d)|%s" % (int(tmdb), int(season), int(ep), old_q)]
    else:
        cands = [k for k, v in st["keys"].items()
                 if isinstance(v, dict) and v.get("name") == old_name and k.endswith("|" + old_q)]
    moved = []
    for k in cands:
        v = st["keys"].get(k)
        head, _, key_q = k.rpartition("|")
        if not isinstance(v, dict) or key_q != old_q:
            # 键尾档位必须与"算出来的旧档位"一致才动。不一致说明这条 key 的
            # 名字与键本身已经脱节（历史遗留），按名推算会写出畸形键 —— 跳过并报出来。
            continue
        if tmdb and int(v.get("mid") or 0) not in (0, int(tmdb)):
            continue
        nk = head + "|" + new_q
        if nk in st["keys"]:
            continue                      # 目标键已存在（多档位并存），不覆盖别人
        nv = dict(v, name=new_name)
        del st["keys"][k]
        st["keys"][nk] = nv
        moved.append((k, nk))
    if not moved:
        return []
    tgstore.save_state(st)
    c = tgstore._get_conn()
    for k, _nk in moved:
        tgstore._write_tx(c, lambda cc, k=k: cc.execute("delete from state_key where k=?", (k,)))
    return moved


def _tmdb_se(folder, name, tmdb_arg=0):
    """从目录 {tmdb=} + 文件名 SxxExx 里取定位键（state_key 迁移用）。"""
    t = int(tmdb_arg or 0)
    if not t:
        m = re.search(r"\{tmdb=(\d+)\}", folder or name or "")
        t = int(m.group(1)) if m else 0
    m = re.search(r"[Ss](\d{1,2})[Ee](\d{1,4})", name or "")
    return t, (int(m.group(1)) if m else 0), (int(m.group(2)) if m else 0)


def _lock_scan():
    """拿 `.resource_state.lock`（与 `resource_state.py --scan` 同一把）。

    E437（2026-12-09 08:57）：改名与整表重建并发时，改名的台账 UPDATE
    落在即将被 `_stage_swap` drop 掉的旧表上 → 改名成功、台账没跟上，
    reconcile 立刻报 ghost_ledger + unregistered。两边必须互斥。
    扫描通常 3~20 秒，阻塞等待是划算的。
    """
    import fcntl
    fd = os.open(os.path.join(HERE, ".resource_state.lock"), os.O_CREAT | os.O_RDWR, 0o644)
    fcntl.flock(fd, fcntl.LOCK_EX)
    return fd


def _unlock_scan(fd):
    import fcntl
    try:
        fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


def _bk_path():
    """改名备份的唯一文件路径（A14）。

    原来只到秒：`<YYYYMMDD-HHMMSS>.json`。同秒第二次改名直接覆盖第一份备份，
    改名日志就消失 —— integrity_contract 的「改名在途」判据正是拿这份日志
    覆盖「删旧行+重建」的空窗，少了日志就偶发假 FAIL。实测 2026-12-09 04 点
    一小时 392 次改名只剩 200 份备份（丢 192 条）。
    现在在秒级前缀后追加毫秒+pid，并用 O_EXCL 抢占文件名（同毫秒同进程再退避
    计数器），**前缀 15 字符仍是 `YYYYMMDD-HHMMSS`**，integrity_contract 的
    `fn[:15]` 解析不用改。
    """
    os.makedirs(BK, exist_ok=True)
    base = time.strftime("%Y%m%d-%H%M%S")
    stem = "%s-%03d-%d" % (base, int(time.time() * 1000) % 1000, os.getpid())
    for i in range(64):
        p = os.path.join(BK, stem + ("" if i == 0 else "-%d" % i) + ".json")
        try:
            fd = os.open(p, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
        except FileExistsError:
            continue
        os.close(fd)
        return p
    raise RuntimeError("retitle_backup 文件名 64 次抢占失败：%s" % stem)


def migrate_sidecars(old_rel, new_rel, tmdb, no_nfo=False, mnt="/opt/embytg/mnt/embytg",
                     fetch_movie=None, vfs_refresh=None, row_active=None, log=print):
    """改名后的侧车迁移（唯一实现，顺序是铁律）。

    2026-12-10（A6 新增 · 祖宗十九代）：原实现先 `os.replace(old.nfo, new.nfo)`，
    teldrive 把旧行置 trashed、新行不落地；紧接着 nfo_gen 的写入落在 VFS 还没看见的
    新名字上，静默失败 —— 盘上整晚没有 .nfo，A6 次日才报。正确顺序：

      1) **先按新名写出**（新建行最可靠，实测 03:28 一次成功）
      2) 回查「盘上存在 + teldrive 行 active」都成立
      3) 只有 2 成立才删旧名侧车（任何时刻至少一份 NFO 在）

    剧集侧车按字节复制，不能调 fetch_movie（电影解析器，M19）。
    """
    old_p = os.path.join(mnt, old_rel)
    new_p = os.path.join(mnt, new_rel)
    old_n = os.path.splitext(old_p)[0] + ".nfo"
    new_n = os.path.splitext(new_p)[0] + ".nfo"
    old_side = [p for p in (old_n, os.path.splitext(old_p)[0] + "-poster.jpg")
                if os.path.exists(p)]
    res = {"nfo": None, "ok": False}
    if no_nfo:
        return res
    is_ep = bool(re.search(r"S\d{1,2}E\d{1,3}", os.path.basename(new_rel)))

    if vfs_refresh is None:
        def _vfs(d):
            try:
                subprocess.run(["curl", "-sS", "-X", "POST", "http://127.0.0.1:5572/vfs/forget",
                                "-H", "Content-Type: application/json",
                                "-d", json.dumps({"dir": d})], capture_output=True, timeout=60)
                subprocess.run(["curl", "-sS", "-X", "POST", "http://127.0.0.1:5572/vfs/refresh",
                                "-H", "Content-Type: application/json",
                                "-d", json.dumps({"dir": d, "recursive": "true"})],
                               capture_output=True, timeout=120)
            except Exception:                                    # noqa: BLE001
                pass
        vfs_refresh = _vfs

    if row_active is None:
        def _row_active(name):
            """等行出现并激活（teldrive 经挂载登记是异步的）。"""
            for _try in range(6):
                time.sleep(1)
                try:
                    cur = psql("SET search_path TO teldrive,public; "
                               "SELECT status FROM files WHERE name='%s' ORDER BY created_at DESC LIMIT 1;"
                               % name.replace("'", "''")).strip()
                    if cur == "active":
                        return True
                    r = psql("SET search_path TO teldrive,public; "
                             "UPDATE files SET status='active', deleted_at=NULL, updated_at=now() "
                             "WHERE name='%s' AND status='trashed' RETURNING id;"
                             % name.replace("'", "''"))
                    if r.strip():
                        return True
                except Exception:                                # noqa: BLE001
                    pass
            return False
        row_active = _row_active

    def _write():
        if os.path.exists(new_n):
            return
        if is_ep:
            if os.path.exists(old_n):
                with open(old_n, "rb") as fi, open(new_n, "wb") as fo:
                    fo.write(fi.read())
                log("  侧车按新名复制 → %s" % os.path.basename(new_n))
        else:
            if fetch_movie is None:
                if HERE not in sys.path:
                    sys.path.insert(0, HERE)
                import nfo_gen as NG
                NG.fetch_movie({"id": tmdb, "media": new_p})
            else:
                fetch_movie(new_p)
            log("  侧车已重写")

    _write()
    ok = row_active(os.path.splitext(os.path.basename(new_rel))[0] + ".nfo")
    log("  侧车 status 已激活" if ok else "  ⚠ 侧车激活未成功（NFO 可能 trashed，需 clean_ghost 或手工）")

    for _try in range(3):
        if os.path.exists(new_n):
            break
        vfs_refresh(os.path.dirname(new_rel))
        time.sleep(2)
        try:
            _write()
        except Exception:                                        # noqa: BLE001
            pass

    if not os.path.exists(new_n):
        try:
            miss = os.path.join(HERE, "logs", "nfo_missing.jsonl")
            os.makedirs(os.path.dirname(miss), exist_ok=True)
            with open(miss, "a", encoding="utf-8") as f:
                f.write(json.dumps({"ts": int(time.time()), "rel": new_rel,
                                    "src": "retitle_tmdb"}, ensure_ascii=False) + "\n")
        except Exception:                                        # noqa: BLE001
            pass
        log("  ⚠ 新名 NFO 没落地（已记 logs/nfo_missing.jsonl）：%s" % os.path.basename(new_n))
        return res

    for p in old_side:
        try:
            os.remove(p)
            log("  旧侧车已删：%s" % os.path.basename(p))
        except Exception:                                        # noqa: BLE001
            pass
    res["nfo"], res["ok"] = new_n, True
    return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rel", required=True)
    ap.add_argument("--tmdb", type=int, default=0)
    ap.add_argument("--new-name", default="", help="直接给定完整新文件名（片名错时用）")
    ap.add_argument("--folder", default="", help="换目录（例如从 纪录片 挪到 惊悚片）")
    ap.add_argument("--drop-id", action="store_true",
                    help="去掉文件名里的 {tmdb=...}，用于「内容与任何 TMDB 条目都不符」的片子")
    ap.add_argument("--year", type=int, default=0)
    ap.add_argument("--no-nfo", action="store_true",
                    help="调用方自己写 NFO（电影→剧迁移时 tmdb id 是 TV 的，不能按 movie 拉）")
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args()

    old_name = a.rel.rsplit("/", 1)[-1]
    fid = psql("select id from files where status='active' and name='%s'" % old_name.replace("'", "''"))
    if not fid:
        print("  找不到文件 %s" % old_name)
        return 2
    parts = parse_parts(psql("select part_no, channel_id, message_id, plain_size, stored_size "
                             "from file_parts where file_id='%s' order by part_no" % fid))
    if not parts:
        print("  没有分片记录")
        return 3

    if a.new_name:
        new_name = a.new_name
    elif a.drop_id:
        new_name = re.sub(r"\s*\{tmdb=\d+\}", "", old_name)
    else:
        new_name = re.sub(r"\{tmdb=\d+\}", "{tmdb=%d}" % a.tmdb, old_name)
    if a.year:
        new_name = re.sub(r"\(\d{4}\)", "(%d)" % a.year, new_name, count=1)
    # 目录：显式 --folder 优先；否则 per-title 目录缺锚点时随文件名补齐（根因见 _anchor_folder）
    folder = a.folder or _anchor_folder(a.rel, new_name, a.tmdb, a.drop_id) \
        or a.rel.rsplit("/", 1)[0]
    if folder != a.rel.rsplit("/", 1)[0]:
        print("  目录：%s → %s" % (a.rel.rsplit("/", 1)[0], folder))
    if new_name == old_name and folder == a.rel.rsplit("/", 1)[0]:
        print("  名字和目录都没变化")
        return 0
    print("  %s\n   → %s" % (old_name, new_name))
    print("  分片 %d 个，共 %.2f GB" % (len(parts), sum(p["plain_size"] for p in parts) / 1e9))
    if not a.apply:
        print("  [dry] 未改动")
        return 0

    os.makedirs(BK, exist_ok=True)
    bf = _bk_path()
    json.dump({"old": old_name, "folder": folder, "parts": parts},
              open(bf, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print("  备份 → %s" % bf)

    # 2026-12-09（E437）：改名与台账重建（resource_state.py --scan）互斥。
    # 现场：08:57 三更雪 S01E23 改名成功，同时另一个 --scan 正在整表替换
    # （_stage_swap：旧表 DROP + 影子表 RENAME）。改名的台账 UPDATE 落在
    # 即将被 drop 的表上 → 台账仍是 2160p、teldrive 已是 1080p →
    # reconcile 立刻报 ghost_ledger + unregistered 各 1 条。
    # 锁是 scan 自己在用的那把（.resource_state.lock），谁先拿谁先做；
    # 扫描通常 3~20 秒，等一下远好过一次「改名成功台账没跟上」。
    lk = _lock_scan()
    try:
        psql("delete from file_parts where file_id='%s'" % fid)
        psql("delete from files where id='%s'" % fid)
        man = {"name": new_name, "src": "", "total_size": sum(p["plain_size"] for p in parts),
               "channel_id": CH, "chunk_bytes": 0, "mime_type": "video/mp4",
               "parts": manifest_parts(parts),
               "done": True}
        r = subprocess.run([sys.executable, os.path.join(HERE, "pc_register.py"), "--folders", folder],
                           input=json.dumps(man, ensure_ascii=False), capture_output=True, text=True)
        print("  登记：%s" % ("OK" if r.returncode == 0 else "rc=%d %s" % (r.returncode, (r.stdout or "")[-120:])))

        new_rel = folder + "/" + new_name
        # 实测值要在改名**之前**读（改完旧 rel 就没了）；改名不改内容，值必须随行迁移。
        # 2026-12-08：改名会把台账 width/height 丢成 0（非凡家庭 E06-E08 变 0x0）。
        # 2026-12-09（E437）：原实现是改完再按旧 rel 读 —— 读不到，等于从没生效过。
        _wh = None
        try:
            _c = sqlite3.connect("file:%s?mode=ro" % os.path.join(HERE, "tg.db"),
                                 uri=True, timeout=30)
            _wh = _c.execute("select width,height,dur_sec from resource_state where rel=?",
                             (a.rel,)).fetchone()
            _c.close()
        except Exception:                                    # noqa: BLE001
            _wh = None
        _n = _tg_write(lambda c: update_ledger(c, a.rel, new_rel, a.tmdb, a.drop_id))
        print("  台账：rel 更新 %d 行" % _n)
        if _wh and (_wh[0] or _wh[1]):
            _w, _h, _d = int(_wh[0] or 0), int(_wh[1] or 0), float(_wh[2] or 0)
            _tg_write(lambda c: c.execute(
                "update resource_state set width=?, height=?, dur_sec=? where rel=?",
                (_w, _h, _d, new_rel)))
            print("  实测分辨率随行迁移：%dx%d" % (_w, _h))
        if _n != 1:
            # 0 行：要么 rel 没命中（改名没落台账），要么重建已经把新 rel 写好
            # （扫描恰好先完成——这不算失败）。两种都要说清楚，不许静默。
            _c = sqlite3.connect("file:%s?mode=ro" % os.path.join(HERE, "tg.db"),
                                 uri=True, timeout=30)
            _has_new = _c.execute("select 1 from resource_state where rel=?", (new_rel,)).fetchone()
            _c.close()
            if _has_new:
                print("  台账：新 rel 已存在（扫描先落），本步无需再改")
            else:
                raise RuntimeError("台账没命中且新 rel 不存在：改名已落 teldrive 但台账没跟上")
        _mv = _migrate_state_key(old_name, new_name,
                                 *_tmdb_se(folder, old_name, a.tmdb))
        if _mv:
            print("  state_key：%s → %s" % (_mv[0][0], _mv[0][1]))
    finally:
        _unlock_scan(lk)

    # 实测分辨率已在上面的锁内随行迁移（必须先读写旧 rel，见 E437 注释）。

    # 侧车迁移：顺序铁律与回查见 migrate_sidecars 的 docstring（先写新名 → 回查 → 删旧名）
    try:
        migrate_sidecars(a.rel, new_rel, a.tmdb, no_nfo=a.no_nfo, log=print)
    except Exception as e:                                        # noqa: BLE001
        print("  侧车失败：%s" % str(e)[:60])
    # 2026-12-09（E437）：改名后旧路径的 Emby 条目必须删掉 —— 文件已不存在，
    # 留着就是 ghost_emby（用户点开转圈），C1 每轮报一次。新路径立刻 TargetedScan
    # 建条目（唯一出口），别等 embygap 30 分钟。
    #
    # 2026-12-09 10:45 巡检修根因：原来整段被 `if os.path.exists(new_rel)` 包着，
    # 而 rclone 的 VFS 目录缓存经常在改名后几秒~几分钟里还看不见新名字（写缓存上传中），
    # 于是「删旧条目 + 建新条目」被静默跳过 → 旧条目永久变幽灵。
    # 实测 relabel 存量期流入 ~10 条/分，reconcile 的清幽灵上限 60 条/15min（4/分）
    # 追不上，ghost_emby 10:12→10:45 从 158 涨到 244，daily_ops 4.68 直接红。
    # 判据改成：**删旧条目不依赖新路径可见**（旧文件在 teldrive 已不存在，
    # 按路径删只动索引行，不会级联删文件）；送扫失败只告警，留给 reconcile 补。
    try:
        import emby_scan as ES
        _hits = ES.delete_items_by_path([a.rel], dry=True)
        _nhit = len(_hits) if isinstance(_hits, list) else int(_hits or 0)
        if _nhit:
            ES.delete_items_by_path([a.rel])
            print("  删旧 Emby 条目 %d 条：%s" % (_nhit, os.path.basename(a.rel)[:40]))
        _r = ES.scan_paths([new_rel])
        if not int(_r.get("Created", 0)) and not int(_r.get("Refreshed", 0)):
            print("  送扫未建条目（VFS 可能还没看到新名）：PathNotFound %s"
                  % _r.get("PathNotFound"))
        else:
            print("  送扫 %s：Created %s / Refreshed %s"
                  % (os.path.basename(new_rel)[:40], _r.get("Created"), _r.get("Refreshed")))
            # 2026-12-13（E548b）：改名后 Emby 会给新条目 id，台账里的 emby_item 必须跟着换。
            # 以前这里只删旧条目 + 送扫，emby_item 留的是**已被删除**的旧 id ——
            # 任何按 id 取条目的调用方（PlaybackInfo / 海报 / 卡片）都会落到 404，
            # 而 C1 只比 rel 集合，看不见 id 漂移（实测存量 9 条：8 条历史 + 本轮 1 条）。
            _backfill_emby_item(new_rel, _r.get("ids") or [])
    except Exception as e:                                       # noqa: BLE001
        print("  改名后 Emby 同步失败：%s" % str(e)[:80])

    # 批量改名时不重启 teldrive（每条 30s 睡不起），由调用方统一刷 VFS
    if os.environ.get("RETITLE_KEEP_RUNNING") != "1":
        subprocess.run(["docker", "restart", "teldrive"], capture_output=True)
        time.sleep(30)
    import read_verify as RV
    print("  读回：%s" % (RV.verify(new_rel),))
    return 0


if __name__ == "__main__":
    sys.exit(main())

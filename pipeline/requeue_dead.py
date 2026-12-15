"""把「字节真没了、且没有源可转」的片子退回流水线重新获取。

为什么不是「删掉就算了」：删的是**库里的登记**，不是内容。
删完之后这集在流水线眼里就是「没落库」，等它自己的轮次会被重新下载入库。
所有被删的行先完整备份到 logs/dead_requeue_backup/<时间>.json，随时可还原。

安全闸
  1. 只有读回**真的失败**（fail_at>ok_at 且当前仍读不出来）才允许退回；
  2. 备份写入失败 → 中止，不删任何东西；
  3. 只动这一条 file/parts/ledger，不碰别的；
  4. Emby 的幽灵条目交给 emby_reconcile 按已有规则处理（它只删条目，不删字节）。

用法
  python3 requeue_dead.py --rel "TV/.../x.mp4" --dry
  python3 requeue_dead.py --rel "TV/.../x.mp4" --apply
  python3 requeue_dead.py --from read_verify --apply        # 批量：读回失败的全退回
"""
import argparse
import json
import os
import re
import sqlite3
import subprocess
import sys
import time
import lane_queue

HERE = "/opt/embytg/pipeline"
BK = os.path.join(HERE, "logs", "dead_requeue_backup")
PSQL = ["docker", "exec", "-i", "teldrive-postgres", "psql", "-U", "teldrive", "-d", "teldrive", "-Atq"]
FILL_QUEUE = os.path.join(HERE, ".gha_queue_fill.json")
AUTO_QUEUE = os.path.join(HERE, ".autoingest_queue.json")
FILL_CURSOR = os.path.join(HERE, ".gha_cursor_fill")
MNT = "/opt/embytg/mnt/embytg"


def psql(sql):
    return subprocess.run(PSQL + ["-c", sql], capture_output=True, text=True).stdout.strip()


def collect(rel):
    name = rel.rsplit("/", 1)[-1]
    fid = psql("select id from files where status='active' and name='%s'" % name)
    parts = psql("select part_no,channel_id,message_id,plain_size,stored_size "
                 "from file_parts where file_id='%s' order by part_no" % fid) if fid else ""
    con = sqlite3.connect(os.path.join(HERE, "tg.db"), timeout=30)
    led = con.execute("select rel,tmdb,size,note,landed_at from resource_state where rel=?",
                      (rel,)).fetchall()
    con.close()
    return {"rel": rel, "file_id": fid, "parts": parts, "ledger": led}


def readable(rel, timeout=45):
    """能不能读：用 _read_probe 子进程 + 硬超时（E303）。

    不直接调 read_verify.verify()：它按验收口径给 150s 复读预算，一条最坏 ~175s，
    批量退回 9 条就要 26 分钟，操作上只能挂后台。健康文件冷读实测 0–6s，
    45s 已经足够宽松；超时就当读不出，交给后面的消息级核对去区分「慢/没了」。
    """
    import subprocess
    p = os.path.join(HERE, "_read_probe.py")
    t0 = time.time()
    # 2026-12-03：subprocess.run(timeout=) 在 FUSE 层卡死时**不会返回** ——
    # 子进程进了 D 状态，SIGKILL 要等 IO 回来才生效，run() 就永远 wait 下去
    # （实测同一条剧连挂两轮，timer 直接被拖到超时）。改成自己起进程组、
    # 超时就 killpg 然后**不等它**，把卡死隔离在那个孤儿进程里。
    try:
        pr = subprocess.Popen([sys.executable, p, os.path.join(
            "/opt/embytg/mnt/embytg", rel), "65536"],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            start_new_session=True)
    except Exception as e:                                     # noqa: BLE001
        return False, "探针起不来：%s" % str(e)[:40], int((time.time() - t0) * 1000)
    try:
        _out, err = pr.communicate(timeout=timeout)
        return pr.returncode == 0, (err or "").strip()[:60], int((time.time() - t0) * 1000)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(os.getpgid(pr.pid), 9)
        except Exception:                                      # noqa: BLE001
            pass
        pr.stdout.close() if pr.stdout else None
        pr.stderr.close() if pr.stderr else None
        return False, "读超时 >%ds（探针已隔离）" % timeout, int((time.time() - t0) * 1000)


def _db():
    return os.path.join(HERE, "tg.db")


def _first_part_mid(name):
    out = psql("select fp.message_id from files f join file_parts fp on fp.file_id=f.id "
               "where f.name='%s' and f.status='active' order by fp.part_no limit 1"
               % name.replace("'", "''"))
    lines = [x.strip() for x in (out or "").splitlines() if x.strip()]
    return int(lines[0]) if lines and lines[0].isdigit() else 0


def msg_gone(rel):
    """字节是否已被平台删掉？返回证据串（可跳过 45s 读探针）或 None。

    2026-12-06（E375）：dead_msg_watch 每 15 分钟按消息 id 核对，判死时已经
    同时写了 msg_alive.dead_at / read_verify.err / 台账 bytes_lost。旧代码仍
    对每条再跑一次 45s 的 FUSE 读 —— 死文件的读必然卡满超时，7 条就是 5 分钟
    纯等待，然后被「退回率过高」闸门整体中止（12-03 起每晚如此，unit 天天红）。

    两条同时成立才算数：
      ① msg_alive.dead_at>0，且记录的 msg_id == teldrive 当前首分片 id
         （换片重传后 id 会变，旧判定不能再用）；
      ② read_verify.err 是「已删消息」而不是「读超时」（后者可能只是慢）。
    """
    name = rel.rsplit("/", 1)[-1]
    try:
        con = sqlite3.connect("file:%s?mode=ro" % _db(), uri=True, timeout=20)
        row = con.execute("select dead_at, msg_id from msg_alive "
                          "where name=? and dead_at>0", (name,)).fetchone()
        rv = con.execute("select err from read_verify where path=?", (rel,)).fetchone()
        con.close()
    except Exception:                                            # noqa: BLE001
        return None
    if not row or not rv or "已删消息" not in (rv[0] or ""):
        return None
    if _first_part_mid(name) != int(row[1] or 0):
        return None
    return "消息已删（%s 核对）" % time.strftime("%m-%d %H:%M", time.localtime(row[0]))


def fresh_ok(rel, window=900):
    """最近 window 秒内刚被验成「能读」的，不许当死片退回。

    2026-12-09（E447）：水星领航员 S01E05 的 channel_id 修复刚落地，20:09:42
    read_verify 复验 OK（ok_at 更新），但 requeue_dead 的候选清单是**起跑时**
    取的快照（fail_at>ok_at），45s 探针又撞上 teldrive 换映射的过渡窗口 →
    20:10:42 把一条健康文件连台账一起删了。选单到动手之间必须再看一眼
    read_verify：只要有人在这之后验过 OK，就跳过（下轮仍坏会再入选）。
    """
    try:
        con = sqlite3.connect("file:%s?mode=ro" % _db(), uri=True, timeout=20)
        row = con.execute("select ok_at, fail_at from read_verify where path=?",
                          (rel,)).fetchone()
        con.close()
    except Exception:                                            # noqa: BLE001
        return False
    if not row:
        return False
    ok_at, fail_at = int(row[0] or 0), int(row[1] or 0)
    return ok_at > fail_at and (time.time() - ok_at) < window


def mount_healthy(timeout=45):
    """拿一条**已知能读**的片子做正向对照，判断挂载/整盘是否正常。

    返回 True（对照可读）/ False（对照也读不出）/ None（没有可用对照）。
    健康文件冷读实测 0–6s，45s 足够；读不出说明是盘/挂载的问题，
    这时任何一条「读不出」都不能当成单片坏。
    """
    try:
        con = sqlite3.connect("file:%s?mode=ro" % _db(), uri=True, timeout=20)
        cands = [r[0] for r in con.execute(
            "select path from read_verify where ok_at>fail_at "
            "order by ok_at desc limit 5")]
        con.close()
    except Exception:                                            # noqa: BLE001
        return None
    for rel in cands:
        if not os.path.exists(os.path.join(MNT, rel)):
            continue
        ok, err, ms = readable(rel, timeout=timeout)
        name = rel.rsplit("/", 1)[-1][:36]
        if ok:
            print("    对照样本可读（%dms）：%s" % (ms, name))
            return True
        print("    对照样本读不出（%s）：%s" % (err[:26], name))
        return False
    return None


def verify_deleted(con, rels):
    """commit 之后再回读：返回仍然存在的 rel。

    2026-12-06（E375）：旧代码的「删完回读」写在事务**里面**，读的是自己的
    未提交视图 —— 永远看不到自己的删除被覆盖，也发现不了 rsscan 的整表重建
    （影子表换名）在 commit 之后把行写回来。实测 03:24 退回 7 条、03:25 五账
    仍报 ghost_ledger 7：台账行还在，fill 判重就会认为「已经有了」，这 7 集
    永远等不到重下。回读必须放在 commit 之后，而且发现残留要能自己再删一次。
    """
    return [r for r in rels
            if con.execute("select 1 from resource_state where rel=? limit 1",
                           (r,)).fetchone()]


def abort_reason(health, n_bad, n_all):
    """整盘故障判定。返回中止原因，或 None = 可以继续退回。

    2026-12-06（E375）：原来的「退回率 >60% 就中止」在候选只有几条、且这几条
    **真的都死了**时永远成立 —— 12-06 01:40 那轮 4/4 中止，6 条已确认
    bytes_lost 的片子从 12-03 起每晚卡在这里，unit 天天红。
    判「整盘读不出」要靠正向对照：对照样本读得出来 = 挂载好的，坏的就是这几条；
    只有对照也读不出才是盘的问题。没有对照样本时才退回比率闸门。
    """
    if health is False:
        return "对照样本也读不出 → 整盘疑似读不出，中止（先查 mount / rclone）"
    if health is None and n_bad > 3 and n_bad >= 0.6 * n_all:
        return ("无对照样本且退回率 %d/%d 过高 → 保守中止（先查 mount / rclone）"
                % (n_bad, n_all))
    return None


def purge_state_keys(con, rel):
    """删掉这一条在 state_key 里的去重键。

    2026-12-03：requeue 只删了 teldrive 行 + resource_state + read_verify，
    **没删 state_key**。而 fill 的判重锚点就是 state_key（tgpipe.dedupe），
    于是「退回重新下载」在流水线眼里仍是「已经有了」—— 这集永远不会回来，
    打印却是「完成」。

    两条判据，先严后宽：
      1. val 里的 name 与 rel 的文件名完全相同（未改名的条目）；
      2. key 是 tv|id:<tmdb>|(<s>, <e>)|<qual> 且 tmdb/季/集/画质与 rel 全部对上。
         入库后会按集标题改名（昨夜将至 S01E05 - 2160p.mp4 → … - 你嫂子…- 2160p.mp4），
         只比名字会漏掉所有「已改名」的条目 —— 实测就漏了。
    """
    name = rel.rsplit("/", 1)[-1]
    hits = set()
    for k, val in con.execute("select k, val from state_key where val like ?",
                              ("%\"name\": \"%" + name + "\"%",)):
        try:
            if (json.loads(val) or {}).get("name") == name:
                hits.add(k)
        except Exception:                                       # noqa: BLE001
            continue

    m = re.search(r"\{tmdb=(\d+)\}", rel)
    ep = re.search(r"[Ss](\d{1,2})[Ee](\d{1,4})", name)
    if m and ep:
        try:
            import autoingest as _AI
            qual = _AI.qual_of(name)
        except Exception:                                       # noqa: BLE001
            qual = ""
        if qual:
            want = "tv|id:%s|(%d, %d)|%s" % (m.group(1), int(ep.group(1)),
                                             int(ep.group(2)), qual)
            if con.execute("select 1 from state_key where k=?", (want,)).fetchone():
                hits.add(want)

    for k in hits:
        con.execute("delete from state_key where k=?", (k,))
    return len(hits)


def purge_emby(rel, force=False):
    """删掉这一条对应的 Emby Episode/Movie 条目（幽灵条目清理）。

    2026-12-03：返回流水线时字节和台账都删了，Emby 条目却要等重扫才消失 ——
    这段窗口里五账报 ghost_emby、完整性契约报「仅Emby 3」，每日收尾一直红。
    drop_old 洗版时踩过同一个洞（E246 前后修过），这里是第三次：**凡是删文件/
    删登记的地方，必须同一时刻把 Emby 条目收掉**。

    只删条目不动字节；路径在挂载上还存在就跳过（交给正常重扫，别误删）。

    2026-12-06（E375）：判据「挂载上还在不在」不可靠 —— rclone 是
    `--dir-cache-time 10m`，删掉 teldrive 行之后 10 分钟内，只要这一季目录
    被遍历过（Emby 扫描 / nfoheal / reconcile 都会遍历），`os.path.exists`
    仍会命中缓存里的旧条目并返回 True，这条闸门就会把幽灵条目放过去。
    实测死文件 stat 仍报原大小（7/7），存在性完全分不出「有字节」和「只是缓存」。
    force=True = 调用方已删掉登记，此时 Emby 条目按定义就是幽灵，不看缓存。
    """
    if not force and os.path.exists(os.path.join("/opt/embytg/mnt/embytg", rel)):
        print("    ! Emby 未清理（文件仍在挂载上）：%s" % rel.rsplit("/", 1)[-1][:40])
        return 0
    try:
        import urllib.parse as up
        import urllib.request as ur
        import embytg_conf as C
        b = (C.cfg("emby_url") or "http://127.0.0.1:8096").rstrip("/")
        tok = C.cfg("emby_api_key") or C.cfg("emby_token") or ""
        q = up.urlencode({"Recursive": "true", "IncludeItemTypes": "Episode,Movie",
                          "Fields": "Path", "Limit": "10",
                          "Path": "/mnt/embytg/" + rel.lstrip("/")})
        with ur.urlopen("%s/Items?%s&api_key=%s" % (b, q, tok), timeout=60) as f:
            hit = [i["Id"] for i in (json.loads(f.read()) or {}).get("Items") or []]
        n = 0
        for i in hit:
            try:
                ur.urlopen(ur.Request("%s/Items/%s?api_key=%s" % (b, i, tok),
                                      method="DELETE"), timeout=60).read()
                n += 1
            except Exception:                                  # noqa: BLE001
                pass
        return n
    except Exception as e:                                     # noqa: BLE001
        print("    ! Emby 清理跳过（%s）" % str(e)[:40])
        return 0


def requeue_into_fill(rel, name):
    """把退回的这一集立刻并回现役 fill 队列，而不是等下一次规划。

    2026-12-05（谜案拼图 S01E21）：台账删了、字节没了，但 fill 队列是
    build_fill_targets 定时重建的 —— 这中间最长一个周期（数小时）里这一集
    根本不在队列里，日志却打印「下次轮到该集时会重新下载」，用户看到的是
    「账清了、片没回来」。这里只把集号并进对应季的 missing（其余字段不动），
    下一次重建会按台账算出同样的结论，不会漂移。
    """
    m = re.search(r"\{tmdb=(\d+)\}", rel)
    ep = re.search(r"[Ss](\d{1,2})[Ee](\d{1,4})", name)
    if not (m and ep):
        return 0
    tmdb, season, num = int(m.group(1)), int(ep.group(1)), int(ep.group(2))
    parts = rel.split("/")
    with lane_queue.queue_lock():
        return _requeue_into_fill_locked(tmdb, season, num, parts, name)


def _requeue_into_fill_locked(tmdb, season, num, parts, name):
    n = 0
    for p in (FILL_QUEUE, AUTO_QUEUE):
        try:
            q = json.load(open(p, encoding="utf-8"))
            mode = os.stat(p).st_mode & 0o777
        except Exception:                                       # noqa: BLE001
            continue
        items = q.setdefault("items", [])
        hit = None
        for x in items:
            try:
                if int(x.get("tmdb") or 0) == tmdb and int(x.get("season") or 0) == season:
                    hit = x
                    break
            except Exception:                                   # noqa: BLE001
                continue
        if hit is None:
            d = parts[2] if len(parts) > 2 else name.split(" - ")[0]
            items.append({"lane": "fill", "tmdb": tmdb, "lib": parts[1] if len(parts) > 1 else "",
                          "dir": d, "series": d.split(" (")[0], "season": season,
                          "missing": [num], "total_missing": 1})
        else:
            try:
                hit["missing"] = sorted(set(int(e) for e in (hit.get("missing") or [])) | {num})
                hit["total_missing"] = max(int(hit.get("total_missing") or 0), len(hit["missing"]))
            except Exception:                                   # noqa: BLE001
                continue
            # 排到队头：fill 是游标扫描（max_attempts=8/轮），排在 300+ 位要等半天。
            items.remove(hit)
            items.insert(0, hit)
        if p == FILL_QUEUE:
            # 游标归零，下一轮领单就从队头这集开始（重复集有按集冷却，不会白扫）
            try:
                with open(FILL_CURSOR, "w", encoding="utf-8") as f:
                    f.write("0")
            except Exception:                                   # noqa: BLE001
                pass
        lane_queue.write_queue(p, q, mode)
        n += 1
    return n


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rel", action="append", default=[])
    ap.add_argument("--from", dest="src", default=None, choices=["read_verify"])
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--dry", action="store_true", help="只检查，不动")
    # 无人值守时限定单轮条数：每条最坏 45s 探针，不设上限会超过 timer 周期
    ap.add_argument("--max", type=int, default=0, help="单轮最多处理 N 条（0=不限）")
    a = ap.parse_args()

    rels = list(a.rel)
    if a.src == "read_verify":
        con = sqlite3.connect(os.path.join(HERE, "tg.db"), timeout=30)
        vid = ("(path like '%.mp4' or path like '%.mkv' or path like '%.ts' "
               "or path like '%.mov' or path like '%.m4v')")
        rels += [r[0] for r in con.execute(
            "select path from read_verify where fail_at>ok_at and " + vid)]
        con.close()
        rels = sorted(set(rels))

    if a.max and len(rels) > a.max:
        print("  待处理 %d 条，本轮按 --max 只取 %d 条" % (len(rels), a.max))
        rels = rels[:a.max]

    if not rels:
        print("  没有要退回的条目")
        return 0

    print("  待处理 %d 条" % len(rels))

    # 2026-12-06（E375）：盘级闸门先做。对照样本一次读（~50ms）就能证明挂载
    # 是好的，没必要先花 45s×N 去证明每条都读不出再中止（12-06 01:41 那轮
    # 01:41:19 起跑、01:44:20 才中止，全程只是在等死文件超时）。
    if not os.path.ismount(MNT):
        print("  挂载点不是 mount（%s），中止，不删任何东西" % MNT)
        return 3
    try:
        probe = os.path.join(MNT, ".embytg_alive_probe")
        open(probe, "w").close()
        os.unlink(probe)
    except Exception as e:                                     # noqa: BLE001
        print("  挂载点写不动（%s），中止，不删任何东西" % str(e)[:40])
        return 3
    health = mount_healthy()

    todo = []
    for rel in rels:
        name = rel.rsplit("/", 1)[-1]
        ev = msg_gone(rel)
        if ev:
            # 消息级已确认字节没了：不必再去 FUSE 上读一个注定读不出来的文件。
            print("    ✗ 确认读不出（%s）：%s" % (ev, name[:40]))
            todo.append((rel, collect(rel)))
            continue
        if fresh_ok(rel):
            # E447：选单快照之后刚被复验 OK 的，探针一次失败不足以判死。
            print("    ✓ 刚复验 OK，跳过：%s" % name[:40])
            continue
        ok, err, ms = readable(rel)
        if ok:
            print("    ✓ 现在能读，跳过：%s" % name[:40])
            continue
        print("    ✗ 确认读不出（%s）：%s" % (err[:26], name[:40]))
        todo.append((rel, collect(rel)))

    if not todo:
        print("  全部还能读，什么都没做")
        return 0

    why = abort_reason(health, len(todo), len(rels))
    if why:
        print("  " + why)
        return 3
    if not a.apply or a.dry:
        print("  [dry] 以上 %d 条会被退回（备份后删登记）" % len(todo))
        return 0

    os.makedirs(BK, exist_ok=True)
    path = os.path.join(BK, time.strftime("%Y%m%d-%H%M%S") + ".json")
    json.dump([t[1] for t in todo], open(path, "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    if not os.path.exists(path) or os.path.getsize(path) < 20:
        print("  备份没写成，中止（不删任何东西）")
        return 2
    print("  备份 → %s（%d 字节）" % (path, os.path.getsize(path)))

    con = sqlite3.connect(os.path.join(HERE, "tg.db"), timeout=30)
    _purged = 0
    for rel, info in todo:
        name = rel.rsplit("/", 1)[-1]
        if info["file_id"]:
            psql("delete from file_parts where file_id='%s'" % info["file_id"])
            psql("delete from files where id='%s'" % info["file_id"])
        n = con.execute("delete from resource_state where rel=?", (rel,)).rowcount
        nk = purge_state_keys(con, rel)
        # 2026-12-03（E314）：**删完必须回读确认。** 07:19 那次 requeue 打印「台账行 1」，
        # 五账却仍有 ghost_ledger 2 —— rel 的口径（容器/宿主/尾部空白）与实际行不完全相等时，
        # rowcount 会骗人（SQLite 只报「被 WHERE 匹配的行数」，而我们真正要的是「这一集没了」）。
        # 文件已确认读不出且已从挂载消失，按文件名后缀再删一次是对的，然后回读断言。
        if con.execute("select 1 from resource_state where rel=? limit 1", (rel,)).fetchone():
            _n2 = con.execute("delete from resource_state where rel like ?",
                              ("%/" + name,)).rowcount
            n = max(n, _n2)
        con.execute("delete from read_verify where path=?", (rel,))
        # 消息级判定随行一起作废：换片重传后文件名可能一模一样，留着旧的
        # dead_at 会让下一轮 msg_gone() 误判（msg_id 比对只是兜底）。
        con.execute("delete from msg_alive where name=?", (name,))
        # 登记已删 → 挂载上残留的只是 teldrive 目录缓存，条目就是幽灵
        _purged += purge_emby(rel, force=bool(n or info["file_id"]))
        _nf = requeue_into_fill(rel, name)
        print("  已退回：%s（台账行 %d，去重键 %d，fill 队列 %d 个文件）"
              % (name[:44], n, nk, _nf))
    con.commit()
    left = verify_deleted(con, [rel for rel, _ in todo])
    if left:
        for rel in left:
            con.execute("delete from resource_state where rel like ?",
                        ("%/" + rel.rsplit("/", 1)[-1],))
        con.commit()
        still = verify_deleted(con, left)
        print("  ! 回读发现 %d 条被并发写回，已再删；仍残留 %d 条"
              % (len(left), len(still)))
        if still:
            for rel in still:
                print("    ! 残留：%s" % rel.rsplit("/", 1)[-1][:60])
            con.close()
            return 4
    con.close()
    print("  Emby 幽灵条目删除：%d 条" % _purged)
    print("  完成。这 %d 条会在流水线下一次轮到该集时重新下载入库。" % len(todo))
    return 0


if __name__ == "__main__":
    sys.exit(main())

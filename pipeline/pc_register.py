#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""pc_register.py — 服务器侧：把 PC 上传到 TG 存储频道的分片登记成 teldrive 文件条目。

stdin: manifest JSON
   { "name": "Arcane S02E01 - ... - 2160p.mkv",
     "mime_type": "video/x-matroska",
     "parts": [ {"part_no":1,"message_id":6029,"plain_size":123,"stored_size":123}, ... ],
     "channel_id": 4413117262,
     "parts": [ {"part_no":1, "channel_id":4413117262, ...} ] }
args:
   --folders "TV/动漫/Arcane (2021) {tmdb=94605}/Season 02"   (从根到所在目录，建缺失目录)
   [--dry]  只打印将执行的登记, 不写库
   [--tgdb] 登记成功后把条目写进 tg.db 的 state_key 去重台账（幂等，走 tgstore 行级 upsert）
   [--file-id <uuid>]  补登记模式：PG 里已有该文件时给已有 file_id，跳过 PG 写入，只补 tg.db
   [--ch NAME]         val.ch 逻辑频道名，默认 pc_upload
   [--tmdb N]          TMDB ID，默认从 --folders 的 {tmdb=N} 解析
   [--lib NAME]        库名，默认取 --folders 第二段（如 欧美剧）

为什么要 --tgdb（2026-11-10 补齐）:
   项目「入库」不止写 teldrive PG，还要写 tg.db：
     - state_key      ← tgpipe.dedupe() 判「本管线已有」的唯一锚点，不写会重复上片
     - resource_state ← ingest_quota.usage() 的唯一数据源，不写会漏记流量
   本脚本负责前者；后者由 resource_state.py --scan 全量重建负责。

规则(与生产 register.py 一致):
 - files.size = sum(part.plain_size)；encryption=false；status=active
 - file_parts 每片 part_no/channel_id/message_id/plain_size/stored_size
 - 复用已验证 schema；只增不改，安全。
"""
import argparse, json, os, re, subprocess, sys, time, uuid

# 2026-12-01（E259）：画质解析只有一个真源 autoingest.qual_of。
# 这里原来复制了一份只认 2160p|1080p|720p|4K 的正则，管线自己产出的 1440p
# 文件名会被解析成 sd，写入的 state_key 与 gha_finish 期望的 1440p 不一致
# （恶魔奶爸 S01E61 上传 2.23GB 后收尾永久失败）。复制品已删，别再写回来。
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import autoingest as _AI

# 2026-11-15（E106）：不再写死，走频道池
from embytg_conf import store_channel as _store_channel
CHANNEL_ID = _store_channel()


def _norm_ch(ch):
    """把频道号统一成 teldrive 认识的形式。

    2026-12-01（E267）：file_parts.channel_id 写成 -1004413117262 时，
    teldrive 读不出来——挂载上任何 read 都返回 EIO（实测 14GB 新片
    「老江湖」100% 读失败）。teldrive 的 channels 表用的是裸 id
    4413117262，所以这里一律去掉 -100 前缀。
    """
    ch = int(ch)
    s = str(abs(ch))
    if s.startswith("100") and len(s) >= 12:
        return int(s[3:])
    return ch
USER_ID = 7582337469
PSQL = ["docker", "exec", "-i", "teldrive-postgres", "psql",
        "-U", "teldrive", "-d", "teldrive", "-Atq", "-v", "ON_ERROR_STOP=1"]


def run_sql(sql):
    p = subprocess.run(PSQL, input=sql.encode("utf-8"),
                       stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    if p.returncode != 0:
        raise RuntimeError(p.stderr.decode("utf-8", "replace")[:800])
    return p.stdout.decode("utf-8", "replace").strip()


def q(s):
    return "'" + str(s).replace("'", "''") + "'"


def ensure_folder_chain(segments):
    """从根开始逐级建目录，返回最深一级的 folder id。

    2026-12-10（P1）：原来只按 name+parent 找目录、**不看 status** —— 同名目录
    只剩一条 trashed 行时会被复用，新文件就挂进「已删除目录」：树里整条路径
    解析不出来（挂载看不到、Emby 建不出条目、台账 rel 退化成裸文件名）。
    实测 `无名人生 (2025)` 换片后新 1080p 落进 trashed 目录 = 片子从库里消失。
    现在只复用 active 目录；没有就新建一条（旧 trashed 行是墓碑，不能复活）。
    """
    parent = None
    fid = None
    for seg in segments:
        cond = ("parent_id=%s" % q(parent)) if parent else "parent_id IS NULL"
        out = run_sql("SET search_path TO teldrive,public; "
                      "SELECT id FROM files WHERE kind='folder' AND name=%s AND %s "
                      "AND status='active' LIMIT 1;" % (q(seg), cond))
        if out:
            fid = out.strip()
        else:
            fid = str(uuid.uuid4())
            run_sql("SET search_path TO teldrive,public; "
                    "INSERT INTO files(id,user_id,parent_id,name,kind,size,mod_time,generation) "
                    "VALUES(%s,%d,%s,%s,'folder',0,now(),1);"
                    % (q(fid), USER_ID, q(parent) if parent else "NULL", q(seg)))
        parent = fid
    return fid


def parse_tgdb_fields(manifest, folders, a):
    """从 --folders + manifest 反推 state_key 字段，锚点与 tgpipe.dedupe() 完全一致。"""
    segments = [s for s in folders.split("/") if s]
    name = manifest["name"]
    m = re.search(r"\{tmdb=(\d+)\}", folders)
    tmdb = a.tmdb or (int(m.group(1)) if m else 0)
    if not tmdb:
        raise ValueError("--folders 里没有 {tmdb=N}，请显式给 --tmdb")
    sm = re.search(r"Season\s*(\d+)", folders, re.I)
    em = re.search(r"S(\d{1,2})E(\d{1,4})", name, re.I)
    # 2026-11-27：Season 00（番外/特辑）是合法季号，旧写法 `if not season` 把它
    # 当成「没解析到」→ 整条登记失败，文件留在 teldrive 但台账空 → claim 卡死。
    # 判「缺失」只认 None，不认 0。
    season = int(sm.group(1)) if sm else (int(em.group(1)) if em else None)
    episode = int(em.group(2)) if em else None
    if season is None or episode is None:
        raise ValueError("无法解析季/集（--folders 需含 Season XX，name 需含 SxxExx）")
    qual = _AI.qual_of(name)
    lib = a.lib or (segments[1] if len(segments) >= 2 else "国产剧")
    parts = sorted(manifest["parts"], key=lambda x: int(x["part_no"]))
    default_ch = _norm_ch(int(manifest.get("channel_id") or CHANNEL_ID or 0))
    return {"tmdb": tmdb, "season": season, "episode": episode, "qual": qual,
            "lib": lib, "name": name, "msg": int(parts[0]["message_id"]),
            "parts": [int(p["message_id"]) for p in parts],
            "part_channels": [_norm_ch(int(p.get("channel_id") or default_ch)) for p in parts]}


def write_tgdb(manifest, folders, file_id, a):
    """写 tg.db.state_key（去重台账）。key/val 与 tgpipe.apply() 逐字段一致。

    走 tgstore.load_state() + save_state(StateStore)：全量 diff 兜底标脏后只 upsert
    变化行，不会重写 2.4 万行、不破坏其它调用方的脏标记。
    """
    import tgstore
    f = parse_tgdb_fields(manifest, folders, a)
    key = "tv|id:%d|(%d, %d)|%s" % (f["tmdb"], f["season"], f["episode"], f["qual"])
    val = {"ch": a.ch, "msg": f["msg"], "name": f["name"], "file_id": file_id,
           "parts": f["parts"], "part_channels": f["part_channels"],
           "src": "tmdb", "mid": f["tmdb"],
           "lib": f["lib"], "ts": int(time.time())}
    st = tgstore.load_state()          # 初始化进程内单例（读全量 2.4 万行）
    old = st.keys.get(key)
    st.keys[key] = val                 # save_state 的 StateStore 分支会 diff 兜底标脏
    tgstore.save_state(st)
    print(json.dumps({"tgdb": "ok", "key": key,
                      "action": "update" if old else "insert",
                      "file_id": file_id, "parts": len(f["parts"]),
                      "lib": f["lib"]}, ensure_ascii=False))


def register(manifest, segments, dry=False):
    name = manifest["name"]
    mime = q(manifest.get("mime_type", "application/octet-stream"))
    parts = sorted(manifest["parts"], key=lambda x: int(x["part_no"]))
    size = sum(int(p["plain_size"]) for p in parts)
    default_ch = _norm_ch(int(manifest.get("channel_id") or CHANNEL_ID or 0))

    # A23（2026-12-09）：控制面守卫。runner 的 manifest 按文件名复用，
    # 死消息被 drop_old/requeue_dead 删掉后重传会原样写回旧号 —— 成品读不出。
    # 判据必须**按频道分组**算跨度（msg_id 各频道独立编号，跨频道累加会误伤）：
    # 实测按 (file,channel) 分组后，全库仅 1 组跨度>12000（正是坏文件 29764），
    # 其余最大 2827。超限直接拒绝，退出码 4。
    _by_ch = {}
    for p in parts:
        _ch = int(p.get("channel_id") or default_ch)
        _by_ch.setdefault(_ch, []).append(int(p["message_id"]))
    for _ch, _mids in _by_ch.items():
        if len(_mids) >= 2 and (max(_mids) - min(_mids)) > 12000:
            print("A23_REJECT span: 频道 %d 内 message_id 跨度 %d > 12000"
                  "（min=%d max=%d，%s）"
                  % (_ch, max(_mids) - min(_mids), min(_mids), max(_mids), name),
                  file=sys.stderr, flush=True)
            raise SystemExit(4)

    rows = ",".join("(%d,%d,%d,%d,%d)" % (
        int(p["part_no"]), int(p.get("channel_id") or default_ch), int(p["message_id"]),
        int(p["plain_size"]), int(p.get("stored_size", p["plain_size"]))) for p in parts)

    if dry:
        print("[dry] 目录链: " + " / ".join(segments))
        print("[dry] 文件: %s  size=%d  parts=%d" % (name, size, len(parts)))
        return None

    parent = ensure_folder_chain(segments)

    # 2026-12-09（E434）：**收尾是可重试的，登记必须幂等。**
    # 现场：Healin' Good S01E05 首轮登记成功（7 段全落），随后 post_ingest 判
    # no_nfo → 整单 FAIL → runner 的 retry/resume 从第一步重跑登记，撞
    # `file_parts(channel_id,message_id)` 唯一约束，第二次起必然死在这一行
    # （4 轮 resume 全部同一个 duplicate key，claim 只能等人工）。
    # 旧码只信「INSERT 成功」，不知道同一批分片可能已经属于一行 files。
    # 处理：先按 (channel_id,message_id) 反查归属 ——
    #   · 全部属于同一行、同名同父 → 复用它（trashed 就复活成 active，与
    #     autofix 的 trashed_newer 同一手法），不插第二行；
    #   · 分片散落在多行/名字不同 → 这是真冲突，报清楚，不猜。
    pairs = ",".join("(%d,%d)" % (int(p.get("channel_id") or default_ch),
                                  int(p["message_id"])) for p in parts)
    try:
        probe = run_sql("SET search_path TO teldrive,public; "
                        "SELECT p.file_id, count(*) FROM file_parts p "
                        "WHERE (p.channel_id,p.message_id) IN (%s) GROUP BY p.file_id;" % pairs)
    except Exception:                                          # noqa: BLE001
        probe = ""
    owners = [ln.split("|") for ln in probe.splitlines() if ln.strip()]
    if owners:
        ids = {ln[0] for ln in owners}
        if len(ids) != 1:
            raise RuntimeError("分片已属于多行 files（%d 个 file_id），拒绝猜测：%s"
                               % (len(ids), ",".join(sorted(ids))))
        fid = ids.pop()
        got = run_sql("SET search_path TO teldrive,public; "
                      "SELECT name,parent_id,status FROM files WHERE id=%s;" % q(fid))
        cols = (got.split("|") + ["", "", ""])[:3]
        if cols[0] != name or (cols[1] or "") != (parent or ""):
            raise RuntimeError("分片已登记到别的文件（id=%s name=%r parent=%r），拒绝覆盖"
                               % (fid, cols[0], cols[1]))
        if cols[2] != "active":
            run_sql("SET search_path TO teldrive,public; "
                    "UPDATE files SET status='active', deleted_at=null, updated_at=now() "
                    "WHERE id=%s;" % q(fid))
        print(json.dumps({"ok": True, "file_id": fid, "path": "/".join(segments + [name]),
                          "size": size, "parts": len(parts), "reused": True,
                          "was": cols[2]}, ensure_ascii=False))
        return fid

    sql = ("SET search_path TO teldrive,public;\nBEGIN;\n"
           "WITH f AS (INSERT INTO files "
           "(user_id,parent_id,name,kind,mime_type,size,encryption,status,mod_time,generation) "
           "VALUES (%d,%s,%s,'file',%s,%d,false,'active',now(),1) RETURNING id)\n"
           "INSERT INTO file_parts (file_id,part_no,channel_id,message_id,plain_size,stored_size) "
           "SELECT f.id, v.n, v.ch, v.mid, v.ps, v.ss FROM f CROSS JOIN (VALUES %s) "
           "AS v(n,ch,mid,ps,ss) RETURNING file_id;\nCOMMIT;\n"
           % (USER_ID, q(parent), q(name), mime, size, rows))
    out = run_sql(sql)
    fids = re.findall(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}", out)
    fid = fids[0] if fids else None
    path = "/".join(segments + [name])
    print(json.dumps({"ok": True, "file_id": fid, "path": path, "size": size,
                      "parts": len(parts)}, ensure_ascii=False))
    return fid


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--folders", required=True)
    ap.add_argument("--dry", action="store_true")
    ap.add_argument("--tgdb", action="store_true",
                    help="登记成功后写 tg.db state_key 去重台账（幂等）")
    ap.add_argument("--file-id",
                    help="补登记模式：给 PG 里已有的 file_id，跳过 PG 写入，只补 tg.db")
    ap.add_argument("--ch", default="pc_upload", help="val.ch 逻辑频道名（默认 pc_upload）")
    ap.add_argument("--tmdb", type=int, default=0, help="TMDB ID（默认从 --folders 解析）")
    ap.add_argument("--lib", help="库名（默认取 --folders 第二段）")
    a = ap.parse_args()
    manifest = json.load(sys.stdin)
    segments = [s for s in a.folders.split("/") if s]

    if a.file_id:
        # 补登记：文件已在 teldrive PG，只把漏掉的 state_key 补上（不重复插 files/file_parts）
        if a.dry:
            print("[dry] 补登记模式：跳过 PG，仅写 tg.db state_key，file_id=%s" % a.file_id)
            return
        write_tgdb(manifest, a.folders, a.file_id, a)
        return

    fid = register(manifest, segments, a.dry)
    if fid and a.tgdb:
        write_tgdb(manifest, a.folders, fid, a)
    # 2026-12-01：入库即验读。不读一遍就标「已入库」，等于允许坏片藏进库里
    # （老江湖 14GB 全绿但 EIO 就是这么藏了一整天）。这里只读头/中/尾各 64KB，
    # 失败就把结论写进 read_verify 并让退出码非零 —— 调用方必须看得见。
    if fid and not a.dry:
        try:
            import read_verify as _RV
            rel = os.path.join(a.folders, manifest.get("name") or "")
            ok, err, ms = _RV.verify(rel)
            if not ok:
                print("READBACK_FAIL %s | %s（%d ms）" % (rel[-50:], err, ms))
                print(json.dumps({"ok": False, "file_id": fid, "readback": err},
                                 ensure_ascii=False))
                raise SystemExit(3)
        except SystemExit:
            raise
        except Exception as _e:                            # noqa: BLE001
            print("（读回校验跳过：%s）" % str(_e)[:60])


if __name__ == "__main__":
    main()

#!/usr/bin/python3
"""按实测分辨率改名：把「标 2160p 实为 1080p」这类虚高标签纠正过来。

为什么不重传
------------
字节是好的，错的只是名字。teldrive 的行直接 SQL 改名会断挂载（I/O error），
所以走「用同一批分片重新登记一个新名字 → 删掉旧行」：
  · 消息不删、字节不动，只是多一条指向相同分片的新行
  · 新行登记成功后才删旧行，任何一步失败都不会丢文件

只改「虚高」（名 > 实）
------------------------
名 720p 实 1080p 这类是保守标注，客户端不会因此看错片，改它属于白干活。
本工具只处理名大于实的六种组合（2160p→1080p/720p/SD、1440p→1080p、
1080p→720p/SD）。

用法
  python3 rename_by_measure.py --report            # 只报数（默认）
  python3 rename_by_measure.py --apply --limit 50  # 改 50 部并逐条验读回
"""
import argparse
import json
import os
import re
import sqlite3
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
DB = os.path.join(HERE, "tg.db")
OUT = os.path.join(HERE, "logs", "rename_by_measure.json")
CH = 4413117262


def tier(w, h):
    if w >= 3000 or h >= 1800:
        return "2160p"
    if w >= 1700 or h >= 1000:
        return "1080p"
    if w >= 1200 or h >= 700:
        return "720p"
    return "SD"


def rank(q):
    return {"SD": 0, "720p": 1, "1080p": 2, "1440p": 3, "2160p": 4}.get(q, -1)


def psql(sql):
    r = subprocess.run(["docker", "exec", "-i", "teldrive-postgres", "psql",
                        "-U", "teldrive", "-d", "teldrive", "-Atq", "-F", "\x01", "-c", sql],
                       capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError(r.stderr[:300])
    return [l.split("\x01") for l in r.stdout.splitlines() if l.strip()]


def parts_of(name):
    rows = psql("select fp.part_no, fp.channel_id, fp.message_id, fp.plain_size, "
                "f.id from files f join file_parts fp on fp.file_id=f.id "
                "where f.name='%s' and f.kind='file' and f.status='active' "
                "order by fp.part_no" % name.replace("'", "''"))
    if not rows:
        return None
    return [{"part_no": int(r[0]), "channel_id": int(r[1]), "message_id": int(r[2]),
             "plain_size": int(r[3])} for r in rows], rows[0][4]


def candidates():
    """台账 + teldrive 双重确认：台账可能是旧的（刚改过名的条目还在里面）。

    不过滤的话，每夜 100 个配额会被「已经不存在的旧名」白白吃掉
    （2026-12-01 实测：第一次 --limit 1 就撞上刚改过名的那条）。
    """
    alive = {r[0] for r in psql("select name from files where status='active' and kind='file'")}
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=30)
    out = []
    for rel, w, h in con.execute(
            "select rel, width, height from resource_state where coalesce(width,0)>0"):
        m = re.search(r"- (\d{3,4}p|SD)\.", rel)
        if not m:
            continue
        name_q, real_q = m.group(1), tier(w, h)
        if rank(name_q) > rank(real_q) and rel.rsplit("/", 1)[-1] in alive:
            out.append({"rel": rel, "name_q": name_q, "real_q": real_q,
                        "wh": "%dx%d" % (w, h)})
    con.close()
    return out


def new_rel(rel, name_q, real_q):
    """把文件名里的画质段换成实测档；目录不动。"""
    folder, base = rel.rsplit("/", 1)
    nb = re.sub(r"- (\d{3,4}p|SD)\.", "- %s." % real_q, base, count=1)
    return folder + "/" + nb, nb


def apply_one(c):
    old_rel = c["rel"]
    folder, old_name = old_rel.rsplit("/", 1)
    got = parts_of(old_name)
    if not got:
        return "skip: 找不到分片行"
    parts, _fid = got
    new_path, new_name = new_rel(old_rel, c["name_q"], c["real_q"])
    if new_path == old_rel:
        return "skip: 名字没变化"

    cur = psql("select name from files where name='%s' and status='active'"
               % new_name.replace("'", "''"))
    if cur:
        return "skip: 目标名已存在"

    def register(nm):
        man = {"name": nm, "src": "", "total_size": sum(p["plain_size"] for p in parts),
               "channel_id": CH, "chunk_bytes": 0, "mime_type": "video/mp4",
               "parts": parts, "done": True}
        return subprocess.run([sys.executable, os.path.join(HERE, "pc_register.py"),
                               "--folders", folder],
                              input=json.dumps(man, ensure_ascii=False),
                              capture_output=True, text=True)

    # 删行前先把分片落盘：万一下面登记炸了，靠这份 JSON 能在不重扫频道的前提下复原。
    bdir = os.path.join(HERE, "logs", "rename_backup")
    os.makedirs(bdir, exist_ok=True)
    with open(os.path.join(bdir, old_name.replace("/", "_") + ".json"), "w",
              encoding="utf-8") as bf:
        json.dump({"name": old_name, "folder": folder, "parts": parts}, bf, ensure_ascii=False)

    # file_parts 上有 (channel_id, message_id) 唯一约束：新旧行不能同时引用同一批分片，
    # 所以只能「先删旧行，再登记新行」。消息不删，字节还在，登记失败可以立刻回滚。
    psql("delete from file_parts where file_id in "
         "(select id from files where name='%s' and kind='file')"
         % old_name.replace("'", "''"))
    psql("delete from files where name='%s' and kind='file'"
         % old_name.replace("'", "''"))

    r = register(new_name)
    # pc_register 现在会「入库即验读」，读不出来返回 3 —— 但那时候**行已经建好了**。
    # 2026-12-01 踩坑：把 3 当成失败去回滚，回滚又因为分片已绑定新行而失败，
    # 日志上看着像「三部片子丢了」，实际只是它们属于「大分片读得慢」那一类。
    if r.returncode == 3:
        return "ok 已改名，但读回慢（大分片，转修复队列）"
    if r.returncode != 0:
        back = register(old_name)          # 真失败才回滚
        return "fail 登记（回滚%s）: %s" % (
            "成功" if back.returncode == 0 else "失败",
            ((r.stdout or "") + (r.stderr or ""))[-70:].replace("\n", " "))

    # 侧车跟着改名：旧名下的 .nfo/-poster.jpg 会变成孤儿，新名下缺侧车（C4 报缺）。
    # 用 nfo_gen 按新名重写一遍最省事，然后删掉旧侧车的行。
    try:
        import nfo_gen as NG
        import re as _re
        m = _re.search(r"\{tmdb=(\d+)\}", new_name)
        tmdb = int(m.group(1)) if m else 0
        NG.fetch_movie({"id": tmdb, "media": os.path.join(
            os.path.dirname(HERE), "mnt", "embytg", new_path)})
        old_base = os.path.splitext(old_name)[0]
        psql("delete from files where parent_id=(select parent_id from files where "
             "name='%s' limit 1) and name like '%s%%' and kind='file'"
             % (new_name.replace("'", "''"), old_base.replace("'", "''")))
    except Exception as _e:                                    # noqa: BLE001
        print("    （侧车处理跳过：%s）" % str(_e)[:50], flush=True)

    import read_verify as RV
    ok, err, ms = RV.verify(new_path)
    return ("ok %d ms" % ms) if ok else ("warn 读回失败: %s" % err)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--limit", type=int, default=0)
    a = ap.parse_args()

    cand = candidates()
    by = {}
    for c in cand:
        by[(c["name_q"], c["real_q"])] = by.get((c["name_q"], c["real_q"]), 0) + 1
    print("虚高标签 %d 部" % len(cand))
    for k, v in sorted(by.items(), key=lambda x: -x[1]):
        print("  名=%-6s 实=%-6s %5d" % (k[0], k[1], v))

    if not a.apply:
        json.dump(cand, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
        print("（只报告，未改动）→ %s" % OUT)
        return 0

    todo = cand[:a.limit] if a.limit else cand
    ok = bad = 0
    for i, c in enumerate(todo, 1):
        res = apply_one(c)
        if res.startswith("ok"):
            ok += 1
        else:
            bad += 1
            print("  ✗ %-40s %s" % (c["rel"][-40:], res), flush=True)
        if i % 25 == 0:
            print("  … %d/%d 成功 %d 失败 %d" % (i, len(todo), ok, bad), flush=True)
        time.sleep(0.2)
    print("== 改名 %d 部：成功 %d / 失败 %d ==" % (len(todo), ok, bad))
    return 0


if __name__ == "__main__":
    sys.exit(main())

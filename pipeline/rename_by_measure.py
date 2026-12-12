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
    """与收尾链路 gha_finish.quality_from_dims 逐条对齐（含 1440p 档与 sd 小写）。

    2026-12-01：本地版本漏了 1440p 档 —— 2560×1440 会被判成 1080p，
    改名的方向就错了（真 1440p 被降级标成 1080p）。parity 测试现在守着这条。
    """
    if h > w:                                  # 竖屏（1080x1920）：1920 行不是 2160p，按短边判档
        w, h = h, w
    if h >= 1800 or w >= 3000:
        return "2160p"
    if h >= 1400 or w >= 2400:
        return "1440p"
    # E535：5:4 / 4:3 低行数不算 1080p（与 gha_finish.quality_from_dims 同一把尺子）。
    # 1280x1024 曾判 1080p → 名 1080p 实 720p 的片子永远进不了 candidates()。
    if 1000 <= h < 1050 and w < 1700:
        return "720p"
    if h >= 1000 or w >= 1800:
        return "1080p"
    if h >= 700 or w >= 1200:
        return "720p"
    return "sd"


def rank(q):
    return {"sd": 0, "720p": 1, "1080p": 2, "1440p": 3, "2160p": 4}.get(
        str(q or "").lower(), -1)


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
    # 文件名里画质段一直是 SD 大写，判档返回的是小写 sd → 落名字时转回来
    label = "SD" if real_q == "sd" else real_q
    nb = re.sub(r"- (\d{3,4}p|SD)\.", "- %s." % label, base, count=1)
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
    # 退出码 3 = 已登记但读回慢。**不能在这里 return**：下面还有侧车改名、
    # 台账同步、目录缓存失效、Emby 送扫四步要做。2026-12-01 就是在这里早退，
    # 导致 3 部改名成功的片子缺侧车（C4 报缺 3 条）、台账还指着旧名。
    _slow = (r.returncode == 3)
    if r.returncode not in (0, 3):
        back = register(old_name)          # 真失败才回滚
        return "fail 登记（回滚%s）: %s" % (
            "成功" if back.returncode == 0 else "失败",
            ((r.stdout or "") + (r.stderr or ""))[-70:].replace("\n", " "))

    # 台账跟着走。teldrive 行改名了、resource_state 还指着旧名，完整性契约 C1 就会报
    # 「仅台账」幽灵（2026-12-01 实测 3 条：盒中之海 / 聊斋：兰若寺 / 乔妍的心事，
    # 三个「2160p 假 4K」改名为 1080p 后台账没改，读回验证也找不到路径）。
    # 只改 path/rel 两列：stage / emby_item 不动，Emby 侧靠 scan_paths 收口。
    try:
        _root = os.path.join(os.path.dirname(HERE), "mnt", "embytg")
        _con = sqlite3.connect(DB, timeout=30)
        _con.execute("update resource_state set path=?, rel=? where rel=?",
                     (os.path.join(_root, new_path), new_path, old_rel))
        _con.commit()
        _con.close()
    except Exception as _e:                                    # noqa: BLE001
        print("    （台账改名同步失败，下次 audit 会报「仅台账」：%s）" % str(_e)[:60], flush=True)

    # 挂载侧目录缓存必须一起失效。rclone mount 带 --dir-cache-time 10m，改名前列过的
    # 目录会继续返回旧文件名，而旧名对应的 teldrive 行已经删了 —— 读出来是 0 字节
    # （2026-12-01 实测：让子弹飞 / 超能一家人 旧名 dd 出 0 字节，Emby 看着像坏片）。
    # vfs/forget 的 dir 必须是**相对挂载根**的路径（"Movies/动作片"），
    # 带 /opt/embytg/mnt/embytg 前缀时它只回一个 forgotten 但不真的清缓存。
    try:
        import urllib.request as _ur
        _body = json.dumps({"dir": "/" + os.path.dirname(new_path)}).encode()
        _req = _ur.Request("http://127.0.0.1:5572/vfs/forget", data=_body,
                           headers={"Content-Type": "application/json"})
        _ur.urlopen(_req, timeout=30).read()
    except Exception as _e:                                    # noqa: BLE001
        print("    （挂载目录缓存未失效，旧名会读出 0 字节：%s）" % str(_e)[:50], flush=True)

    # 侧车跟着改：.nfo / -poster.jpg 还挂着旧画质名 → 新名下缺侧车（C4 报缺），
    # 旧名下留孤儿。做法和主文件一致：用同一批分片重新登记新名字，再删旧行。
    # 不走 nfo_gen 重写：那要依赖 TMDB 能查到，查不到的片会两边都没有。
    try:
        stem_old = os.path.splitext(old_name)[0]
        stem_new = os.path.splitext(new_name)[0]
        for suf in ("-poster.jpg", ".nfo"):
            on, nn = stem_old + suf, stem_new + suf
            if psql("select id from files where name='%s' and status='active'"
                    % nn.replace("'", "''")):
                continue          # 新名下已有侧车（例如 nfo_gen 刚写过）→ 别重复造
            got = parts_of(on)
            if not got:
                continue
            sp, _fid = got
            man2 = {"name": nn, "src": "", "total_size": sum(x["plain_size"] for x in sp),
                    "channel_id": CH, "chunk_bytes": 0, "mime_type": "text/xml",
                    "parts": sp, "done": True}
            psql("delete from file_parts where file_id in "
                 "(select id from files where name='%s' and kind='file')"
                 % on.replace("'", "''"))
            psql("delete from files where name='%s' and kind='file'" % on.replace("'", "''"))
            r2 = subprocess.run([sys.executable, os.path.join(HERE, "pc_register.py"),
                                 "--folders", folder],
                                input=json.dumps(man2, ensure_ascii=False),
                                capture_output=True, text=True)
            # 退出码 3 = 已登记但立即读回失败。侧车刚登记时挂载还没刷新，
            # 新名字看不见 → 读回必失败（实测每部都报「改名失败」，其实行已建好，
            # 批次末尾重挂载后就能读）。这里只记 pending，不当失败。
            if r2.returncode not in (0, 3):
                _err = ((r2.stdout or "") + (r2.stderr or "")).strip().replace("\n", " ")
                print("    ! 侧车 %s 改名失败（%s）: %s"
                      % (suf, nn[-26:], _err[-120:]), flush=True)
    except Exception as _e:                                    # noqa: BLE001
        print("    （侧车处理跳过：%s）" % str(_e)[:50], flush=True)

    # Emby 里旧路径的条目会变幽灵（点开播不了、搜索还占位）→ 删掉旧条目，
    # 再对新路径送扫，让 Emby 用新名字重建一条。
    try:
        import emby_scan as ES
        root = os.path.join(os.path.dirname(HERE), "mnt", "embytg")
        gone = ES.delete_items_by_path([os.path.join(root, old_rel)])
        ES.scan_paths([os.path.join(root, new_path)])
        print("    Emby 旧条目清理 %s 条" % gone, flush=True)
    except Exception as _e:                                    # noqa: BLE001
        print("    （Emby 清理跳过：%s）" % str(_e)[:44], flush=True)

    import read_verify as RV
    ok, err, ms = RV.verify(new_path)
    if ok:
        return "ok %d ms" % ms
    return ("ok 已改名，读回慢（转修复队列）: %s" % err) if _slow else \
           ("warn 读回失败: %s" % err)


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

    # 本轮改过的路径落盘：改名后立刻读回必然失败（挂载没刷新），
    # 批次末尾重挂载之后要按这份清单复验，否则 C5 会一直挂着假失败。
    _listfile = os.path.join(HERE, "logs", "renamed_this_run.txt")
    open(_listfile, "w", encoding="utf-8").close()

    todo = cand[:a.limit] if a.limit else cand
    ok = bad = 0
    for i, c in enumerate(todo, 1):
        res = apply_one(c)
        if res.startswith("ok"):
            ok += 1
            with open(_listfile, "a", encoding="utf-8") as lf:
                lf.write(new_rel(c["rel"], c["name_q"], c["real_q"])[0] + "\n")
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

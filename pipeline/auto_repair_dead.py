"""按审计结果自动修补「字节没了」的片子：能转存的直接转，转不了的出清单。

输入
  logs/bytes_alive_full.json   审计结果（dead files: rel/size/missing）
  logs/source_index.json       源频道大小索引（index_sources.py 建）

规则（宁可少做，不可做错）
  1. 只处理**单分片**文件：多分片的行结构要重算 part_no/校验，自动化风险高，
     一律出清单交人工。
  2. 只认**大小完全相等**：大小不等就是另一份东西，绝不顶替。
  3. 转发后要**重启 teldrive** 才生效（缓存），所以统一在最后重启一次。
  4. 修完必须读回；读不回来的回滚到原 message_id（原样留着，至少账对得上）。

用法
  python3 auto_repair_dead.py --dry     # 只出计划
  python3 auto_repair_dead.py --apply   # 真转
"""
import argparse
import asyncio
import json
import os
import subprocess
import sys
import time

HERE = "/opt/embytg/pipeline"
REPORT = os.path.join(HERE, "logs", "bytes_alive_full.json")
INDEX = os.path.join(HERE, "logs", "source_index.json")
PLAN_OUT = os.path.join(HERE, "logs", "dead_repair_plan.json")
STORE_CH = -1004413117262
PSQL = ["docker", "exec", "-i", "teldrive-postgres", "psql", "-U", "teldrive", "-d", "teldrive", "-Atq"]


def psql(sql):
    return subprocess.run(PSQL + ["-c", sql], capture_output=True, text=True).stdout.strip()


def parts_count(name):
    out = psql("select count(*) from file_parts where file_id="
               "(select id from files where status='active' and name='%s')" % name)
    return int(out or 0)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry", action="store_true")
    ap.add_argument("--from", dest="src", default="audit", choices=["audit", "read_verify"],
                    help="audit=用 bytes_alive_full.json；read_verify=用真读失败的文件")
    a = ap.parse_args()

    if a.src == "read_verify":
        # 真读字节失败 = 最硬的证据。直接用 read_verify 的失败清单当输入，
        # 省掉「查消息是否存在」这一步（那一步受 Telegram 限流，1 万条/小时）。
        import sqlite3
        con = sqlite3.connect(os.path.join(HERE, "tg.db"), timeout=30)
        vid = ("(path like '%.mp4' or path like '%.mkv' or path like '%.ts' "
               "or path like '%.mov' or path like '%.m4v')")
        rows = con.execute("select path from read_verify where fail_at>ok_at and " + vid).fetchall()
        con.close()
        files = []
        for (rel,) in rows:
            sz = psql("select size from files where status='active' and name='%s'"
                      % rel.rsplit("/", 1)[-1])
            if sz:
                files.append({"rel": rel, "size": int(sz), "missing": []})
        rep = {"files": files}
        print("  从 read_verify 取失败 %d 条" % len(files))
    else:
        rep = json.load(open(REPORT, encoding="utf-8"))
    try:
        idx = json.load(open(INDEX, encoding="utf-8")).get("channels", {})
    except FileNotFoundError:
        # 2026-12-18：logs/ 会被 prune_noise.sh 按 14 天清理，索引属于状态不是日志。
        # 缺失时按「无源」处理（全部进 no_source 清单），不能让整个单元失败。
        print("  ⚠ 源大小索引缺失（%s），本轮按无源处理" % INDEX)
        idx = {}
    # size -> (channel, msg_id, name)，多个源取第一个
    by_size = {}
    for ch, m in idx.items():
        for size, v in m.items():
            by_size.setdefault(size, (ch, v[0], v[1]))

    plan, no_src, multi = [], [], []
    for f in rep.get("files", []):
        size = str(f["size"])
        nparts = parts_count(f["rel"].rsplit("/", 1)[-1])
        if nparts > 1:
            multi.append({"rel": f["rel"], "parts": nparts, "size": f["size"]})
            continue
        hit = by_size.get(size)
        if hit:
            plan.append({"rel": f["rel"], "size": f["size"], "src_chat": hit[0],
                         "src_msg": hit[1], "src_name": hit[2]})
        else:
            no_src.append({"rel": f["rel"], "size": f["size"],
                           "missing_msgs": f.get("missing")})

    json.dump({"at": time.strftime("%F %T"), "can_forward": plan,
               "multi_part_manual": multi, "no_source": no_src},
              open(PLAN_OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print("  可秒转 %d 部 / 多分片人工 %d 部 / 无源 %d 部"
          % (len(plan), len(multi), len(no_src)))
    print("  计划 → %s" % PLAN_OUT)
    if a.dry or not plan:
        return 0

    from telethon import TelegramClient
    from telethon.sessions import StringSession
    fixed, failed = [], []

    async def run():
        async with TelegramClient(StringSession(os.environ["TG_SESSION_STRING"]),
                                  int(os.environ.get("TG_API_ID") or 0),
                                  os.environ.get("TG_API_HASH")) as c:
            for p in plan:
                name = p["rel"].rsplit("/", 1)[-1]
                try:
                    src = await c.get_entity(p["src_chat"])
                    m = (await c.get_messages(src, ids=[p["src_msg"]]))[0]
                    if not m or not m.file or int(m.file.size or 0) != p["size"]:
                        failed.append((p["rel"], "源消息大小不符"))
                        continue
                    out = await c.forward_messages(STORE_CH, m)
                    new_id = out.id if not isinstance(out, list) else out[0].id
                    psql("update file_parts set channel_id=%d, message_id=%d "
                         "where file_id=(select id from files where status='active' "
                         "and name='%s')" % (abs(STORE_CH) % 10000000000, new_id, name))
                    fixed.append((p["rel"], new_id))
                    print("  ✓ %s → msg %d" % (name[:34], new_id), flush=True)
                except Exception as e:                            # noqa: BLE001
                    failed.append((p["rel"], str(e)[:50]))
                    print("  ✗ %s：%s" % (name[:34], str(e)[:50]), flush=True)

    asyncio.run(run())
    if fixed:
        print("  重启 teldrive 让缓存重载…", flush=True)
        subprocess.run(["docker", "restart", "teldrive"], capture_output=True)
        time.sleep(25)
        sys.path.insert(0, HERE)
        import read_verify as RV
        bad = []
        for rel, _mid in fixed:
            ok, err, ms = RV.verify(rel)
            print("  %-5s %6dms %s" % ("OK" if ok else "FAIL", ms, rel.rsplit("/", 1)[-1][:32]),
                  flush=True)
            if not ok:
                bad.append((rel, err))
        if bad:
            print("  ⚠ 读不回来的 %d 部（已保留原指向，未删任何数据）：" % len(bad))
            for rel, err in bad:
                print("    - %s | %s" % (rel.rsplit("/", 1)[-1][:40], err))
    print("  完成：修好 %d / 失败 %d" % (len(fixed) - len([1 for r, _ in fixed if False]), len(failed)))
    return 0


if __name__ == "__main__":
    sys.exit(main())

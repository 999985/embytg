#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""pertitle_resume.py —— 收拾中断留下的 journal（被 kill / 服务停掉）

规则（只做确定性判断，不猜）：
  · journal 里的 folder_id 在 teldrive 已不存在  → 该部已回滚，删 journal；
    但必须先确认旧扁平文件回到题材目录且挂载可见，否则报错不动。
  · folder_id 仍存在                            → teldrive 已搬家、流程中断，
    按“向前补完”处理：台账 stage1 → 删旧 Emby 条目 → 送扫 → 回查 → stage2 → 验播。
    前提：旧扁平文件在 teldrive 里已经不存在（真搬走了）；若新旧同时在，说明状态
    含糊，直接报错让人工看，不做任何改动。

用法：python3 pertitle_resume.py [--apply]   （默认 dry-run）
"""
import argparse
import glob
import json
import os
import sys
import time

sys.path.insert(0, "/opt/embytg/pipeline")
import pertitle_migrate as M                                       # noqa: E402


def td_file_at(parent_id, name):
    rows = M.psql("select id from files where parent_id=%s and status='active' "
                  "and name=%s" % (M.qs(parent_id), M.qs(name)))
    return rows[0][0] if rows else None


def folder_alive(folder_id):
    rows = M.psql("select id from files where id=%s and kind='folder' "
                  "and status='active' and deleted_at is null" % M.qs(folder_id))
    return bool(rows)


def resume_one(jpath, apply):
    d = json.load(open(jpath, encoding="utf-8"))
    plan, st = d["plan"], d["state"]
    plan["sidecars"] = d["sidecars"]
    tag = os.path.basename(jpath)
    if not st.get("folder_id"):
        print("[%s] 无 folder_id（还没搬家），删 journal" % tag)
        if apply:
            os.remove(jpath)
        return "clean"

    if not folder_alive(st["folder_id"]):
        # 已回滚：旧扁平文件必须回到题材目录
        vid = td_file_at(plan["genre_id"], plan["fname"])
        if not vid:
            print("!! [%s] 目录不在、旧文件也不在 teldrive —— 状态不明，停手" % tag)
            return "bad"
        if M.pexists(plan["old_path"]) is not True:
            print("[%s] 已回滚但挂载尚未可见，刷新后再看" % tag)
            M.vfs_refresh(plan["genre"])
            if M.wait_until(lambda: M.pexists(plan["old_path"]) is True, 60, 2.0) is not True:
                print("!! [%s] 刷新后旧路径仍不可见，停手" % tag)
                return "bad"
        print("[%s] 已回滚干净，删 journal" % tag)
        if apply:
            os.remove(jpath)
        return "clean"

    # 向前补完
    if td_file_at(plan["genre_id"], plan["fname"]):
        print("!! [%s] 新旧路径同时在 teldrive —— 状态不明，停手" % tag)
        return "bad"
    print("[%s] 向前补完: %s" % (tag, plan["new_rel"]))
    if not apply:
        return "would-resume"
    t0 = time.time()
    snap = None
    try:
        snap = M.snapshot_db(plan)
    except Exception as e:                                    # noqa: BLE001
        # 台账可能已被 resource_state.py --scan 重建：旧 rel 消失、新 rel 已在。
        # 这时没有可回滚的旧行，stage1 无事可做，直接补后半段。
        import sqlite3 as _s
        c = _s.connect("file:%s?mode=ro" % M.DB, uri=True)
        hit = c.execute("select count(*) from resource_state where rel=?",
                        (plan["new_rel"],)).fetchone()[0]
        c.close()
        if not hit:
            raise RuntimeError("台账既无旧 rel 也无新 rel: %s" % str(e)[:160])
        print("  （台账已被 --scan 重建，跳过 stage1）")
    if snap is not None:
        M.db_stage1(plan, snap)
    old_id = st.get("old_item") or plan.get("emby_item")
    if old_id and not st.get("old_deleted"):
        it = M.emby_item_by_id(old_id)
        if it and (it.get("Path") or "") == M.PREFIX + "/" + plan["rel"]:
            M.emby_delete(old_id)
            st["old_deleted"] = True
    paths = [plan["new_dir_container"], M.PREFIX + "/" + plan["new_rel"]]
    r = M._EMBY["ES"].scan_paths(paths) if M._EMBY else None
    if r is None:
        M.emby_init()
        r = M._EMBY["ES"].scan_paths(paths)
    if r.get("Failed") or r.get("PathNotFound") or r.get("ParentNotFound"):
        print("!! 送扫异常: %s" % r)
        return "bad"
    item = M.wait_until(lambda: M.emby_find_movie(M.PREFIX + "/" + plan["new_rel"]), 120, 3.0)
    if not item:
        print("!! 120s 内未查到新条目")
        return "bad"
    M.db_stage2(plan, item["Id"], old_id)
    M.verify_sidecars(plan)
    code = M.wait_until(lambda: (M.stream_code(item["Id"]) == 206) and 206, 90, 4.0)
    if code != 206:
        print("!! 验播失败 stream=%s" % code)
        return "bad"
    print("[%s] 补完 OK new_item=%s stream=206 %.1fs" % (tag, item["Id"], time.time() - t0))
    M.log_result("RESUME old=%s new=%s new_item=%s stream=206 elapsed=%.1fs"
                 % (json.dumps(plan["rel"], ensure_ascii=False),
                    json.dumps(plan["new_rel"], ensure_ascii=False),
                    item["Id"], time.time() - t0))
    os.remove(jpath)
    return "resumed"


def run_all(apply=True):
    """处理所有残留 journal；返回 0=全部干净，1=有不确定状态（调用方应停手）。"""
    files = sorted(glob.glob(os.path.join(M.JOURNAL_DIR, "*.json")))
    if not files:
        return 0
    print("残留 journal %d 个，先收拾：" % len(files))
    rc = 0
    for f in files:
        try:
            r = resume_one(f, apply)
        except Exception as e:                                    # noqa: BLE001
            print("!! %s 异常: %s" % (os.path.basename(f), str(e)[:300]))
            r = "bad"
        if r == "bad":
            rc = 1
    return rc


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args()
    files = sorted(glob.glob(os.path.join(M.JOURNAL_DIR, "*.json")))
    if not files:
        print("没有待处理的 journal")
        return 0
    return run_all(a.apply)


if __name__ == "__main__":
    sys.exit(main())

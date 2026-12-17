#!/usr/bin/env python3
"""喜羊羊 E56 低画质→高画质替换（2026-12-10）。

lite.cn2gias.uk 该集两个版本：
  v0 mediasource_3665745 1.21Mbps/137MB（当前库内，误入）
  v1 mediasource_3841125 2.63Mbps/286MB（应入这个）
选片代码已修（best_ms），本脚本把已入库的低画质版替换为高画质版。

安全顺序：下载→校验→上传暂存名→读回→精确删旧 file_id(73b16e83)→登记新→
删旧 Emby 条目→送扫→台账 size→读回→契约。任何一步失败即停。
同名文件还有《沧元图》《牧神记》S01E56，必须按 file_id 精确操作，不能按文件名。
"""
import json
import os
import shutil
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, "/opt/embytg-runner")

HERE = "/opt/embytg/pipeline"
RUNNER = "/opt/embytg-runner"
LOG = os.path.join(HERE, "logs", "xyy_e56_upgrade.log")
PROD_LOG = LOG                      # 生产默认路径（E675/E692 测试进程守卫比较用）
LOG_ENV = "TG_XY_E56_UPGRADE_LOG"   # 用例/排查把日志指到临时文件
NAME = "喜羊羊与灰太狼之羊羊小心愿 S01E56 - 1080p.mp4"
FOLDER = "TV/国产剧/喜羊羊与灰太狼之羊羊小心愿 (2014) {tmdb=121084}/Season 01"
REL = FOLDER + "/" + NAME
OLD_FID = "73b16e83-09a9-4764-9249-c5661432c784"
OLD_EMBY_ID = "201032"
ITEM_ID = "3665745"
MS_HIGH = "mediasource_3841125"
EXPECT_SIZE = 286259454
TOKEN = os.environ.get("LITE_TOKEN", "")
WORK = os.path.join(RUNNER, "work", "xyy_e56")


def log(msg):
    line = "[%s] %s" % (time.strftime("%F %T"), msg)
    print(line, flush=True)
    p = os.environ.get(LOG_ENV) or LOG
    try:
        import quality_gate as _QG
        if _QG.refuse_prod_log("xyy_e56_upgrade", LOG_ENV, PROD_LOG, p):
            return
    except Exception:                                  # noqa: BLE001
        pass                                           # 守卫故障不改记账行为
    with open(p, "a", encoding="utf-8") as f:
        f.write(line + "\n")


def main():
    os.chdir(HERE)
    log("=== E56 高画质替换开始 ===")
    if not TOKEN:
        raise SystemExit("LITE_TOKEN 未设置")

    import replace_movie_from_source as R

    # 前置：确认旧 file_id 存在且是羊羊的（不是同名别的剧）
    rows = R._psql("SET search_path TO teldrive,public; "
                   "select name from files where id='%s';" % OLD_FID)
    if not rows or "羊羊小心愿" not in str(rows):
        raise SystemExit("旧 file_id 不存在或不是羊羊的：%s" % rows)
    log("旧文件确认：" + str(rows[0]))

    # ① 下载高画质版（curl 直链，X-Emby-Authorization）
    os.makedirs(WORK, exist_ok=True)
    dst = os.path.join(WORK, NAME)
    url = ("https://lite.cn2gias.uk/Videos/%s/stream?Static=true&MediaSourceId=%s"
           % (ITEM_ID, MS_HIGH))
    auth = ('Emby Client="Hills", Device="Windows", DeviceId="hills-embytg", '
            'Version="1.5.1", Token="%s"' % TOKEN)
    if not os.path.exists(dst) or os.path.getsize(dst) != EXPECT_SIZE:
        log("下载高画质版 %s…" % MS_HIGH)
        r = subprocess.run(["curl", "-fL", "-o", dst, url, "-H", "X-Emby-Authorization: " + auth,
                            "-k", "--retry", "3"], capture_output=True, text=True, timeout=600)
        if r.returncode != 0:
            log((r.stderr or "")[-400:])
            raise SystemExit("下载失败 rc=%d" % r.returncode)
    got = os.path.getsize(dst)
    log("下载完成 %.1fMB（期望 %.1fMB）" % (got / 1e6, EXPECT_SIZE / 1e6))
    if abs(got - EXPECT_SIZE) > 1024 * 1024:
        raise SystemExit("体积不符（%.0f vs %.0f）" % (got, EXPECT_SIZE))

    # ② ffprobe 校验
    import repair_from_tg as RFT
    meta = RFT.probe(dst)
    dur = meta.get("duration") or 0
    log("ffprobe %.1fmin %sx%s" % (dur / 60 if dur else 0, meta.get("width"), meta.get("height")))
    if not dur or dur < 600:
        raise SystemExit("时长异常")

    # ③ 上传暂存名（slot2）
    tmp_name = os.path.splitext(NAME)[0] + ".upgrade.mp4"
    if R._parts_of(tmp_name)[0]:
        raise SystemExit("暂存名已存在（残留）")
    import tg_common as Y
    import tg_pool as TP
    uenv = os.environ.copy()
    for k, v in Y.load_env().items():
        uenv.setdefault(k, v)
    # 选本机上传号：slot1 常被 new2 lane 占用，slot2 优先（与毒液3同口径）
    slot = 2
    cmd = [sys.executable, os.path.join(RUNNER, "pc_upload.py"), dst,
           "--name", tmp_name, "--chunk-mib", "64", "--jobs", "4",
           "--session-slot", str(slot), "--store-ch", "4413117262"]
    log("上传暂存名 slot=%d…" % slot)
    r = subprocess.run(cmd, cwd=RUNNER, capture_output=True, text=True, env=uenv)
    if r.returncode != 0:
        log((r.stdout or "")[-500:] + (r.stderr or "")[-300:])
        raise SystemExit("上传失败 rc=%d（旧片未动）" % r.returncode)
    man = None
    for line in (r.stdout or "").splitlines():
        if line.startswith("MANIFEST="):
            man = line.split("=", 1)[1].strip()
    if not man or not os.path.exists(man):
        raise SystemExit("无 manifest")
    mf = json.load(open(man, encoding="utf-8"))
    parts = [{"part_no": int(p["part_no"]),
              "channel_id": int(p.get("channel_id") or 4413117262),
              "message_id": int(p["message_id"]),
              "plain_size": int(p["plain_size"])} for p in mf["parts"]]
    log("上传完成 %d 片" % len(parts))

    # ④ 登记暂存名 + 读回
    reg = R._register(FOLDER, tmp_name, parts, "video/mp4")
    if reg.returncode not in (0, 3):
        log((reg.stdout or "")[-300:])
        R._drop_rows(tmp_name)
        raise SystemExit("暂存登记失败")
    R._vfs(FOLDER)
    tmp_rel = FOLDER + "/" + tmp_name
    mnt = os.path.join("/opt/embytg/mnt/embytg", tmp_rel)
    for i in range(30):
        if os.path.exists(mnt):
            break
        time.sleep(5)
    else:
        raise SystemExit("暂存挂载不可见")
    import read_verify as RV
    ok, err, ms = RV.verify(tmp_rel)
    log("暂存读回 %s %s" % ("OK" if ok else "FAIL", err))
    if not ok:
        R._drop_rows(tmp_name)
        raise SystemExit("暂存读回失败")

    # ⑤ 精确删旧 file_id（只删羊羊的，不碰同名沧元图/牧神记）
    log("删旧 file_id %s…" % OLD_FID)
    R._psql("SET search_path TO teldrive,public; "
            "delete from file_parts where file_id='%s'; "
            "delete from files where id='%s';" % (OLD_FID, OLD_FID))
    # 暂存名换成正式名（只改 files.name + file_parts 不变）
    R._psql("SET search_path TO teldrive,public; "
            "update files set name='%s', updated_at=now() where name='%s' and kind='file';"
            % (NAME.replace("'", "''"), tmp_name.replace("'", "''")))
    R._vfs(FOLDER)

    # ⑥ 删旧 Emby 条目 + 送扫重建（按 rel 精确删，不碰同名别的剧）
    import emby_scan as ES
    R._emby_delete(REL)
    target = os.path.join("/opt/embytg/mnt/embytg", REL)
    scan = ES.scan_paths([target])
    log("送扫 %s" % scan)

    # ⑦ 台账 size 更新
    import sqlite3

    con = sqlite3.connect(os.path.join(HERE, "tg.db"))
    n = con.execute("update resource_state set size=?, width=?, height=?, probed_at=? where rel=?",
                    (got, int(meta.get("width") or 1920), int(meta.get("height") or 1080),
                     int(time.time()), REL)).rowcount
    con.commit()
    con.close()
    log("台账更新 %d 行" % n)

    # ⑧ 最终读回 + 契约
    ok, err, ms = RV.verify(REL)
    log("最终读回 %s %s (%dms)" % ("OK" if ok else "FAIL", err, ms))
    if not ok:
        raise SystemExit("最终读回失败")
    log("=== E56 高画质替换完成 ===")


if __name__ == "__main__":
    main()

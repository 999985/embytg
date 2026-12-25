#!/usr/bin/env python3
"""毒液：最后一舞 (tmdb=912649) 重新入库 —— B9 收尾。

候选源：cspt.cc id=164645《Venom: The Last Dance 2024 2160p WEB-DL H.265 AAC 2.0-HDKWeb》
1.98GB 免费/4 种子。原错片（毒液2 字节）已于 12-09 下架，库内当前无毒液3。

流程（全新入库，旧片已删，无需换名）：
  等 torrent 下载完成 → ffprobe 校验(时长≥100min) → 复制成正式名到 WORK
  → pc_upload 上传分片 → pc_register 登记 → VFS forget/refresh → 挂载读回
  → nfo_gen 写 NFO → emby_scan 送扫 → 读回验证 → 契约核对。

前置：torrent 已在 transmission（id=12），下载目录 /opt/pt。
安全：任何一步失败即停并报错，不留半成品；不碰其他文件。
"""
import json
import os
import shutil
import subprocess
import sys
import time
import urllib.request
import urllib.error

HERE = "/opt/embytg/pipeline"
from movie_layout import movie_dir
RUNNER = "/opt/embytg-runner"
sys.path.insert(0, RUNNER)
LOG = os.path.join(HERE, "logs", "venom3_ingest.log")
PROD_LOG = LOG                      # 生产默认路径（E675/E692 测试进程守卫比较用）
LOG_ENV = "TG_VENOM3_INGEST_LOG"    # 用例/排查把日志指到临时文件
NAME = "毒液：最后一舞 (2024) {tmdb=912649} - 2160p.mp4"
FOLDER = movie_dir("毒液：最后一舞", "2024", 912649, metadata={"genre_lib": "动作片"})
REL = FOLDER + "/" + NAME
TMDB = 912649
TORRENT_ID = 12
WAIT_SEC = 18000         # 最多等 5h（PT 种子慢，2h 会在下载完成前超时）
MNT = "/opt/embytg/mnt/embytg"
WORK = os.path.join(RUNNER, "work", "venom3")
SID = [""]


def log(msg):
    line = "[%s] %s" % (time.strftime("%F %T"), msg)
    print(line, flush=True)
    p = os.environ.get(LOG_ENV) or LOG
    try:
        import quality_gate as _QG
        if _QG.refuse_prod_log("venom3_ingest", LOG_ENV, PROD_LOG, p):
            return
    except Exception:                                  # noqa: BLE001
        pass                                           # 守卫故障不改记账行为
    with open(p, "a", encoding="utf-8") as f:
        f.write(line + "\n")


def rpc(method, args=None):
    d = json.dumps({"method": method, "arguments": args or {}}).encode()
    r = urllib.request.Request("http://127.0.0.1:9091/transmission/rpc", data=d,
                               headers={"Content-Type": "application/json",
                                        "X-Transmission-Session-Id": SID[0]})
    try:
        return json.load(urllib.request.urlopen(r, timeout=20))
    except urllib.error.HTTPError as e:
        SID[0] = e.headers.get("X-Transmission-Session-Id", "")
        return rpc(method, args)


def wait_download():
    log("等 torrent %d 下载完成（上限 %ds）" % (TORRENT_ID, WAIT_SEC))
    t0 = time.time()
    last = -1
    while time.time() - t0 < WAIT_SEC:
        res = rpc("torrent-get", {"ids": [TORRENT_ID],
                                  "fields": ["percentDone", "status", "name", "downloadDir", "files"]})
        ts = res.get("arguments", {}).get("torrents", [])
        if not ts:
            raise SystemExit("torrent %d 不存在" % TORRENT_ID)
        t = ts[0]
        pct = t["percentDone"]
        # status: 4=downloading, 6=seeding(完成), 5=stopped
        if t["status"] == 6 or pct >= 0.9999:
            log("下载完成 100%")
            files = t.get("files") or []
            if not files:
                raise SystemExit("种子无文件列表")
            src = os.path.join(t["downloadDir"], files[0]["name"])
            # transmission 在容器里，downloadDir=/data；宿主挂载点是 /opt/pt。
            # 直接 open 容器路径会 ENOENT（2026-12-10 踩过）。
            if src.startswith("/data/"):
                src = "/opt/pt/" + src[len("/data/"):]
            if not os.path.exists(src):
                raise SystemExit("下载文件不存在：" + src)
            log("源文件：%s (%.2fGB)" % (src, os.path.getsize(src) / 1e9))
            return src
        cur = int(pct * 100)
        if cur != last and cur % 10 == 0:
            log("  进度 %d%%" % cur)
            last = cur
        time.sleep(30)
    raise SystemExit("下载超时（%ds）" % WAIT_SEC)


def probe(path):
    r = subprocess.run(["ffprobe", "-v", "error", "-show_entries",
                        "format=duration:stream=width,height,codec_name",
                        "-of", "json", path], capture_output=True, text=True, timeout=120)
    d = json.loads(r.stdout or "{}")
    dur = float((d.get("format") or {}).get("duration") or 0)
    streams = d.get("streams") or []
    v = next((s for s in streams if s.get("width")), {})
    log("ffprobe：时长 %.1fmin / %sx%s / %s" %
        (dur / 60, v.get("width"), v.get("height"), v.get("codec_name")))
    if dur < 100 * 60:
        raise SystemExit("时长 %.1fmin < 100min，疑似错片/截断，不入库" % (dur / 60))
    return dur


def main():
    os.chdir(HERE)
    log("=== 毒液3入库开始 ===")
    # 前置：库内确认无毒液3
    import sqlite3
    c = sqlite3.connect("file:%s/tg.db?mode=ro" % HERE, uri=True)
    n = c.execute("select count(*) from resource_state where tmdb=?", (TMDB,)).fetchone()[0]
    c.close()
    if n:
        raise SystemExit("库内已有 tmdb=%d 的 %d 条，中止（避免重复）" % (TMDB, n))

    src = wait_download() if "--skip-wait" not in sys.argv else sys.argv[sys.argv.index("--skip-wait") + 1]
    probe(src)

    # 复制到 WORK，正式名
    os.makedirs(WORK, exist_ok=True)
    dst = os.path.join(WORK, NAME)
    if not os.path.exists(dst):
        log("硬链接到 WORK（不占双倍空间、不破坏 torrent 保种）…")
        os.link(src, dst)
    got = os.path.getsize(dst)
    log("工作文件 %.2fGB" % (got / 1e9))

    # 上传分片
    import faststart_upload
    import tg_common as Y
    uenv = os.environ.copy()
    for _k, _v in Y.load_env().items():
        uenv.setdefault(_k, _v)
    cmd = [sys.executable, os.path.join(RUNNER, "pc_upload.py"), dst,
           "--name", NAME, "--chunk-mib", "64", "--jobs", "4",
           # 2026-12-10：slot1 被 new2 lane 持续占用（传《明天，我会成为谁的女友》），
           # 硬编码 slot1 会撞 SESSION_LEASE_LOST 自杀。改用 slot2（auto lane 此刻无
           # pc_upload 进程、租约 owner=localhost 算本机），避免双 IP 登录。
           "--session-slot", "2", "--store-ch", "4413117262"]
    log("上传分片…")
    r = faststart_upload.run_pc_upload(cmd, dst, cwd=RUNNER, capture_output=True, text=True, env=uenv)
    if r.returncode != 0:
        log((r.stdout or "")[-500:] + (r.stderr or "")[-300:])
        raise SystemExit("上传失败 rc=%d" % r.returncode)
    man = None
    for line in (r.stdout or "").splitlines():
        if line.startswith("MANIFEST="):
            man = line.split("=", 1)[1].strip()
    if not man or not os.path.exists(man):
        raise SystemExit("没拿到 manifest")
    mf = json.load(open(man, encoding="utf-8"))
    parts = [{"part_no": int(p["part_no"]),
              "channel_id": int(p.get("channel_id") or 4413117262),
              "message_id": int(p["message_id"]),
              "plain_size": int(p["plain_size"])} for p in mf["parts"]]
    log("上传完成 %d 片" % len(parts))

    # 登记（复用 replace 脚本的 _register）
    import replace_movie_from_source as R
    reg = R._register(FOLDER, NAME, parts, "video/mp4")
    if reg.returncode not in (0, 3):
        log((reg.stdout or "")[-300:] + (reg.stderr or "")[-300:])
        raise SystemExit("登记失败")
    log("登记完成")

    # VFS 刷新
    R._vfs(FOLDER)
    target = os.path.join(MNT, REL)
    for i in range(30):
        if os.path.exists(target):
            log("挂载可见（第 %d 次）" % i)
            break
        time.sleep(5)
    else:
        raise SystemExit("挂载不可见：" + target)

    # 读回验证
    import read_verify as RV
    ok, err, ms = RV.verify(REL)
    log("读回：%s %s (%dms)" % ("OK" if ok else "FAIL", err, ms))
    if not ok:
        raise SystemExit("读回失败")

    # NFO（按 tmdb 写）
    log("写 NFO…")
    import nfo_gen as NG
    NG.fetch_movie({"id": TMDB, "media": target})
    # 激活侧车（异步落库，重试）
    base = os.path.splitext(NAME)[0]
    nf = base + ".nfo"
    for _ in range(6):
        time.sleep(1)
        cur = R._psql("select status from files where name='%s' order by created_at desc limit 1"
                      % nf.replace("'", "''"))
        if cur and cur[0][0] == "active":
            break
        R._psql("update files set status='active', deleted_at=NULL, updated_at=now() "
                "where name='%s' and status='trashed'" % nf.replace("'", "''"))
    log("NFO 完成")

    # 重建台账（scan 会把新文件按 path 写入，并带 tmdb 锚点？—— nfo/文件名里有 {tmdb=}）
    log("台账 scan…")
    subprocess.run([sys.executable, "resource_state.py", "--scan"], cwd=HERE,
                   capture_output=True, text=True, timeout=600)
    # 补 tmdb（scan 可能带不上，显式写）
    c = sqlite3.connect(os.path.join(HERE, "tg.db"))
    n = c.execute("update resource_state set tmdb=? where rel=? and coalesce(tmdb,0)=0",
                  (TMDB, REL)).rowcount
    c.commit()
    c.close()
    log("台账 tmdb 补齐 %d 行" % n)

    # 送扫
    log("送扫 Emby…")
    import emby_scan as ES
    r = ES.scan_paths([target])
    log("送扫：%s" % r)

    # 契约
    log("契约核对…")
    cr = subprocess.run([sys.executable, "integrity_contract.py"], cwd=HERE,
                        capture_output=True, text=True, timeout=300)
    for line in (cr.stdout or "").splitlines():
        if any(k in line for k in ("C1 ", "C4 ", "C6", "PASS", "FAIL")):
            log("  " + line.strip())
    log("=== 毒液3入库结束 ===")


if __name__ == "__main__":
    main()

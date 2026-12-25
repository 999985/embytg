#!/usr/bin/env python3
"""从 TG 自救：把「读不出来」的大文件重下再分片化上传。

为什么需要
----------
2026-12-01 实测：9 个文件读回 EIO，查下去不是字节坏了 —— 消息能读，
只是单条几 GB 的「大分片」让 teldrive 取一个 64KB 要拉整个分片，
120 秒后自己放弃（EIO）。这类文件在 Emby 里就是「点开转圈」。

修复不需要外部片源：字节就在我们自己的频道里。做法是
  ① 按 teldrive 的分片记录，把消息逐条下载到本地（顺序读，0.8–1.2MB/s）
  ② 校验总字节 == 文件大小，ffprobe 确认时长/分辨率没变
  ③ 用 pc_upload 分片化重传（32–64MiB/片，bot 池并发）
  ④ 删旧行与旧消息 → 登记新文件 → 读回验证

这样修完的文件和其他正常片一样，冷读秒开。

用法
  # 单个
  ./venv/bin/python repair_from_tg.py --name "牢笼鬼魂 (2026) - 1080p.mp4" --folder "Movies/其他片"
  # 只演练（下载+校验，不上传不登记）
  ./venv/bin/python repair_from_tg.py --name "..." --folder "..." --dry
"""
import argparse
import asyncio
import json
import os
import re
import sqlite3
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
PIPE = "/opt/embytg/pipeline"
import sys as _sys
_sys.path.insert(0, PIPE)
from movie_layout import canonical_movie_folder, movie_dir

STORE_CH = 4413117262          # teldrive 内部裸 id（写库用）
TG_CH = -1004413117262         # TG 侧 id（读消息用）
WORK = os.path.join(HERE, "work", "repair-tg")


def q(sql):
    out = subprocess.run(
        ["docker", "exec", "-i", "teldrive-postgres", "psql", "-U", "teldrive",
         "-d", "teldrive", "-Atq", "-F", "\x01", "-c", sql],
        capture_output=True, text=True)
    if out.returncode != 0:
        raise RuntimeError(out.stderr[:300])
    return [l.split("\x01") for l in out.stdout.splitlines() if l.strip()]


def parts_of(name):
    rows = q("select fp.part_no, fp.message_id, fp.plain_size, f.id, f.size "
             "from files f join file_parts fp on fp.file_id=f.id "
             "where f.name='%s' and f.kind='file' and f.status='active' "
             "order by fp.part_no" % name.replace("'", "''"))
    if not rows:
        raise SystemExit("找不到文件：%s" % name)
    return [{"no": int(r[0]), "msg": int(r[1]), "size": int(r[2])} for r in rows], int(rows[0][4])


async def confirm_message(c, mid, tries=3, delay=2.5):
    """确认一条消息是真的没了，还是只是这一下没取到。

    2026-12-01：原来一次 get_messages 返回 None 就判「字节不可恢复」并拉黑。
    但 None 也可能是 FloodWait / 连接抖动 / 客户端还没预热 entity 造成的。
    把「暂时取不到」当成「永久没了」，会把能救的片子永久踢出修复队列 ——
    这种错不报错、不可逆，属于最难发现的一类。

    判据：连续 tries 次都取不到（中间隔 delay 秒）才算没了。
    """
    import asyncio as _a
    for i in range(tries):
        try:
            msgs = await c.get_messages(TG_CH, ids=[mid])
            m = msgs[0] if msgs else None
            if m is not None and m.media is not None:
                return m
        except Exception:                                      # noqa: BLE001
            pass
        if i < tries - 1:
            await _a.sleep(delay)
    return None


async def download(name, parts, total, out_dir):
    from telethon import TelegramClient
    from telethon.sessions import StringSession
    sess = os.environ.get("TG_SESSION_STRING")
    if not sess:
        raise SystemExit("缺 TG_SESSION_STRING（先 source runner.env）")
    os.makedirs(out_dir, exist_ok=True)
    out = os.path.join(out_dir, name)
    # 断点续传：半路被打断很正常，3.67GB 每次从 0 重来太贵。
    written = os.path.getsize(out) if os.path.exists(out) else 0
    done = 0
    t0 = time.time()
    async with TelegramClient(StringSession(sess), int(os.environ.get("TG_API_ID") or 0),
                              os.environ.get("TG_API_HASH")) as c:
        with open(out, "ab" if written else "wb") as f:
            acc = 0
            for p in parts:
                if written >= acc + p["size"]:
                    acc += p["size"]
                    continue
                start_in_part = max(0, written - acc)
                got = start_in_part
                last = time.time()
                # 消息可能已被删（历史清理/误删）→ get_messages 返回 None。
                # 这种情况没有别的字节来源，必须明确报出来而不是抛 AttributeError。
                m = await confirm_message(c, p["msg"])
                if m is None:
                    print("    ! 分片 %d 的消息 %d 连续三次取不到（判定字节不可恢复）"
                          % (p["no"], p["msg"]), flush=True)
                    raise SystemExit(40)
                async for chunk in c.iter_download(
                        m.media,
                        offset=start_in_part, request_size=512 * 1024,
                        file_size=p["size"]):
                    f.write(chunk)
                    got += len(chunk)
                    done += len(chunk)
                    if time.time() - last > 30:
                        last = time.time()
                        print("    %d/%d  %.2f MB/s" % (done, total,
                              done / 1e6 / max(1e-6, time.time() - t0)), flush=True)
                acc += p["size"]
                if got < p["size"]:
                    print("    ! 第 %d 片只拿到 %d/%d（续传点已记录）"
                          % (p["no"], got, p["size"]), flush=True)
                    return out
    return out


async def download_from_chat(chat, msg_id, name, out_dir):
    """从别的频道按消息 id 取单条文件；返回 (本地路径, 总字节)。"""
    from telethon import TelegramClient
    from telethon.sessions import StringSession
    import json as _json

    s = _json.loads(os.environ["TG_SESSION_JSON"]) if os.environ.get("TG_SESSION_JSON") else None
    api_id = int(os.environ.get("TG_API_ID") or 0)
    api_hash = os.environ.get("TG_API_HASH")
    os.makedirs(out_dir, exist_ok=True)
    dest = os.path.join(out_dir, name)
    async with TelegramClient(StringSession(os.environ["TG_SESSION_STRING"]), api_id, api_hash) as c:
        ent = await c.get_entity(chat)
        m = await c.get_messages(ent, ids=[msg_id])
        m = m[0] if isinstance(m, list) else m
        if m is None or not m.file:
            raise SystemExit("源频道 %s 的消息 %d 不存在或不是文件" % (chat, msg_id))
        total = int(m.file.size or 0)
        print("  源文件 %s / %.2f GB" % (getattr(m.file, "name", "?"), total / 1e9), flush=True)
        if os.path.exists(dest) and os.path.getsize(dest) == total:
            print("  本地已有同尺寸副本，跳过下载", flush=True)
            return dest, total
        tmp = dest + ".part"
        done = os.path.getsize(tmp) if os.path.exists(tmp) else 0
        last = [done, time.time()]
        def _prog(cur, tot):
            now = time.time()
            if now - last[1] >= 15:
                spd = (cur - last[0]) / max(1e-6, now - last[1]) / 1e6
                print("    %5.1f%% %.2f MB/s" % (100.0 * cur / max(1, tot), spd), flush=True)
                last[0], last[1] = cur, now
        await c.download_media(m, file=tmp, progress_callback=_prog)
        os.replace(tmp, dest)
    return dest, int(os.path.getsize(dest))


def probe(path):
    r = subprocess.run(["ffprobe", "-v", "error", "-show_entries",
                        "format=duration,size", "-show_entries",
                        "stream=width,height,codec_name", "-of", "json", path],
                       capture_output=True, text=True)
    try:
        d = json.loads(r.stdout or "{}")
    except Exception:                                          # noqa: BLE001
        return {}
    fmt = d.get("format") or {}
    st = (d.get("streams") or [{}])[0]
    return {"duration": float(fmt.get("duration") or 0), "size": int(fmt.get("size") or 0),
            "width": st.get("width"), "height": st.get("height"), "vcodec": st.get("codec_name")}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--name", required=True, help="teldrive 里的完整文件名")
    ap.add_argument("--folder", required=True, help="目标目录，如 Movies/其他片")
    ap.add_argument("--dry", action="store_true")
    ap.add_argument("--jobs", type=int, default=4)
    ap.add_argument("--src-chat", default=None,
                    help="从别的频道取字节（如 yingji）：频道用户名或 id")
    ap.add_argument("--src-msg", type=int, default=0, help="该频道里的消息 id")
    a = ap.parse_args()
    if a.folder.strip('/').startswith('Movies/'):
        raw_folder = a.folder.strip('/')
        if raw_folder.count('/') == 1 and os.environ.get("EMBYTG_MOVIE_LAYOUT", "root_title").strip().lower() == "root_title":
            con = sqlite3.connect("file:%s/tg.db?mode=ro" % PIPE, uri=True, timeout=30)
            try:
                rows = con.execute(
                    "select rel from resource_state where kind='movie' and rel like ?",
                    ("Movies/%/" + a.name,)
                ).fetchall()
            finally:
                con.close()
            if len(rows) != 1:
                raise SystemExit("genre-only repair folder is ambiguous or missing in resource_state: %s (%d)" % (a.name, len(rows)))
            old_folder = rows[0][0].rsplit("/", 1)[0]
            a.folder = canonical_movie_folder(old_folder)
        else:
            a.folder = canonical_movie_folder(a.folder)

    # 固定目录：按时间戳建目录会让「续传」永远失效（每次都是新目录、从 0 开始）。
    out_dir = os.path.join(WORK, "cache")

    if a.src_msg:
        # 我们自己频道里的消息已经没了（平台侧删除，全频道按大小也搜不到），
        # 但同样的字节还在别的频道里。直接从源频道拉一份，后面流程完全一样。
        print("== %s ==" % a.name)
        print("  从 %s 的消息 %d 取字节" % (a.src_chat, a.src_msg), flush=True)
        t0 = time.time()
        path, total = asyncio.run(download_from_chat(a.src_chat, a.src_msg, a.name, out_dir))
        got = os.path.getsize(path)
        print("  下载完成 %.2f GB，用时 %.0f 分，均速 %.2f MB/s"
              % (got / 1e9, (time.time() - t0) / 60,
                 got / 1e6 / max(1e-6, time.time() - t0)), flush=True)
        if got != total:
            raise SystemExit("字节不符：%d != %d（不继续）" % (got, total))
        return _finish(a, path, total, t0)

    parts, total = parts_of(a.name)
    print("== %s ==" % a.name)
    print("  分片 %d 个，共 %.2f GB（最大分片 %.2f GB）"
          % (len(parts), total / 1e9, max(p["size"] for p in parts) / 1e9), flush=True)

    t0 = time.time()
    path = asyncio.run(download(a.name, parts, total, out_dir))
    got = os.path.getsize(path)
    print("  下载完成 %.2f GB，用时 %.0f 分，均速 %.2f MB/s"
          % (got / 1e9, (time.time() - t0) / 60, got / 1e6 / max(1e-6, time.time() - t0)), flush=True)
    if got != total:
        # 2026-12-02：有 4 个文件的 TG 实际字节比 teldrive 记录的多 0.02–0.05%
        # （釜山行 2,046,511,920 vs 2,045,586,632）。原因基本可以确定：
        # 这些片子当初是以「视频」消息上传的，Telegram 侧做了处理，实际字节
        # 与登记时的 size 不一致 —— 这也正是 teldrive 按错位区间取字节、
        # 读起来挂死的原因。内容本身是好的（ffprobe 能读出 115.9 分钟）。
        # 所以：差值 ≤1% 且能 ffprobe 出时长，就继续（重传后 size 会重新登记）。
        _diff = abs(got - total)
        _tol = max(2 * 1024 ** 2, int(total * 0.01))
        _d = 0
        try:
            _r = subprocess.run(["ffprobe", "-v", "error", "-show_entries",
                                 "format=duration", "-of", "csv=p=0", path],
                                capture_output=True, text=True, timeout=180)
            _d = float((_r.stdout or "0").strip() or 0)
        except Exception:                                     # noqa: BLE001
            _d = 0
        if _diff <= _tol and _d > 60:
            print("  ! 字节差 %d（%.3f%%），但 ffprobe 可读 %.1f 分钟 → 继续"
                  % (_diff, 100.0 * _diff / max(1, total), _d / 60), flush=True)
        else:
            raise SystemExit("字节不符：%d != %d（差值超限且 ffprobe 读不出，不继续）"
                             % (got, total))
    return _finish(a, path, total, t0)


def _finish(a, path, total, t0):
    """取到字节之后的全部收尾：校验 → 删旧 → 重传 → 登记 → 侧车 → 读回 → 送扫。

    抽成函数是因为取字节有两条来源：自己频道的分片、别人的频道单条消息
    （自家消息被平台删掉、但同样字节还存在别处时走后者）。收尾必须完全一致。
    """

    # 2026-12-02：抽 _finish 时把 `meta = probe(path)` 落在 main 里没带过来，
    # 于是任何一次收尾都会 NameError（空枪拼接完就撞在这）。补回来。
    got = os.path.getsize(path)      # 本地副本清理要用，抽函数时漏掉了
    meta = probe(path)
    print("  校验 %s 秒 / %sx%s / %s" % (meta.get("duration"), meta.get("width"),
                                        meta.get("height"), meta.get("vcodec")), flush=True)
    if not meta.get("duration"):
        raise SystemExit("ffprobe 读不出时长（不继续）")
    if a.dry:
        print("  [dry] 停在这里，文件在 %s" % path)
        return

    # 先删旧（字节已在本地，删了也不会丢），再按原名重传：
    # 用 .repair 之类的临时名会跟原条目并存，Emby 里变成两部片。
    rel = a.folder.rstrip("/") + "/" + a.name
    print("  删除旧条目 %s …" % rel[-46:], flush=True)
    d = subprocess.run([sys.executable, os.path.join(PIPE, "drop_old.py"),
                        "--path", rel, "--force"], capture_output=True, text=True)
    print("   " + " ".join((d.stdout or "").split())[-140:], flush=True)

    import faststart_upload
    cmd = [sys.executable, os.path.join(HERE, "pc_upload.py"), path,
           "--name", a.name, "--chunk-mib", "64", "--jobs", str(a.jobs),
           "--session-slot", "1", "--store-ch", str(STORE_CH)]
    print("  上传（分片 64MiB，%d 并发）…" % a.jobs, flush=True)
    r = faststart_upload.run_pc_upload(cmd, path, cwd=HERE, capture_output=True, text=True)
    if r.returncode != 0:
        print((r.stdout or "")[-400:], flush=True)
        raise SystemExit("上传失败 rc=%d" % r.returncode)
    man = None
    for line in (r.stdout or "").splitlines():
        if line.startswith("MANIFEST="):
            man = line.split("=", 1)[1].strip()
    if not man or not os.path.exists(man):
        raise SystemExit("没拿到 manifest")

    print("  登记 …", flush=True)
    with open(man, "rb") as f:
        reg = subprocess.run([sys.executable, os.path.join(PIPE, "pc_register.py"),
                              "--folders", a.folder], stdin=f, capture_output=True, text=True)
    if reg.returncode != 0:
        print((reg.stdout or "")[-300:], (reg.stderr or "")[-300:], flush=True)
        raise SystemExit("登记失败（本地副本仍在 %s）" % path)
    print("  已登记：%s" % (reg.stdout or "").strip()[-120:], flush=True)

    # 2026-12-02 空枪：drop_old 删掉旧文件后，它所在的那层「电影同名目录」
    # 也一起进了回收站；随后 register 把新文件挂在这个 trashed 目录下，
    # 结果文件在库里是 active、在挂载上却完全看不见（Emby PathNotFound）。
    # 这里把父链上被软删的目录恢复成 active。
    _rel_parts = a.folder.strip("/").split("/")
    _psql = ["docker", "exec", "-i", "teldrive-postgres", "psql", "-U", "teldrive",
             "-d", "teldrive", "-Atq"]
    _r = subprocess.run(_psql + ["-c", "update files set status='active', deleted_at=null "
                                 "where kind='folder' and status<>'active' and name in (%s) "
                                 "returning name" %
                                 ",".join("'%s'" % x.replace("'", "''") for x in _rel_parts)],
                        capture_output=True, text=True)
    if (_r.stdout or "").strip():
        print("  恢复被软删的父目录：%s" % (",".join(x.strip() for x in _r.stdout.split() if x.strip()))[:80],
              flush=True)

    # 侧车：drop_old 把旧的 .nfo/-poster 一起删了，重传的只有视频。
    # 不补 NFO 的话，修完的片子在 Emby 里没简介没海报，契约 C4 立刻报缺
    # （2026-12-01 牢笼鬼魂修好后就是这样缺了一套）。
    try:
        sys.path.insert(0, PIPE)
        import nfo_gen as NG
        import re as _re
        mm = _re.search(r"\{tmdb=(\d+)\}", a.name)
        tid = int(mm.group(1)) if mm else 0
        media = os.path.join("/opt/embytg/mnt/embytg", rel)
        _it, _res = NG.fetch_movie({"id": tid, "media": media})
        print("  侧车：%s" % ("已写 " + os.path.basename((_res or {}).get("nfo") or "") if _res else "缺 TMDB，写最小 NFO"),
              flush=True)
    except Exception as _e:                                    # noqa: BLE001
        print("  侧车跳过：%s" % str(_e)[:50], flush=True)

    # 读回验证：修完必须当场证明能修，否则等于没修
    sys.path.insert(0, PIPE)
    import read_verify as RV
    ok, err, ms = RV.verify(rel)
    print("  读回：%s %s（%d ms）" % ("OK" if ok else "FAIL", err, ms), flush=True)
    if not ok:
        raise SystemExit("重传后仍读不出来（本地副本 %s）" % path)
    # 本地副本用完即删：一部 3-4GB，留着会把磁盘吃光（实测 12GB 告警）
    try:
        os.remove(path)
        print("  本地副本已清理（省 %.2f GB）" % (got / 1e9), flush=True)
        os.rmdir(os.path.dirname(path))
    except Exception as _e:                                # noqa: BLE001
        print("  本地副本清理跳过：%s" % str(_e)[:40], flush=True)
    # 送扫：修好的文件对 Emby 来说是「新路径」，不扫就永远看不见
    # （实测：不完美逃脱修好后对账报「缺失条目」，因为没人告诉 Emby）。
    try:
        sys.path.insert(0, PIPE)
        import emby_scan as ES
        r = ES.scan_paths([os.path.join("/opt/embytg/mnt/embytg", rel)])
        print("  送扫：%s" % {k: v for k, v in (r or {}).items()
                              if k in ("Created", "Refreshed", "PathNotFound")}, flush=True)
    except Exception as _e:                                    # noqa: BLE001
        print("  送扫跳过：%s" % str(_e)[:44], flush=True)

    print("== 修复完成：%s ==" % a.name)


if __name__ == "__main__":
    main()

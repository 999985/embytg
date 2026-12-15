#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""调用本项目已有的 pc_upload.py；GitHub runner 只换 Telegram 会话来源。"""
import argparse
from contextlib import ExitStack
import hashlib
import shutil
import tempfile
import json
import os
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))

# 测试会用 importlib 从路径直接加载本模块，此时 runner 目录不在 sys.path 上
if HERE not in sys.path:
    sys.path.insert(0, HERE)
from quality_tier import quality_from_dims, qual_of  # noqa: E402


def realign_target_to_name(job, new_name):
    """改名后把 target_rel / folders / key 一起改，保持收尾契约自洽。

    2026-12-03 事故（狐妖小红娘 S01E01）：这里只改了 job["name"]，target_rel /
    key / quality 还是老画质，gha_finish 的 `basename(target_rel) != name` 每轮
    都抛「manifest.name 与 target_rel 不一致」，5 轮后 claim 被隔离、430MB 分片
    成了 TG 里的孤儿。改名是一个原子操作：文件名、目标路径、父目录、state_key
    必须同时变更，缺一个就是永久 FAIL。
    """
    tr = str(job.get("target_rel") or "").replace("\\", "/")
    folders = str(job.get("folders") or "").replace("\\", "/")
    key = str(job.get("key") or "")
    if not tr or not folders or not key:
        raise SystemExit("改名时缺少 target_rel/folders/key，拒绝继续（否则收尾必失败）")
    import posixpath
    parent = posixpath.dirname(tr)
    if parent != folders:
        raise SystemExit("改名前 target_rel 与 folders 已不一致: %s vs %s" % (tr, folders))
    job["name"] = new_name
    job["target_rel"] = posixpath.join(parent, new_name)
    job["folders"] = parent
    # key 的末段就是画质（state_key_for 的构造：...|<quality>），按新文件名重算
    job["key"] = key.rsplit("|", 1)[0] + "|" + qual_of(new_name)
    return job


def check_paths_consistent(job):
    """上传前自检：名字/路径/状态键三者必须同源，否则收尾注定 FAIL。

    放在上传之前是有意的 —— 这类不一致每轮都会在原样失败，等到 56 分钟的
    慢号上传跑完再发现，就是一笔纯浪费。
    """
    import posixpath
    name = str(job.get("name") or "")
    tr = str(job.get("target_rel") or "").replace("\\", "/")
    folders = str(job.get("folders") or "").replace("\\", "/")
    key = str(job.get("key") or "")
    if not name or not tr or not folders or not key:
        raise SystemExit("job 缺少 name/target_rel/folders/key")
    if posixpath.basename(tr) != name:
        raise SystemExit("job.name 与 target_rel 不一致: %s vs %s" % (name, tr))
    if posixpath.dirname(tr) != folders:
        raise SystemExit("job.folders 与 target_rel 不一致: %s vs %s" % (folders, tr))
    if key.rsplit("|", 1)[-1] != qual_of(name):
        raise SystemExit("job.key 末段与文件名画质不一致: %s vs %s" % (key, name))




def upload_session_slot(job, environ=None):
    """这条 lane 上传时该用哪个 session 槽位。

    2026-12-04（AuthKeyDuplicated 根因）：**号与机器绑死。**
    账号 3-6 归属 AWS 节点，甲骨文本机只有 slot1/2 的号；旧的多会话模式
    让本机 lane 从全部 session 里按权重挑 —— 12-04 01:45 slot2 的 job 挑到
    account3，与 AWS lane3 双 IP 并发，account3(9001644822) 被永久废掉。
    所以本机 lane 一律用自己的号（RUNNER_SLOT）；没有绑定（手工/GHA）才用
    job 里全局池分配的槽位。
    """
    env = os.environ if environ is None else environ
    try:
        local = int(env.get("RUNNER_SLOT") or 0)
    except (TypeError, ValueError):
        local = 0
    if local:
        return local
    try:
        return int(job.get("tg_session_slot") or 0)
    except (TypeError, ValueError):
        return 0


def _mani_dir():
    return os.getenv("TG_MANIFEST_DIR", os.path.join(HERE, "_manifests"))


def zero_progress(src):
    """E164：本次 attempt 一个分片都没落地时返回 True。

    判据只看 pc_upload 自己写的 manifest 里 parts 是否为空 —— 不看日志文本
    （日志格式会变，manifest 是契约）。读不到 manifest 一律返回 False，
    宁可多试一次，也不要因为路径问题把正常失败判成零进展。
    """
    base = os.path.splitext(os.path.basename(src))[0]
    path = os.path.join(_mani_dir(), base + ".json")
    try:
        with open(path, encoding="utf-8") as f:
            mani = json.load(f)
    except (OSError, ValueError):
        return False
    return not (mani.get("parts") or [])


def mp4_layout(path):
    if os.path.splitext(path)[1].lower() not in ('.mp4', '.mov', '.m4v'):
        return 'other'
    try:
        with open(path, 'rb', buffering=0) as stream:
            end = os.fstat(stream.fileno()).st_size
            offset = 0
            first = None
            for _ in range(128):
                stream.seek(offset)
                header = stream.read(16)
                if len(header) < 8:
                    break
                size = int.from_bytes(header[:4], 'big')
                kind = header[4:8]
                minimum = 8
                if size == 1:
                    minimum = 16
                    size = int.from_bytes(header[8:16], 'big')
                elif size == 0:
                    size = end - offset
                if size < minimum or size > end - offset:
                    break
                if kind in (b'mdat', b'moov') and size > minimum:
                    if first and first != kind:
                        return 'faststart' if first == b'moov' else 'tail_moov'
                    first = kind
                offset += size
    except OSError:
        pass
    return 'unknown'


def prepare_faststart(src, folder):
    import fcntl
    base = os.path.splitext(os.path.basename(src))[0]
    manifest = os.path.join(_mani_dir(), base + '.json')
    if os.path.exists(manifest):
        with open(manifest, encoding='utf-8') as stream:
            previous = json.load(stream)
        if not isinstance(previous, dict) or previous.get('parts') or previous.get('resume_sparse'):
            return src
    size = os.stat(src).st_size
    reserve = max(8, int(os.getenv('DISK_HEADROOM_GB', '15'))) << 30
    with open('/run/lock/embytg-faststart.lock', 'a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if shutil.disk_usage(folder).free < size + reserve:
            return src
        output = os.path.join(folder, 'candidate.mp4')
        def execute(*args):
            return subprocess.run(['ionice', '-c3', 'nice', '-n', '15', *args],
                                  check=True, capture_output=True, timeout=120).stdout
        execute('qt-faststart', src, output)
        if os.stat(output).st_size != size or mp4_layout(output) != 'faststart':
            return src
        def streams(path):
            return execute('ffmpeg', '-nostdin', '-v', 'error', '-xerror', '-i', path,
                           '-map', '0', '-c', 'copy', '-f', 'streamhash', '-hash', 'sha256', '-')
        original = streams(src)
        if not original or original != streams(output) or shutil.disk_usage(folder).free < reserve:
            return src
        digest = hashlib.sha256(os.fsencode(base) + b'\0')
        with open(output, 'rb') as stream:
            for chunk in iter(lambda: stream.read(1 << 20), b''):
                digest.update(chunk)
        optimized = os.path.join(folder, 'faststart-' + digest.hexdigest() + '.mp4')
        os.replace(output, optimized)
        return optimized


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--job", required=True)
    ap.add_argument("--media-dir", required=True)
    ap.add_argument("--manifest-out", required=True)
    a = ap.parse_args()
    payload = json.load(open(a.job, encoding="utf-8"))
    job = payload.get("job") if payload.get("ok") and isinstance(payload.get("job"), dict) else payload
    src = os.path.join(a.media_dir, job["name"])
    if not os.path.exists(src):
        raise SystemExit("媒体不存在: %s" % src)
    # 入库闸：按实测宽高纠正虚高标签（源站声称 2160p、实际 1920×816 那种）。
    # 必须在调 pc_upload 之前改，因为下面会校验 manifest.name == job["name"]。
    # 改名必须连带 target_rel/folders/key 一起改（见 realign_target_to_name）。
    try:
        from pc_upload import _correct_name_quality
        _fixed, _chg = _correct_name_quality(job["name"], src)
        if _chg:
            print("  画质纠正：名=%s 实测=%s → %s" % (_chg[0], _chg[1], os.path.basename(_fixed)),
                  flush=True)
            realign_target_to_name(job, _fixed)
    except Exception as _e:                                    # noqa: BLE001
        print("  （画质纠正跳过：%s）" % str(_e)[:60], flush=True)
    check_paths_consistent(job)
    return upload_with_layout(a, job, src)


def upload_with_layout(args, job, src):
    if src.lower().endswith('.mp4') and mp4_layout(src) == 'tail_moov':
        with ExitStack() as stack:
            try:
                folder = stack.enter_context(tempfile.TemporaryDirectory(dir=args.media_dir))
                optimized = prepare_faststart(src, folder)
            except (OSError, ValueError, ImportError, subprocess.SubprocessError) as error:
                print('faststart skipped:', error, file=sys.stderr)
            else:
                if optimized != src:
                    return upload_media(args, job, optimized)
    return upload_media(args, job, src)


def upload_media(a, job, src):
    cmd = [sys.executable, os.path.join(HERE, "pc_upload.py"), src,
           "--name", job["name"],
           "--chunk-mib", os.getenv("TG_CHUNK_MIB", "512"),
           "--jobs", os.getenv("TG_UPLOAD_JOBS", "6"),
           "--worker-timeout", os.getenv("TG_WORKER_TIMEOUT", "0")]
    # 2026-12-03：存储频道改成**候选列表**（job 指定在前，其余作后备）。
    # 服务端轮询分的 store_channel_id 不保证本号是管理员；pc_upload 会在开传前
    # 探测发言权限，挑第一个能发的频道，全不能发才以 rc=8 退出。
    _cands = []
    _pref = int(job.get("store_channel_id") or 0)
    if _pref:
        _cands.append(_pref)
    for _raw in (job.get("store_channels") or []):
        try:
            _v = int(_raw)
        except (TypeError, ValueError):
            continue
        if _v and _v not in _cands:
            _cands.append(_v)
    if _cands:
        cmd.extend(["--store-ch", ",".join(str(x) for x in _cands)])
    # 2026-12-04（AuthKeyDuplicated 根因）：**号与机器绑死。**
    # 本机 lane 只用自己的号；job 的全局池槽位仅在无本机绑定时兜底。
    # 详见 upload_session_slot()。
    session_slot = upload_session_slot(job)
    if session_slot:
        cmd.extend(["--session-slot", str(session_slot)])
    layout = mp4_layout(src)
    try:
        r = subprocess.run(cmd, cwd=HERE, timeout=int(os.getenv("TG_UPLOAD_TIMEOUT", "3600")),
                           env=dict(os.environ, EMBYTG_UPLOAD_RUN=str(job.get('run_id') or '')))
    except subprocess.TimeoutExpired:
        raise SystemExit("pc_upload 超时，保留已完成分片供下次续传")
    if r.returncode != 0:
        # 2026-12-03：rc=8 = 本号在所有候选存储频道都没有发言权。
        # 这是权限问题，重试同一号只会再失败；单独的退出码让上层能把它和
        # 「零进展/慢」分开统计，不再污染 ZERO_PROGRESS 口径。
        if r.returncode == 8:
            print("NO_ADMIN_CHANNEL 本号在所有候选存储频道都无发言权限，"
                  "跳过本轮（等给该号授权或加频道）")
            return 8
        # E164：零进展（一个分片都没落地）时不要在同一轮里重试第二次。
        # 实测 2026-11-17 05:48 终末的后宫 S01E04：attempt1 4 个区段全部
        # worker 超时（900s）落地 0 片，attempt2 结果完全相同，白占 lane 30 分钟。
        # 退出码 6 = 零进展，由 run_one.sh 决定跳过重试（文件留 _keep 下次硬链接复用）。
        if zero_progress(src):
            print("ZERO_PROGRESS 0 个分片落地，交由上层跳过重试（文件保留待复领）")
            return 6
        return r.returncode
    mani_dir = os.getenv("TG_MANIFEST_DIR", os.path.join(HERE, "_manifests"))
    base = os.path.splitext(os.path.basename(src))[0]
    path = os.path.join(mani_dir, base + ".json")
    if not os.path.exists(path):
        raise SystemExit("上传完成但找不到 manifest: %s" % path)
    with open(path, encoding="utf-8") as f:
        mani = json.load(f)
    required = ("actual_width", "actual_height", "actual_quality",
                "target_rel", "folders", "key", "quality")
    missing = [k for k in required if not job.get(k)]
    if missing:
        raise SystemExit("job 缺少真实画质/登记字段: %s" % ",".join(missing))
    if str(job["actual_quality"]).lower() != str(job["quality"]).lower():
        raise SystemExit("job 实测画质与目标画质不一致: %s != %s" % (
            job["actual_quality"], job["quality"]))
    # E214：两字段自洽不等于正确 —— 按宽高独立复算一次，堵死手写 job.json 的错标签。
    _derived = quality_from_dims(job["actual_width"], job["actual_height"])
    if str(job["actual_quality"]).lower() != _derived:
        raise SystemExit("job 实测画质与宽高不符: %s != %s (%sx%s)" % (
            job["actual_quality"], _derived,
            job["actual_width"], job["actual_height"]))
    if mani.get("name") != job["name"]:
        raise SystemExit("manifest.name 与修正后的 job.name 不一致")
    mani.update({
        "mp4_layout": layout,
        "actual_width": int(job["actual_width"]),
        "actual_height": int(job["actual_height"]),
        "actual_quality": job["actual_quality"],
        "target_rel": job["target_rel"],
        "folders": job["folders"],
        "key": job["key"],
        "quality": job["quality"],
        "source_reported_quality": job.get("source_reported_quality"),
    })
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(mani, f, ensure_ascii=False, indent=1)
    os.replace(tmp, path)
    with open(a.manifest_out, "w", encoding="utf-8") as f:
        f.write(path)
    print("MANIFEST=%s" % path)
    return 0


if __name__ == "__main__":
    sys.exit(main() or 0)

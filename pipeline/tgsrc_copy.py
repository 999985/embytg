#!/usr/bin/env python3
"""tgsrc_copy.py —— 从「禁止转发」的频道把片源搬到自己的存储频道。

## 为什么需要它（2026-11-18 实测）


    noforwards=True     但成员可以 get_messages
    也能 iter_download  实测两个频道各拉 512KB 成功（2.4GB / 3.9GB 的文件）

也就是说 **禁的是「转发」这个动作，不是「读取字节」**。所以办法是：
下载 → 用 pc_upload 重新上传到存储频道 → 按 teldrive 的 file_parts 登记。

代价：这条路**不为零流量**。转发（tgpipe）是服务器端引用，不产生出站；
复制要完整下载（入站，免费）+ 完整上传（出站，计 Oracle 10TB 额度）。

## 用法

        --dir "电影/测试" --name "测试.mp4" --dry     # 只看，不动
        --dir "电影/测试" --name "测试.mp4"           # 真搬
"""
import argparse
import asyncio
import json
import os
import re
import subprocess
import sys
import time

sys.path.insert(0, "/opt/embytg/pipeline")
import gha_state as GS                                     # noqa: E402
import tgpipe as TP                                        # noqa: E402

RUNNER = "/opt/embytg-runner"
ENV = os.path.join(RUNNER, "runner.env")


# 2026-11-20：上传超时必须是可被上层判定的失败，不能是 SystemExit。
# emos_import 的换号重试用的是 `except Exception`，而 SystemExit 继承 BaseException
# → 超时直接掀掉整个进程，换号/续传一次都没跑到（昨夜 8 个尝试里 7 个这样废掉）。
class UploadTimeout(RuntimeError):
    """progress = 本次尝试真正落地的区段数（None = 从输出里看不出来）。

    「慢但活着」和「僵死」必须分开：前者换号只会丢掉已传字节，后者换号才有意义。
    """

    def __init__(self, msg, progress=None):
        super().__init__(msg)
        self.progress = progress


class SlotBusy(RuntimeError):
    """该号的 TG 凭据正被**别的进程**持着（lane 在传），排一会儿队就能用。

    2026-12-12 夜窗事故：pc_upload 上传前查 cred_leases（slot:N / acct:指纹），
    被别的 owner 持着就 rc=9 拒绝；而 emos_import 把 rc=9 当「死号」→ 下载完
    1.3GB 的集直接丢、换下一集，整晚 4 集 0 产出。凭据被占是排队，不是号死。
    """


def _cred_busy(slot, env=None):
    """返回持有该 slot 凭据租约且仍然活着的 owner（None = 空闲）。

    真源是 cred_leases：pc_upload 只认这张表，gha_state 的 slot 文件与它不是
    同一份 →「slot_lease 成功但上传被拒 rc=9」就是两份锁打架的形状。
    """
    try:
        sys.path.insert(0, "/opt/embytg/pipeline")
        import slot_lease as _SL
    except Exception:                                          # noqa: BLE001
        return None
    try:
        _sess = session_for(env if env is not None else load_env(), slot)
        _cred = _SL.cred_of(_sess) if _sess else ""
    except Exception:                                          # noqa: BLE001
        _cred = ""
    keys = ["slot:%d" % int(slot)]
    if _cred:
        keys.append(_cred)
    try:
        c = _SL.conn()
    except Exception:                                          # noqa: BLE001
        return None
    try:
        for k in keys:
            try:
                r = c.execute("select owner, expires from cred_leases where key=?",
                              (k,)).fetchone()
            except Exception:                                  # noqa: BLE001
                continue
            if not r or float(r[1] or 0) <= time.time():
                continue
            owner = str(r[0] or "")
            if _owner_is_me(owner, _SL):
                continue
            return owner
        # E5xx：runner 槽位租约现在是 slot:N:<owner>（按 owner 区分机器），
        # 也要按 slot LIKE 查，否则生产 lane 的槽位锁看不见。
        for r in c.execute(
                "select owner, expires from cred_leases "
                "where slot=? and key like 'slot:%'", (int(slot),)).fetchall():
            if float(r[1] or 0) <= time.time():
                continue
            owner = str(r[0] or "")
            if _owner_is_me(owner, _SL):
                continue
            return owner
    finally:
        try:
            c.close()
        except Exception:                                      # noqa: BLE001
            pass
    return None


def _owner_is_me(owner, SL=None):
    """owner 里的 pid 就是本进程/本进程的子孙 → 不是别人，别自己挡自己。"""
    m = re.search(r"(\d+)$", str(owner or ""))
    if not m:
        return False
    pid = int(m.group(1))
    if pid == os.getpid():
        return True
    try:
        import psutil                                        # noqa: WPS433
        me = psutil.Process(os.getpid())
        kids = {c.pid for c in me.children(recursive=True)}
        return pid in kids
    except Exception:                                        # noqa: BLE001
        return False


def _owner_pid_alive(owner):
    """持有者进程还在吗。判不出来 → 当活着（宁可多等，不可抢别人的号）。"""
    m = re.search(r"(\d+)$", str(owner or ""))
    if not m:
        return True
    pid = int(m.group(1))
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except Exception:                                        # noqa: BLE001
        return True


def _ensure_session_env():
    """tg_pool.discover_sessions() 只认环境变量，而调用方通常只有 runner.env 的键值，
    并没有 export。不补这一步，池子永远是空的（实测 snapshot() → []）。"""
    if any(k.startswith("TG_SESSION_STRING") and v for k, v in os.environ.items()):
        return
    try:
        for k, v in load_env().items():
            if k.startswith("TG_SESSION_STRING") and v:
                os.environ[k] = v
    except Exception as _e:                                        # noqa: BLE001
        print("  ! 读 runner.env 失败: %s" % str(_e)[:80], flush=True)


def pool_snapshot():
    """上传池快照（线程/进程内直接可用；槽位号即 TG_SESSION_STRING_N 的 N）。"""
    _ensure_session_env()
    try:
        if RUNNER not in sys.path:
            sys.path.insert(0, RUNNER)
        import tg_pool as _pool                                    # noqa: WPS433
        return _pool.snapshot()
    except Exception as _e:                                        # noqa: BLE001
        print("  ! 读上传池失败（预算按默认吞吐估算）: %s" % str(_e)[:80], flush=True)
        return []


def slot_mbps(slot):
    """该 slot 单 worker 实测吞吐（MB/s）。0 = 池里还没有数据。"""
    for r in pool_snapshot():
        if int(r.get("slot") or 0) == int(slot or 0):
            return float(r.get("mbps") or 0)
    return 0.0


def upload_budget(size_bytes, mbps, jobs):
    """上传总预算：按「实测单 worker × 并发 × 0.6 折」推算，不再假设 8MB/s。

    昨夜实测 0.14-0.23MB/s（8 并发 → 整体约 1.1-1.8MB/s），1.3GB 在 1200s 里
    连一个 512MiB 区段都传不完：8 个尝试 7 个被杀，manifest 0 个区段。

    2026-11-24 修正：外层预算必须 ≥ pc_upload 自己的单区段预算
    （auto_worker_timeout：floor 1800 / cap 2700），否则「区段还在正常落地、
    外层先到 900s SIGKILL」——1.66GB 在 slot2 实测连续两轮都是这么废掉的。
    区段是并发跑的，整轮墙钟 ≈ 一个区段 + md5/登记开销。
    """
    try:
        jobs = max(1, int(jobs))
    except (TypeError, ValueError):
        jobs = 8
    try:
        mbps = float(mbps or 0)
    except (TypeError, ValueError):
        mbps = 0.0
    try:
        chunk = max(32, int(os.environ.get("EMOS_CHUNK_MIB") or 512)) * 1024 * 1024
    except ValueError:
        chunk = 512 * 1024 * 1024
    if mbps <= 0:
        per_chunk = 1800
    else:
        per_chunk = int(min(2700, max(1800, (chunk / 1e6) / max(0.05, mbps) * 1.8 + 180)))
    # 2026-12-12（磁盘/清理轮）：旧预算只按「一个区段」推算 —— 1.66GB@0.57MB/s 需要
    # 约 2900s，预算却恒定 900s，探针每轮准点 SIGKILL，E209 连续两轮被判「上传超时/死号」，
    # 1.66GB 文件滞留在 media.emos（白占盘 + 每轮多烧一次源站下载）。
    # 现在按 体积 ÷ 实际并发折算吞吐 估总时长；慢≠死，传得完就给够预算，仍受窗口剩余钳制。
    try:
        _sz = float(size_bytes or 0)
    except (TypeError, ValueError):
        _sz = 0.0
    try:
        _ej = max(1, int(jobs))
        if RUNNER not in sys.path:
            sys.path.append(RUNNER)
        import pc_upload as _pu                              # noqa: WPS433
        _ej = max(1, int(_pu.jobs_for_rate(mbps, jobs)))
    except Exception:                                        # noqa: BLE001
        _ej = 1                      # 算不出来就按单 worker 保守估，宁可预算偏大
    if _sz > 0 and mbps > 0:
        _need = (_sz / 1e6) / max(0.05, mbps * _ej) * 1.5 + 300
    else:
        _need = 0
    budget = max(per_chunk + 420, _need)
    _cap = int(os.environ.get("EMOS_UPLOAD_MAX_S", "5400") or 5400)
    return max(900, min(_cap, budget))


def manifest_parts_on_disk(path):
    """本文件在 pc_upload manifest 里已落地的区段数（磁盘真值，跨 slot 目录取最大）。

    2026-12-16（E663）：pc_upload 的 manifest 名是**去扩展名**的 basename + ".json"
    （pc_upload.py: base = os.path.splitext(os.path.basename(src))[0]）。超时后用
    stdout 里开头的「已完成 N」判活，读到的是**本轮开始时**的旧值（首次必为 0）；
    12-16 03:10–03:25 slot1 在 900s 探针里实落 8 段（_manifests/航海王 S01E245 - 2160p.json
    8 段）却被读成 0 → 判死号换号。超时判活改以磁盘 manifest 相对本次尝试的增量为准。
    """
    import glob
    import json as _json
    stem = os.path.splitext(os.path.basename(path))[0]
    best = 0
    for p in glob.glob(os.path.join(RUNNER, "_manifests*/%s.json" % stem)):
        try:
            with open(p, encoding="utf-8") as f:
                best = max(best, len((_json.load(f) or {}).get("parts") or []))
        except Exception:                                    # noqa: BLE001
            continue
    return best


def load_env(path=ENV):
    d = {}
    for line in open(path, encoding="utf-8"):
        line = line.strip()
        if "=" in line and not line.startswith("#"):
            k, v = line.split("=", 1)
            d[k] = v
    return d


def session_for(env, slot):
    return env["TG_SESSION_STRING"] if slot == 1 else env["TG_SESSION_STRING_%d" % slot]


async def fetch_one(env, slot, channel, msg_id, dest):
    from telethon import TelegramClient
    from telethon.sessions import StringSession
    client = TelegramClient(StringSession(session_for(env, slot)),
                            int(env["TG_API_ID"]), env["TG_API_HASH"])
    await client.connect()
    try:
        ent = await client.get_entity(channel)
        m = await client.get_messages(ent, ids=msg_id)
        if not m or not m.media:
            raise SystemExit("消息 %s 没有媒体" % msg_id)
        doc = m.document
        size = getattr(doc, "size", 0) or 0
        print("  源文件 %s  %.2f GB" % (msg_id, size / 1e9), flush=True)
        os.makedirs(os.path.dirname(dest), exist_ok=True)
        done = 0
        t0 = time.time()
        with open(dest, "wb") as f:
            async for chunk in client.iter_download(m, request_size=1024 * 1024):
                f.write(chunk)
                done += len(chunk)
                if done % (256 * 1024 * 1024) < 1024 * 1024:
                    el = max(time.time() - t0, 0.01)
                    print("    %.2f/%.2f GB  %.1f MB/s" % (done / 1e9, size / 1e9, done / el / 1e6),
                          flush=True)
        el = time.time() - t0
        print("  下载完成 %.2f GB  %.1f MB/s" % (done / 1e9, done / el / 1e6), flush=True)
        return dest
    finally:
        await client.disconnect()


def local_slots(env=None):
    """本机 runner.env 里**真实存在**的 session 槽号（pc_upload 只认这些）。

    2026-12-06 事故：emos_night 选号读的是全局 cred_leases 池（slot1-5，含 AWS
    lane 的凭据），而本机 runner.env 只有 TG_SESSION_STRING / _2 →
    `pc_upload.py --session-slot 3` 直接 SystemExit「在本机不存在（有：1,2）」，
    整夜 12 次 × 4 号全部白跑，完成 0/12（窗口 330 分钟）。

    判据放在源头：候选号必须先过「本机有没有这个 session」，与 pc_upload 同一份 env。
    """
    e = env if env is not None else load_env()
    out = set()
    for k in e:
        if k == "TG_SESSION_STRING":
            out.add(1)
        elif k.startswith("TG_SESSION_STRING_"):
            _n = k[len("TG_SESSION_STRING_"):]
            if _n.isdigit():
                out.add(int(_n))
    return out


def upload(env, slot, path):
    cmd = [os.path.join(RUNNER, "venv/bin/python"), os.path.join(RUNNER, "pc_upload.py"),
           path, "--session-slot", str(slot), "--store-ch", env["TG_STORE_CH"].split(",")[0]]
    # 2026-11-24：512MiB 分片在 0.4MB/s/worker 的号上要 20 分钟才落地第一个区段，
    # 而外层预算 ≤37 分钟 ——「看得出来在传但一个区段都没有」，和僵死无法区分。
    # 夜间窗口按 EMOS_CHUNK_MIB 用 128MiB：同样吞吐下 5 分钟一个区段，探针才判得准。
    _chunk = (os.environ.get("EMOS_CHUNK_MIB") or "").strip()
    if _chunk.isdigit():
        cmd += ["--chunk-mib", _chunk]
    env2 = dict(os.environ)
    env2.update({k: v for k, v in env.items()})
    print("  上传: %s" % " ".join(cmd[1:]), flush=True)
    # 2026-11-19：原来没有 timeout、且 capture_output 把进度全吞进内存 ——
    # 2.09GB 那单卡了 40 分钟，日志里既没进度也没报错，无从判断是慢还是死。
    # 现在按体积给预算（下限 20 分钟，按 8MB/s 估），超时就杀并打印尾部。
    try:
        _sz = os.path.getsize(path)
    except OSError:
        _sz = 0
    _jobs = int(os.environ.get("TG_UPLOAD_JOBS", "8") or 8)

    _progress_seen = [False]          # 已有区段落地 = 号活着；探针的使命到此为止

    def _budget_now():
        _b = upload_budget(_sz, slot_mbps(slot), _jobs)
        # 探针预算：第一个「没验证过今天还活着」的号，只给 EMOS_PROBE_S（默认 600s）。
        # 落地任何区段=活着，继续给它整预算；一个字节都没落地=死号，立刻换下一个。
        _p = int(os.environ.get("EMOS_PROBE_S", "0") or 0)
        if _p > 0 and not _progress_seen[0]:
            _b = min(_b, _p)
        # 2026-11-24：夜间窗口（EMOS_DEADLINE=epoch）不能把单次上传预算开到窗口之外，
        # 否则 systemd 到点 SIGTERM 连人带文件一起砍，日志里连「完成 x/y」都等不到。
        _d = (os.environ.get("EMOS_DEADLINE") or "").strip()
        if _d:
            try:
                _rem = float(_d) - time.time()
            except ValueError:
                _rem = None
            if _rem is not None:
                if _rem < 300:
                    raise UploadTimeout("窗口预算不足 300s，不做上传（slot%s）" % slot)
                _b = max(300, int(min(_b, _rem - 60)))
        return _b

    _lock_wait = float(os.environ.get("EMOS_LOCK_WAIT_S", "900") or 0)
    _waited = 0.0
    while True:
        _holder = _cred_busy(slot, env)
        if _holder and _owner_pid_alive(_holder) and _waited < _lock_wait:
            _step = max(5.0, min(20.0, _lock_wait - _waited))
            print("  slot%d 凭据正被 %s 持着（在传），排队等 %.0fs"
                  % (slot, _holder, _step), flush=True)
            time.sleep(_step)
            _waited += _step
            continue
        _budget = _budget_now()
        _parts_before = manifest_parts_on_disk(path)   # E663：超时判活用本轮磁盘增量
        try:
            r = subprocess.run(cmd, env=env2, capture_output=True, text=True, timeout=_budget)
        except subprocess.TimeoutExpired as _te:
            _tail = ((_te.stdout or b"") if isinstance(_te.stdout, bytes) else (_te.stdout or ""))
            if isinstance(_tail, bytes):
                _tail = _tail.decode("utf-8", "ignore")
            print("  上传超时（%ds，%.2fGB）：%s" % (_budget, _sz / 1e9, str(_tail)[-300:]), flush=True)
            # 从输出里判断这次到底是「慢但活着」还是「一个字节都没落地」
            _prog = None
            _m = re.search(r"已完成\s*(\d+)", str(_tail))
            _exist = len(re.findall(r"区段\s*\d+/\d+\s*已存在", str(_tail)))
            if _m:
                _prog = max(int(_m.group(1)), _exist)
            elif _exist:
                _prog = _exist
            # E663（2026-12-16）：上面的正则读到的是 stdout 开头的「已完成 N」（本轮
            # 开始时 manifest 的旧值，首次必为 0）；本轮真落地的区段在磁盘 manifest
            # 里（12-16 E245 实落 8 段却判死号）。加上本轮磁盘增量，取最大。
            _gained = max(0, manifest_parts_on_disk(path) - _parts_before)
            if _gained > (_prog or 0):
                _prog = _gained
            # 2026-12-12：超时但**有区段落地** = 慢但活着，不是死号。探针的目的只是
            # 「第一次判断这个号今天还活不活」，落地过就该解除钳制、按体积预算续传
            # （manifest 跨轮续传，已落地的区段不重传）。旧代码一律 raise →
            # 1.66GB@0.57MB/s 永远在 900s 被杀，E209 两轮 0 产出 + 1.66G 滞留。
            if _prog and _prog > 0 and not _progress_seen[0]:
                _progress_seen[0] = True
                print("  超时但有 %d 个区段落地 = 号活着（慢≠死）→ 解除探针钳制，"
                      "按体积预算续传" % _prog, flush=True)
                continue
            raise UploadTimeout("上传超时（%ds，%.2fGB，slot%s）" % (_budget, _sz / 1e9, slot),
                                progress=_prog)
        out = (r.stdout or "") + (r.stderr or "")
        # 凭据被别的进程占着 = 排队，不是号死（2026-12-12：昨夜两条 1.3GB 白下载都死在这里）
        if r.returncode == 9 or "SESSION_LEASED_ELSEWHERE" in out or "SESSION_LEASE_DENIED" in out:
            if _waited < _lock_wait:
                _step = max(5.0, min(20.0, _lock_wait - _waited))
                print("  slot%d 凭据被别的进程占用（rc=%s），排队等它交接（已等 %.0fs）"
                      % (slot, r.returncode, _waited), flush=True)
                time.sleep(_step)
                _waited += _step
                continue
            raise SlotBusy("slot%d 凭据被别的进程占用，等了 %.0fs 仍未交接" % (slot, _waited))
        break
    mani = ""
    for line in out.splitlines():
        if line.startswith("MANIFEST="):
            mani = line.split("=", 1)[1].strip()
    if r.returncode != 0 or not mani:
        print(out[-800:], flush=True)
        raise SystemExit("上传失败 rc=%s" % r.returncode)
    with open(mani, encoding="utf-8") as _mf:
        j = json.load(_mf)
    # parts 是 **list**（每项 part_no/message_id/channel_id/plain_size），按 part_no 排序
    raw = j["parts"]
    if isinstance(raw, dict):
        raw = list(raw.values())
    raw = sorted(raw, key=lambda x: int(x.get("part_no") or 0))
    return [(int(p["message_id"]), int(p["plain_size"])) for p in raw]


def register(dir_path, name, parts):
    parent = None
    for seg in dir_path.strip("/").split("/"):
        parent = TP.ensure_folder(seg, parent)
    fid, total = TP.register(parent, name, parts)
    print("  已登记 teldrive: %s  %s  %.2f GB" % (fid[:8], name, total / 1e9), flush=True)
    return fid


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--channel", required=True)
    ap.add_argument("--msg", type=int, required=True)
    ap.add_argument("--dir", required=True, help="teldrive 目标目录，如 电影/测试")
    ap.add_argument("--name", required=True)
    ap.add_argument("--slot", type=int, default=0)
    ap.add_argument("--dry", action="store_true")
    a = ap.parse_args()

    env = load_env()
    slot = a.slot
    if not slot:
        for n in (1, 2, 3, 4):
            if GS.slot_lease(n, "tgsrc-%d" % os.getpid(), ttl=7200):
                slot = n
                break
        if not slot:
            raise SystemExit("没有空闲 slot")
    else:
        if not GS.slot_lease(slot, "tgsrc-%d" % os.getpid(), ttl=7200):
            raise SystemExit("slot %d 被占用" % slot)
    rid = "tgsrc-%d" % os.getpid()
    try:
        if a.dry:
            print("  DRY: 会用 slot%d 从 @%s 拉 msg=%d，目标 %s/%s"
                  % (slot, a.channel, a.msg, a.dir, a.name))
            return 0
        dest = os.path.join(RUNNER, "media.slot%d" % slot, a.name)
        fetch_one_sync = asyncio.run(fetch_one(env, slot, a.channel, a.msg, dest))
        try:
            parts = upload(env, slot, fetch_one_sync)
        except UploadTimeout as _ex:
            print("  %s" % _ex, flush=True)
            return 1
        register(a.dir, a.name, parts)
        try:
            os.remove(fetch_one_sync)
        except OSError:
            pass
        return 0
    finally:
        GS.slot_release(slot, rid)


if __name__ == "__main__":
    sys.exit(main())

"""TG 凭据租约：同一时刻，一份凭据（用户 session / bot 池）只能被一台机器使用。

为什么按凭据而不是按 slot 编号（2026-12-03 修正，用户指出 PC 走 bot 上传）：
  甲骨文的 slot5 是用户号 9147143199；PC 的 slot5 是 bot 池（TG_SESSION_STRING_2..24）。
  编号相同、凭据完全不同。按编号锁会误伤：AWS 用了 slot5，PC 的 bot 池就被挡在外面，
  可它们毫无关系。所以租约的 key 必须是**凭据指纹**。

  key 规则：
    acct:<sha256(session)前12>   用户账号（甲骨文 / AWS 共用同一份）
    pc-bots                      PC 的 bot 池（整体算一份凭据）
    slot:<N>                     没给 cred 时的兼容写法

红线（唯一不能碰的）：同一份凭据被两台机器同时登录 → AuthKeyDuplicated，号直接废。

CLI：
  python3 slot_lease.py acquire --slot 5 --owner aws1 [--cred acct:xxxx] [--ttl 1800]
  python3 slot_lease.py renew   --slot 5 --owner aws1 [--cred ...]
  python3 slot_lease.py release --slot 5 --owner aws1 [--cred ...]
  python3 slot_lease.py claim   --owner pc --creds pc-bots,acct:aaaa
  python3 slot_lease.py list [--json] / reap
"""
import argparse
import hashlib
import json
import os
import re
import socket
import sqlite3
import sys
import time

DB = os.environ.get("EMBYTG_DB") or "/opt/embytg/pipeline/tg.db"
DEFAULT_TTL = 1800
# E377：tg.db 的写锁可能被大事务（reconcile/resource_state）占住 >30s。
# 租约 CLI 一次失败就会把 slot 白白锁到 TTL（30 分钟），acquire 失败还会
# 让 runner「无租约继续」——同一 session 双登录 = AuthKeyDuplicated 废号。
# 所以：连接仍设 busy_timeout，另加有限次重试（只对 locked/busy 生效）。
LEASE_BUSY_MS = int(os.environ.get("EMBYTG_LEASE_BUSY_MS") or 30000)
LEASE_RETRY = max(1, int(os.environ.get("EMBYTG_LEASE_RETRY") or 3))
# 死持有者回收的宽限（秒）：刚 acquire 的租约先不判死，避免 exec 空窗误杀。
DEAD_OWNER_GRACE = float(os.environ.get("EMBYTG_LEASE_DEAD_GRACE") or 90)

SCHEMA = """
create table if not exists cred_leases (
    key        text primary key,
    slot       integer,
    owner      text not null,
    host       text not null,
    since      real not null,
    expires    real not null,
    note       text default ''
)
"""


def cred_of(session):
    """用户账号的凭据指纹。"""
    return "acct:" + hashlib.sha256(session.encode("utf-8")).hexdigest()[:12]


def key_for(slot, cred=""):
    """凭据指纹或兼容的 slot:N 键（外部工具用）。"""
    return cred or ("slot:%d" % slot)


def _eff_key(slot, owner, cred=""):
    """租约主键：给了凭据指纹（acct:… / pc-bots）就用它；
    没给（run_one 的 runner 槽位租约）按 owner 区分 —— 这样不同机器（如 PC 的
    bot 池与 qwenpaw 的用户号）都用 slot5 也不会互相挡。slot:N 只留作兼容/手动工具。
    """
    return cred or ("slot:%d:%s" % (slot, owner))


def _is_lock_err(e):
    s = str(e).lower()
    return "locked" in s or "busy" in s


def _retry(fn, what="lease"):
    """对 database is locked/busy 做有限次退避重试（E377）。

    只重试锁冲突，别把「表不存在」「约束冲突」也重放。失败时把最后一条
    错误写到 stderr（run_one 的 lease_release 只看 rc，不看输出）。
    """
    last = None
    for i in range(LEASE_RETRY):
        try:
            return fn()
        except sqlite3.OperationalError as e:
            if not _is_lock_err(e):
                raise
            last = e
            if i < LEASE_RETRY - 1:
                time.sleep(2.0 * (i + 1))
    sys.stderr.write("slot_lease: %s failed after %d attempts: %s\n"
                     % (what, LEASE_RETRY, last))
    raise last if last is not None else RuntimeError("slot_lease: %s failed" % what)


def conn():
    c = sqlite3.connect(DB, timeout=max(5.0, LEASE_BUSY_MS / 1000.0))
    # 建连后任何一步失败（busy_timeout pragma、只读探测、建表）都必须关掉再抛 ——
    # 否则 _retry 每次重试都留一个未关的连接（实测：acquire 撞锁重试一轮漏一个，
    # GC 时才冒 `unclosed database`，测试侧表现为别人的 stderr 里多几行）。
    try:
        c.execute("PRAGMA busy_timeout=%d" % LEASE_BUSY_MS)
        # E377：原来每次调用都执行 CREATE TABLE IF NOT EXISTS —— 那是写锁，
        # 十几个 runner 每 20s 轮一次，纯属自己跟自己抢。改成只读探测，
        # 只有真的缺表（全新库）才建。
        try:
            c.execute("select 1 from cred_leases limit 0")
        except sqlite3.OperationalError as e:
            if "no such table" not in str(e).lower():
                raise
            c.execute(SCHEMA)
            c.commit()
    except BaseException:
        c.close()
        raise
    return c


_OWNER_PID_RE = re.compile(r"-(\d+)$")


def owner_pid(owner):
    """从 owner 里取进程号：pc_upload-<host>-<pid> / pc_upload-<pid> / drop-old-<pid>。"""
    m = _OWNER_PID_RE.search(str(owner or ""))
    return int(m.group(1)) if m else 0


def pid_alive(pid):
    """pid 还活着吗。认不出（0/1）或查不了时返回 True —— 宁可少回收。"""
    try:
        pid = int(pid or 0)
    except (TypeError, ValueError):
        return True
    if pid <= 1:
        return True
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return True
    return True


def owner_is_local(owner):
    """owner 是不是本机进程。远端 owner 带的是它自己的 hostname，一律不碰。"""
    o = str(owner or "")
    if not o:
        return False
    if re.fullmatch(r"(pc_upload|drop-old)-\d+", o):
        return True                      # 旧格式：客户端节点没有 pipeline 目录，只可能是本机
    me = ""
    try:
        me = socket.gethostname()
    except Exception:                    # noqa: BLE001
        me = ""
    if o == "localhost" or (me and o == me):
        return True
    # 新格式 <tool>-<host>-<pid>：host 段必须**整段等于**本机 hostname。
    # 原来用 `me in o` 子串匹配，本机 hostname 恰好叫 "localhost" 时任何
    # "…-localhost-…" 都算本机（同机多进程的租约互相被当成「自己人」，
    # 2026-12-10 pc_upload 闸门因此放行了同机的第二个进程）。
    # 2026-12-11（E502）：runner 的槽位租约原来 owner=$(hostname)="localhost"，
    # 没有 pid、没有机器段 —— 结果 (a) pc_upload 的闸门把「别的本机进程」当自己人
    # 放行，(b) 崩掉的 runner 租约只能等满 TTL 才回收。改成 runner-<host>-<pid>。
    m = re.fullmatch(r"(?:pc_upload|drop-old|runner)-(.+)-(\d+)", o)
    if m:
        return bool(me) and (m.group(1) == me
                             or (m.group(1) == "localhost" and me == "localhost"))
    return bool(me) and me != "localhost" and me in o


def reap_dead_owners(c, now=None):
    """回收「持有者进程已死」的租约（2026-12-09，产能官）。

    事故形状：slot5 06:08 ZERO_PROGRESS 上传失败后，pc_upload 进程死了，但
    `acct:<指纹>` 租约还挂着 expires=+1800s —— 06:10–06:38 slot5 连续 15 轮
    no_session（约 30 分钟零产量），时长恰好等于 TTL。旧版 _reap 只按
    `expires < now` 回收，死进程的租约必须等满 TTL 才放，期间该号谁也拿不到。

    三条同时成立才删：
      ① owner 里带进程号，且该 owner 属于本机（远端 owner 一律不碰）；
      ② 该 pid 在 /proc 里已不存在；
      ③ since 已超过 DEAD_OWNER_GRACE（防止「刚 acquire、还没 exec」的空窗误杀）。
    方向必须偏保守：误放生 = 同一 session 双 IP 登录 = AuthKeyDuplicated 废号。
    """
    base = now or time.time()
    freed = 0
    rows = c.execute("select key, owner, since from cred_leases").fetchall()
    for key, owner, since in rows:
        pid = owner_pid(owner)
        if not pid or not owner_is_local(owner):
            continue
        if base - float(since or 0) < DEAD_OWNER_GRACE:
            continue
        if pid_alive(pid):
            continue
        freed += c.execute("delete from cred_leases where key=? and owner=?",
                           (key, owner)).rowcount or 0
    return freed


def _reap(c):
    n = c.execute("delete from cred_leases where expires < ?", (time.time(),)).rowcount
    n += reap_dead_owners(c)
    c.commit()
    return n


def reap(c):
    return _retry(lambda: _reap(c), "reap")


def live_local_acct_conflict(c, slot, now=None, owner=""):
    """同一 slot 上有没有**活着的本机进程**持有的 acct 租约。

    2026-12-11（E502）实测：b1 换片脚本 21:15:14 拿到 slot1 的 acct 锁，run_one
    21:15:19 仍然拿到 slot:1，两条路同时用同一个号；runner 白下 1.36GB，到上传口
    才被 SESSION_LEASED_ELSEWHERE 打回 rc=9（3 分钟 + 1.36GB 纯浪费，且同时段
    双进程同号上传是 AuthKeyDuplicated 的口子）。

    根因：`slot:N` 与 `acct:<指纹>` 是同一张表里的两把锁，写的人各写一把、谁也不
    看对方。这个函数补「拿 slot 锁时看 acct」的方向；反方向（先拿 acct 后拿 slot）
    由 pc_upload 的闸门 + 抢到 acct 后回查 slot 兜住。两边都是「先写再回查」，
    因此即使同时通过预检，后写完的一方必然看见对方并让路。

    只认「本机 + 带 pid + 进程还活着」的 acct 行：远端机器的行（node2 的 slot4/5）
    与死进程的残留行都不算冲突 —— 前者是不同的号，后者 acquire 里的 reap 会收。
    """
    now = time.time() if now is None else now
    for r in c.execute("select key, owner, host, since, expires from cred_leases "
                       "where slot=? and key like 'acct:%'", (int(slot),)).fetchall():
        k, o, exp = str(r[0]), str(r[1] or ""), float(r[4] or 0)
        if exp <= now or o == owner:
            continue
        if not owner_is_local(o):
            continue
        pid = owner_pid(o)
        if pid and pid != os.getpid() and pid_alive(pid):
            return (k, o, str(r[2] or ""), float(r[3] or 0), exp)
    return None


def _pid_of_owner(owner):
    m = re.search(r"(\d+)$", str(owner or ""))
    return int(m.group(1)) if m else 0


def _pid_ppid(pid):
    try:
        with open("/proc/%d/stat" % int(pid), encoding="utf-8", errors="ignore") as f:
            s = f.read()
        return int(s.rsplit(")", 1)[1].split()[1])
    except Exception:                                          # noqa: BLE001
        return 0


def _is_descendant_of(owner, ancestor):
    """owner 的进程是不是 ancestor 的子孙（夜窗的 pc_upload 子进程要能用自己的号）。"""
    pid = _pid_of_owner(owner)
    anc = _pid_of_owner(ancestor)
    if not pid or not anc or pid == anc:
        return pid == anc and pid != 0
    seen = set()
    cur = pid
    while cur and cur not in seen:
        seen.add(cur)
        if cur == anc:
            return True
        if cur <= 1:
            break
        cur = _pid_ppid(cur)
    return False


def _reserve_holder(slot):
    """gha_state 预约旗（.gha_slots/slotN.lock.reserve）的持有者；没有/过期/持有者已死 → None。

    2026-12-12（夜窗 2/12 事故）：emos_night 立旗后，本机固定槽 lane（run_one.sh 直接
    调 slot_lease acquire）**根本看不见这面旗**，继续领同一个号 → 夜窗整晚在
    「预约号正被上一集使用，等 20s」里空转。旗是控制面唯一的「这号我要用」声明，
    所有领号路径都必须看它。
    """
    try:
        sys.path.insert(0, "/opt/embytg/pipeline")
        import gha_state as _GS
    except Exception:                                          # noqa: BLE001
        return None
    try:
        pth = _GS._slot_reserve_path(int(slot))
        with open(pth, encoding="utf-8") as f:
            d = json.load(f) or {}
        holder = str(d.get("holder") or "")
        exp = float(d.get("ts") or 0) + float(d.get("ttl") or 0)
    except Exception:                                          # noqa: BLE001
        return None
    if not holder or time.time() >= exp:
        return None
    pid = _pid_of_owner(holder)
    if pid:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return None                                        # 立旗的进程没了 → 旗不挡
        except Exception:                                      # noqa: BLE001
            pass
    return holder


def acquire(slot, owner, ttl=DEFAULT_TTL, note="", cred=""):
    key = _eff_key(slot, owner, cred)
    host = socket.gethostname()

    def _do():
        c = conn()
        try:
            _reap(c)
            now = time.time()        # 重试时重新取，TTL 不能被退避时间吃掉
            # 预约旗优先：旗有效期内的号不许别人领（立旗者本人及其子进程除外）。
            _rsv = _reserve_holder(int(slot))
            _fill_override = (
                str(_rsv or "").startswith("emos-night-") and
                str(note or "") == "fill-first"
            )
            if (_rsv and str(_rsv) != str(owner) and
                    not _is_descendant_of(owner, _rsv) and not _fill_override):
                return False, ("slot:%d" % int(slot), _rsv, host, now, now + ttl)
            row = c.execute("select owner, expires from cred_leases where key=?", (key,)).fetchone()
            ok = False
            if row is None:
                c.execute("insert into cred_leases(key, slot, owner, host, since, expires, note) "
                          "values(?,?,?,?,?,?,?)", (key, slot, owner, host, now, now + ttl, note))
                ok = True
            elif row[0] == owner:
                c.execute("update cred_leases set expires=?, host=?, slot=? where key=?",
                          (now + ttl, host, slot, key))
                ok = True
            c.commit()
            if ok and not cred:
                # E502：只拿 slot 锁的人（run_one）必须看见同槽的 acct 锁。
                # 回查放在 commit 之后：后写的一方一定能看见先写的，先写的一方
                # 由对方的对称回查让路，TOCTOU 窗口被两侧回查夹死。
                conflict = live_local_acct_conflict(c, slot, now, owner)
                if conflict:
                    note_row = c.execute("select note from cred_leases where key=? and owner=?",
                                         (key, owner)).fetchone()
                    if not ((note_row[0] or "").startswith("reserved") if note_row else False):
                        c.execute("delete from cred_leases where key=? and owner=?", (key, owner))
                    c.commit()
                    return False, conflict
            row = c.execute("select key, owner, host, since, expires from cred_leases where key=?",
                            (key,)).fetchone()
            return ok, row
        finally:
            c.close()
    return _retry(_do, "acquire")


def renew(slot, owner, ttl=DEFAULT_TTL, cred=""):
    key = _eff_key(slot, owner, cred)

    def _do():
        c = conn()
        try:
            # 预留（note 以 reserved 开头）的 key 不能被普通续约把有效期缩回 30 分钟，
            # 否则预留窗口一过就失效。续约只延不缩。
            row = c.execute("select note, expires from cred_leases where key=? and owner=?",
                            (key, owner)).fetchone()
            if row and (row[0] or "").startswith("reserved"):
                exp = max(float(row[1] or 0), time.time() + ttl)
            else:
                exp = time.time() + ttl
            n = c.execute("update cred_leases set expires=? where key=? and owner=?",
                          (exp, key, owner)).rowcount
            c.commit()
            return n > 0
        finally:
            c.close()
    return _retry(_do, "renew")


def release(slot, owner, cred=""):
    key = _eff_key(slot, owner, cred)

    def _do():
        c = conn()
        try:
            # 预留的 key 不因「跑完一轮释放」而消失 —— slot1 与 teldrive 共用同一个号，
            # 一旦放开，另一台机器的动态 lane 就会拿它登录，同 session 双登录 = 废号。
            row = c.execute("select note from cred_leases where key=? and owner=?",
                            (key, owner)).fetchone()
            if row and (row[0] or "").startswith("reserved"):
                return False
            n = c.execute("delete from cred_leases where key=? and owner=?",
                          (key, owner)).rowcount
            c.commit()
            return n > 0
        finally:
            c.close()
    return _retry(_do, "release")


def claim(owner, creds, ttl=DEFAULT_TTL, note=""):
    """按给定凭据列表，抢第一个空闲的。"""
    for cred in creds:
        slot = 0
        if cred.startswith("slot:"):
            try:
                slot = int(cred.split(":", 1)[1])
            except ValueError:
                slot = 0
        ok, row = acquire(slot, owner, ttl, note, cred)
        if ok:
            return cred, row
    return None, None


def listing():
    c = conn()
    reap(c)
    rows = c.execute("select key, slot, owner, host, since, expires, note "
                     "from cred_leases order by key").fetchall()
    c.close()
    now = time.time()
    return [{"key": r[0], "slot": r[1], "owner": r[2], "host": r[3],
             "since": r[4], "expires": r[5], "ttl_left": int(r[5] - now), "note": r[6]} for r in rows]


def slot_busy(slot, now=None, c=None):
    """该 slot 上有没有「活着的别人」占着凭据租约 / 预约旗。

    2027-01-02（E7xx）：slot2 被换片 pc_upload 持 acct 租约 65 分钟期间，
    embytg-runner@2 仍每 ~4 分钟领一次 fill → 下完 1.3GB → 上传口才被
    SESSION_LEASED_ELSEWHERE 打回 rc=9（今天 11 次白下载 + claim_no_done P1）。
    run_one 领活前必须问一次，口径与 pc_upload 的 lease_conflict 一致：
    未过期 + 持有者活着（本机带 pid 才判死）就算占。
    返回 (key, owner) / ("reserve", holder) / None。
    """
    now = time.time() if now is None else now
    rsv = _reserve_holder(int(slot))
    if rsv:
        return ("reserve", rsv)
    own = c is None
    if own:
        c = conn()
    try:
        try:
            reap(c)
        except Exception:                                      # noqa: BLE001
            pass
        rows = c.execute(
            "select key, slot, owner, host, since, expires from cred_leases"
        ).fetchall()
    finally:
        if own:
            c.close()
    for r in rows:
        key, s, owner, exp = str(r[0] or ""), r[1], str(r[2] or ""), float(r[5] or 0)
        if not (s == int(slot) or key == "slot:%d" % int(slot)
                or key.startswith("slot:%d:" % int(slot))):
            continue
        if exp <= now:
            continue
        pid = owner_pid(owner)
        if pid and owner_is_local(owner) and not pid_alive(pid):
            continue
        return (key, owner)
    return None


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("acquire", "renew", "release"):
        p = sub.add_parser(name)
        p.add_argument("--slot", type=int, required=True)
        p.add_argument("--owner", required=True)
        p.add_argument("--cred", default="")
        if name != "release":
            p.add_argument("--ttl", type=int, default=DEFAULT_TTL)
        if name == "acquire":
            p.add_argument("--note", default="")
    p = sub.add_parser("list")
    p.add_argument("--json", action="store_true")
    p = sub.add_parser("busy")
    p.add_argument("--slot", type=int, required=True)
    sub.add_parser("reap")
    p = sub.add_parser("claim")
    p.add_argument("--owner", required=True)
    p.add_argument("--creds", required=True)
    p.add_argument("--ttl", type=int, default=DEFAULT_TTL)
    p.add_argument("--note", default="")
    a = ap.parse_args()

    if a.cmd == "acquire":
        ok, row = acquire(a.slot, a.owner, a.ttl, a.note, a.cred)
        print(json.dumps({"ok": ok, "key": _eff_key(a.slot, a.owner, a.cred), "holder": row}, ensure_ascii=False))
        return 0 if ok else 1
    if a.cmd == "renew":
        print(json.dumps({"ok": renew(a.slot, a.owner, a.ttl, a.cred), "key": _eff_key(a.slot, a.owner, a.cred)}))
        return 0
    if a.cmd == "release":
        print(json.dumps({"ok": release(a.slot, a.owner, a.cred), "key": _eff_key(a.slot, a.owner, a.cred)}))
        return 0
    if a.cmd == "claim":
        creds = [x.strip() for x in a.creds.split(",") if x.strip()]
        key, row = claim(a.owner, creds, a.ttl, a.note)
        print(json.dumps({"key": key, "holder": row}, ensure_ascii=False))
        return 0 if key else 1
    if a.cmd == "reap":
        c = conn()
        print(json.dumps({"reaped": reap(c)}))
        c.close()
        return 0
    if a.cmd == "busy":
        hit = slot_busy(a.slot)
        if hit:
            print("%s %s" % (hit[0], hit[1]))
            return 1
        return 0
    rows = listing()
    if a.json:
        print(json.dumps(rows, ensure_ascii=False, indent=1))
    else:
        if not rows:
            print("  （无租约，所有凭据空闲）")
        for r in rows:
            print("  %-18s slot%-2s %-12s 剩 %5ds  %s"
                  % (r["key"], r["slot"], r["owner"], r["ttl_left"], r["note"]))
    return 0


if __name__ == "__main__":
    sys.exit(main())

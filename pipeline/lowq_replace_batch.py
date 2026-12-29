#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""lowq_replace_batch.py —— 把「低于兜底线」的电影逐部换源。

用户 2026-12-08：「记忆大师 其他 emby 都有啊 为什么不把这 33 部替换完」

流程（全部走既有唯一出口，不新造轮子）：
  1. 从 resource_state 算出低码率电影（口径与覆盖看板 view=low 完全一致）
  2. movie_source_probe.py --rel 探测各源，拿候选（含 size/dur/mbps/tier/codec）
  3. 选片规则：mbps ≥ max(兜底线×1.3, 现值×1.5)，且体积 ≤ 单部上限
     （默认 12GB，LOWQ_MAX_GB 可覆盖），在合格候选里取**体积最小**的
     （质量达标就行，不为多出来的码率多传几十 GB）
  4. replace_movie_from_source.py --src --src-id --rel --min-minutes 执行换片
     （它内部完成 上传→旧片改名 .dup→NFO→送扫→台账→drop_old）

用法：
  python3 lowq_replace_batch.py --limit 1            # 先试一部
  python3 lowq_replace_batch.py --all                # 全部 33 部
  python3 lowq_replace_batch.py --all --dry          # 只探测不换
"""
import argparse
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import time

import pt_reject
import quality_gate as QG


def wait_for_playback_idle():
    gate = os.path.join(os.path.dirname(os.path.abspath(__file__)), "playback_upload_gate.py")
    while True:
        proc = subprocess.run([sys.executable, gate], capture_output=True, text=True, timeout=60)
        try:
            state = json.loads(proc.stdout or "{}")
        except Exception:
            state = {"allow": False, "reason": "playback_gate_invalid_output"}
        if state.get("allow"):
            return state
        log("播放中，低码换片等待：%s" % state.get("reason", "unknown"))
        time.sleep(max(15, int(state.get("wait_sec") or 45)))

HERE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(HERE, "tg.db")
LOG = os.path.join(HERE, "logs", "lowq_replace.log")
PROD_LOG = LOG                      # 生产默认路径（E675/E692 测试进程守卫比较用）
LOG_ENV = "TG_LOWQ_REPLACE_LOG"     # 用例/排查把日志指到临时文件
OUT = os.path.join(HERE, "logs", "lowq_replace_result_%s.json" % time.strftime("%Y%m%d_%H%M"))
FLOOR = QG.STOCK_MIN_MBPS   # E592：达标线唯一真源

# 死胡同记忆（2026-12-10 指挥官）：27 部低于兜底线的片里绝大多数是**确定性死胡同**
# （无更好候选 / 候选全超 12GB / 候选全是死链），而每晚 01:10 仍逐部重探一遍：
# 01:13–03:22 烧 2 小时、约 30 次源站解析，收益 3 部。同一个源不会在同一晚突然变好，
# 所以按**片子 rel** 落一份带 TTL 的拒绝名单（存储复用 pt_reject.Store，不另造轮子）。
# TTL 按原因分：确定性（无候选/都不达标）7 天；可能是暂时性的（死链/换片失败）1 天。
# 到期自动重试；`--ignore-reject` 可强制全量重探。
REJ = pt_reject.Store(os.path.join(HERE, "state", "lowq_reject.json"), ttl_days=7,
                      stem="lowq_reject")
REJ_TTL = {"no_candidate": 7, "no_better": 7, "dead_links": 1, "fail": 1}


def upload_priority_gate():
    """Return (allowed, reason); lowq must yield to every upload lane."""
    if os.environ.get("EMBYTG_LOWQ_ALLOW") == "1":
        return True, "explicit_override"
    systemctl = shutil.which("systemctl")
    if systemctl and os.path.isdir("/run/systemd/system"):
        for unit in ("embytg-runner.service", "embytg-runner@2.service"):
            try:
                r = subprocess.run([systemctl, "is-active", "--quiet", unit],
                                   stdout=subprocess.DEVNULL,
                                   stderr=subprocess.DEVNULL, timeout=10)
            except (OSError, subprocess.SubprocessError):
                return False, "runner_state_unknown"
            if r.returncode == 0:
                return False, "runner_active:%s" % unit
    try:
        import slot_lease as SL
        con = SL.conn()
        try:
            row = con.execute(
                "select 1 from cred_leases where expires>? limit 1",
                (time.time(),)).fetchone()
        finally:
            con.close()
        if row:
            return False, "cred_lease_active"
    except Exception:  # noqa: BLE001
        return False, "cred_lease_unknown"
    return True, "idle"


def tier_of(w, h):
    """四档粗表（1440p 折成 1080p，属往低报）。

    E556：判档委托唯一口径 `quality_gate.tier_canon`。本模块的 FLOOR 只有
    2160p/1080p/720p 三档键，1440p 不落地（否则会掉进 `FLOOR.get(t, 0.4)`
    的兜底，把真 1440p 片按 SD 地板放过去）。手抄的 `w>=1700` 曾把 1728x720
    当 1080p，low_movies 会拿 1080p 地板去洗一部 720p 片。
    """
    t = QG.tier_canon(w or 0, h or 0)
    return "SD" if t == "sd" else ("1080p" if t == "1440p" else t)


def low_movies():
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=30)
    rows = con.execute("select rel,size,dur_sec,width,height from resource_state "
                       "where rel like 'Movies/%'").fetchall()
    con.close()
    out = []
    for rel, size, dur, w, h in rows:
        if not dur:
            continue
        mbps = (size * 8 / 1e6) / dur
        t = tier_of(w, h)
        if mbps < FLOOR.get(t, 0.4):
            out.append({"rel": rel, "mbps": round(mbps, 2), "tier": t,
                        "floor": FLOOR.get(t, 0.4), "gb": round(size / 1e9, 2)})
    out.sort(key=lambda x: x["mbps"] - x["floor"])
    return out


def log(msg):
    line = "%s %s" % (time.strftime("%H:%M:%S"), msg)
    print(line, flush=True)
    p = os.environ.get(LOG_ENV) or LOG
    if QG.refuse_prod_log("lowq_replace_batch", LOG_ENV, PROD_LOG, p):
        return
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p, "a", encoding="utf-8") as f:
        f.write(line + "\n")


def probe(rel):
    tmp = "/tmp/lowq_probe_%d.json" % abs(hash(rel))
    r = subprocess.run([sys.executable, os.path.join(HERE, "movie_source_probe.py"),
                        "--rel", rel, "--json", tmp],
                       cwd=HERE, capture_output=True, text=True, timeout=1800)
    if not os.path.exists(tmp):
        return None, (r.stdout or r.stderr or "")[-160:]
    try:
        d = json.load(open(tmp, encoding="utf-8"))
    except Exception:                                          # noqa: BLE001
        return None, "json 解析失败"
    it = (d.get("items") or [{}])[0]
    cands = it.get("better") or []
    if not cands:
        return None, "无更好候选"
    return cands, "候选 %d" % len(cands)


_LOGIN_FAIL_TTL = 300.0        # 登录失败只记这么久，过期重试（见 _base_token docstring）


def _base_token():
    """按源标签取 (base, token)，**走源自己的出口代理**。

    2026-12-10（本轮实测）：`cf.sfcj.org` / `yuntv` 本机直连登录是 **HTTP 403**
    （geo 封禁），`config/source_proxy.json` 里这两家配了
    `socks5h://127.0.0.1:11083`；同一份账号走代理 `POST /Users/AuthenticateByName`
    就是 200 + AccessToken。而这里原来只调 `src_login.login()` 直连 →
    两家永远返回 None → `verify()` 一律报「登录失败」→ 那一轮里 4 个 cf 候选 +
    2 个 yuntv 候选被记成 `dead_links`（= 该部当晚白跳过，且诊断指向片子而不是出口）。

    修法（与 `src_token_refresh` 同一条唯一出口，不另造轮子）：
      ① 先用手上已有的存档 token（`sources_probe.json`，零请求）；
      ② 没有就按 `source_proxy.json` 的代理登录一次，成功后 `save_token` 落盘复用；
      ③ 仍不行才回落直连 `src_login.login()`（无代理的源行为不变）。
    另外：失败**不再永久缓存**。旧实现 `cache[label] = None` 会把一次抖动放大成
    「整轮这个源全死」，现在只记 `LOWQ_LOGIN_FAIL_TTL`（默认 300s），过期重试。
    """
    import src_login
    import movie_source_probe as P
    with open(os.path.join(HERE, "config/sources.json"), encoding="utf-8") as fh:
        d = json.load(fh)
    ss = d if isinstance(d, list) else d.get("sources", [])
    cache, fails = {}, {}

    def _login_via_proxy(base, src, label):
        proxy = P._proxy_for(label)
        if not proxy:
            return ""
        body = json.dumps({"Username": src.get("user"), str(src.get("pw_field") or "Pw"): src.get("pw")}).encode()
        clients = []
        try:
            import source_policy
            pol = source_policy.get(label) or {}
            if pol.get("client"):
                clients.append(pol["client"])
        except Exception:                                      # noqa: BLE001
            pass
        clients += [c for c in P.CLIENT_NAMES if c not in clients]
        for cl in clients:
            code, raw = P._post(base + "/Users/AuthenticateByName", body,
                                proxy=proxy, client=str(cl or ""))
            try:
                tok = json.loads(raw).get("AccessToken") or ""
            except Exception:                                  # noqa: BLE001
                tok = ""
            if tok:
                try:
                    src_login.save_token(label, base, tok)
                except Exception:                              # noqa: BLE001
                    pass
                return tok
        return ""

    def get(label, refresh=False):
        now = time.time()
        if refresh:
            cache.pop(label, None)
            fails.pop(label, None)
        if label in cache:
            return cache[label]
        if label in fails and now - fails[label] < _LOGIN_FAIL_TTL:
            return None
        src = next((x for x in ss if x.get("label") == label), None)
        if not src:
            return None
        for u in src.get("urls") or []:
            base = u.rstrip("/")
            tok = ""
            if not refresh:
                try:
                    tok = P._archived_token(label) or ""
                except Exception:                              # noqa: BLE001
                    tok = ""
            if not tok:
                tok = _login_via_proxy(base, src, label)
            if not tok:
                try:
                    tok = src_login.login(u, src.get("user"), src.get("pw"), pw_field=str(src.get("pw_field") or "Pw")) or ""
                except Exception:                              # noqa: BLE001
                    tok = ""
            if tok:
                cache[label] = (base, tok)
                return cache[label]
        fails[label] = now
        return None
    return get


_GET_SRC = None


def _src(label, refresh=False):
    """懒加载：模块导入不再对每个源各登录一次（测试也不会打真站）。"""
    global _GET_SRC
    if _GET_SRC is None:
        _GET_SRC = _base_token()
    return _GET_SRC(label, refresh=refresh)


def _stream_probe(base, tok, vid, label):
    """拉 2KB 真数据。**源站配了出口代理就带上**，否则 geo 封禁的源恒 403。"""
    url = "%s/Videos/%s/stream?Static=true&api_key=%s" % (base, vid, tok)
    cmd = ["curl", "-sSL", "-o", "/dev/null", "-w", "%{http_code} %{size_download}",
           "-r", "0-2048", "--max-time", "40"]
    # 2026-12-13（E-hq）：**必须带 UA**。302 落点是 `media.emby.pro`（Cloudflare 背后的
    # 静态回源），它对 `curl/*` 和空 UA 一律返回 **403 + 10 字节**，对 Emby/Hills UA
    # 返回 206 + 真数据（实测同一 URL：UA=Hills 206/2049B，UA=curl 403/10B）。
    # 不带 UA 时每一部换成真 4K 的片都被判「候选全部拉不动」，8 部低于兜底线的电影
    # 全进死胡同，整条换片车道每晚 0 成功——是判据错，不是源死。
    # UA 复用 movie_source_probe.UA（与 src_login / replace_movie_from_source 同一条）。
    try:
        import movie_source_probe as _P
        _ua = _P.UA
    except Exception:                                          # noqa: BLE001
        # 兜底也必须是**非 curl** 的 UA：CDN 只认客户端 UA，空 UA 等于 403。
        _ua = "Hills Windows/1.5.1 (windows; 19041.vb_release.191206-1406)"
    if _ua:
        cmd += ["-A", _ua]
    try:
        import movie_source_probe as P
        proxy = P._proxy_for(label)
    except Exception:                                          # noqa: BLE001
        proxy = ""
    if proxy:
        cmd += ["--socks5-hostname",
                proxy.replace("socks5h://", "").replace("socks5://", "")]
    cmd.append(url)
    r = subprocess.run(cmd, capture_output=True, text=True)
    parts = (r.stdout or "").split()
    if len(parts) == 2:
        try:
            return parts[0], "%s %s" % (parts[0], parts[1]), int(parts[1])
        except ValueError:
            return parts[0], " ".join(parts)[:40], 0
    return "0", (r.stdout or r.stderr or "")[:40], 0


def verify(c):
    """真去拉 2KB：源站里大量 smartstrm 死链，元数据能查、下载 404。"""
    lab = c["source"]
    ses = _src(lab)
    if not ses:
        return False, "登录失败"
    for attempt in (0, 1):
        base, tok = ses
        code, why, n = _stream_probe(base, tok, c["id"], lab)
        if code in ("200", "206") and n > 0:
            return True, "ok"
        # 401/403 也可能是存档 token 过期/换 IP：重登一次再判，别把好候选当死链
        if attempt == 0 and code in ("401", "403"):
            ses = _src(lab, refresh=True)
            if not ses:
                return False, "登录失败"
            continue
        return False, why
    return False, "登录失败"


def _max_gb():
    """单部换片体积上限（GB），默认 12，可用 LOWQ_MAX_GB 覆盖。

    2026-12-10：默认值曾是 30GB，而同一函数的 docstring 与 2026-12-08 的注释
    都写着「≤12GB / 15GB 要 2 小时且会僵死」—— 文档口径从未生效。实测 12-10
    01:13 那轮：3 部失败全是 22.7 / 24.1 / 27.3 GB 的 aaa remux（下载 17–25 分钟
    只拿到 0.00GB，ffprobe 读不出），3 部成功全是 1.4–2.6GB。上限落到文档口径，
    既避开必僵死的大文件，也不让单部片吃掉 8%–15% 的日出口额度。
    """
    try:
        return float(os.environ.get("LOWQ_MAX_GB") or 12.0)
    except (TypeError, ValueError):
        return 12.0


def pick(cands, cur_mbps, floor, cur_tier, max_gb=None):
    """质量达标（≥max(兜底×1.3, 现值×1.5)）→ 体积 ≤ max_gb（默认 12GB）→ 优先 2160p → 体积小的优先。
    当前是假 4K（2160p 但码率低于兜底）时，允许换成真 1080p 高码率。"""
    if max_gb is None:
        max_gb = _max_gb()
    need = max(floor * 1.3, cur_mbps * 1.5)
    ok = [c for c in cands if (c.get("mbps") or 0) >= need
          and 0 < (c.get("size") or 0) <= max_gb * 1e9]
    if not ok:
        return None
    # 2026-12-08：**先看体积，再看档位。**
    # 上传是瓶颈（实测 slot 1.9–2.6MB/s，15GB 要 2 小时且会僵死），
    # 而"够用的画质"只需要 ≥max(兜底×1.3, 现值×1.5)。同档位里挑最小的，
    # 只有体积相近（差 20% 内）才用更高档位决胜。
    ok.sort(key=lambda c: (c.get("size") or 0))
    small = ok[0].get("size") or 0
    near = [c for c in ok if (c.get("size") or 0) <= small * 1.2]
    rank = {"2160p": 3, "1080p": 2, "720p": 1, "SD": 0}
    near.sort(key=lambda c: -rank.get(c.get("tier"), 0))
    return near


def _psql(sql):
    r = subprocess.run(["docker", "exec", "-i", "teldrive-postgres", "psql", "-U", "teldrive",
                        "-d", "teldrive", "-Atq", "-c", sql], capture_output=True, text=True)
    return (r.stdout or "").strip()


def heal_cascade(rel):
    """换片后 Emby 删旧条目会按 base name 级联软删同名新文件（E309 同款）。
    这里回读一次，发现 trashed 立刻恢复。"""
    base = os.path.basename(rel)
    q = "'" + base.replace("'", "''") + "'"
    st = _psql("select status from files where name=%s order by created_at desc limit 1" % q)
    if st == "active":
        return True, "active"
    if not st:
        return False, "行不存在"
    _psql("update files set status='active', deleted_at=null where name=%s" % q)
    folder = os.path.dirname(rel)
    subprocess.run(["rclone", "rc", "vfs/forget", "--config", "/opt/embytg/config/rclone.conf",
                    "dir=" + folder], capture_output=True)
    subprocess.run(["rclone", "rc", "vfs/refresh", "--config", "/opt/embytg/config/rclone.conf",
                    "dir=" + folder, "recursive=true"], capture_output=True)
    return True, "已恢复（曾被级联软删）"



def budget_left():
    """本机出口还剩多少 GB（唯一判定入口 ingest_quota.left_gb → budget_gate）。

    2026-12-08（E425）：本脚本自己只有「单次运行 --max-gb」的局部预算，
    从不问机器日额度 —— 18:02 本机出口已 354.5/309GB 时它还在拉 15GB 的片。
    取不到闸门返回 None（不拦，和 budget_unknown 口径一致）。
    """
    try:
        import ingest_quota
        return float(ingest_quota.left_gb())
    except Exception:                                          # noqa: BLE001
        return None

WORK_DIR = "/opt/embytg-runner/work/replace"


def _drop_dead_dst(rel):
    """换片失败后清掉本批自己下的那份临时片（2026-12-19 磁盘轮）。

    下载完成后失败（无空闲上传号 rc=1 / 校验闸拒绝 / 上传 rc≠0 / 超时）原来谁都不删 dst，
    work/replace 连三夜堆着 旁观者 3.73G + 天才眼镜狗 2.34G + 死无对证 2.64G。
    只删 rel 同名文件，且确认没有进程正打开它才删；返回释放字节数。
    """
    p = os.path.join(WORK_DIR, rel.rsplit("/", 1)[-1])
    try:
        if not os.path.isfile(p):
            return 0
        real = os.path.realpath(p)
        for pid in os.listdir("/proc"):
            if not pid.isdigit():
                continue
            try:
                fds = os.listdir("/proc/%s/fd" % pid)
            except OSError:
                continue
            for fd in fds:
                try:
                    if os.path.realpath("/proc/%s/fd/%s" % (pid, fd)) == real:
                        return 0
                except OSError:
                    pass
        sz = os.path.getsize(p)
        os.remove(p)
        return sz
    except OSError:
        return 0


def replace(rel, cand):
    minutes = max(1, int((cand.get("dur_sec") or 0) / 60) - 3)
    cmd = [sys.executable, os.path.join(HERE, "replace_movie_from_source.py"),
           "--src", cand["source"], "--src-id", str(cand["id"]),
           "--rel", rel, "--min-minutes", str(minutes)]
    log("  换片 %s ← %s/%s %.2fMbps %dGB" % (
        os.path.basename(rel)[:46], cand["source"], cand["id"],
        cand.get("mbps") or 0, int((cand.get("size") or 0) / 1e9)))
    t0 = time.time()
    try:
        r = subprocess.run(cmd, cwd=HERE, capture_output=True, text=True, timeout=21600)
    except subprocess.TimeoutExpired:
        freed = _drop_dead_dst(rel)
        log("  FAIL timeout %.1fmin | 清残留 %.2fGB" % ((time.time() - t0) / 60, freed / 1e9))
        return False, -9, []
    tail = (r.stdout or "").strip().splitlines()[-3:]
    ok = r.returncode == 0 and any("完成" in x or "OK" in x for x in tail)
    err = [x for x in (r.stderr or "").strip().splitlines() if x.strip()]
    freed = 0 if ok else _drop_dead_dst(rel)
    log("  %s rc=%d %.1fmin %s%s%s" % (
        "OK" if ok else "FAIL", r.returncode, (time.time() - t0) / 60,
        " / ".join(tail)[:120],
        (" | stderr: " + err[-1][:140]) if (not ok and err) else "",
        (" | 清残留 %.2fGB" % (freed / 1e9)) if freed else ""))
    return ok, r.returncode, tail


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--all", action="store_true")
    ap.add_argument("--dry", action="store_true")
    ap.add_argument("--only", help="只处理标题包含该串的电影")
    ap.add_argument("--max-gb", type=float, default=120.0, help="单次运行最多上传多少 GB")
    ap.add_argument("--ignore-reject", action="store_true",
                    help="忽略死胡同名单，全部重探（名单丢了/源站大更新后用）")
    a = ap.parse_args()

    allowed, gate_reason = upload_priority_gate()
    if not allowed:
        log("=== 延期低码维护：上传优先（%s）===" % gate_reason)
        return 0
    if not a.dry:
        wait_for_playback_idle()
    items = low_movies()
    if a.only:
        items = [x for x in items if a.only in x["rel"]]
    skipped = []
    if not a.ignore_reject:
        kept = []
        for it in items:
            if REJ.denied(it["rel"]):
                skipped.append(it)
            else:
                kept.append(it)
        items = kept
        if skipped:
            sample = "；".join(
                "%s（%s）" % (os.path.basename(x["rel"])[:28], REJ.reason_of(x["rel"])[:40])
                for x in skipped[:3])
            log("跳过 %d 部已知死胡同（TTL 内不再探测；%s%s）"
                % (len(skipped), sample, " …" if len(skipped) > 3 else ""))
    if a.limit:
        items = items[:a.limit]
    log("=== 低于兜底线电影 %d 部开始%s ===%s" % (
        len(items), "（dry）" if a.dry else "",
        "（另有 %d 部已知死胡同未探测）" % len(skipped) if skipped else ""))

    results = []
    budget = a.max_gb
    used = 0.0
    for n, it in enumerate(items, 1):
        left = budget_left()
        if left is not None and left < 0.5:
            log("[%d/%d] 本机出口额度已耗尽（余 %.1fGB），本轮停止，余下 %d 部留到明天"
                % (n, len(items), left, len(items) - n + 1))
            for rest in items[n - 1:]:
                results.append({**rest, "status": "deferred", "why": "budget"})
            break
        if used >= budget:
            log("[%d/%d] 本轮额度已用 %.0fGB，剩余留到下一轮" % (n, len(items), used))
            results.append({**it, "status": "deferred"})
            continue
        rel = it["rel"]
        # 2026-12-29（E710）：先看有没有别的电影 mutation 正在动这部片（探源前就问，省掉整段探测+下载）。
        # 现场：12-29 那轮 死无对证 2.6GB / 好东西 6.2GB 下载校验都过了，到登记时
        # 才发现目标已被 movie_root 迁移移走 → rc=15，两笔下载全白费（迁移那边早就
        # 有 active_movie_mutation 守卫，换片这边只在最后才拦）。命中就跳过本轮，
        # 不记死胡同（下一轮迁移跑完自然会做）；rc=15 那道闸继续当最后防线。
        try:
            import movie_root_migrate_one as _MR
            _blk = _MR.active_movie_mutation(rel)
        except Exception:                                      # noqa: BLE001
            _blk = ""
        if _blk:
            log("  跳过：另一条电影 mutation 正在动这部（%s），本轮不下载" % str(_blk)[:60])
            results.append({**it, "status": "mutation_wait", "why": str(_blk)[:120]})
            continue
        log("[%d/%d] %s  现 %.2f Mbps（兜底 %.1f）" % (n, len(items),
                                                    os.path.basename(rel)[:48],
                                                    it["mbps"], it["floor"]))
        cands, why = probe(rel)
        if not cands:
            log("  跳过：%s" % why)
            if not a.dry:
                REJ.mark(rel, "无更好候选: %s" % why, ttl_days=REJ_TTL["no_candidate"])
            results.append({**it, "status": "no_candidate", "why": why})
            continue
        ordered = pick(cands, it["mbps"], it["floor"], it["tier"])
        if not ordered:
            detail = ", ".join("%s %.2f" % (c.get("tier"), c.get("mbps") or 0) for c in cands[:4])
            log("  跳过：候选都不达标（%s）" % detail)
            if not a.dry:
                REJ.mark(rel, "候选都不达标: %s" % detail, ttl_days=REJ_TTL["no_better"])
            results.append({**it, "status": "no_better", "cands": len(cands)})
            continue
        best, bad = None, []
        for c in ordered[:4]:
            okdl, why = verify(c)
            if okdl:
                best = c
                break
            bad.append("%s/%s:%s" % (c["source"].split(".")[0], c["id"], why))
            log("  候选不可用 %s/%s（%s），试下一个" % (c["source"], c["id"], why))
        if not best:
            log("  跳过：候选全部拉不动 %s" % " ".join(bad)[:100])
            if not a.dry:
                # 死链可能是**暂时**的（源站抖动/出口被封），只压 1 天
                REJ.mark(rel, "候选全部拉不动: %s" % " ".join(bad)[:120],
                         ttl_days=REJ_TTL["dead_links"])
            results.append({**it, "status": "dead_links", "bad": bad})
            continue
        if a.dry:
            log("  dry：会选 %s/%s %.2f Mbps %dGB" % (
                best["source"], best["id"], best.get("mbps") or 0,
                int((best.get("size") or 0) / 1e9)))
            results.append({**it, "status": "dry", "pick": best})
            continue
        need_gb = (best.get("size") or 0) / 1e9
        left = budget_left()
        if left is not None and need_gb > 0 and left < need_gb:
            log("  跳过：本机出口额度不足（余 %.1fGB < 需 %.1fGB）" % (left, need_gb))
            results.append({**it, "status": "deferred", "why": "budget"})
            continue
        used += (best.get("size") or 0) / 1e9
        # 探源和预算检查可能耗时很久，真正启动换片前再检查一次播放状态。
        wait_for_playback_idle()
        ok, rc, tail = replace(rel, best)
        if ok:
            lock_fd = wait_for_movie_mutation_lock()
            try:
                fixed, why = heal_cascade(rel)
            finally:
                release_movie_mutation_lock(lock_fd)
            log("  复核：%s %s" % (os.path.basename(rel)[:36], why))
            if not fixed:
                ok = False
            else:
                REJ.forget(rel)          # 换好了就不再是死胡同（下次若又掉下去要重新探）
        if not ok and not a.dry:
            # 换片失败可能是当时的号/额度/源抖动，压 1 天即可
            REJ.mark(rel, "换片失败 rc=%s" % rc, ttl_days=REJ_TTL["fail"])
        results.append({**it, "status": "done" if ok else "fail", "rc": rc,
                        "pick": {"source": best["source"], "id": best["id"],
                                 "mbps": best.get("mbps"), "gb": round((best.get("size") or 0) / 1e9, 2)},
                        "tail": tail})
        os.makedirs(os.path.dirname(OUT), exist_ok=True)
        json.dump(results, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)

    if any(r["status"] == "done" for r in results) and not a.dry:
        log("重建台账（resource_state --scan）…")
        lock_fd = wait_for_movie_mutation_lock()
        try:
            subprocess.run([sys.executable, os.path.join(HERE, "resource_state.py"), "--scan"],
                           cwd=HERE, timeout=3600)
        finally:
            release_movie_mutation_lock(lock_fd)
        log("台账已重建")

    ok_n = sum(1 for r in results if r["status"] == "done")
    log("=== 结束：成功 %d / 共 %d ===" % (ok_n, len(results)))
    json.dump(results, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()

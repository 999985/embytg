#!/usr/bin/env python3
"""cspt_watch.py —— 财神（cspt.cc）账号守夜。

用户口径：「给你个 pt 站，但是你要维护好」。
PT 的坑都在「没人看的时候」：分享率掉线、种子掉了不补、倒计时到期删号。

每天做三件事：
  1. 读 usercp.php 拿 上传量/下载量/分享率/当前做种/H&R
  2. 检查做种进程（ptseed-run 容器）与种子数，掉了就报警
  3. 分享率低于门槛 / 做种为 0 / 首页出现删号倒计时 → alert

用法：
    python3 cspt_watch.py            # 检查并打印
    python3 cspt_watch.py --json
"""
import argparse
import json
import os
import re
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
CK = "/opt/embytg/config/.cspt_cookies.txt"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"
LOG = os.path.join(HERE, "logs", "cspt_watch.log")
PROD_LOG = LOG                     # 生产默认路径（E675 测试进程守卫比较用）
LOG_ENV = "TG_CSPT_WATCH_LOG"          # 用例/排查把日志指到临时文件

# 分享率红线（站规：>50GB 下载需 0.4；>100GB 需 0.5。这里留余量）
# 站规原文（wiki/accountrule）：下载 >50GB 需 >0.4，>100GB >0.5，>200GB >0.6，
# >400GB >0.7，>800GB >0.8。旧表只覆盖到 100GB，下载涨到 200GB 以上时
# 会拿 0.55 当门槛 —— 站规要 0.6，等于漏报。现在按原文补齐，并留 0.15 余量。
SITE_RATIO = ((800, 0.80), (400, 0.70), (200, 0.60), (100, 0.50), (50, 0.40))
RATIO_BUFFER = 0.15


def ratio_need(dl_gb):
    """站规要求的分享率下限（下载量决定）。"""
    for g, r in SITE_RATIO:
        if dl_gb >= g:
            return r
    return 0.0


def ratio_warn(dl_gb):
    """告警线 = 站规下限 + 余量（低于它就该提醒，别等踩线）。"""
    return max(0.2, ratio_need(dl_gb) + RATIO_BUFFER)


RATIO_MIN_BY_GB = [(g, r + RATIO_BUFFER) for g, r in SITE_RATIO]


def log(m):
    line = "%s %s" % (time.strftime("%Y-%m-%d %H:%M:%S"), m)
    print(line)
    p = os.environ.get(LOG_ENV) or LOG
    # E675（2026-12-16）：测试进程不许写生产 cspt_watch。
    # 现场：unittest 进程 import 本模块直接 log() → 每跑一遍就往生产日志追加一行
    # （本轮探针实测 4 个模块各 +36B）。口径同 E658/E655：解析结果是**生产默认路径**
    # 且 quality_gate.in_test_process() → 拒写并在 stderr 说明；
    # env/属性 显式指到临时文件的用例照常写（E505 依赖这点）。
    if p == PROD_LOG:
        try:
            import quality_gate as _QG
            if _QG.in_test_process():
                sys.stderr.write(
                    "cspt_watch: 测试进程拒绝写生产日志 %s（%s 未设置；"
                    "用例请把 %s 指到临时文件）\n" % (p, LOG_ENV, LOG_ENV))
                return
        except Exception:                                  # noqa: BLE001
            pass                                           # 守卫故障不改记账行为
    # 2026-12-12：stdout 已经指向这份日志时不要再写一遍。
    # 这些单元都是 StandardOutput=append:<本文件>，而 log() 又 open(LOG,'a')
    # 写一次 —— 实测同一秒同一行出现 2 遍（env_guard 49.6%、series_nfo_heal
    # 49.9%、orphan_finish 52.4% 的行是同秒重复），排障时要先分辨噪声。
    # 判据同 stall_watch.py：stdout 与日志文件同 inode 就跳过文件写入。
    try:
        if os.stat(p).st_ino == os.fstat(sys.stdout.fileno()).st_ino:
            return
    except Exception:                                      # noqa: BLE001
        pass
    try:
        with open(p, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:                                          # noqa: BLE001
        pass


def fetch(path):
    try:
        ck = open(CK, encoding="utf-8").read().strip()
    except Exception:                                          # noqa: BLE001
        return ""
    r = subprocess.run(["curl", "-s", "-H", "Cookie: " + ck, "-A", UA,
                        "--max-time", "25", "https://cspt.cc/" + path],
                       capture_output=True, text=True)
    return r.stdout or ""


def size_to_gb(s):
    m = re.search(r"([\d.]+)\s*(TB|GB|MB|KB)", s or "")
    if not m:
        return 0.0
    v = float(m.group(1))
    unit = m.group(2)
    return {"TB": v * 1024, "GB": v, "MB": v / 1024.0, "KB": v / 1048576.0}[unit]


def _text(html):
    """去标签 + 反转义 + 压空白。&nbsp; 必须反转义成 \\xa0，否则「当前做种 &nbsp; 2」
    这种写法解析不到（2026-12-09 的假告警就是它）。"""
    import html as _h
    t = _h.unescape(html or "")
    t = re.sub(r"<[^>]+>", " ", t)
    return re.sub(r"\s+", " ", t)


def parse_usercp(html):
    """从 usercp 页面文本解析账号数据。抽成纯函数，便于回归测试。

    注意：解析不到 != 数值为 0。做种数解析失败时必须是 None，
    否则会报「种掉了」这种假告警（2026-12-09 01:29 就发生过一次）。
    """
    t = _text(html)
    out = {}
    for key, pat in (("uploaded", r"上传量[:：]\s*([\d.]+\s*(?:TB|GB|MB|KB))"),
                     ("downloaded", r"下载量[:：]\s*([\d.]+\s*(?:TB|GB|MB|KB))"),
                     ("ratio", r"分享率[:：]\s*([\d.]+|无限)"),
                     ("seeding", r"当前做种\s*[:：]?\s*(\d+)"),
                     ("hr", r"H&R\]?[:：]?\s*\[\s*(\d+)\s*/\s*(\d+)\s*/\s*(\d+)")):
        m = re.search(pat, t)
        if not m:
            out[key] = None
            continue
        if key in ("uploaded", "downloaded"):
            out[key] = size_to_gb(m.group(1))
        elif key == "ratio":
            out[key] = 999 if m.group(1) == "无限" else float(m.group(1))
        elif key == "seeding":
            out[key] = int(m.group(1))
        else:
            out[key] = [int(m.group(1)), int(m.group(2)), int(m.group(3))]
    return out


def parse_index(html):
    """首页删号倒计时（小时）。没有倒计时返回 None。"""
    idx = _text(html)
    m = re.search(r"请在\s*(\d+)\s*天\s*(\d+)\s*时\s*内做些下载", idx)
    return (int(m.group(1)) * 24 + int(m.group(2))) if m else None


def stats():
    out = parse_usercp(fetch("usercp.php"))
    out["deadline_hours"] = parse_index(fetch("index.php"))
    return out


def container_ok():
    try:
        r = subprocess.run(["docker", "inspect", "-f", "{{.State.Running}}", "ptseed-run"],
                           capture_output=True, text=True, timeout=15)
        return (r.stdout or "").strip() == "true"
    except Exception:                                          # noqa: BLE001
        return False


def build_alerts(s, run):
    """把账号状态翻成告警文案。纯函数：不联网、不写文件，便于回归测试。"""
    alerts = []
    dl = s.get("downloaded") or 0
    need = ratio_warn(dl)          # 站规下限 + 余量（下载量很小时也不炸）
    if (s.get("ratio") or 0) < need:
        alerts.append("分享率 %.2f 低于门槛 %.2f（下载 %.1fGB）" % (s.get("ratio") or 0, need, dl))
    if not run:
        alerts.append("做种容器 ptseed-run 未运行")
    if s.get("seeding") is None:
        # 解析不到 != 0：报「种掉了」会把人骗去重下种子，实际可能只是页面改版/超时
        alerts.append("站内做种数读取失败（页面解析不到，不等于是 0）")
    elif s.get("seeding") == 0:
        alerts.append("站内做种数为 0（种掉了）")
    if s.get("deadline_hours") is not None:
        alerts.append("首页倒计时：%d 小时内需产生下载" % s["deadline_hours"])
    if s.get("hr") and s["hr"][0] >= s["hr"][2]:
        alerts.append("H&R 计数 %s 已达上限" % s["hr"])
    return alerts


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args()
    s = stats()
    run = container_ok()
    alerts = build_alerts(s, run)
    if a.json:
        print(json.dumps({"stats": s, "container": run, "alerts": alerts}, ensure_ascii=False))
    else:
        log("上传 %.1fGB / 下载 %.1fGB / 分享率 %s / 做种 %s / H&R %s" % (
            s.get("uploaded") or 0, s.get("downloaded") or 0,
            "∞" if (s.get("ratio") or 0) >= 999 else "%.2f" % (s.get("ratio") or 0),
            "?" if s.get("seeding") is None else s.get("seeding"), s.get("hr")))
        # 新手等级考核进度（2026-12-13 加）：上传增量目标 18GB（赠送 100GB 不计），
        # 下载增量目标 98GB，做种 118h，积分 3000。这里只报上传/下载增量，做种/积分看 task.php。
        up_inc = max(0.0, (s.get("uploaded") or 0) - 100.0)
        log("  考核增量：上传 %.1f/18GB（%.0f%%） 下载 %.1f/98GB（%.0f%%）" % (
            up_inc, min(100, up_inc / 18 * 100), s.get("downloaded") or 0,
            min(100, (s.get("downloaded") or 0) / 98 * 100)))
        for x in alerts:
            log("  ! " + x)
        if not alerts:
            log("  正常")
    if alerts:
        try:
            sys.path.insert(0, HERE)
            import alert as A
            A.alert("P2", "cspt_watch", "；".join(alerts), {"stats": s, "container": run})
        except Exception:                                      # noqa: BLE001
            pass
    return 0


if __name__ == "__main__":
    sys.exit(main())

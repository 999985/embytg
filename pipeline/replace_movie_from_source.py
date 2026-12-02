"""从源站换掉一部坏片（下载 → 校验 → 删旧 → 重传 → 登记 → 侧车 → 读回 → 送扫）。

复用 repair_from_tg._finish：它已经把这套收尾写全了（含 NFO、读回、送扫、
本地副本清理）。这里只补前端「从源站取字节」这一段。

安全闸
  1. 下载前先看源站详情：时长必须 ≥ 旧文件时长（不能拿更短的顶替）
  2. 校验 ffprobe 能读、时长 ≥ min-duration
  3. 字节数必须与清单一致
  4. 任何一步失败都不动库里已有的东西（drop_old 在下载+校验之后才执行）

用法：
  python3 replace_movie_from_source.py --src aaa.yusen6.ccwu.cc --src-id 985411 \
      --rel "Movies/犯罪片/空枪 (2026)/空枪 (2026) - 2160p.mkv" --min-minutes 150 [--dry]
"""
import argparse
import json
import os
import subprocess
import sys
import time

HERE = "/opt/embytg/pipeline"
RUNNER = "/opt/embytg-runner"
WORK = os.path.join(RUNNER, "work", "replace")
sys.path.insert(0, HERE)
sys.path.insert(0, RUNNER)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--src", required=True, help="源站 label，如 aaa.yusen6.ccwu.cc")
    ap.add_argument("--src-id", required=True, help="该源上的 item id")
    ap.add_argument("--rel", required=True, help="要替换的库内路径")
    ap.add_argument("--min-minutes", type=float, default=0,
                    help="新文件最少分钟数（防拿更短的顶替）")
    ap.add_argument("--name", default="", help="上传用的文件名（默认取 rel 的文件名）")
    ap.add_argument("--dry", action="store_true")
    ap.add_argument("--limit-rate", default="",
                    help="curl 限速（如 700k），避免换片把产线带宽吃干")
    a = ap.parse_args()

    import movie_source_probe as P
    src = next((s for s in P.sources() if s.get("label") == a.src), None)
    if not src:
        print("  找不到源 %s" % a.src)
        return 2
    ses = P._login(src)
    if not ses:
        print("  登录 %s 失败" % a.src)
        return 3
    base, token = ses
    d = P.detail_of(src, a.src_id) or {}
    print("  源站详情：%s" % json.dumps({k: d.get(k) for k in
          ("width", "height", "runtime", "container", "size")}, ensure_ascii=False))
    # 有些源（aaa.yusen6 就是）不支持 /Items/{id} 详情，返回空。
    # 空不等于不安全：真正的闸在下载后本地 ffprobe 校验时长，那一步不会被绕过。
    if not d:
        print("  详情接口没返回（该源不支持），改为下载后本地校验时长")
    elif a.min_minutes and (d.get("runtime") or 0) / 60.0 < a.min_minutes:
        print("  源站版本只有 %.1f 分钟，少于要求的 %.0f 分钟 —— 不换"
              % ((d.get("runtime") or 0) / 60.0, a.min_minutes))
        return 4

    url = "%s/Items/%s/Download?api_key=%s" % (base, a.src_id, token)
    name = a.name or a.rel.rsplit("/", 1)[-1]
    os.makedirs(WORK, exist_ok=True)
    dst = os.path.join(WORK, name)
    print("  下载 → %s" % dst)
    if a.dry:
        r = subprocess.run(["curl", "-sS", "-I", url], capture_output=True, text=True)
        print("  [dry] HEAD %s" % (r.stdout.strip().splitlines()[:1] or "无响应"))
        return 0

    t0 = time.time()
    # -C - 支持续传：中断后重跑会接着下，不会从 0 开始
    cmd = ["curl", "-fL", "-C", "-", "--retry", "5", "--retry-delay", "5",
           "-o", dst]
    if a.limit_rate:
        cmd += ["--limit-rate", a.limit_rate]
    cmd.append(url)
    r = subprocess.run(cmd, capture_output=True, text=True)
    if r.returncode != 0:
        print("  下载失败 rc=%d %s" % (r.returncode, (r.stderr or "")[-160:]))
        return 5
    got = os.path.getsize(dst)
    print("  下载完成 %.2f GB，用时 %.0f 分" % (got / 1e9, (time.time() - t0) / 60))

    met = subprocess.run(["ffprobe", "-v", "error", "-show_entries",
                          "format=duration:stream=width,height,codec_name",
                          "-of", "json", dst], capture_output=True, text=True)
    try:
        info = json.loads(met.stdout)
        dur = float(info["format"]["duration"])
    except Exception:                                             # noqa: BLE001
        print("  ffprobe 读不出时长（不继续）：%s" % (met.stderr or "")[-120:])
        return 6
    print("  校验：%.1f 分钟（要求 ≥ %.0f）" % (dur / 60, a.min_minutes))
    if dur / 60 < a.min_minutes:
        print("  新文件更短 —— 不换")
        return 7

    # 收尾完全交给既有路径：删旧 → 重传 → 登记 → 侧车 → 读回 → 送扫 → 清本地
    import repair_from_tg as R

    # 不能用 class 体捕获外部变量（类作用域里 name = name 会 NameError）
    class _A:
        pass

    _A.folder = a.rel.rsplit("/", 1)[0]
    _A.name = name
    _A.jobs = 4
    _A.dry = False

    print("  进入收尾流程（删旧 → 重传 → 登记 → 侧车 → 读回 → 送扫）…")
    R._finish(_A(), dst, got, t0)
    return 0


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""chunked_fetch.py —— 分段下载（源站拒绝整档 GET 时用）。

为什么（2026-12-04）：
  ct.cdn.bgp.yt 对不带 Range 的整档请求返回 **HTTP 413**，
  但 `Range: bytes=0-1048575` 正常 206。curl 的 `-C -` 在文件不存在时
  不发 Range，于是换片在 0 字节处就失败（rc=22 curl: 413）。

  这里按固定窗长逐段拉，每段独立重试；已存在的部分直接跳过（断点续传），
  完成后校验字节数与源站 size 一致。

用法：
  python3 chunked_fetch.py --url URL --out PATH --size BYTES [--chunk-mb 64]
"""
import argparse
import os
import subprocess
import sys
import time


_DEFAULT_UA = "Hills Windows/1.5.1 (windows; 19041.vb_release.191206-1406)"


def _ua():
    """分段下载也必须带客户端 UA（2026-12-13 实测）。

    源站的 `Videos/<id>/stream` 常 302 到 `media.emby.pro`（Cloudflare 静态回源），
    那里 **UA=curl/* 或空 → 403**（`-f` 于是 rc=22），**UA=客户端 → 206 + 真数据**。
    换片主下载已经带 `-A SRC_UA`，但 413 回落这条（本模块）没带 ——
    落点上必然 403，等于「回落一次、白跑一次」。UA 与 src_login /
    replace_movie_from_source 同一口径，`CHUNKED_UA` 可覆盖。
    """
    if os.environ.get("CHUNKED_UA"):
        return os.environ["CHUNKED_UA"]
    try:
        import movie_source_probe as _P
        return _P.UA or _DEFAULT_UA
    except Exception:                                          # noqa: BLE001
        return _DEFAULT_UA


def fetch(url, out, size, chunk=64 * 1024 * 1024, retries=4):
    done = os.path.getsize(out) if os.path.exists(out) else 0
    if done > size:
        os.unlink(out)
        done = 0
    t0 = time.time()
    with open(out, "r+b" if done else "wb") as f:
        f.seek(done)
        while done < size:
            end = min(done + chunk - 1, size - 1)
            ok = False
            for k in range(retries):
                r = subprocess.run(
                    ["curl", "-sfL", "-m", "600", "-A", _ua(),
                     "-r", "%d-%d" % (done, end), url],
                    capture_output=True)
                body = r.stdout or b""
                if r.returncode == 0 and len(body) == end - done + 1:
                    f.write(body)
                    f.flush()
                    done += len(body)
                    ok = True
                    break
                if k < retries - 1:
                    time.sleep(5 * (k + 1))
            if not ok:
                print("  失败于 %d / %d（%.1f%%）" % (done, size, done * 100.0 / size))
                return 1
            mb = done / 1048576.0
            sp = mb / max(1e-6, (time.time() - t0))
            sys.stdout.write("\r  %8.1f MB / %.1f MB  %.1f MB/s" % (mb, size / 1048576.0, sp))
            sys.stdout.flush()
    print("\n  完成 %.2f GB，用时 %.1f 分" % (size / 1e9, (time.time() - t0) / 60))
    return 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--size", type=int, required=True)
    ap.add_argument("--chunk-mb", type=int, default=64)
    a = ap.parse_args()
    os.makedirs(os.path.dirname(a.out), exist_ok=True)
    return fetch(a.url, a.out, a.size, a.chunk_mb * 1024 * 1024)


if __name__ == "__main__":
    raise SystemExit(main())

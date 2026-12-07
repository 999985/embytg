#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""coverage_server.py —— 把库覆盖看板挂到一个小 HTTP 端口上，带 token 访问。

为什么要 token：这个页面包含整个库的片名清单，不该公开可读。
（甲骨文有公网 IP，80/443 被 BT 面板占着，这里单独用 8899。）
访问：http://<host>:8899/?t=<TOKEN>
"""
import http.server
import os
import socketserver
import sys

PORT = 8899
ROOT = "/opt/embytg/www"
TOKEN_FILE = "/opt/embytg/config/coverage_token.txt"


def token():
    try:
        return open(TOKEN_FILE, encoding="utf-8").read().strip()
    except OSError:
        return ""


class H(http.server.SimpleHTTPRequestHandler):
    def __init__(self, *a, **kw):
        super().__init__(*a, directory=ROOT, **kw)

    def do_GET(self):
        want = token()
        q = self.path.split("?", 1)[1] if "?" in self.path else ""
        params = dict(p.split("=", 1) for p in q.split("&") if "=" in p)
        if want and params.get("t") != want:
            self.send_error(403, "token required: /?t=...")
            return
        # 允许 / 直接进看板
        if self.path == "/" or self.path.startswith("/?"):
            self.path = "/coverage.html"
        return super().do_GET()

    def log_message(self, *a):
        pass


def main():
    os.makedirs(ROOT, exist_ok=True)
    handler = H
    socketserver.TCPServer.allow_reuse_address = True
    with socketserver.ThreadingTCPServer(("0.0.0.0", PORT), handler) as srv:
        print("  coverage server on :%d（token %s…）" % (PORT, token()[:6]))
        sys.stdout.flush()
        srv.serve_forever()


if __name__ == "__main__":
    raise SystemExit(main())

#!/bin/bash
# web_deploy.sh — 片库站（:8899）安全发布：先语法检查 → 再重启 → 再验活。
# 背景：2026-12-08 13:55 在 webapp.py 半写完时 systemctl restart，SyntaxError 起不来，
#       服务空窗并触发 timer_audit「定时任务异常：embytg-coverage×1」。
# 用法：
#   ./web_deploy.sh           # 检查 + 重启 + 验活
#   ./web_deploy.sh --check   # 只检查，不重启（改完文件先跑这个）
set -u
cd /opt/embytg/pipeline || exit 1
MODE=${1:-deploy}

/usr/bin/python3 - <<'PY' || { echo "✗ webapp.py 语法错误，拒绝重启（旧进程继续服务）"; exit 2; }
import ast
src = open('/opt/embytg/pipeline/webapp.py', encoding='utf-8').read()
ast.parse(src)
PY
[ -s /opt/embytg/www/app2.html ] || { echo "✗ www/app2.html 缺失或为空，拒绝重启"; exit 2; }
if [ "$MODE" = "--check" ]; then
  echo "✓ 语法与页面检查通过（未重启）"
  exit 0
fi

# 2026-12-09 E431：`embytg-coverage.service` 与 `embytg-web.service` 同绑 :8899，
# 旧单元每 10s EADDRINUSE 被拉起（NRestarts 720+），已 disable --now 退役；
# 现役单元是 embytg-web.service。这里跟着改，否则发布会直接 exit 3。
systemctl restart embytg-web.service || { echo "✗ systemctl restart embytg-web.service 失败"; exit 3; }
T=$(cat /opt/embytg/config/coverage_token.txt 2>/dev/null)
code=""
for i in $(seq 1 20); do
  code=$(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:8899/catalog?t=$T")
  if [ "$code" = "200" ]; then
    echo "✓ 已发布：/catalog 200（第 ${i} 次探测）"
    exit 0
  fi
  sleep 0.5
done
echo "✗ 重启后 /catalog 仍非 200（最后 $code）；journalctl -u embytg-web -n 50 看原因"
exit 4

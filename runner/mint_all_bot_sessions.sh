#!/bin/bash
# mint_all_bot_sessions.sh —— 把 bot 列表里**还没铸过 session** 的全部补齐（在 PC/WSL 上跑）
#
# 背景（2026-12-03）：甲骨文侧 /opt/embytg/.bot_tokens.json 有 33 条
# （32 个下载 bot + 1 个网关 q1ng1ong_bot），teldrive 里 32 个全部 enabled、
# 24 小时内全部用过。但 PC 的 runner.env 只有 18 条 TG_SESSION_STRING_*，
# 等于 14 个 bot 在 PC 上是闲置的 —— 不是甲骨文没记，是 PC 没铸。
#
# 用法（WSL 里，root）：
#   ./mint_all_bot_sessions.sh \
#       --config /opt/embytg-runner/runner.env \
#       --bots   /opt/embytg-runner/.bot_tokens.json \
#       --out-dir /opt/embytg-runner/sessions \
#       [--proxy socks5h://172.22.16.1:30099] [--apply]
#
# 默认 dry-run：只列出「缺哪些、会写成哪个槽位」。加 --apply 才真铸。
# 铸完会把 TG_SESSION_STRING_<n>=<session> 追加进 --config（先备份），
# 并用 key "<username>" 记进 sessions/index.json，避免下次重复铸。
set -u

CONFIG=""; BOTS=""; OUTDIR="/opt/embytg-runner/sessions"; PROXY=""; APPLY=0
while [ $# -gt 0 ]; do
  case "$1" in
    --config) CONFIG="$2"; shift 2 ;;
    --bots) BOTS="$2"; shift 2 ;;
    --out-dir) OUTDIR="$2"; shift 2 ;;
    --proxy) PROXY="$2"; shift 2 ;;
    --apply) APPLY=1; shift ;;
    *) echo "未知参数 $1"; exit 2 ;;
  esac
done
[ -n "$CONFIG" ] && [ -n "$BOTS" ] || { echo "需要 --config 与 --bots"; exit 2; }
[ -f "$BOTS" ] || { echo "bot 列表不存在: $BOTS"; exit 2; }

PY="${PY:-/opt/embytg-runner/venv/bin/python}"
[ -x "$PY" ] || PY=/usr/bin/python3
MINT="$(dirname "$0")/mint_bot_session.py"
mkdir -p "$OUTDIR"

"$PY" - "$BOTS" "$CONFIG" "$OUTDIR" "$APPLY" "$PROXY" "$MINT" <<'PYEOF'
import json, os, re, subprocess, sys, time

bots_path, config_path, outdir, apply, proxy, mint = sys.argv[1:7]
apply = apply == "1"
bots = json.load(open(bots_path, encoding="utf-8"))
index_path = os.path.join(outdir, "index.json")
index = json.load(open(index_path, encoding="utf-8")) if os.path.exists(index_path) else {}

# 现有槽位：TG_SESSION_STRING / TG_SESSION_STRING_<n>
used = set()
for line in open(config_path, encoding="utf-8", errors="ignore"):
    m = re.match(r"^TG_SESSION_STRING(?:_(\d+))?=", line)
    if m:
        used.add(int(m.group(1) or 1))
next_slot = max(used | {1}) + 1

# 下载 bot = 除了网关 q1ng1ong_bot 之外的全部。
# 命名不止 embytg_dl_*：还有 sergio1_agent_bot / embytg_cloud_bot / enic6_bot / enic7bot
# 这几个也是上传 bot（teldrive 里 enabled=32 就是它们），只用前缀过滤会漏 5 个。
dl = [b for b in bots if "q1ng1ong" not in (b.get("username") or "")]
print("  bot 列表 %d 条，其中下载 bot %d 个" % (len(bots), len(dl)))
print("  现有 session 槽位 %d 个：%s" % (len(used), sorted(used)))
todo = [b for b in dl if b["username"] not in index]
print("  已铸 %d / 待铸 %d" % (len(index), len(todo)))
for b in todo:
    print("    + %-24s → 槽位 %d" % (b["username"], next_slot))
    next_slot += 1
if not todo:
    print("  没有要补的")
    raise SystemExit(0)
if not apply:
    print("  [dry] 加 --apply 才会真铸")
    raise SystemExit(0)

env_lines = []
for b in todo:
    out = os.path.join(outdir, "%s.session" % b["username"])
    cmd = [sys.executable, mint, "--username", b["username"], "--bots", bots_path,
           "--config", config_path, "--out", out]
    if proxy:
        cmd += ["--proxy", proxy]
    r = subprocess.run(cmd, capture_output=True, text=True)
    if r.returncode != 0 or not os.path.exists(out):
        print("    ✗ %s: %s" % (b["username"], (r.stderr or r.stdout)[-160:]))
        continue
    sess = open(out, encoding="utf-8").read().strip()
    slot = next(s for s in range(2, 200) if s not in used)
    used.add(slot)
    env_lines.append("TG_SESSION_STRING_%d=%s" % (slot, sess))
    index[b["username"]] = {"slot": slot, "ts": int(time.time()), "file": out}
    json.dump(index, open(index_path, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print("    ✓ %s → 槽位 %d" % (b["username"], slot))
    time.sleep(1)

if env_lines:
    bak = config_path + ".bak.mintbots_%s" % time.strftime("%H%M%S")
    open(bak, "w", encoding="utf-8").write(open(config_path, encoding="utf-8").read())
    with open(config_path, "a", encoding="utf-8") as f:
        f.write("\n# 2026-12-03 mint_all_bot_sessions.sh 补齐\n")
        f.write("\n".join(env_lines) + "\n")
    print("  已写入 %d 条到 %s（备份 %s）" % (len(env_lines), config_path, bak))
PYEOF

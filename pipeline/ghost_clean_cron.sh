#!/bin/bash
# 幽灵清理（每 2 小时）：改名/回滚会留下「旧路径条目」，用户 UI 里是一张点不开的卡。
#
# 2026-12-12 改：不再「攒够 20 条才动手」。
#   那个阈值是「删条目前要停一次容器」年代留下的；375af34 之后 API 删除与剧级
#   refresh 都不碰容器，继续按 20 条整轮拦截等于让单条幽灵等 19 条陪跑。
#   现在：API/refresh 档任何条数当轮清；只有「父目录都没了」的库行删除仍攒批
#   （停一次容器），阈值 --min-db-stop 交给 ghost_clean.py。
set -u
cd /opt/embytg/pipeline || exit 1
/usr/bin/python3 ghost_clean.py --apply --min-db-stop 20 2>&1 | tail -8

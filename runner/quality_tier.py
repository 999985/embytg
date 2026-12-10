#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""画质档位映射的唯一实现（宽优先）。

为什么单独一个文件
------------------
「宽高 → 档位」在本项目里被抄了三份（pc_upload._measured_tier、gha_upload、
gha_download），每次新增档位都漏掉其中一份，代价都一样：

  * 2026-12-01 恶魔奶爸 S01E61：autoingest.qual_of 不认识 1440p →
    claim.key 结尾 `|sd`、manifest.key 结尾 `|1440p`，收尾永久拒收，2.23GB 白传。
  * 2026-12-03 狐妖小红娘 S01E01：pc_upload._measured_tier 不认识 1440p →
    2560×1440 被判成 1080p，文件被降名成 `- 1080p.mkv`，而 target_rel/key/
    quality 仍是 1440p，gha_finish 报「manifest.name 与 target_rel 不一致」，
    连跑 5 轮收尾失败后 claim 被隔离，430MB 分片成了 TG 里的孤儿。

所以：档位只有一个来源（本文件），新增档位先改这里，再改 autoingest.qual_of
（服务端解析入口）。两边任何一处漏档，都会以「收尾永远失败」的形式暴露。
"""

TIERS = ("sd", "720p", "1080p", "1440p", "2160p")
RANK = {t: i for i, t in enumerate(TIERS)}


def quality_from_dims(width, height):
    """宽高 → 画质档（宽优先）。宽高任一缺失按 0 处理。"""
    width, height = int(width or 0), int(height or 0)
    if height > width:                                  # 竖屏（1080x1920）：1920 行不是 2160p，按短边判档
        width, height = height, width
    if height >= 1800 or width >= 3000:
        return "2160p"
    if height >= 1400 or width >= 2400:
        return "1440p"
    if height >= 1000 or width >= 1800:
        return "1080p"
    if height >= 700 or width >= 1200:
        return "720p"
    return "sd"


def qual_of(name):
    """文件名 → 画质档。与 pipeline/autoingest.qual_of 同口径。

    注意 1440p 必须是独立档：管线自己会产出 1440p 文件名，漏了它
    state_key 就会退化成 `|sd`，与 manifest 的 `|1440p` 对不上。
    """
    import re
    m = re.search(r"(2160p|1440p|1080p|720p|4K)", str(name or ""), re.I)
    return m.group(1).lower().replace("4k", "2160p") if m else "sd"


def name_label(tier):
    """档位 → 文件名里用的标签（SD 大写，其余小写）。"""
    return "SD" if str(tier).lower() == "sd" else str(tier).lower()

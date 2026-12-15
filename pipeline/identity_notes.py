#!/usr/bin/env python3
"""identity_notes.py —— 「TMDB 无此片」台账标记的唯一词表（E656，复盘官）。

同一件事实（人工已确认 TMDB 没有这部剧 / 这部片 → 允许留在库里，但巡检不许
再把它报成「缺 TMDB 的新脏数据」）在台账里被写成了两个值：

    identity_unknown   E630 retitle_tmdb --drop-id / forward_import --force 的旧标记
    identity_no_tmdb   catalog_v2 目录识别面板 action=no_tmdb 写的新标记

读侧（invariant_audit A5、catalog_repairs「缺少 TMDB 编号」）只豁免了旧标记，
于是 2026-12-16 05:04 面板把 E630 已确认无 TMDB 的
`一旦被发现就完了 S01E01` 标成 no_tmdb 后，05:09 的入库不变量日检把同一条
旧文件报成「脏数据新增 1 条」P1（A5 现有 1 / 新增 1）。

规则（M57「同一件事只许一把尺子」）：
  · 写侧只写 `NO_TMDB_NOTE`（canonical = identity_unknown，旧值最广）；
  · 读侧一律走 `is_no_tmdb()`，同时认 legacy 值，存量行没迁也不会误报；
  · 有 tmdb 时清标记的 SQL 用 `NO_TMDB_SQL_IN`（同一份名单展开成 IN 列表），
    不许某个写入口只清旧值、把新值留在行上。
"""

NO_TMDB_NOTE = "identity_unknown"
LEGACY_NO_TMDB_NOTES = ("identity_no_tmdb",)
NO_TMDB_NOTES = (NO_TMDB_NOTE,) + LEGACY_NO_TMDB_NOTES

# SQL 片段：`note in ('identity_unknown','identity_no_tmdb')`，给 raw SQL 的写入口用
NO_TMDB_SQL_IN = "(" + ",".join("'%s'" % n for n in NO_TMDB_NOTES) + ")"


def is_no_tmdb(note):
    """该 note 是否表示「已确认 TMDB 无此片」（新旧两个值都算）。"""
    return (note or "").strip() in NO_TMDB_NOTES

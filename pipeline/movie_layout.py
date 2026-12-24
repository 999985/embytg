#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Canonical movie folder layout helpers.

The default keeps the production layout Movies/<genre>/<title>/.
root_title is intentionally opt-in and remains disabled until the Emby
library cutover and the root migration are verified.
"""
from __future__ import annotations

import os
import re
from typing import Mapping, Optional

_LAYOUT_ENV = "EMBYTG_MOVIE_LAYOUT"
_LAYOUTS = {"genre_title", "root_title"}
_VIDEO_EXTS = {".mkv", ".mp4", ".m4v", ".ts", ".mov"}
_TMDB_RE = re.compile(r"\{tmdb=(\d+)\}")
_YEAR_RE = re.compile(r"\((\d{4})\)")


def layout_mode() -> str:
    """Return the explicitly selected layout, defaulting to current production."""
    value = os.environ.get(_LAYOUT_ENV, "genre_title").strip().lower()
    return value if value in _LAYOUTS else "genre_title"


def _clean(value: object) -> str:
    return str(value or "").strip().strip("/")


def title_anchor(title: object, year: object, tmdb: object) -> str:
    """Build the stable title directory anchor used by both layouts."""
    name = _clean(title)
    if not name:
        raise ValueError("movie title is required")
    year_text = _clean(year)
    tmdb_text = _clean(tmdb)
    if not _YEAR_RE.search(name) and year_text:
        name = f"{name} ({year_text})"
    if tmdb_text and not _TMDB_RE.search(name):
        name = f"{name} {{tmdb={tmdb_text}}}"
    return name


def genre_lib(metadata: Optional[Mapping[str, object]] = None, fallback: str = "其他片") -> str:
    """Read the logical genre library from metadata without guessing from a root path."""
    metadata = metadata or {}
    value = metadata.get("genre_lib") or metadata.get("lib") or fallback
    value = _clean(value)
    if value.startswith("Movies/"):
        value = value.split("/", 1)[1]
    return value or fallback


def movie_dir(title: object, year: object = "", tmdb: object = "",
              metadata: Optional[Mapping[str, object]] = None,
              mode: Optional[str] = None) -> str:
    """Return the canonical relative movie directory for the selected layout."""
    anchor = title_anchor(title, year, tmdb)
    selected = mode or layout_mode()
    if selected not in _LAYOUTS:
        raise ValueError(f"unsupported movie layout: {selected}")
    if selected == "root_title":
        return f"Movies/{anchor}"
    return f"Movies/{genre_lib(metadata)}/{anchor}"


def movie_rel(folder: str, name: str) -> str:
    folder = _clean(folder)
    name = _clean(name)
    if not folder.startswith("Movies/") or not name or "/" in name:
        raise ValueError("movie folder/name must be relative to Movies")
    return f"{folder}/{name}"


def canonical_movie_folder(folder: str, metadata: Optional[Mapping[str, object]] = None,
                           mode: Optional[str] = None) -> str:
    """Normalize an existing movie folder to the selected layout.

    During the compatibility phase this returns the same legacy folder. When
    root_title is explicitly enabled, a legacy genre component is removed.
    """
    folder = _clean(folder)
    selected = mode or layout_mode()
    if not folder.startswith("Movies/"):
        if selected == "root_title":
            return movie_dir(folder, metadata=metadata, mode=selected)
        return movie_dir(folder, metadata=metadata, mode=selected)
    if folder.count("/") == 1:
        anchor = folder.split("/", 1)[1]
        if selected == "root_title" and (_YEAR_RE.search(anchor) or _TMDB_RE.search(anchor)):
            return folder
        if selected == "genre_title":
            raise ValueError(f"genre_title requires Movies/<genre>/<title>: {folder}")
        raise ValueError(f"movie title folder is required for {selected}: {folder}")
    parsed = parse_movie_rel(folder + "/__movie__.mp4")
    if not parsed:
        raise ValueError(f"not a movie folder: {folder}")
    meta = dict(metadata or {})
    if parsed.get("genre"):
        meta.setdefault("genre_lib", parsed["genre"])
    selected = mode or layout_mode()
    return movie_dir(parsed["anchor"], metadata=meta, mode=selected)


def _anchor_info(folder: str):
    anchor = folder.rsplit("/", 1)[-1]
    tmdb_match = _TMDB_RE.search(anchor)
    year_match = _YEAR_RE.search(anchor)
    return anchor, (int(tmdb_match.group(1)) if tmdb_match else 0), (int(year_match.group(1)) if year_match else 0)


def parse_movie_rel(rel: str) -> Optional[dict]:
    """Parse either supported movie layout. Return None for TV or malformed paths."""
    rel = _clean(rel)
    parts = rel.split("/")
    if len(parts) not in (3, 4) or parts[0] != "Movies":
        return None
    folder = "/".join(parts[:-1])
    if len(parts) == 3:
        mode = "root_title"
        genre = ""
    else:
        mode = "genre_title"
        genre = parts[1]
    anchor, tmdb, year = _anchor_info(folder)
    if not _YEAR_RE.search(anchor) and not tmdb:
        return None
    return {"kind": "movie", "mode": mode, "rel": rel, "folder": folder,
            "anchor": anchor, "genre": genre, "tmdb": tmdb, "year": year,
            "name": parts[-1]}


def is_movie_rel(rel: str) -> bool:
    return parse_movie_rel(rel) is not None


def movie_lib(rel: str, metadata: Optional[Mapping[str, object]] = None) -> str:
    parsed = parse_movie_rel(rel)
    if not parsed:
        raise ValueError(f"not a movie path: {rel}")
    if parsed["mode"] == "genre_title":
        return f"Movies/{parsed['genre']}"
    return "Movies"


def is_video_name(name: str) -> bool:
    return os.path.splitext(name or "")[1].lower() in _VIDEO_EXTS


if __name__ == "__main__":
    import json
    examples = [
        "Movies/惊悚片/A (2026) {tmdb=1}/A (2026) {tmdb=1} - 1080p.mp4",
        "Movies/A (2026) {tmdb=1}/A (2026) {tmdb=1} - 1080p.mp4",
        "TV/国产剧/A (2026) {tmdb=1}/Season 01/A S01E01.mkv",
    ]
    print(json.dumps({"layout": layout_mode(), "examples": [parse_movie_rel(x) for x in examples]}, ensure_ascii=False))

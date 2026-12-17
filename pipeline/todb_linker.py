"""Deterministic, idempotent TODB <-> catalog linker.

TODB's TMDB id is authoritative when present.  Otherwise, shared original
(title) plus year is the primary fallback; translated catalog title plus year
is a secondary fallback.  Ambiguous candidates and cross-type rows are never
chosen by arbitrary numeric ID.
"""
import re
import unicodedata


def _norm(value):
    value = unicodedata.normalize("NFKC", str(value or ""))
    value = re.sub(r"\s*\((?:\d{4}|未知|unknown)\)\s*$", "", value, flags=re.I)
    return re.sub(r"\s+", "", value).casefold()


def _year(value):
    match = re.match(r"^(\d{4})", str(value or ""))
    return int(match.group(1)) if match else 0


def _episode_count(connection, video_id):
    return connection.execute(
        "select count(distinct printf('%d:%d',season_number,episode_number)) "
        "from todb_episode where video_id=? and episode_number>0", (video_id,)
    ).fetchone()[0] or 0


def _season_count(connection, video_id):
    return connection.execute(
        "select count(distinct season_number) from todb_episode "
        "where video_id=? and season_number>0", (video_id,)
    ).fetchone()[0] or 0


def _rank(connection, catalog, candidate):
    expected = int(catalog["eps_total"] or 0)
    actual = _episode_count(connection, candidate["video_id"])
    expected_seasons = int(catalog["seasons"] or 0)
    actual_seasons = _season_count(connection, candidate["video_id"])
    score = 0
    if expected and actual == expected:
        score += 100000
    if expected:
        score -= abs(actual - expected) * 100
    date = str(catalog["date"] or "")
    if date and not date.endswith("-01-01") and date == str(candidate["date_air"] or ""):
        score += 10000
    year = _year(date)
    if year and int(candidate["year"] or 0) == year:
        score += 1000
    if expected_seasons and actual_seasons == expected_seasons:
        score += 100
    return score


def _rows(connection, sql, args=()):
    cursor = connection.execute(sql, args)
    columns = [d[0] for d in cursor.description]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]


def _has_tmdb(row):
    try:
        return int(row.get("tmdb_id") or 0) > 0
    except (TypeError, ValueError):
        return False


def link_catalog_todb(connection, tmdb_ids=None, verbose=False):
    """Reconcile missing links. Existing catalog.todb_id values are preserved.

    Call after TODB page/detail syncs and catalog enrichment. The routine only
    examines currently unlinked catalog rows and performs indexed, bounded
    lookups rather than loading the full TODB list into Python.
    """
    connection.execute("create index if not exists idx_todb_link_tmdb_type on todb_video(tmdb_id,video_type)")
    connection.execute("create index if not exists idx_todb_link_origin_type_year on todb_video(origin_title,video_type,year)")
    connection.execute("create index if not exists idx_todb_link_title_type_year on todb_video(title,video_type,year)")
    where = "where (todb_id is null or todb_id=0)"
    args = []
    if tmdb_ids:
        ids = sorted({int(value) for value in tmdb_ids if int(value) > 0})
        if not ids:
            return {"catalog_links": 0, "todb_tmdb_links": 0}
        where += " and tmdb_id in (%s)" % ",".join("?" * len(ids))
        args.extend(ids)
    catalogs = _rows(connection,
        "select tmdb_id,kind,title,orig_title,date,seasons,eps_total,todb_id from catalog " + where,
        args)
    if not catalogs:
        return {"catalog_links": 0, "todb_tmdb_links": 0}
    linked_catalog = 0
    linked_todb = 0
    affected_tmdb = {int(row["tmdb_id"]) for row in catalogs}
    # Update only catalog rows associated with these affected ids; daily sync
    # must not rescan the full local cache of ~380k TODB entries.
    for catalog in catalogs:
        kind = str(catalog["kind"] or "").lower()
        tmdb = int(catalog["tmdb_id"])
        candidates = _rows(connection,
            "select video_id,video_type,title,origin_title,year,date_air,tmdb_id from todb_video "
            "where cast(tmdb_id as integer)=? and lower(video_type)=?", (tmdb, kind))
        matched_by_title = False
        year = _year(catalog["date"])
        if not candidates and year:
            # Prefer shared original title, then translated title. Exact equality
            # avoids fuzzy/substring matches between unrelated works.
            for field in ("orig_title", "title"):
                value = str(catalog.get(field) or "").strip()
                if not value:
                    continue
                candidates = _rows(connection,
                    "select video_id,video_type,title,origin_title,year,date_air,tmdb_id from todb_video "
                    "where lower(video_type)=? and year=? and (origin_title=? or title=?)",
                    (kind, year, value, value))
                if not candidates:
                    # Unicode NFKC and whitespace normalization handles full-width
                    # characters and harmless spacing differences without fuzzy matching.
                    all_rows = _rows(connection,
                        "select video_id,video_type,title,origin_title,year,date_air,tmdb_id from todb_video "
                        "where lower(video_type)=? and year=?", (kind, year))
                    target = _norm(value)
                    candidates = [row for row in all_rows if target and target in {_norm(row.get("origin_title")), _norm(row.get("title"))}]
                if candidates:
                    matched_by_title = True
                    break
        if not candidates:
            continue
        # An explicit TODB mapping to another TMDB wins; never steal that row.
        candidates = [row for row in candidates if not _has_tmdb(row) or int(row["tmdb_id"]) == tmdb]
        if not candidates:
            continue
        ranked = sorted(candidates, key=lambda row: _rank(connection, catalog, row), reverse=True)
        top_score = _rank(connection, catalog, ranked[0])
        winners = [row for row in ranked if _rank(connection, catalog, row) == top_score]
        if len(winners) != 1:
            continue
        chosen = winners[0]
        connection.execute(
            "update catalog set todb_id=? where tmdb_id=? and kind=? and (todb_id is null or todb_id=0)",
            (chosen["video_id"], tmdb, catalog["kind"]),
        )
        if connection.execute("select changes()").fetchone()[0]:
            linked_catalog += 1
        if matched_by_title and not _has_tmdb(chosen):
            connection.execute(
                "update todb_video set tmdb_id=? where video_id=? and (tmdb_id is null or cast(tmdb_id as integer)<=0)",
                (tmdb, chosen["video_id"]),
            )
            linked_todb += connection.execute("select changes()").fetchone()[0]
    connection.commit()
    result = {"catalog_links": linked_catalog, "todb_tmdb_links": linked_todb}
    if verbose and (linked_catalog or linked_todb):
        print("TODB linker: %s" % result, flush=True)
    return result

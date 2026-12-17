"""Deterministic, idempotent TODB <-> catalog linker.

TODB is the authoritative direction for TMDB linkage.  When TODB has no
TMDB id, an exact original-title/year match is used only when unique.
Ambiguous or cross-type candidates are left untouched for later evidence.
"""
import re


def _norm(value):
    return re.sub(r"\s+", "", str(value or "")).casefold()


def _title_without_year(value):
    return re.sub(r"\s*\([^)]*\)\s*$", "", str(value or "")).strip()


def _year(value):
    m = re.match(r"^(\d{4})", str(value or ""))
    return int(m.group(1)) if m else 0


def _episodes(connection, video_id):
    return connection.execute(
        "select count(distinct printf('%d:%d',season_number,episode_number)) "
        "from todb_episode where video_id=? and episode_number>0", (video_id,)
    ).fetchone()[0] or 0


def _seasons(connection, video_id):
    return connection.execute(
        "select count(distinct season_number) from todb_episode "
        "where video_id=? and season_number>0", (video_id,)
    ).fetchone()[0] or 0


def _rank(connection, catalog, candidate):
    eps_total = int(catalog["eps_total"] or 0)
    seasons = int(catalog["seasons"] or 0)
    date = str(catalog["date"] or "")
    eps = _episodes(connection, candidate["video_id"])
    seas = _seasons(connection, candidate["video_id"])
    score = 0
    if eps_total and eps == eps_total:
        score += 100000
    if eps_total:
        score -= abs(eps - eps_total) * 100
    if date and not date.endswith("-01-01") and candidate["date_air"] == date:
        score += 10000
    if _year(date) and candidate["year"] and _year(date) == int(candidate["year"]):
        score += 1000
    if seasons and seas == seasons:
        score += 100
    return score, -int(candidate["video_id"])


def _candidates_by_key(rows, key_fields):
    out = {}
    for row in rows:
        for field in key_fields:
            key = (str(row["video_type"] or "").lower(), _norm(row[field]))
            if key[1]:
                out.setdefault(key, []).append(row)
    return out


def link_catalog_todb(connection, tmdb_ids=None, verbose=False):
    """Fill safe links and TODB TMDB ids. Returns counts.

    Existing non-empty catalog links are never overwritten. Existing TODB TMDB
    ids are never overwritten. The function is safe to call after every sync.
    """
    params = []
    where = "where (todb_id is null or todb_id=0)"
    if tmdb_ids:
        ids = sorted({int(x) for x in tmdb_ids if int(x) > 0})
        if not ids:
            return {"catalog_links": 0, "todb_tmdb_links": 0}
        where += " and tmdb_id in (%s)" % ",".join("?" * len(ids))
        params.extend(ids)
    cur = connection.execute(
        "select tmdb_id,kind,title,orig_title,date,seasons,eps_total,todb_id "
        "from catalog " + where, params
    )
    catalog_cols = [d[0] for d in cur.description]
    catalogs = [dict(zip(catalog_cols, r)) for r in cur.fetchall()]
    cur = connection.execute(
        "select video_id,video_type,title,origin_title,year,date_air,tmdb_id "
        "from todb_video"
    )
    todb_cols = [d[0] for d in cur.description]
    todb = [dict(zip(todb_cols, r)) for r in cur.fetchall()]
    by_tmdb = {}
    for row in todb:
        tid = int(row["tmdb_id"] or 0)
        if tid > 0:
            by_tmdb.setdefault((tid, str(row["video_type"] or "").lower()), []).append(row)
    by_key = _candidates_by_key(todb, ("origin_title", "title"))
    linked_catalog = 0
    linked_todb = 0
    for catalog in catalogs:
        kind = str(catalog["kind"] or "").lower()
        candidates = list(by_tmdb.get((int(catalog["tmdb_id"]), kind), []))
        if not candidates:
            seen = set()
            for field in ("orig_title", "title"):
                key = (kind, _norm(catalog[field]))
                for row in by_key.get(key, []):
                    if row["video_id"] not in seen:
                        candidates.append(row)
                        seen.add(row["video_id"])
            year = _year(catalog["date"])
            same_year = [r for r in candidates if int(r["year"] or 0) == year]
            if same_year:
                candidates = same_year
        if not candidates:
            continue
        # Prefer original-title matches; localized titles are a fallback.
        original_key = (kind, _norm(catalog.get("orig_title")))
        original_candidates = [r for r in by_key.get(original_key, []) if not int(r["tmdb_id"] or 0) or int(r["tmdb_id"]) == int(catalog["tmdb_id"])]
        if original_candidates:
            original_year = [r for r in original_candidates if int(r["year"] or 0) == _year(catalog["date"])]
            if original_year:
                candidates = original_year
        # Never attach a row that is already explicitly mapped to another TMDB.
        candidates = [r for r in candidates if not int(r["tmdb_id"] or 0) or int(r["tmdb_id"]) == int(catalog["tmdb_id"])]
        if not candidates:
            continue
        ranked = sorted(candidates, key=lambda row: _rank(connection, catalog, row), reverse=True)
        best = ranked[0]
        if len(ranked) > 1 and _rank(connection, catalog, ranked[0]) == _rank(connection, catalog, ranked[1]):
            continue
        connection.execute(
            "update catalog set todb_id=? where tmdb_id=? and kind=? and (todb_id is null or todb_id=0)",
            (best["video_id"], catalog["tmdb_id"], catalog["kind"]),
        )
        if connection.execute("select changes()").fetchone()[0]:
            linked_catalog += 1
        if not int(best["tmdb_id"] or 0):
            connection.execute(
                "update todb_video set tmdb_id=? where video_id=? and (tmdb_id is null or tmdb_id=0)",
                (catalog["tmdb_id"], best["video_id"]),
            )
            linked_todb += connection.execute("select changes()").fetchone()[0]
    connection.commit()
    result = {"catalog_links": linked_catalog, "todb_tmdb_links": linked_todb}
    if verbose and (linked_catalog or linked_todb):
        print("TODB linker: %s" % result, flush=True)
    return result

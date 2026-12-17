"""Local TODB/catalog reconciliation with bounded SQLite lookups."""
import re
import unicodedata


def _norm(value):
    value = unicodedata.normalize("NFKC", str(value or ""))
    value = re.sub(r"\s*\((?:\d{4}|未知|unknown)\)\s*$", "", value, flags=re.I)
    value = re.sub(r"[\s\-_·:：,.，。！？!?“”\"'’()（）\[\]【】]", "", value)
    return value.casefold()


def _year(value):
    match = re.match(r"^(\d{4})", str(value or ""))
    return int(match.group(1)) if match else 0


def _rows(connection, sql, args=()):
    cursor = connection.execute(sql, args)
    columns = [item[0] for item in cursor.description]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]


def _has_tmdb(row):
    try:
        return int(row.get("tmdb_id") or 0) > 0
    except (TypeError, ValueError):
        return False


def _episode_count(connection, video_id):
    return connection.execute("select count(distinct printf('%d:%d',season_number,episode_number)) from todb_episode where video_id=? and episode_number>0", (video_id,)).fetchone()[0] or 0


def _season_count(connection, video_id):
    return connection.execute("select count(distinct season_number) from todb_episode where video_id=? and season_number>0", (video_id,)).fetchone()[0] or 0


def _score(connection, catalog, candidate):
    expected = int(catalog["eps_total"] or 0)
    actual = _episode_count(connection, candidate["video_id"])
    seasons = int(catalog["seasons"] or 0)
    actual_seasons = _season_count(connection, candidate["video_id"])
    date = str(catalog["date"] or "")
    score = 100000 if expected and actual == expected else 0
    if expected:
        score -= abs(actual - expected) * 100
    if date and not date.endswith("-01-01") and date == str(candidate["date_air"] or ""):
        score += 10000
    if _year(date) and int(candidate["year"] or 0) == _year(date):
        score += 1000
    if seasons and actual_seasons == seasons:
        score += 100
    return score


def _candidate_rows(connection, catalog):
    kind = str(catalog["kind"] or "").lower()
    tmdb = int(catalog["tmdb_id"])
    candidates = _rows(connection, "select video_id,video_type,title,origin_title,year,date_air,tmdb_id from todb_video where cast(tmdb_id as integer)=? and lower(video_type)=?", (tmdb, kind))
    if candidates:
        return candidates
    year = _year(catalog["date"])
    # A library catalog title can contain a year while its original title is
    # blank. Try normalized title candidates before requiring the year.
    title_targets = {_norm(catalog.get("title")), _norm(catalog.get("orig_title"))}
    title_targets.discard("")
    if title_targets:
        rows = _rows(connection, "select video_id,video_type,title,origin_title,year,date_air,tmdb_id from todb_video where lower(video_type)=?", (kind,))
        title_matches = [row for row in rows if _norm(row.get("title")) in title_targets or _norm(row.get("origin_title")) in title_targets]
        if title_matches:
            return title_matches
    if not year:
        return []
    values = [str(catalog.get(field) or "").strip() for field in ("orig_title", "title")]
    values = [value for value in values if value]
    if values:
        marks = ",".join("?" * len(values))
        candidates = _rows(connection, "select video_id,video_type,title,origin_title,year,date_air,tmdb_id from todb_video where lower(video_type)=? and year=? and (origin_title in (%s) or title in (%s))" % (marks, marks), (kind, year, *values, *values))
        if candidates:
            return candidates
    rows = _rows(connection, "select video_id,video_type,title,origin_title,year,date_air,tmdb_id from todb_video where lower(video_type)=? and year=?", (kind, year))
    targets = {_norm(value) for value in values if _norm(value)}
    return [row for row in rows if _norm(row["title"]) in targets or _norm(row["origin_title"]) in targets]


def link_catalog_todb(connection, tmdb_ids=None, verbose=False):
    """Fill missing local links; never choose an unresolved tie."""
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
    catalogs = _rows(connection, "select tmdb_id,kind,title,orig_title,date,seasons,eps_total,todb_id from catalog " + where, args)
    linked_catalog = linked_todb = 0
    for catalog in catalogs:
        candidates = [row for row in _candidate_rows(connection, catalog) if not _has_tmdb(row) or int(row["tmdb_id"]) == int(catalog["tmdb_id"])]
        if not candidates:
            continue
        scores = [(row, _score(connection, catalog, row)) for row in candidates]
        top = max(score for _, score in scores)
        winners = [row for row, score in scores if score == top]
        if len(winners) != 1:
            continue
        chosen = winners[0]
        connection.execute("update catalog set todb_id=? where tmdb_id=? and kind=? and (todb_id is null or todb_id=0)", (chosen["video_id"], catalog["tmdb_id"], catalog["kind"]))
        linked_catalog += connection.execute("select changes()").fetchone()[0]
        if not _has_tmdb(chosen):
            connection.execute("update todb_video set tmdb_id=? where video_id=? and (tmdb_id is null or cast(tmdb_id as integer)<=0)", (catalog["tmdb_id"], chosen["video_id"]))
            linked_todb += connection.execute("select changes()").fetchone()[0]
    connection.commit()
    result = {"catalog_links": linked_catalog, "todb_tmdb_links": linked_todb}
    if verbose and (linked_catalog or linked_todb):
        print("TODB linker: %s" % result, flush=True)
    return result

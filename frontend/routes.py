"""Flask route handlers for the PiP Score frontend.

The frontend reads exclusively from Firestore cache. On cache miss, it
enqueues a population task to the Cache Layer's priority queue and returns
a loading page. Visualization uses Plotly.js on the client side — the
server passes structured JSON data to templates.
"""

import csv
import datetime
import hmac
import io
import logging
import math
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor, wait as futures_wait
from urllib.parse import quote

from flask import (
    flash,
    jsonify,
    redirect,
    render_template,
    request,
    send_file,
    url_for,
)

from google.cloud import firestore

from frontend.cache import (
    DATASET_STATS_COLLECTION,
    DATASET_STATS_DOC_ID,
    FEATURED_AUTHORS_COLLECTION,
    FEATURED_AUTHORS_DOC_ID,
    RECENT_AUTHORS_COLLECTION,
    RECENT_AUTHORS_DOC_ID,
    FirestoreCache,
    is_legacy_s2_id,
)
from frontend.config import Config
from frontend.formatting import (
    build_confidence,
    build_standing,
    citation_text,
    field_comparison,
    percentile_text,
    score_text,
)
from frontend.queue_client import enqueue_cache_populate, get_queues_status
from frontend.visitor import VIEW_MIN_SECONDS, describe_visitor, is_read_by_person, view_token

logger = logging.getLogger(__name__)

# Validate author_id: alphanumeric, hyphens, underscores, 1-20 chars.
# Accepts both S2 numeric IDs (e.g., "2942126") and GS IDs; in GS mode, routes
# answer S2 IDs with the old-link page (see is_legacy_s2_id).
SCHOLAR_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,20}$")

# Validate author_pub_id: scholar_id:base64-like, up to 60 chars
AUTHOR_PUB_ID_RE = re.compile(r"^[A-Za-z0-9_:/-]{4,80}$")

# A Google Scholar paper on a profile: "<12-char user id>:<paper id>".
GS_PUB_ID_RE = re.compile(r"^[A-Za-z0-9_-]{12}:[A-Za-z0-9_-]{1,40}$")
GS_CITATION_URL = "https://scholar.google.com/citations?view_op=view_citation&hl=en&citation_for_view="

# Query-log fields shown on /admin/query-log and /api/query-log.
_QUERY_LOG_PUBLIC_FIELDS = frozenset(
    {"timestamp", "type", "query", "result_count", "author_id", "typeahead", "scholar", "match", "bot"})

# Featured authors shown on the homepage; /featured lists all of them.
HOMEPAGE_FEATURED = 10
# Recent authors shown before "See more" expands the list (up to MAX_RECENT_AUTHORS).
HOMEPAGE_RECENT = 5
# The all-authors export linked from /data (a public object in the project's bucket).
EXPORT_CSV_URL = f"https://storage.googleapis.com/{Config.BUCKET_NAME}/{Config.ALL_AUTHORS_CSV_BLOB}"
# Author IDs accepted by one /api/rebuild_statistics request.
MAX_REBUILD_IDS = 10
# The name index returns at most this many matches for a full search.
SEARCH_PAGE_FULL = 50


def _validate_scholar_id(scholar_id: str | None) -> str | None:
    if not scholar_id or not SCHOLAR_ID_RE.match(scholar_id):
        return None
    return scholar_id


def _validate_author_pub_id(pub_id: str | None) -> str | None:
    if not pub_id or not AUTHOR_PUB_ID_RE.match(pub_id):
        return None
    return pub_id


def _gs_record_url(author_pub_id: str | None) -> str | None:
    """Google Scholar's page for one paper on a profile, or None for other IDs."""
    if not author_pub_id or not GS_PUB_ID_RE.match(author_pub_id):
        return None
    return GS_CITATION_URL + quote(author_pub_id, safe=":")


def _has_publication_history() -> bool:
    """Whether the cache layer can fill per-paper citation histories.

    GS profiles carry no per-paper citation-by-year data yet (Phase B in
    TASKS.md), so in GS mode the cache layer never writes these pages and
    the frontend must not wait for them.
    """
    return Config.DATA_SOURCE != "gs"


def _clean_float(value: object, default: float = 0.0) -> float:
    """Convert value to a finite float, returning default for None, NaN, Inf, or invalid types."""
    if value is None:
        return default
    try:
        out = float(value)
    except (TypeError, ValueError):
        return default
    return default if (math.isnan(out) or math.isinf(out)) else out


def _sanitize_json(obj: object) -> object:
    """Recursively replace NaN/Inf floats with None so jsonify emits valid RFC 8259 JSON."""
    if isinstance(obj, float):
        return None if (math.isnan(obj) or math.isinf(obj)) else obj
    if isinstance(obj, dict):
        return {k: _sanitize_json(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_sanitize_json(v) for v in obj]
    return obj


def _prepare_pub_chart_data(
    pub_stats: list[dict] | None, author_stats: dict | None
) -> list[dict]:
    """Prepare publication stats for client-side Plotly charts.

    Returns a list of dicts with fields needed by the scatter plots.
    """
    if not pub_stats:
        return []
    current_year = datetime.datetime.now().year
    result = []
    for p in pub_stats:
        pub_year = p.get("pub_year")
        try:
            pub_year = int(pub_year)
        except (TypeError, ValueError):
            continue
        # The cached "citation" string is the venue (GS: the profile's
        # publication line; S2: "venue, year"), or just the year when unknown.
        # A trailing ", <year>" is dropped since the year is shown separately.
        citation = p.get("citation")
        citation = citation.strip() if isinstance(citation, str) else ""
        venue = re.sub(rf"[,\s]*\b{pub_year}\s*$", "", citation)
        cit_pct = _clean_float(p.get("num_citations_percentile"), 0.0)
        pap_pct = _clean_float(p.get("num_papers_percentile"), 0.0)
        result.append({
            "author_pub_id": p.get("author_pub_id"),
            "venue": venue,
            "publication_rank": p.get("publication_rank"),
            "num_citations_percentile": round(100 * cit_pct, 2),
            "num_papers_percentile": round(100 * pap_pct, 2),
            "pip_class": min(39, max(0, math.floor(cit_pct * 40))),
            "age": current_year - pub_year + 1,
            "title": p.get("title", ""),
            "num_citations": p.get("num_citations", 0),
            "pub_year": pub_year,
        })
    return result


def _prepare_temporal_chart_data(
    temporal_stats: list[dict] | None, author_stats: dict | None
) -> list[dict]:
    """Prepare temporal stats for client-side Plotly charts.

    Filters out bogus early years and returns cleaned list of dicts.
    """
    if not temporal_stats:
        return []
    raw_start = author_stats.get("year_of_first_pub") if author_stats else None
    try:
        year_of_first_pub = int(raw_start) if raw_start is not None else None
    except (TypeError, ValueError):
        year_of_first_pub = None
    result = []
    for t in temporal_stats:
        state_year = t.get("state_year")
        try:
            state_year = int(state_year)
        except (TypeError, ValueError):
            continue
        if state_year <= 1950:
            continue
        if year_of_first_pub is not None and state_year < year_of_first_pub:
            continue
        result.append({
            "state_year": state_year,
            "h_index": t.get("h_index"),
            "h_index_percentile": round(100 * _clean_float(t.get("h_index_percentile"), 0.0), 2),
            "total_citations": t.get("total_citations"),
            "total_citations_percentile": round(100 * _clean_float(t.get("total_citations_percentile"), 0.0), 2),
            "i10_index": t.get("i10_index"),
            "i10_index_percentile": round(100 * _clean_float(t.get("i10_index_percentile"), 0.0), 2),
        })
    return result


_CACHE_READ_TIMEOUT = 10  # seconds; prevent hanging on slow Firestore reads

# Shared bounded thread pool for fallback cache reads.
_cache_read_pool = ThreadPoolExecutor(max_workers=16, thread_name_prefix="cache-read")


def _parallel_cache_reads(
    read_cache_fn, reads: list[tuple[str, str]]
) -> list[object]:
    """Run cache reads in parallel with a single overall timeout.

    Args:
        read_cache_fn: callable(collection, doc_id) -> data or None
        reads: list of (collection, doc_id) tuples

    Returns list of results (data or None) in the same order as reads.
    Uses a single deadline for all futures so total wall time is bounded
    to _CACHE_READ_TIMEOUT regardless of how many reads are in flight.
    Completed reads are returned even if some time out.
    """
    futures = [_cache_read_pool.submit(read_cache_fn, col, doc) for col, doc in reads]

    done, not_done = futures_wait(futures, timeout=_CACHE_READ_TIMEOUT)

    for f in not_done:
        f.cancel()

    results = []
    for f in futures:
        if f not in done:
            results.append(None)
            continue
        try:
            results.append(f.result())
        except Exception:
            logger.exception("Parallel cache read failed")
            results.append(None)
    return results


def read_export_info(url: str) -> dict[str, int | float | str | None]:
    """Size, date, row and column counts of the public CSV, read from the file itself."""
    import requests
    from email.utils import parsedate_to_datetime

    with requests.get(url, stream=True, timeout=30) as response:
        response.raise_for_status()
        size = rows = 0
        header = b""
        for chunk in response.iter_content(chunk_size=1 << 16):
            if not rows:  # still inside the header row (column names hold no commas)
                header += chunk.split(b"\n", 1)[0]
            size += len(chunk)
            rows += chunk.count(b"\n")
        modified = response.headers.get("Last-Modified")
    return {
        "rows": max(rows - 1, 0),
        "columns": header.count(b",") + 1,
        "size_mb": round(size / 1e6, 1),
        "updated": parsedate_to_datetime(modified).strftime("%Y-%m-%d") if modified else None,
    }


def register_routes(app) -> None:
    cache = FirestoreCache()
    app.jinja_env.globals["gs_record_url"] = _gs_record_url
    app.jinja_env.filters["percentile"] = percentile_text  # 0.753 -> "75.3" as on the results page; NaN -> ""
    app.jinja_env.filters["score"] = score_text            # 0.595 -> "0.5950", 0.0 -> "0.0000", NaN -> ""

    # Simple per-author rate limiting for background cache rebuilds.
    # Tracks recent rebuild requests to prevent duplicate enqueues.
    _rebuild_timestamps = {}  # author_id -> monotonic timestamp
    _rebuild_lock = threading.Lock()
    _REBUILD_COOLDOWN = 300  # seconds between rebuilds for the same author

    def _enqueue_rebuild_with_cooldown(scholar_ids):
        """Enqueue populate_author_profile for IDs not currently on cooldown."""
        now = time.monotonic()
        with _rebuild_lock:
            expired = [k for k, v in _rebuild_timestamps.items() if now - v >= _REBUILD_COOLDOWN]
            for k in expired:
                del _rebuild_timestamps[k]
            to_enqueue = []
            for sid in scholar_ids:
                last = _rebuild_timestamps.get(sid)
                if last is None or now - last >= _REBUILD_COOLDOWN:
                    _rebuild_timestamps[sid] = now
                    to_enqueue.append(sid)

        enqueued = 0
        skipped = len(scholar_ids) - len(to_enqueue)
        for sid in to_enqueue:
            if enqueue_cache_populate("populate_author_profile", {"scholar_id": sid}):
                enqueued += 1
            else:
                # Enqueue failed — remove cooldown so retries aren't blocked
                with _rebuild_lock:
                    _rebuild_timestamps.pop(sid, None)
        return enqueued, skipped

    def _read_cache(collection, doc_id):
        """Read from Firestore cache. Returns data or None."""
        return cache.get(collection, doc_id)

    def _legacy_author_page(author_id):
        """Page for an old S2 link in GS mode: offer a name search instead.

        410 Gone, so search engines drop the S2-era URLs they still crawl.
        """
        stats = _read_cache(Config.CACHE_AUTHOR_STATS, author_id)
        name = stats.get("name") if isinstance(stats, dict) else None
        return render_template("legacy_author.html", author_id=author_id, name=name), 410

    def _author_list(data):
        """Author entries from a cached list, minus malformed and S2-era rows."""
        if not isinstance(data, list):
            return []
        return [
            a for a in data
            if isinstance(a, dict) and a.get("scholar_id")
            and not is_legacy_s2_id(a.get("scholar_id"))
        ]

    def _recent_without_featured(recent, shown_featured, all_featured):
        """The homepage's recent list next to its featured list: no author twice, no two scores.

        An author already shown under Featured is left out of Recent. One further down the
        featured list (on /featured) takes that list's entry, so the two pages never show
        different numbers for the same person: the lists are written at different times
        (featured after each percentile rebuild, a recent entry when the profile is viewed).
        """
        shown = {a["scholar_id"] for a in shown_featured}
        featured_by_id = {a["scholar_id"]: a for a in all_featured}
        rows = []
        for author in recent:
            sid = author["scholar_id"]
            if sid in shown:
                continue
            rows.append({**author, **featured_by_id[sid]} if sid in featured_by_id else author)
        return rows

    def _featured_reads():
        # Featured authors are built from GS data only.
        if Config.DATA_SOURCE != "gs":
            return []
        return [(FEATURED_AUTHORS_COLLECTION, FEATURED_AUTHORS_DOC_ID)]

    @app.route("/")
    @app.route("/index")
    def index():
        recent_doc, *featured_doc = _parallel_cache_reads(
            _read_cache,
            [(RECENT_AUTHORS_COLLECTION, RECENT_AUTHORS_DOC_ID)] + _featured_reads(),
        )
        recent_authors = _author_list(recent_doc)
        all_featured = _author_list(featured_doc[0] if featured_doc else None)
        featured_authors = all_featured[:HOMEPAGE_FEATURED]
        # ?author_name= links (old Semantic Scholar pages point here) go to the search page.
        prefill_name = request.args.get("author_name", "").strip()[:200]
        if len(prefill_name) >= 2:
            return redirect(url_for("search_page", q=prefill_name))
        return render_template(
            "index.html",
            recent_authors=_recent_without_featured(recent_authors, featured_authors, all_featured),
            featured_authors=featured_authors,
            more_featured=len(all_featured) > HOMEPAGE_FEATURED,
            homepage_recent=HOMEPAGE_RECENT,
        )

    @app.route("/featured")
    def featured():
        reads = _featured_reads()
        featured_authors = _author_list(_read_cache(*reads[0])) if reads else []
        return render_template("featured.html", featured_authors=featured_authors)

    def _get_author_freshness(author_id):
        """Read cached freshness for an author.

        Returns (exists: bool, last_updated: datetime|None).
        """
        cached = _read_cache(Config.CACHE_AUTHOR_FRESHNESS, author_id)
        if cached is not None:
            return cached.get("exists", True), cached.get("last_updated")
        return None, None

    def _is_retired(author_id):
        """True when the cache layer recorded this GS profile as gone from Google Scholar."""
        cached = _read_cache(Config.CACHE_AUTHOR_FRESHNESS, author_id)
        return bool(cached and cached.get("retired"))

    def _refresh_in_background(author_id):
        """Ask the cache layer for a new copy of a profile that is being served from an older one.

        The freshness entry is deleted when the profile's numbers change (a new crawl, or the
        daily percentile rebuild); the stored statistics stay, so the page is shown at once and
        replaced on a later view. At most one task per author per cooldown from each instance.
        """
        try:
            _enqueue_rebuild_with_cooldown([author_id])
        except Exception:
            logger.debug("Failed to enqueue refresh for %s", author_id)

    def _refresh_if_stale(author_id):
        """For pages that show a stored copy without the freshness entry in hand (/field, /download):
        ask for a new copy when the entry is missing, so a bookmarked page does not stay on old numbers."""
        exists, _ = _get_author_freshness(author_id)
        if exists is None:
            _refresh_in_background(author_id)

    _use_batch_read = (
        type(cache).__name__ == "FirestoreCache"
        and type(getattr(cache, "get", None)).__name__ == "method"
    )

    def _read_author_bundle(author_id):
        """Read freshness, stats, temporal, pub_stats, and stats_cached_at.

        Uses a single Firestore get_all() batch RPC in production (1 round trip
        instead of 5 sequential/parallel reads), falling back to individual
        cache.get() calls when cache or cache.get is mocked in tests.
        """
        if _use_batch_read and type(getattr(cache, "get", None)).__name__ == "method":
            items = [
                (Config.CACHE_AUTHOR_FRESHNESS, author_id),
                (Config.CACHE_AUTHOR_STATS, author_id),
                (Config.CACHE_AUTHOR_TEMPORAL, author_id),
                (Config.CACHE_AUTHOR_PUB_STATS, author_id),
            ]
            future = _cache_read_pool.submit(
                cache.get_many_with_timestamps, items, timeout=_CACHE_READ_TIMEOUT,
            )
            done, not_done = futures_wait([future], timeout=_CACHE_READ_TIMEOUT)
            if future in done:
                try:
                    docs = future.result()
                except Exception:
                    logger.exception("Batched author cache read failed for %s", author_id)
                    docs = [(None, None)] * len(items)
            else:
                future.cancel()
                logger.warning("Batched author cache read timed out for %s", author_id)
                docs = [(None, None)] * len(items)
            (freshness, _), (author_stats, stats_cached_at), (temporal_stats, _), (pub_stats, _) = docs
            if isinstance(freshness, dict):
                exists = freshness.get("exists")
                last_updated = freshness.get("last_updated")
                retired = bool(freshness.get("retired"))
            else:
                exists, last_updated, retired = None, None, False
            return exists, last_updated, retired, author_stats, temporal_stats, pub_stats, stats_cached_at

        exists, last_updated = _get_author_freshness(author_id)
        if exists is False:
            return False, last_updated, _is_retired(author_id), None, None, None, None
        author_stats, temporal_stats, pub_stats = _parallel_cache_reads(
            _read_cache, [
                (Config.CACHE_AUTHOR_STATS, author_id),
                (Config.CACHE_AUTHOR_TEMPORAL, author_id),
                (Config.CACHE_AUTHOR_PUB_STATS, author_id),
            ],
        )
        stats_cached_at = cache.get_timestamp(Config.CACHE_AUTHOR_STATS, author_id) if author_stats else None
        return exists, last_updated, False, author_stats, temporal_stats, pub_stats, stats_cached_at

    @app.route("/results")
    def results():
        author_id = _validate_scholar_id(request.args.get("author_id", "").strip())
        if not author_id:
            flash("A valid author ID is required.")
            return redirect(url_for("index"))
        if is_legacy_s2_id(author_id):
            return _legacy_author_page(author_id)
        if request.args.get("field"):
            # The field comparison moved to its own page (links shared before kept ?field=).
            return redirect(url_for("field_page", author_id=author_id, field=request.args["field"]))

        exists, last_updated, retired, author_stats, temporal_stats, pub_stats, stats_cached_at = (
            _read_author_bundle(author_id)
        )

        if exists is False:
            return render_template(
                "redirect.html",
                author_id=author_id,
                status="retired" if retired else "not_found",
            )

        # No freshness entry: the profile is new to the cache, or its entry was dropped because
        # the numbers changed. A stored copy is shown right away while the cache layer rebuilds
        # it; the page waits only when there is nothing to show.
        refreshing = exists is None and bool(author_stats)
        if refreshing:
            _refresh_in_background(author_id)
        elif not author_stats:
            cache_enqueued = enqueue_cache_populate(
                "populate_author_profile", {"scholar_id": author_id},
            )
            if exists is None:
                return render_template(
                    "redirect.html",
                    author_id=author_id,
                    status="unknown",
                    cache_enqueued=cache_enqueued,
                )
            return render_template(
                "loading.html", author_id=author_id,
                cache_enqueued=cache_enqueued,
            )

        # Upgrade pre-PiP GS cache entries in the background so the next view has pip_score + standing curve.
        if not refreshing and Config.DATA_SOURCE == "gs" and "pip_score" not in author_stats:
            _refresh_in_background(author_id)

        # Prepare chart data for client-side Plotly rendering
        pub_chart_data = _prepare_pub_chart_data(pub_stats, author_stats)
        temporal_chart_data = _prepare_temporal_chart_data(temporal_stats, author_stats)

        visitor = describe_visitor(request)

        # The homepage's recent list is for what people looked up, so this view does not enter it
        # here: the page posts the token to /api/recent_author once it has been visible for a few
        # seconds. Most crawler views came with a browser's user agent (2026-11-19: all 20 listed
        # authors had been put there by such views). Declared crawlers get no token.
        recent_token = None if visitor["bot"] else view_token(author_id)

        # Log profile view (crawlers included: the entry carries the bot flag)
        try:
            cache.log_query(
                "profile_view",
                author_stats.get("name", author_id),
                author_id=author_id,
                visitor=visitor,
            )
        except Exception:
            logger.debug("Failed to log profile view for %s", author_id)

        def _standing_payload(sid, raw_stats):
            if not raw_stats:
                return None
            st = build_standing(raw_stats, Config.DATA_SOURCE)
            curve = st.get("standing_curve")
            if not curve or len(curve) != 40:
                return None
            return _sanitize_json({
                "author_id": sid,
                "name": st["name"],
                "affiliation": raw_stats.get("affiliation") or "",
                "year_of_first_pub": raw_stats.get("year_of_first_pub"),
                "pip_score": st.get("pip_score"),
                "pip_score_percentile": raw_stats.get("pip_score_percentile"),
                "pip_percentile_text": st.get("pip_ordinal") or "",
                "hindex": raw_stats.get("hindex"),
                "citedby": raw_stats.get("citedby"),
                "standing_curve": curve,
                "profile_url": url_for("results", author_id=sid),
            })

        compare_id = _validate_scholar_id(request.args.get("compare", "").strip())
        compare_author = None
        if compare_id and compare_id != author_id and not is_legacy_s2_id(compare_id):
            compare_stats = _read_cache(Config.CACHE_AUTHOR_STATS, compare_id)
            compare_author = _standing_payload(compare_id, compare_stats)
            if compare_author:
                _refresh_if_stale(compare_id)
        else:
            compare_id = None

        standing = build_standing(author_stats, Config.DATA_SOURCE)
        confidence = build_confidence(author_stats, pub_stats, Config.DATA_SOURCE)
        return render_template(
            "results.html",
            author_id=author_id,
            stats=author_stats,
            standing=standing,
            confidence=confidence,
            citation=citation_text(standing, stats_cached_at),
            pub_chart_data=pub_chart_data,
            temporal_chart_data=temporal_chart_data,
            last_updated=last_updated,
            stats_cached_at=stats_cached_at,
            refreshing=refreshing,
            recent_token=recent_token,
            recent_dwell_ms=VIEW_MIN_SECONDS * 1000,
            compare_author=compare_author,
            compare_id=compare_id,
        )

    @app.route("/api/author/<author_id>/standing")
    def api_author_standing(author_id):
        """Return a scholar's cached standing curve for side-by-side comparison on /results.

        Reads Firestore cache only; if the profile is not yet cached, enqueues a
        rate-limited background cache population and returns 202 so the browser
        can poll briefly.
        """
        author_id = _validate_scholar_id(author_id.strip())
        if not author_id:
            return jsonify({"status": "error", "message": "Invalid author ID"}), 400
        if is_legacy_s2_id(author_id):
            return jsonify({"status": "error", "message": "Legacy author ID"}), 410

        visitor = describe_visitor(request)
        author_stats = _read_cache(Config.CACHE_AUTHOR_STATS, author_id)
        if author_stats:
            st = build_standing(author_stats, Config.DATA_SOURCE)
            curve = st.get("standing_curve")
            if curve and len(curve) == 40:
                if not visitor["bot"]:
                    _refresh_if_stale(author_id)
                return jsonify(_sanitize_json({
                    "status": "ready",
                    "author_id": author_id,
                    "name": st["name"],
                    "affiliation": author_stats.get("affiliation") or "",
                    "year_of_first_pub": author_stats.get("year_of_first_pub"),
                    "pip_score": st.get("pip_score"),
                    "pip_score_percentile": author_stats.get("pip_score_percentile"),
                    "pip_percentile_text": st.get("pip_ordinal") or "",
                    "hindex": author_stats.get("hindex"),
                    "citedby": author_stats.get("citedby"),
                    "standing_curve": curve,
                    "profile_url": url_for("results", author_id=author_id),
                })), 200
            exists, _ = _get_author_freshness(author_id)
            if exists is False:
                status = "retired" if _is_retired(author_id) else "not_found"
                return jsonify({"status": status, "author_id": author_id}), 404
            if exists is None or (Config.DATA_SOURCE == "gs" and "pip_score" not in author_stats):
                if not visitor["bot"]:
                    _refresh_in_background(author_id)
                return jsonify({"status": "loading", "author_id": author_id}), 202
            return jsonify({
                "status": "unavailable",
                "author_id": author_id,
                "name": st["name"],
            }), 200

        exists, _ = _get_author_freshness(author_id)
        if exists is False:
            status = "retired" if _is_retired(author_id) else "not_found"
            return jsonify({"status": status, "author_id": author_id}), 404

        if not visitor["bot"]:
            _refresh_in_background(author_id)
        return jsonify({"status": "loading", "author_id": author_id}), 202

    @app.route("/api/recent_author", methods=["POST"])
    def api_recent_author():
        """A results page reports that it stayed open and visible: add its author to the recent list.

        The token was signed for this author when the page was served, and has to be at least
        VIEW_MIN_SECONDS old, so a request that did not come from a page a browser kept open is
        ignored. The answer is 204 either way: a client that should not be here learns nothing.
        """
        author_id = _validate_scholar_id(request.form.get("author_id", "").strip())
        if not author_id or is_legacy_s2_id(author_id):
            return "", 400
        visitor = describe_visitor(request)
        if visitor["bot"] or not is_read_by_person(author_id, request.form.get("token", "")):
            return "", 204
        author_stats = _read_cache(Config.CACHE_AUTHOR_STATS, author_id)
        if not author_stats:
            return "", 204
        try:
            cache.record_recent_author(author_stats)
        except Exception:
            logger.debug("Failed to record recent author %s", author_id)
        # A second log entry, so views by people can be counted against all profile views.
        try:
            cache.log_query("profile_read", author_stats.get("name", author_id),
                            author_id=author_id, visitor=visitor)
        except Exception:
            logger.debug("Failed to log profile read for %s", author_id)
        return "", 204

    @app.route("/field")
    def field_page():
        """The author's standing among peers in one field group (GS mode).

        Reads the same cached author stats as /results; anything it cannot show
        (no cache entry yet, S2 mode, no field percentiles) goes to /results,
        which handles loading and refreshing.
        """
        author_id = _validate_scholar_id(request.args.get("author_id", "").strip())
        if not author_id:
            flash("A valid author ID is required.")
            return redirect(url_for("index"))
        stats = None
        if Config.DATA_SOURCE == "gs" and not is_legacy_s2_id(author_id):
            stats = _read_cache(Config.CACHE_AUTHOR_STATS, author_id)
        standing = build_standing(stats, Config.DATA_SOURCE) if stats else None
        fields = field_comparison(stats, request.args.get("field")) if standing and standing["has_pip"] else None
        if not fields:
            return redirect(url_for("results", author_id=author_id))
        _refresh_if_stale(author_id)
        confidence = build_confidence(
            stats, None, Config.DATA_SOURCE, selected_field=fields.get("selected")
        )
        return render_template("field.html", author_id=author_id, stats=stats,
                               standing=standing, fc=fields, confidence=confidence)

    @app.route("/publications/<author_id>")
    def publications(author_id):
        author_id = _validate_scholar_id(author_id)
        if not author_id:
            flash("A valid author ID is required.")
            return redirect(url_for("index"))
        if is_legacy_s2_id(author_id):
            return _legacy_author_page(author_id)

        exists, last_updated = _get_author_freshness(author_id)
        if exists is False:
            flash("Author not found.")
            return redirect(url_for("index"))

        author_stats, pub_stats = _parallel_cache_reads(
            _read_cache, [
                (Config.CACHE_AUTHOR_STATS, author_id),
                (Config.CACHE_AUTHOR_PUB_STATS, author_id),
            ],
        )

        if not author_stats:
            cache_enqueued = enqueue_cache_populate("populate_author_profile", {"scholar_id": author_id})
            return render_template("loading.html", author_id=author_id, cache_enqueued=cache_enqueued)
        if exists is None:
            _refresh_in_background(author_id)  # a stored copy is shown, as on /results

        return render_template(
            "publications.html",
            author_id=author_id,
            stats=author_stats,
            publications=pub_stats or [],
            last_updated=last_updated,
        )

    @app.route("/publication/<author_id>/<path:pub_id>")
    def publication_details(author_id, pub_id):
        author_id = _validate_scholar_id(author_id)
        pub_id = _validate_author_pub_id(pub_id)
        if not author_id or not pub_id:
            return render_template("error.html", error_message="Invalid parameters."), 400
        if is_legacy_s2_id(author_id):
            return _legacy_author_page(author_id)

        if not _has_publication_history():
            # Nothing would ever fill this page: send readers to the paper's
            # Google Scholar record instead of a loading page that re-enqueues.
            record = _gs_record_url(pub_id)
            if record:
                return redirect(record)
            return render_template(
                "error.html",
                error_message="Citation history by year is not available for Google Scholar profiles yet.",
            ), 404

        pub_stats = _read_cache(Config.CACHE_PUB_STATS, pub_id)

        if not pub_stats:
            cache_enqueued = enqueue_cache_populate("populate_publication_detail", {"author_pub_id": pub_id})
            return render_template("loading.html", author_id=author_id, cache_enqueued=cache_enqueued)

        return render_template(
            "publication_details.html",
            author_id=author_id,
            pub_id=pub_id,
            pub_stats=pub_stats,
        )

    @app.route("/download/<author_id>")
    def download_results(author_id):
        author_id = _validate_scholar_id(author_id)
        if not author_id:
            flash("Invalid author ID.")
            return redirect(url_for("index"))
        if is_legacy_s2_id(author_id):
            return _legacy_author_page(author_id)

        # Read pub_stats from cache
        pub_stats = _read_cache(Config.CACHE_AUTHOR_PUB_STATS, author_id)
        if not pub_stats:
            flash("No publications found to download. Please visit the author profile first.")
            return redirect(url_for("index"))
        _refresh_if_stale(author_id)

        fieldnames = list(dict.fromkeys(k for row in pub_stats for k in row))
        text_buf = io.StringIO()
        writer = csv.DictWriter(text_buf, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for row in pub_stats:
            sanitized = {}
            for k in fieldnames:
                v = row.get(k, "")
                if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
                    v = ""
                elif isinstance(v, str) and v and v[0] in ("=", "+", "-", "@", "\t", "\r"):
                    v = "'" + v
                sanitized[k] = v
            writer.writerow(sanitized)
        buf = io.BytesIO(text_buf.getvalue().encode("utf-8"))
        buf.seek(0)
        return send_file(
            buf,
            mimetype="text/csv",
            as_attachment=True,
            download_name=f"{author_id}_results.csv",
        )

    # What /data says about the export file: its size, date and row count, read from the public
    # file itself in a background thread (one download a day per instance), so the page never
    # waits on it and never states a number that someone has to remember to update.
    _export_info = {"value": None, "checked": 0.0, "loading": False}
    _export_lock = threading.Lock()
    _EXPORT_INFO_TTL = 24 * 3600
    _EXPORT_INFO_RETRY = 600

    def _load_export_info():
        try:
            value = read_export_info(EXPORT_CSV_URL)
        except Exception:
            logger.warning("Could not read the export file's details", exc_info=True)
            value = None
        now = time.monotonic()
        with _export_lock:
            if value is not None:
                _export_info["value"] = value
                _export_info["checked"] = now
            else:
                _export_info["checked"] = now - _EXPORT_INFO_TTL + _EXPORT_INFO_RETRY
            _export_info["loading"] = False

    def _get_export_info():
        """The export file's details, or None while they are unknown; never blocks."""
        if app.config.get("TESTING"):
            return None
        now = time.monotonic()
        with _export_lock:
            stale = not _export_info["checked"] or now - _export_info["checked"] > _EXPORT_INFO_TTL
            if stale and not _export_info["loading"]:
                _export_info["loading"] = True
                _export_info["checked"] = now
                threading.Thread(target=_load_export_info, name="export-info", daemon=True).start()
            return _export_info["value"]

    def _read_dataset_stats():
        """Cached GS dataset statistics for /data, or None in S2 mode / when absent."""
        if Config.DATA_SOURCE != "gs":
            return None
        raw = _read_cache(DATASET_STATS_COLLECTION, DATASET_STATS_DOC_ID)
        if not isinstance(raw, dict) or not isinstance(raw.get("overview"), dict):
            return None
        return _sanitize_json(raw)

    @app.route("/data")
    def data():
        stats = _read_dataset_stats()
        return render_template(
            "data.html",
            export_url=EXPORT_CSV_URL,
            export=_get_export_info(),
            dataset_stats=stats,
            # The charts' script needs no honor rolls: those are tables, rendered in the template.
            chart_stats={k: v for k, v in stats.items() if k != "honors"} if stats else None,
        )

    @app.route("/api/dataset-stats")
    def api_dataset_stats():
        """Return cached Google Scholar dataset statistics as JSON."""
        stats = _read_dataset_stats()
        if not stats:
            return jsonify({"status": "not_found", "message": "Dataset statistics unavailable"}), 404
        return jsonify(stats)

    @app.route("/help")
    def help_page():
        return render_template("help.html")

    # ------------------------------------------------------------------
    # JSON API endpoints for chart data (programmatic access)
    # ------------------------------------------------------------------

    @app.route("/api/author/<author_id>/data")
    def api_author_data(author_id):
        """Return all author data as JSON for programmatic access.

        Includes author stats, publication chart data, and temporal chart data.
        """
        author_id = _validate_scholar_id(author_id)
        if not author_id:
            return jsonify({"error": "Invalid author ID"}), 400
        if is_legacy_s2_id(author_id):
            return jsonify({
                "error": "Semantic Scholar author IDs are no longer served; use a Google Scholar user ID",
                "status": "legacy_id",
            }), 410

        exists, _, _, author_stats, temporal_stats, pub_stats, _ = _read_author_bundle(author_id)
        if exists is False:
            return jsonify({"error": "Author not found", "status": "not_found"}), 404

        if not author_stats:
            enqueue_cache_populate("populate_author_profile", {"scholar_id": author_id})
            return jsonify({"error": "Data not ready", "status": "loading"}), 202

        body = _sanitize_json({
            "author": author_stats,
            "publications": _prepare_pub_chart_data(pub_stats, author_stats),
            "temporal": _prepare_temporal_chart_data(temporal_stats, author_stats),
        })
        if exists is None:
            # The stored copy, as on /results; a newer one is being built.
            _refresh_in_background(author_id)
            body["refreshing"] = True
        return jsonify(body)

    @app.route("/api/author/<author_id>/status")
    def api_author_status(author_id):
        """Whether an author's profile is ready to show; read-only, so pages can poll it.

        "ready" (with `cached_at`, when the statistics were stored), "refreshing" (a stored
        copy is served while a new one is built), "loading" (nothing stored yet),
        "not_found" or "retired". Nothing is enqueued here: /results does that.
        """
        author_id = _validate_scholar_id(author_id)
        if not author_id or is_legacy_s2_id(author_id):
            return jsonify({"status": "not_found"}), 404
        freshness = _read_cache(Config.CACHE_AUTHOR_FRESHNESS, author_id)
        response = None
        if freshness is not None and not freshness.get("exists", True):
            response = jsonify({"status": "retired" if freshness.get("retired") else "not_found"})
        else:
            cached_at = cache.get_timestamp(Config.CACHE_AUTHOR_STATS, author_id)
            body = {"status": "loading"}
            if cached_at is not None:
                body["status"] = "ready" if freshness is not None else "refreshing"
                body["cached_at"] = cached_at.isoformat() if hasattr(cached_at, "isoformat") else str(cached_at)
            response = jsonify(body)
        response.headers["Cache-Control"] = "no-store"
        return response

    @app.route("/api/publication/<path:pub_id>/data")
    def api_publication_data(pub_id):
        """Return publication citation data as JSON."""
        pub_id = _validate_author_pub_id(pub_id)
        if not pub_id:
            return jsonify({"error": "Invalid publication ID"}), 400

        if not _has_publication_history():
            return jsonify({
                "error": "Citation history by year is not available for Google Scholar profiles yet",
                "status": "unavailable",
                "google_scholar_url": _gs_record_url(pub_id),
            }), 404

        pub_stats = _read_cache(Config.CACHE_PUB_STATS, pub_id)
        if not pub_stats:
            enqueue_cache_populate("populate_publication_detail", {"author_pub_id": pub_id})
            return jsonify({"error": "Data not ready", "status": "loading"}), 202

        return jsonify({"citations": pub_stats})

    # ------------------------------------------------------------------
    # Existing API endpoints
    # ------------------------------------------------------------------

    @app.route("/api/rebuild_statistics", methods=["POST"])
    def api_rebuild_statistics():
        """Enqueue cache rebuild from BigQuery for the given author IDs."""
        scholar_ids_arg = request.form.get("scholar_ids", "") or request.args.get("scholar_ids", "")
        scholar_ids = [s.strip() for s in scholar_ids_arg.split(",")
                       if _validate_scholar_id(s.strip()) and not is_legacy_s2_id(s.strip())]
        if not scholar_ids:
            return jsonify({"error": "No valid author IDs provided"}), 400
        if len(scholar_ids) > MAX_REBUILD_IDS:
            # The page asks for one author; a long list is a script filling the task queue.
            return jsonify({"error": f"At most {MAX_REBUILD_IDS} author IDs per request"}), 400

        enqueued, skipped = _enqueue_rebuild_with_cooldown(scholar_ids)
        return jsonify({
            "status": "queued",
            "total_authors": len(scholar_ids),
            "enqueued": enqueued,
            "skipped_rate_limited": skipped,
            "authors": [{"scholar_id": sid} for sid in scholar_ids],
        })

    from author_search.search_service import AuthorSearchService, refresh_author_index
    search_svc = AuthorSearchService()
    if not app.config.get("TESTING"):
        # Load the name index now rather than on the first search.
        search_svc.warm()

    def _match_kind(results):
        """How a search's results matched, for the query log."""
        if not results:
            return "none"
        if any(r.get("source") == "gs_live" for r in results):
            return "live"
        return "fuzzy" if all(r.get("fuzzy") for r in results) else "exact"

    @app.route("/get_similar_authors")
    def get_similar_authors():
        author_name = request.args.get("author_name", "").strip()[:200]
        if not author_name or len(author_name) < 2:
            return jsonify([])
        typeahead = request.args.get("typeahead", "").lower() == "true"
        visitor = describe_visitor(request)
        # Paid live Google Scholar lookups run only on POST /search, never on GET.
        results = search_svc.search(author_name, typeahead=typeahead, scholar=False,
                                    allow_live=False)

        # Log non-typeahead searches (typeahead fires on every keystroke)
        if not typeahead:
            _log_search(author_name, results, False, visitor)

        return jsonify(results)

    def _log_search(name, results, scholar, visitor):
        try:
            cache.log_query(
                "search", name,
                result_count=len(results),
                typeahead=False, scholar=scholar,
                visitor=visitor, match=_match_kind(results),
            )
        except Exception:
            logger.debug("Failed to log search query")

    @app.route("/search", methods=["GET", "POST"])
    def search_page():
        """Full-page results for a submitted name.

        GET searches the name index only. The live lookup is a paid request,
        so it runs only on a POST (the page's own button), which crawlers that
        follow links never send.
        """
        live = request.method == "POST"
        q = (request.form if live else request.args).get("q", "").strip()[:200]
        if len(q) < 2:
            return redirect(url_for("index"))
        visitor = describe_visitor(request)
        allow_live = live and not visitor["bot"]
        results = search_svc.search(q, typeahead=False, scholar=live, allow_live=allow_live)
        # A pasted profile URL or ID names one author: open it.
        if len(results) == 1 and results[0].get("source") == "gs_id":
            return redirect(url_for("results", author_id=results[0]["scholar_id"]))
        _log_search(q, results, live, visitor)
        # Not crawled yet: the results page fetches the profile (about a minute).
        results = [
            dict(r, unanalyzed=r.get("source") in ("wikidata", "coauthor") or (
                r.get("source") in ("gs_id", "gs_live") and r.get("hindex") is None))
            for r in results
        ]
        return render_template(
            "search.html", q=q, results=results, live=live,
            looked_up=allow_live and Config.DATA_SOURCE == "gs",
            fuzzy=bool(results) and all(r.get("fuzzy") for r in results),
            full=len(results) >= SEARCH_PAGE_FULL,
        )

    _refresh_index_lock = threading.Lock()
    _refresh_index_state = {"last_at": None}
    _REFRESH_INDEX_COOLDOWN = 300

    @app.route("/api/refresh_author_index", methods=["POST"])
    def api_refresh_author_index():
        """Rebuild the in-memory author search index from BigQuery."""
        token = Config.ADMIN_AUTH_TOKEN
        if token:
            auth_header = request.headers.get("Authorization", "")
            if not auth_header.startswith("Bearer ") or not hmac.compare_digest(auth_header[7:], token):
                return jsonify({"status": "error", "message": "Unauthorized"}), 401
        if not _refresh_index_lock.acquire(blocking=False):
            return jsonify({"status": "error", "message": "Index refresh already in progress"}), 409
        try:
            now = time.monotonic()
            last_at = _refresh_index_state["last_at"]
            if last_at is not None and (now - last_at) < _REFRESH_INDEX_COOLDOWN:
                return jsonify({"status": "error", "message": "Index refresh cooldown active"}), 429
            count = refresh_author_index(bq=search_svc.bq, cache=search_svc.cache)
            _refresh_index_state["last_at"] = time.monotonic()
            return jsonify({"status": "ok", "authors_indexed": count})
        finally:
            _refresh_index_lock.release()

    # ------------------------------------------------------------------
    # Task Failures Dashboard
    # ------------------------------------------------------------------

    @app.route("/admin/failures")
    def admin_failures():
        """Dashboard showing tasks that exhausted all retries."""
        show_resolved = request.args.get("show_resolved", "").lower() == "true"
        failures = _get_task_failures(show_resolved=show_resolved)
        return render_template("failures.html", failures=failures)

    @app.route("/api/failures")
    def api_failures():
        """JSON API for task failure data."""
        show_resolved = request.args.get("show_resolved", "").lower() == "true"
        failures = _get_task_failures(show_resolved=show_resolved)
        return jsonify(failures)

    def _get_task_failures(show_resolved=False):
        """Query Firestore task_failures collection, newest first.

        Orders by last_failure descending in Firestore (single-field index,
        no composite index needed) and paginates with start_after until 100
        matching entries are collected (capped at 10 pages) so resolved entries
        cannot hide newer or older unresolved failures.
        """
        try:
            db = cache.db
            page_size = 200
            max_pages = 10
            base_query = db.collection("task_failures").order_by(
                "last_failure", direction=firestore.Query.DESCENDING
            )
            results = []
            cursor = None
            for _ in range(max_pages):
                query = base_query.start_after(cursor) if cursor is not None else base_query
                page = list(query.limit(page_size).stream())
                if not page:
                    break
                for doc in page:
                    data = doc.to_dict()
                    if not show_resolved and data.get("status") == "resolved":
                        continue
                    for ts_field in ("first_failure", "last_failure"):
                        val = data.get(ts_field)
                        if hasattr(val, "isoformat"):
                            data[ts_field] = val.isoformat()
                    results.append(data)
                    if len(results) >= 100:
                        break
                if len(results) >= 100 or len(page) < page_size:
                    break
                cursor = page[-1]
            results.sort(key=lambda d: str(d.get("last_failure") or ""), reverse=True)
            return results
        except Exception:
            logger.exception("Failed to query task failures")
            return []

    # ------------------------------------------------------------------
    # Query Log
    # ------------------------------------------------------------------

    def _parse_limit(raw, default=200, maximum=500):
        try:
            return max(1, min(int(raw), maximum))
        except (ValueError, TypeError):
            return default

    @app.route("/admin/query-log")
    def admin_query_log():
        """View recent search queries and profile views."""
        query_type = request.args.get("type", "")  # 'search', 'profile_view', 'profile_read', or '' for all
        limit = _parse_limit(request.args.get("limit", "200"))
        queries = _get_query_log(query_type=query_type, limit=limit)
        return render_template("query_log.html", queries=queries, query_type=query_type)

    @app.route("/api/query-log")
    def api_query_log():
        """JSON API for query log data."""
        query_type = request.args.get("type", "")
        limit = _parse_limit(request.args.get("limit", "200"))
        queries = _get_query_log(query_type=query_type, limit=limit)
        return jsonify(queries)

    def _get_query_log(query_type="", limit=200):
        """Read recent queries from Firestore query log.

        Filtering by type is done client-side to avoid requiring a
        Firestore composite index (order_by + where on different fields).
        """
        try:
            db = cache.db
            ref = db.collection(Config.CACHE_QUERY_LOG)
            ref = ref.order_by("timestamp", direction=firestore.Query.DESCENDING)
            # Fetch extra when filtering so we're likely to fill the limit, bounded to cap read cost.
            fetch_limit = min(limit * 3, 1000) if query_type else limit
            ref = ref.limit(fetch_limit)
            results = []
            for doc in ref.stream():
                # These pages are public: the visitor fields (user agent, IP hash,
                # referrer) stay in Firestore.
                data = {k: v for k, v in doc.to_dict().items() if k in _QUERY_LOG_PUBLIC_FIELDS}
                if query_type and data.get("type") != query_type:
                    continue
                ts = data.get("timestamp")
                if ts:
                    data["timestamp"] = ts.isoformat() if hasattr(ts, "isoformat") else str(ts)
                results.append(data)
                if len(results) >= limit:
                    break
            return results
        except Exception:
            logger.exception("Failed to query log")
            return []

    # ------------------------------------------------------------------
    # Health Dashboard
    # ------------------------------------------------------------------

    @app.route("/admin/health")
    def admin_health():
        """Internal ops health page: Cloud Tasks queues, pipeline rebuild timestamps, and failures."""
        def _fmt_ts(ts):
            if isinstance(ts, datetime.datetime):
                return ts.strftime("%Y-%m-%d %H:%M UTC")
            if isinstance(ts, str) and ts.strip():
                return ts.strip()[:19]
            return None

        featured_ts = cache.get_timestamp(FEATURED_AUTHORS_COLLECTION, FEATURED_AUTHORS_DOC_ID)
        dataset_stats_ts = cache.get_timestamp(DATASET_STATS_COLLECTION, DATASET_STATS_DOC_ID)

        index_version = None
        index_updated_at = None
        try:
            from author_search.config import Config as SearchConfig
            index_meta = cache.get(SearchConfig.INDEX_COLLECTION, "meta")
            if isinstance(index_meta, dict):
                index_version = index_meta.get("version")
                if index_version is not None:
                    try:
                        # Packed index versions are millisecond epoch timestamps.
                        index_dt = datetime.datetime.fromtimestamp(
                            int(index_version) / 1000.0, tz=datetime.timezone.utc
                        )
                        index_updated_at = _fmt_ts(index_dt)
                    except (TypeError, ValueError, OSError):
                        index_updated_at = None
            if index_updated_at is None:
                index_updated_at = _fmt_ts(cache.get_timestamp(SearchConfig.INDEX_COLLECTION, "meta"))
        except Exception:
            logger.debug("Could not read author search index metadata for admin health")

        unresolved_failures = len(_get_task_failures(show_resolved=False))
        queues = get_queues_status()

        data = {
            "pipeline": {
                "featured_rebuilt_at": _fmt_ts(featured_ts),
                "index_updated_at": index_updated_at,
                "index_version": index_version,
                "dataset_stats_updated_at": _fmt_ts(dataset_stats_ts),
                "unresolved_failures": unresolved_failures,
            },
            "queues": queues,
        }
        return render_template("health.html", data=data)

    @app.route("/health-dashboard")
    def health_dashboard():
        """Legacy URL redirected to the internal ops page at /admin/health."""
        return redirect(url_for("admin_health"), code=301)

    @app.route("/api/health")
    def api_health():
        """JSON API for health status."""
        return jsonify({"status": "ok"})

    @app.route("/api/speed_check")
    def api_speed_check():
        """Verify that the cached results path is fast.

        Hits the full data pipeline (freshness, author stats, pub stats,
        temporal stats) for a known author using cache reads only, and
        reports per-step timings.
        """
        default_author = os.environ.get(
            "SPEED_CHECK_AUTHOR_ID", "PA9La6oAAAAJ" if Config.DATA_SOURCE == "gs" else "2942126"
        )
        author_id = _validate_scholar_id(
            request.args.get("author_id", default_author).strip()
        )
        try:
            threshold = float(request.args.get("threshold", "5"))
        except (ValueError, TypeError):
            return jsonify({"status": "error", "message": "Invalid threshold parameter"}), 400

        if not author_id:
            return jsonify({"status": "error", "message": "Invalid author_id"}), 400

        timings = {}

        # 1. Freshness check
        t0 = time.monotonic()
        exists, last_updated = _get_author_freshness(author_id)
        timings["freshness_ms"] = round((time.monotonic() - t0) * 1000)

        if not exists:
            return jsonify({
                "status": "error",
                "message": f"Author {author_id} not found — pick an author already in the database",
                "timings": timings,
            }), 404

        # 2. Author stats
        t0 = time.monotonic()
        author_stats = _read_cache(Config.CACHE_AUTHOR_STATS, author_id)
        timings["author_stats_ms"] = round((time.monotonic() - t0) * 1000)

        # 3. Publication stats
        t0 = time.monotonic()
        pub_stats = _read_cache(Config.CACHE_AUTHOR_PUB_STATS, author_id)
        timings["pub_stats_ms"] = round((time.monotonic() - t0) * 1000)

        # 4. Temporal stats
        t0 = time.monotonic()
        temporal_stats = _read_cache(Config.CACHE_AUTHOR_TEMPORAL, author_id)
        timings["temporal_stats_ms"] = round((time.monotonic() - t0) * 1000)

        total_s = sum(timings.values()) / 1000
        timings["total_ms"] = round(total_s * 1000)

        ok = total_s <= threshold
        result = {
            "status": "ok" if ok else "slow",
            "total_seconds": round(total_s, 2),
            "threshold_seconds": threshold,
            "author_id": author_id,
            "has_author_stats": author_stats is not None,
            "has_pub_stats": bool(pub_stats),
            "has_temporal_stats": bool(temporal_stats),
            "timings": timings,
        }
        return jsonify(result), 200

    @app.errorhandler(404)
    def not_found(e):
        if request.path.startswith("/api/"):
            return jsonify({"status": "error", "message": "Not found"}), 404
        return render_template("error.html", error_message="Page not found."), 404

    @app.errorhandler(500)
    def server_error(e):
        if request.path.startswith("/api/"):
            return jsonify({"status": "error", "message": "Internal server error"}), 500
        return render_template("error.html", error_message="Internal server error."), 500

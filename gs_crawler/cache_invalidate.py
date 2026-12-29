"""Mark cached author profiles stale after their numbers changed.

The frontend serves cached profiles without checking BigQuery, so without this
a refreshed author keeps showing old metrics. Deleting an author's freshness
entry marks the profile stale: the frontend then shows the stored statistics at
once and asks the cache layer for a new copy from gs_statistics, which replaces
them a few seconds later (frontend/routes.py, results). The statistics
themselves stay, so no visitor waits on a loading page for a profile we already
hold. (Until 2026-12-17 every entry was deleted, and after each daily percentile
rebuild the first visitor of every profile got the loading page; so did crawlers
and link previews.) `purge=True` deletes the stored statistics too, for a profile
that must not be shown again.
Collection names must match cache_layer/config.py.
"""

import logging
import re

from google.cloud import firestore

from gs_crawler.config import Config

logger = logging.getLogger(__name__)

_GS_ID_RE = re.compile(r"^[A-Za-z0-9_-]{12}$")
_S2_ID_RE = re.compile(r"^\d+$")

FRESHNESS_COLLECTION = "v3_author_freshness"
AUTHOR_CACHE_COLLECTIONS = (
    FRESHNESS_COLLECTION,  # first: the frontend checks freshness before the data
    "v3_author_stats",
    "v3_author_pub_stats",
    "v3_author_temporal",
)

_db = None


def _client():
    global _db
    if _db is None:
        _db = firestore.Client(project=Config.PROJECT_ID)
    return _db


def invalidate_authors(scholar_ids, db=None, purge=False):
    """Best-effort: mark these authors' cached profiles stale. Returns docs deleted.

    Deletes the freshness entry only; with purge=True, the stored statistics as well
    (a profile gone from Google Scholar)."""
    if not scholar_ids:
        return 0
    try:
        db = db or _client()
    except Exception:
        logger.exception("Firestore unavailable; cached profiles not invalidated")
        return 0
    collections = AUTHOR_CACHE_COLLECTIONS if purge else (FRESHNESS_COLLECTION,)
    try:
        deleted = _batch_delete(scholar_ids, db, collections)
    except Exception:
        logger.warning("Batched invalidation failed; falling back to per-document deletes", exc_info=True)
        deleted = 0
        for scholar_id in scholar_ids:
            for collection in collections:
                try:
                    db.collection(collection).document(scholar_id).delete()
                    deleted += 1
                except Exception:
                    logger.exception("Failed to invalidate %s/%s", collection, scholar_id)
    logger.info("%s cache for %d authors", "Purged" if purge else "Marked stale", len(scholar_ids))
    return deleted


def _batch_delete(scholar_ids, db, collections):
    """Delete the authors' docs in `collections` using Firestore WriteBatches (<= 400 ops/commit)."""
    ops_per_batch = 400  # safely below Firestore's 500 limit
    batch = db.batch()
    pending = 0
    deleted = 0
    for scholar_id in scholar_ids:
        for collection in collections:
            batch.delete(db.collection(collection).document(scholar_id))
            pending += 1
            if pending >= ops_per_batch:
                batch.commit()
                deleted += pending
                batch = db.batch()
                pending = 0
    if pending:
        batch.commit()
        deleted += pending
    return deleted


def _batch_delete_authors(scholar_ids, db):
    """Delete every author-keyed cache doc of these authors."""
    return _batch_delete(scholar_ids, db, AUTHOR_CACHE_COLLECTIONS)


def invalidate_all_gs(db=None):
    """Mark every cached GS author profile stale. Returns the number of authors.

    Cached profiles carry percentiles from the distribution tables as they were when
    the profile was cached, so after a rebuild they describe an older reference set
    (2026-11-19: while 93% of the reference profiles were 1.5-2.75 years stale, a
    profile's percentiles moved by several points a week as the backlog was
    re-crawled). Only the freshness entries are deleted: the next visit shows the
    stored copy and repopulates it from BigQuery; no SerpApi search is spent on a
    profile that is already in gs_data."""
    try:
        db = db or _client()
    except Exception:
        logger.exception("Firestore unavailable; cached profiles not invalidated")
        return 0
    ids = set()
    for doc in db.collection(FRESHNESS_COLLECTION).select([]).stream():
        if _GS_ID_RE.match(doc.id) and not _S2_ID_RE.match(doc.id):
            ids.add(doc.id)
    if ids:
        _batch_delete(sorted(ids), db, (FRESHNESS_COLLECTION,))
    logger.info("Marked all %d cached GS author profiles stale", len(ids))
    return len(ids)


def invalidate_missing_pip(db=None):
    """Invalidate cached GS author profiles that predate the PiP (pip_score) migration."""
    try:
        db = db or _client()
    except Exception:
        logger.exception("Firestore unavailable; pre-PiP cache scan skipped")
        return 0
    stale_ids = []
    for doc in db.collection("v3_author_stats").select(["data.pip_score"]).stream():
        sid = doc.id
        if not _GS_ID_RE.match(sid) or _S2_ID_RE.match(sid):
            continue
        payload = (doc.to_dict() or {}).get("data")
        if not isinstance(payload, dict) or "pip_score" not in payload:
            stale_ids.append(sid)
    if stale_ids:
        _batch_delete_authors(stale_ids, db=db)
    logger.info("Invalidated %d pre-PiP GS author cache entries", len(stale_ids))
    return len(stale_ids)

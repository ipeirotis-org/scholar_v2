"""Firestore cache reader for the frontend.

Data population is owned by the Cache Layer (Component 7). The frontend
reads from Firestore only. The exception is recent-author tracking, which
is maintained by the frontend and written back for reuse.
"""

from __future__ import annotations

import logging
import queue
import re
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Any

from google.api_core.exceptions import Aborted, GoogleAPICallError, RetryError
from google.cloud import firestore

from frontend.config import Config

logger = logging.getLogger(__name__)

RECENT_AUTHORS_COLLECTION = "v3_recent_authors"
# Separate history per data source so GS mode never lists S2 authors (and vice versa).
RECENT_AUTHORS_DOC_ID = "recent_gs" if Config.DATA_SOURCE == "gs" else "recent"
MAX_RECENT_AUTHORS = 20

# Pinned list of profiled authors with the most-read Wikipedia articles (GS mode only).
# Written by gs_crawler/featured.py after the weekly percentile rebuild.
FEATURED_AUTHORS_COLLECTION = "v3_featured_authors"
FEATURED_AUTHORS_DOC_ID = "featured_gs"

# Public GS dataset statistics for /data (GS mode only).
# Written by gs_crawler/dataset_stats.py after daily percentile rebuilds and weekly materialization.
DATASET_STATS_COLLECTION = "v3_dataset_stats"
DATASET_STATS_DOC_ID = "stats_gs"

# S2 author IDs are purely numeric; GS user IDs are 12 characters with letters.
_S2_AUTHOR_ID_RE = re.compile(r"^\d+$")


def is_legacy_s2_id(author_id: str | None) -> bool:
    """Whether author_id is a Semantic Scholar ID while the app serves GS data.

    The Firestore cache still holds the S2-era entries, keyed by numeric S2 IDs.
    They are never refreshed and their percentiles compare against the S2
    population, so GS mode must not serve or list them. S2 mode is unchanged.
    """
    return Config.DATA_SOURCE == "gs" and bool(_S2_AUTHOR_ID_RE.match(author_id or ""))

# Background thread pool for fire-and-forget writes (query logging).
# Bounded work queue: drop log entries when backlogged rather than OOM.
_LOG_QUEUE_MAX = 100
_log_queue: queue.Queue = queue.Queue(maxsize=_LOG_QUEUE_MAX)
_log_pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix="query-log")


class FirestoreCache:
    def __init__(self, client: Any = None) -> None:
        self.db = client or firestore.Client(project=Config.PROJECT_ID)

    def get(self, collection: str, doc_id: str) -> Any:
        """Read cached data.

        Returns cached data dict/list, or None if missing.
        """
        try:
            doc = self.db.collection(collection).document(doc_id).get()
            if not doc.exists:
                return None
            cached = doc.to_dict()
            return cached.get("data")
        except (GoogleAPICallError, RetryError, ValueError):
            logger.exception("Firestore cache read failed: %s/%s", collection, doc_id)
            return None

    def get_timestamp(self, collection: str, doc_id: str) -> datetime | None:
        """Read the cache write timestamp for a document.

        Returns datetime or None if missing.
        """
        try:
            doc = self.db.collection(collection).document(doc_id).get()
            if not doc.exists:
                return None
            cached = doc.to_dict()
            return cached.get("timestamp")
        except (GoogleAPICallError, RetryError, ValueError):
            logger.exception("Firestore timestamp read failed: %s/%s", collection, doc_id)
            return None

    def get_many_with_timestamps(
        self, items: Sequence[tuple[str, str]], timeout: float | None = None
    ) -> list[tuple[Any, datetime | None]]:
        """Batch-read multiple (collection, doc_id) pairs in a single Firestore RPC.

        Returns a list of (data, timestamp) tuples in the same order as `items`
        (missing documents yield (None, None)).
        """
        if not items:
            return []
        refs = [self.db.collection(col).document(doc_id) for col, doc_id in items]
        try:
            kwargs = {"timeout": timeout} if timeout is not None else {}
            snapshots = list(self.db.get_all(refs, **kwargs))
        except (GoogleAPICallError, RetryError, ValueError):
            logger.exception("Firestore batch read failed (%d docs)", len(items))
            return [(None, None)] * len(items)

        by_key = {}
        for snap in snapshots:
            ref = getattr(snap, "reference", None)
            parent_id = getattr(getattr(ref, "parent", None), "id", None)
            doc_id = getattr(snap, "id", None)
            if snap.exists:
                cached = snap.to_dict() or {}
                val = (cached.get("data"), cached.get("timestamp"))
            else:
                val = (None, None)
            if parent_id is not None and doc_id is not None:
                by_key[(parent_id, doc_id)] = val

        # Preserve positional fallback if a test mock doesn't populate reference.parent.id
        if len(by_key) == 0 and len(snapshots) == len(items):
            out = []
            for snap in snapshots:
                if snap.exists:
                    cached = snap.to_dict() or {}
                    out.append((cached.get("data"), cached.get("timestamp")))
                else:
                    out.append((None, None))
            return out
        return [by_key.get(key, (None, None)) for key in items]

    def delete(self, collection: str, doc_id: str) -> bool:
        """Delete a cached document.

        Returns True if deleted, False on failure.
        """
        try:
            self.db.collection(collection).document(doc_id).delete()
            return True
        except (GoogleAPICallError, RetryError, ValueError):
            logger.exception("Firestore cache delete failed: %s/%s", collection, doc_id)
            return False

    def set(self, collection: str, doc_id: str, data: Any) -> bool:
        """Write data to cache with current timestamp.

        Used only for frontend-generated data (e.g., recent authors).
        All other cache writes are owned by the Cache Layer.
        """
        if not doc_id or not doc_id.strip():
            return False
        try:
            self.db.collection(collection).document(doc_id).set({
                "timestamp": datetime.now(timezone.utc),
                "data": data,
            })
            return True
        except (GoogleAPICallError, RetryError, ValueError):
            logger.exception("Firestore cache write failed: %s/%s", collection, doc_id)
            return False

    def log_query(
        self,
        query_type: str,
        query_text: str,
        result_count: int | None = None,
        author_id: str | None = None,
        typeahead: bool = False,
        scholar: bool = False,
        visitor: dict[str, Any] | None = None,
        match: str | None = None,
    ) -> None:
        """Log a search or profile query to Firestore (fire-and-forget).

        The Firestore write runs in a background thread so it never
        blocks the calling request handler.

        Args:
            query_type: 'search', 'profile_view' (every view of a results page) or
                'profile_read' (the page stayed open and visible, see /api/recent_author)
            query_text: The search string or author ID
            result_count: Number of results returned (for searches)
            author_id: Author ID (for profile views)
            typeahead: Whether this was a typeahead search
            scholar: Whether the live lookup (Google Scholar / S2 API) was requested
            visitor: frontend.visitor.describe_visitor(request): user_agent, ip_hash,
                referrer and bot, so automated traffic can be filtered out later
            match: For searches, how the results matched: 'exact', 'fuzzy'
                (misspelling), 'live' (found on Google Scholar) or 'none'
        """
        entry = {
            "timestamp": datetime.now(timezone.utc),
            "type": query_type,
            "query": query_text,
        }
        if result_count is not None:
            entry["result_count"] = result_count
        if author_id:
            entry["author_id"] = author_id
        if query_type == "search":
            entry["typeahead"] = typeahead
            entry["scholar"] = scholar
            if match:
                entry["match"] = match
        if visitor:
            entry.update({k: v for k, v in visitor.items() if v not in (None, "")})

        def _write():
            try:
                self.db.collection(Config.CACHE_QUERY_LOG).add(entry)
            except Exception:
                logger.debug("Failed to log query: %s %s", query_type, query_text)
            finally:
                _log_queue.get_nowait()

        try:
            _log_queue.put_nowait(None)
        except queue.Full:
            logger.debug("Query log backlogged, dropping entry")
            return
        try:
            _log_pool.submit(_write)
        except Exception:
            _log_queue.get_nowait()
            logger.debug("Failed to submit query log write")

    def record_recent_author(self, author_stats: dict[str, Any]) -> None:
        """Record an author as recently queried.

        Maintains a list of the most recently queried authors in Firestore,
        ordered by query time (most recent first). Deduplicates by scholar_id.

        The read-modify-write is wrapped in a Firestore transaction so that
        concurrent requests cannot clobber each other and lose entries.
        """
        entry = {
            "scholar_id": author_stats.get("scholar_id"),
            "name": author_stats.get("name"),
            "affiliation": author_stats.get("affiliation"),
            "hindex": author_stats.get("hindex"),
            "citedby": author_stats.get("citedby"),
            "pip_auc_score": author_stats.get("pip_auc_score"),
            "pip_auc_percentile": author_stats.get("pip_auc_score_percentile"),
            # Career start: the cohort the percentile compares against.
            "year_of_first_pub": author_stats.get("year_of_first_pub"),
        }
        if "pip_score" in author_stats:
            entry["pip_score"] = author_stats.get("pip_score")
            entry["pip_percentile"] = author_stats.get("pip_score_percentile")

        if not entry["scholar_id"] or is_legacy_s2_id(entry["scholar_id"]):
            return

        doc_ref = (
            self.db.collection(RECENT_AUTHORS_COLLECTION)
            .document(RECENT_AUTHORS_DOC_ID)
        )

        @firestore.transactional
        def _update(transaction):
            snapshot = doc_ref.get(transaction=transaction)
            current = []
            if snapshot.exists:
                data = snapshot.to_dict() or {}
                existing = data.get("data")
                if isinstance(existing, list):
                    current = existing

            # Remove existing entry for this author (if any) to move to front,
            # and drop S2 entries recorded in GS mode before they were blocked.
            current = [
                a for a in current
                if a.get("scholar_id") != entry["scholar_id"]
                and not is_legacy_s2_id(a.get("scholar_id"))
            ]

            # Prepend and truncate
            current = [entry] + current
            current = current[:MAX_RECENT_AUTHORS]

            transaction.set(doc_ref, {
                "timestamp": datetime.now(timezone.utc),
                "data": current,
            })

        try:
            _update(self.db.transaction())
        except (Aborted, ValueError) as exc:
            # Concurrent profile views contend for the one list document: Firestore aborts the
            # transaction, and after its retries the client raises ValueError ("Failed to commit
            # transaction in 5 attempts"). Losing one update of the list is harmless.
            logger.warning(
                "Recent author not recorded (transaction contention): %s: %s",
                entry.get("scholar_id"), exc,
            )
        except (GoogleAPICallError, RetryError):
            logger.exception("Failed to record recent author: %s", entry.get("scholar_id"))

"""Read-only BigQuery client for cache layer queries.

All queries use parameterized SQL to prevent injection.
"""

from __future__ import annotations

import json
import logging
import math
import threading
from datetime import datetime
from typing import Any

from google.cloud import bigquery
from google.cloud.bigquery import ScalarQueryParameter

from cache_layer.config import Config

logger = logging.getLogger(__name__)


def _clean_value(value: Any) -> Any:
    """Replace non-finite floats (NaN/Inf) with None so Firestore and JSON stay clean."""
    if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
        return None
    return value


def _row_to_dict(row: Any) -> dict[str, Any]:
    """Convert a BigQuery Row (or mapping) to a plain dict with clean Python values."""
    items = row.items() if hasattr(row, "items") else dict(row).items()
    return {k: _clean_value(v) for k, v in items}


def _json_list(raw: Any) -> list[Any]:
    """A JSON array column as a list of dicts; [] for NULL (NaN or None) or JSON null."""
    if not isinstance(raw, str):
        return []
    value = json.loads(raw)
    return value if isinstance(value, list) else []


def _dedupe_by_pub_id(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    seen = set()
    out = []
    for row in rows:
        pid = row.get("author_pub_id")
        if pid in seen:
            continue
        seen.add(pid)
        out.append(row)
    return out


class BigQueryClient:
    def __init__(self, client: Any = None) -> None:
        self.client = client or bigquery.Client(project=Config.PROJECT_ID)
        self._state = threading.local()

    @property
    def last_query_failed(self) -> bool:
        """True if the most recent _query() call on this thread raised an exception."""
        return bool(getattr(self._state, "last_query_failed", False))

    def _query(
        self, sql: str, params: list[ScalarQueryParameter] | None = None
    ) -> list[dict[str, Any]] | None:
        """Execute a parameterized BigQuery query and return a list of row dicts, or None on error."""
        self._state.last_query_failed = False
        job_config = bigquery.QueryJobConfig()
        if params:
            job_config.query_parameters = params
        try:
            rows = self.client.query(sql, job_config=job_config).result()
            return [_row_to_dict(row) for row in rows]
        except Exception:
            self._state.last_query_failed = True
            logger.exception("BigQuery query failed")
            return None

    def get_author_pub_stats(self, scholar_id: str) -> list[dict[str, Any]] | None:
        """Get per-publication PiP inputs with metadata for an author.

        Sources paper details (title, year, citations) from S2 papers table
        (or the GS profile's publication list in GS mode) and PiP inputs
        (percentiles, rank) from the statistics views.

        Returns [] when the author has none and None when the query failed: the
        cache keeps a stored list after a failure and drops it when the list is
        really empty (cache_service._populate_author_profile).
        """
        if Config.IS_GS:
            return self._get_author_pub_stats_gs(scholar_id)
        sql = f"""
            SELECT
                S.author_pub_id,
                p.title,
                CONCAT(
                    COALESCE(p.venue, ''),
                    CASE WHEN p.venue IS NOT NULL AND p.venue != '' THEN ', ' ELSE '' END,
                    CAST(p.year AS STRING)
                ) AS citation,
                p.year AS pub_year,
                CAST(p.citationcount AS INT64) AS num_citations,
                S.num_citations_percentile,
                S.publication_rank,
                S.num_papers_percentile
            FROM {Config.bq_view('stats_author_publication_pip_inputs_current')} S
            JOIN `{Config.PROJECT_ID}.s2_data.papers` p
                ON CAST(p.corpusid AS STRING) = S.author_pub_id
            WHERE S.scholar_id = @scholar_id
            ORDER BY S.publication_rank
        """
        params = [ScalarQueryParameter("scholar_id", "STRING", scholar_id)]
        rows = self._query(sql, params)
        if rows is None:
            return None
        # Deduplicate by author_pub_id — defensive guard against potential
        # duplicates in author_paper_bridge (e.g., same paper listed twice
        # for an author due to S2 data quality issues).
        return _dedupe_by_pub_id(rows)

    def _get_author_pub_stats_gs(self, scholar_id: str) -> list[dict[str, Any]] | None:
        sql = f"""
            SELECT
                S.author_pub_id,
                p.title,
                COALESCE(p.venue, CAST(p.pub_year AS STRING)) AS citation,
                p.pub_year,
                p.num_citations,
                S.num_citations_percentile,
                S.publication_rank,
                S.num_papers_percentile
            FROM {Config.bq_view('stats_author_publication_pip_inputs_current')} S
            JOIN {Config.bq_view('stats_publication_current')} p
                ON p.author_pub_id = S.author_pub_id
            WHERE S.scholar_id = @scholar_id
              AND p.scholar_id = @scholar_id
            ORDER BY S.publication_rank
        """
        params = [ScalarQueryParameter("scholar_id", "STRING", scholar_id)]
        rows = self._query(sql, params)
        if rows is None:
            return None
        return _dedupe_by_pub_id(rows)

    def get_author_stats(self, scholar_id: str) -> dict[str, Any] | None:
        """Get author metrics with percentiles and PiP score.

        P.* carries pip_score, pip_score_percentile, pip_standing_json, and
        legacy pip_auc_score / pip_auc_score_percentile, plus in GS mode
        the field columns: field_group and field_source (the author's own field)
        and field_percentiles_json (the dual-axis field-normalized PiP score,
        40-class field standing curve, and percentile among peers in each
        of the field groups); S.* carries field_metric_percentiles_json (the
        four metrics among the same peers). Selecting them through S.* and P.*
        keeps the query valid against views deployed before or after new columns
        were added. JSON columns are decoded into plain Python lists so Firestore
        stores them cleanly.
        """
        sql = f"""
            SELECT S.*, P.* EXCEPT (scholar_id, year_of_first_pub)
            FROM {Config.bq_view('ranked_author_current')} S
            LEFT JOIN {Config.bq_view('ranked_author_pip_scores_current')} P
              ON P.scholar_id = S.scholar_id
            WHERE S.scholar_id = @scholar_id
        """
        params = [ScalarQueryParameter("scholar_id", "STRING", scholar_id)]
        rows = self._query(sql, params)
        if not rows:
            return None
        stats = dict(rows[0])
        if "pip_standing_json" in stats:
            stats["pip_standing"] = _json_list(stats.pop("pip_standing_json"))
        if "field_percentiles_json" in stats:
            stats["field_percentiles"] = _json_list(stats.pop("field_percentiles_json"))
        if "field_metric_percentiles_json" in stats:
            # S.* (ranked_author_current) adds the four metrics' percentiles among the
            # same field peers; fold them into each field's entry.
            metrics = {m.get("field_group"): m for m in _json_list(stats.pop("field_metric_percentiles_json"))}
            for row in stats.get("field_percentiles", []):
                for key, value in (metrics.get(row.get("field_group")) or {}).items():
                    row.setdefault(key, value)
        return stats

    def get_publication_stats(self, author_pub_id: str) -> list[dict[str, Any]]:
        """Get temporal citation stats for a publication."""
        if Config.IS_GS:
            return []  # GS profiles-only mode: no per-paper citation histograms yet
        current_year = datetime.now().year
        sql = f"""
            SELECT
              citation_year, age, yearly_citations, cumulative_citations,
              perc_pub_year_yearly_citations AS perc_yearly_citations,
              perc_pub_year_cumulative_citations AS perc_cumulative_citations
            FROM {Config.bq_view('ranked_publication_citations_temporal')}
            WHERE author_pub_id = @author_pub_id
              AND citation_year >= pub_year
              AND citation_year <= @current_year
            ORDER BY citation_year
        """
        params = [
            ScalarQueryParameter("author_pub_id", "STRING", author_pub_id),
            ScalarQueryParameter("current_year", "INT64", current_year),
        ]
        rows = self._query(sql, params)
        return rows if rows is not None else []

    def get_author_temporal_stats(self, scholar_id: str) -> list[dict[str, Any]]:
        """Get temporal evolution of author metrics."""
        if Config.IS_GS:
            return []  # GS profiles-only mode: temporal metrics not computed yet
        sql = f"""
            SELECT *
            FROM {Config.bq_view('ranked_author_metrics_temporal')}
            WHERE scholar_id = @scholar_id
            ORDER BY state_year ASC
        """
        params = [ScalarQueryParameter("scholar_id", "STRING", scholar_id)]
        rows = self._query(sql, params)
        return rows if rows is not None else []

    def is_retired(self, scholar_id: str) -> bool:
        """True when Google Scholar no longer serves this profile (gs_data.retired_profiles).

        GS mode only; False when the lookup fails, so a BigQuery hiccup falls back to
        the normal on-demand crawl rather than hiding a real profile.
        """
        if not Config.IS_GS:
            return False
        sql = f"""
            SELECT 1 FROM {Config.bq_gs('retired_profiles')}
            WHERE scholar_id = @scholar_id
            LIMIT 1
        """
        rows = self._query(sql, [ScalarQueryParameter("scholar_id", "STRING", scholar_id)])
        return bool(rows)

    def get_author_freshness(self, scholar_id: str) -> tuple[bool, datetime | None]:
        """Check author existence and get last_updated timestamp.

        Returns (exists: bool, last_updated: datetime|None).
        Queries the S2-backed stats view. The last_updated timestamp comes
        from the S2 author record (CURRENT_TIMESTAMP at view computation time).
        """
        if Config.IS_GS:
            # Cheap lookup on the snapshot view; last_updated = crawl time.
            sql = f"""
                SELECT fetched_at AS last_updated
                FROM {Config.bq_gs('authors_latest')}
                WHERE scholar_id = @scholar_id
                LIMIT 1
            """
        else:
            sql = f"""
                SELECT last_updated
                FROM {Config.bq_view('stats_author_current')}
                WHERE scholar_id = @scholar_id
                LIMIT 1
            """
        params = [ScalarQueryParameter("scholar_id", "STRING", scholar_id)]
        rows = self._query(sql, params)
        if rows:
            return True, rows[0].get("last_updated")
        return False, None

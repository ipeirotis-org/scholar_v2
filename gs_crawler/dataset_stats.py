"""Public Google Scholar dataset statistics for the /data dashboard.

Computes freshness, coverage, discovery-pool, field, career-cohort, metric-quantile
and top-domain aggregates from BigQuery (`gs_data` and `gs_statistics`) plus the
packed search-index size from Firestore, and stores the compact summary document
in Firestore (`v3_dataset_stats/stats_gs`). The honor coverage ledger
(honor_coverage.py: how much of each honor roll is in the dataset) is computed
here too and stored under `honors`.

The frontend reads only that single Firestore document so /data never queries
BigQuery directly. Rebuilt daily by `gs_crawler` after `percentiles` / `materialize`
runs, after `wikidata` reloads, or on demand via `CRAWL_MODE=dataset_stats`.
"""

import json
import logging
from datetime import datetime, timezone

from google.cloud import bigquery, firestore

from gs_crawler import honor_coverage
from gs_crawler.config import Config
from shared.constants import DATASET_STATS_COLLECTION, DATASET_STATS_DOC_ID

logger = logging.getLogger(__name__)

# Packed GS name-index metadata written by author_search/search_service.py.
SEARCH_INDEX_COLLECTION = "v3_gs_author_name_index"
SEARCH_INDEX_META_DOC = "meta"

DAILY_CRAWLS_DAYS = 60
TOP_DOMAINS_LIMIT = 15
COHORT_MIN_YEAR = 1960

# Canonical profile-age buckets (ordered youngest to oldest).
AGE_BUCKETS = (
    "0–6d",
    "7–13d",
    "14–29d",
    "30–59d",
    "60–89d",
    "90–179d",
    "180–364d",
    "365d+",
)


def overview_freshness_query():
    """Dataset totals, freshness counts/quantiles, and discovery pools."""
    latest = Config.bq_table_ref(Config.AUTHORS_LATEST_VIEW)
    snapshots = Config.bq_table_ref(Config.AUTHOR_SNAPSHOTS_TABLE)
    retired = Config.bq_table_ref("retired_profiles")
    wikidata = Config.bq_table_ref(Config.WIKIDATA_AUTHORS_TABLE)
    return f"""
        WITH latest_ids AS (
          SELECT scholar_id FROM {latest}
        ),
        retired_ids AS (
          SELECT scholar_id FROM {retired}
        ),
        coauthor_counts AS (
          SELECT c.scholar_id, COUNT(DISTINCT s.scholar_id) AS listed_by
          FROM {snapshots} s, UNNEST(s.coauthors) AS c
          WHERE s.scholar_id IN (SELECT scholar_id FROM latest_ids)
            AND c.scholar_id IS NOT NULL
            AND c.scholar_id NOT IN (SELECT scholar_id FROM latest_ids)
            AND c.scholar_id NOT IN (SELECT scholar_id FROM retired_ids)
          GROUP BY c.scholar_id
        ),
        author_summary AS (
          SELECT
            COUNT(*) AS total_authors,
            COALESCE(SUM(num_publications), 0) AS total_publications,
            COALESCE(SUM(citedby), 0) AS total_citations,
            COUNT(DISTINCT IF(email_domain IS NOT NULL AND TRIM(email_domain) != '',
                              LOWER(REGEXP_REPLACE(TRIM(email_domain), r'^@', '')), NULL))
              AS verified_domains,
            COUNTIF(fetched_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)) AS fresh_7d,
            COUNTIF(fetched_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY)) AS fresh_30d,
            COUNTIF(fetched_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 90 DAY)) AS fresh_90d,
            COUNTIF(fetched_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 180 DAY)) AS fresh_180d,
            COUNTIF(fetched_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 365 DAY)) AS fresh_365d,
            MIN(fetched_at) AS oldest_fetch,
            MAX(fetched_at) AS newest_fetch,
            APPROX_QUANTILES(TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), fetched_at, DAY), 100)[OFFSET(50)]
              AS median_age_days,
            APPROX_QUANTILES(TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), fetched_at, DAY), 100)[OFFSET(90)]
              AS p90_age_days
          FROM {latest}
        )
        SELECT
          a.*,
          (SELECT COUNT(*) FROM {snapshots}) AS total_snapshots,
          (SELECT COUNT(*) FROM retired_ids) AS retired_profiles,
          (SELECT COUNT(*) FROM {wikidata} w
           WHERE w.scholar_id NOT IN (SELECT scholar_id FROM latest_ids)
             AND w.scholar_id NOT IN (SELECT scholar_id FROM retired_ids)) AS wikidata_unprofiled,
          (SELECT COUNT(*) FROM {wikidata} w
           WHERE w.is_scholarly IS TRUE AND w.died IS NOT TRUE AND w.is_politician IS NOT TRUE
             AND w.scholar_id NOT IN (SELECT scholar_id FROM latest_ids)
             AND w.scholar_id NOT IN (SELECT scholar_id FROM retired_ids)) AS wikidata_eligible,
          (SELECT COUNT(*) FROM coauthor_counts) AS coauthors_unprofiled,
          (SELECT COUNTIF(listed_by >= @coauthor_min_listed_by) FROM coauthor_counts)
            AS coauthors_eligible
        FROM author_summary a
    """


def freshness_buckets_query():
    """Author counts grouped into profile-age buckets."""
    latest = Config.bq_table_ref(Config.AUTHORS_LATEST_VIEW)
    return f"""
        WITH ages AS (
          SELECT TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), fetched_at, DAY) AS age_days
          FROM {latest}
        )
        SELECT
          CASE
            WHEN age_days < 7 THEN '0–6d'
            WHEN age_days < 14 THEN '7–13d'
            WHEN age_days < 30 THEN '14–29d'
            WHEN age_days < 60 THEN '30–59d'
            WHEN age_days < 90 THEN '60–89d'
            WHEN age_days < 180 THEN '90–179d'
            WHEN age_days < 365 THEN '180–364d'
            ELSE '365d+'
          END AS label,
          COUNT(*) AS authors
        FROM ages
        GROUP BY label
    """


def daily_crawls_query():
    """Daily SerpApi crawl throughput split into newly added vs. refreshed authors."""
    snapshots = Config.bq_table_ref(Config.AUTHOR_SNAPSHOTS_TABLE)
    return f"""
        WITH first_seen AS (
          SELECT scholar_id, MIN(fetched_at) AS first_fetched_at
          FROM {snapshots}
          GROUP BY scholar_id
        )
        SELECT
          FORMAT_DATE('%Y-%m-%d', DATE(s.fetched_at)) AS date,
          COUNTIF(s.fetched_at = f.first_fetched_at) AS new_authors,
          COUNTIF(s.fetched_at > f.first_fetched_at) AS refreshed_authors
        FROM {snapshots} s
        JOIN first_seen f USING (scholar_id)
        WHERE s.source = 'serpapi'
          AND DATE(s.fetched_at) >= DATE_SUB(CURRENT_DATE(), INTERVAL @days DAY)
        GROUP BY date
        ORDER BY date
    """


def top_domains_query():
    """Top verified email domains among profiled authors."""
    latest = Config.bq_table_ref(Config.AUTHORS_LATEST_VIEW)
    return f"""
        SELECT
          LOWER(REGEXP_REPLACE(TRIM(email_domain), r'^@', '')) AS domain,
          COUNT(*) AS authors,
          APPROX_QUANTILES(hindex, 100)[OFFSET(50)] AS median_hindex,
          COALESCE(SUM(citedby), 0) AS total_citations
        FROM {latest}
        WHERE email_domain IS NOT NULL AND TRIM(email_domain) != ''
        GROUP BY domain
        ORDER BY authors DESC, domain
        LIMIT @limit
    """


def analytics_summary_query():
    """Single-scan summary of academic fields, career-start cohorts, and active-author quantiles."""
    stats = Config.stats_table_ref("stats_author_current")
    pip = Config.stats_table_ref("stats_author_pip_scores_current")
    fields = Config.stats_table_ref("author_fields")
    return f"""
        WITH base AS (
          SELECT
            a.scholar_id,
            a.hindex,
            a.citedby,
            a.i10index,
            a.total_publications,
            a.year_of_first_pub,
            (a.hindex >= 3 AND a.total_publications >= 3) AS is_active,
            ps.pip_score,
            ps.pip_auc_score,
            COALESCE(f.field_group, 'Unclassified') AS field_group
          FROM {stats} a
          LEFT JOIN {pip} ps USING (scholar_id)
          LEFT JOIN {fields} f USING (scholar_id)
        ),
        fields_agg AS (
          SELECT
            field_group,
            COUNT(*) AS authors,
            COUNTIF(is_active) AS active_authors,
            APPROX_QUANTILES(hindex, 100)[OFFSET(50)] AS median_hindex,
            APPROX_QUANTILES(citedby, 100)[OFFSET(50)] AS median_citedby,
            APPROX_QUANTILES(total_publications, 100)[OFFSET(50)] AS median_pubs,
            ROUND(APPROX_QUANTILES(pip_score, 100)[OFFSET(50)], 4) AS median_pip
          FROM base
          GROUP BY field_group
        ),
        cohorts_agg AS (
          SELECT
            year_of_first_pub AS start_year,
            COUNT(*) AS authors,
            COUNTIF(is_active) AS active_authors
          FROM base
          WHERE year_of_first_pub BETWEEN @min_year AND EXTRACT(YEAR FROM CURRENT_DATE())
          GROUP BY start_year
        ),
        active AS (
          SELECT * FROM base WHERE is_active
        ),
        quantiles_agg AS (
          SELECT
            STRUCT(
              APPROX_QUANTILES(hindex, 100)[OFFSET(10)] AS p10,
              APPROX_QUANTILES(hindex, 100)[OFFSET(25)] AS p25,
              APPROX_QUANTILES(hindex, 100)[OFFSET(50)] AS p50,
              APPROX_QUANTILES(hindex, 100)[OFFSET(75)] AS p75,
              APPROX_QUANTILES(hindex, 100)[OFFSET(90)] AS p90,
              APPROX_QUANTILES(hindex, 100)[OFFSET(99)] AS p99
            ) AS hindex,
            STRUCT(
              APPROX_QUANTILES(citedby, 100)[OFFSET(10)] AS p10,
              APPROX_QUANTILES(citedby, 100)[OFFSET(25)] AS p25,
              APPROX_QUANTILES(citedby, 100)[OFFSET(50)] AS p50,
              APPROX_QUANTILES(citedby, 100)[OFFSET(75)] AS p75,
              APPROX_QUANTILES(citedby, 100)[OFFSET(90)] AS p90,
              APPROX_QUANTILES(citedby, 100)[OFFSET(99)] AS p99
            ) AS citedby,
            STRUCT(
              APPROX_QUANTILES(i10index, 100)[OFFSET(10)] AS p10,
              APPROX_QUANTILES(i10index, 100)[OFFSET(25)] AS p25,
              APPROX_QUANTILES(i10index, 100)[OFFSET(50)] AS p50,
              APPROX_QUANTILES(i10index, 100)[OFFSET(75)] AS p75,
              APPROX_QUANTILES(i10index, 100)[OFFSET(90)] AS p90,
              APPROX_QUANTILES(i10index, 100)[OFFSET(99)] AS p99
            ) AS i10index,
            STRUCT(
              APPROX_QUANTILES(total_publications, 100)[OFFSET(10)] AS p10,
              APPROX_QUANTILES(total_publications, 100)[OFFSET(25)] AS p25,
              APPROX_QUANTILES(total_publications, 100)[OFFSET(50)] AS p50,
              APPROX_QUANTILES(total_publications, 100)[OFFSET(75)] AS p75,
              APPROX_QUANTILES(total_publications, 100)[OFFSET(90)] AS p90,
              APPROX_QUANTILES(total_publications, 100)[OFFSET(99)] AS p99
            ) AS total_publications,
            STRUCT(
              ROUND(APPROX_QUANTILES(pip_score, 100)[OFFSET(10)], 4) AS p10,
              ROUND(APPROX_QUANTILES(pip_score, 100)[OFFSET(25)], 4) AS p25,
              ROUND(APPROX_QUANTILES(pip_score, 100)[OFFSET(50)], 4) AS p50,
              ROUND(APPROX_QUANTILES(pip_score, 100)[OFFSET(75)], 4) AS p75,
              ROUND(APPROX_QUANTILES(pip_score, 100)[OFFSET(90)], 4) AS p90,
              ROUND(APPROX_QUANTILES(pip_score, 100)[OFFSET(99)], 4) AS p99
            ) AS pip_score,
            STRUCT(
              ROUND(APPROX_QUANTILES(pip_auc_score, 100)[OFFSET(10)], 4) AS p10,
              ROUND(APPROX_QUANTILES(pip_auc_score, 100)[OFFSET(25)], 4) AS p25,
              ROUND(APPROX_QUANTILES(pip_auc_score, 100)[OFFSET(50)], 4) AS p50,
              ROUND(APPROX_QUANTILES(pip_auc_score, 100)[OFFSET(75)], 4) AS p75,
              ROUND(APPROX_QUANTILES(pip_auc_score, 100)[OFFSET(90)], 4) AS p90,
              ROUND(APPROX_QUANTILES(pip_auc_score, 100)[OFFSET(99)], 4) AS p99
            ) AS pip_auc_score
          FROM active
        )
        SELECT
          (SELECT COUNTIF(is_active) FROM base) AS active_authors,
          (SELECT TO_JSON_STRING(ARRAY_AGG(f ORDER BY authors DESC, field_group)) FROM fields_agg f)
            AS fields_json,
          (SELECT TO_JSON_STRING(ARRAY_AGG(c ORDER BY start_year)) FROM cohorts_agg c)
            AS cohorts_json,
          (SELECT TO_JSON_STRING(q) FROM quantiles_agg q)
            AS quantiles_json
    """


def _iso_ts(value):
    if value is None:
        return None
    if hasattr(value, "isoformat"):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.isoformat(timespec="seconds")
    return str(value)


def _int(value, default=0):
    if value is None:
        return default
    return int(value)


def _parse_json_field(raw, default):
    if not raw:
        return default
    if isinstance(raw, (list, dict)):
        return raw
    return json.loads(raw)


def _read_searchable_count(db):
    """Read the deduplicated searchable-author count from the packed GS name-index meta doc."""
    if db is None:
        return None
    try:
        snap = db.collection(SEARCH_INDEX_COLLECTION).document(SEARCH_INDEX_META_DOC).get()
        if not snap.exists:
            return None
        payload = snap.to_dict() or {}
        # Cache docs wrap data under "data" in author_search/cache.py; handle both shapes.
        meta = payload.get("data") if isinstance(payload.get("data"), dict) else payload
        count = meta.get("count")
        return int(count) if isinstance(count, (int, float)) and count > 0 else None
    except Exception:
        logger.warning("Could not read searchable name index count from Firestore", exc_info=True)
        return None


def _honor_coverage(bq):
    """The honor coverage ledger, or None if it cannot be computed (e.g. before the first honors
    load): /data then leaves the section out, and the rest of the statistics are unaffected."""
    try:
        return honor_coverage.run(client=bq)
    except Exception:
        logger.exception("Honor coverage ledger failed; /data will not show the honor rolls")
        return None


def collect_stats(bq=None, db=None):
    """Compute the full GS dataset statistics payload from BigQuery (and name-index metadata)."""
    bq = bq or bigquery.Client(project=Config.PROJECT_ID)

    overview_cfg = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("coauthor_min_listed_by", "INT64", Config.COAUTHOR_MIN_LISTED_BY),
    ])
    overview_rows = list(bq.query(overview_freshness_query(), job_config=overview_cfg).result())
    if not overview_rows:
        return None
    ov = dict(overview_rows[0].items())
    total_authors = _int(ov.get("total_authors"))
    if total_authors == 0:
        return None

    bucket_counts = {
        row["label"]: _int(row["authors"])
        for row in bq.query(freshness_buckets_query()).result()
    }
    buckets = [{"label": label, "authors": bucket_counts.get(label, 0)} for label in AGE_BUCKETS]

    crawls_cfg = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("days", "INT64", DAILY_CRAWLS_DAYS),
    ])
    daily_crawls = [
        {
            "date": str(row["date"]),
            "new_authors": _int(row["new_authors"]),
            "refreshed_authors": _int(row["refreshed_authors"]),
        }
        for row in bq.query(daily_crawls_query(), job_config=crawls_cfg).result()
    ]

    domains_cfg = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("limit", "INT64", TOP_DOMAINS_LIMIT),
    ])
    top_domains = [
        {
            "domain": str(row["domain"]),
            "authors": _int(row["authors"]),
            "median_hindex": _int(row["median_hindex"]),
            "total_citations": _int(row["total_citations"]),
        }
        for row in bq.query(top_domains_query(), job_config=domains_cfg).result()
    ]

    analytics_cfg = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("min_year", "INT64", COHORT_MIN_YEAR),
    ])
    analytics_rows = list(bq.query(analytics_summary_query(), job_config=analytics_cfg).result())
    an = dict(analytics_rows[0].items()) if analytics_rows else {}

    searchable_authors = _read_searchable_count(db)

    return {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "overview": {
            "total_authors": total_authors,
            "active_authors": _int(an.get("active_authors")),
            "total_publications": _int(ov.get("total_publications")),
            "total_citations": _int(ov.get("total_citations")),
            "total_snapshots": _int(ov.get("total_snapshots")),
            "verified_domains": _int(ov.get("verified_domains")),
            "searchable_authors": searchable_authors,
        },
        "discovery": {
            "wikidata_unprofiled": _int(ov.get("wikidata_unprofiled")),
            "wikidata_eligible": _int(ov.get("wikidata_eligible")),
            "coauthors_unprofiled": _int(ov.get("coauthors_unprofiled")),
            "coauthors_eligible": _int(ov.get("coauthors_eligible")),
            "retired_profiles": _int(ov.get("retired_profiles")),
        },
        "freshness": {
            "fresh_7d": _int(ov.get("fresh_7d")),
            "fresh_30d": _int(ov.get("fresh_30d")),
            "fresh_90d": _int(ov.get("fresh_90d")),
            "fresh_180d": _int(ov.get("fresh_180d")),
            "fresh_365d": _int(ov.get("fresh_365d")),
            "median_age_days": _int(ov.get("median_age_days")),
            "p90_age_days": _int(ov.get("p90_age_days")),
            "oldest_fetch": _iso_ts(ov.get("oldest_fetch")),
            "newest_fetch": _iso_ts(ov.get("newest_fetch")),
            "buckets": buckets,
            "daily_crawls": daily_crawls,
        },
        "fields": _parse_json_field(an.get("fields_json"), []),
        "cohorts": _parse_json_field(an.get("cohorts_json"), []),
        "quantiles": _parse_json_field(an.get("quantiles_json"), {}),
        "top_domains": top_domains,
        "honors": _honor_coverage(bq),
    }


def run(bq=None, db=None):
    """Compute and store the GS dataset statistics in Firestore.

    Returns the total number of profiled authors summarized, or 0 if empty
    (leaving any previously stored document untouched).
    """
    bq = bq or bigquery.Client(project=Config.PROJECT_ID)
    db = db or firestore.Client(project=Config.PROJECT_ID)
    stats = collect_stats(bq=bq, db=db)
    if not stats:
        logger.warning("Dataset stats query returned no authors; keeping the stored summary")
        return 0
    db.collection(DATASET_STATS_COLLECTION).document(DATASET_STATS_DOC_ID).set({
        "timestamp": datetime.now(timezone.utc),
        "data": stats,
    })
    total = stats["overview"]["total_authors"]
    logger.info(
        "Dataset stats stored: %d authors (median age %dd, %d fields, %d domains)",
        total,
        stats["freshness"]["median_age_days"],
        len(stats["fields"]),
        len(stats["top_domains"]),
    )
    return total

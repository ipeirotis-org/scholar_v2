"""Tests for gs_crawler/dataset_stats.py and the crawler modes that rebuild /data stats."""

import json
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import pytest

from gs_crawler import dataset_stats, main
from shared.constants import DATASET_STATS_COLLECTION, DATASET_STATS_DOC_ID


OVERVIEW_ROW = {
    "total_authors": 17864,
    "total_publications": 4640418,
    "total_citations": 441026747,
    "verified_domains": 3028,
    "fresh_7d": 214,
    "fresh_30d": 10286,
    "fresh_90d": 17864,
    "fresh_180d": 17864,
    "fresh_365d": 17864,
    "oldest_fetch": datetime(2026, 11, 4, 23, 27, 21, tzinfo=timezone.utc),
    "newest_fetch": datetime(2026, 12, 30, 2, 35, 58, tzinfo=timezone.utc),
    "median_age_days": 25,
    "p90_age_days": 38,
    "total_snapshots": 34319,
    "retired_profiles": 570,
    "wikidata_unprofiled": 122863,
    "wikidata_eligible": 109731,
    "coauthors_unprofiled": 192163,
    "coauthors_eligible": 24353,
}

BUCKET_ROWS = [
    {"label": "0–6d", "authors": 214},
    {"label": "14–29d", "authors": 10072},
    {"label": "30–59d", "authors": 7578},
]

DAILY_ROWS = [
    {"date": "2026-12-28", "new_authors": 52, "refreshed_authors": 1},
    {"date": "2026-12-29", "new_authors": 50, "refreshed_authors": 0},
]

DOMAIN_ROWS = [
    {"domain": "stanford.edu", "authors": 808, "median_hindex": 53, "total_citations": 29382876},
    {"domain": "nyu.edu", "authors": 372, "median_hindex": 36, "total_citations": 6097351},
]

ANALYTICS_ROW = {
    "active_authors": 17805,
    "fields_json": json.dumps([
        {
            "field_group": "Computer Science",
            "authors": 3454,
            "active_authors": 3450,
            "median_hindex": 52,
            "median_citedby": 15747,
            "median_pubs": 193,
            "median_pip": 0.5768,
        },
    ]),
    "cohorts_json": json.dumps([
        {"start_year": 2000, "authors": 568, "active_authors": 568},
        {"start_year": 2007, "authors": 711, "active_authors": 708},
    ]),
    "quantiles_json": json.dumps({
        "hindex": {"p10": 13, "p25": 22, "p50": 41, "p75": 67, "p90": 98, "p99": 183},
        "pip_score": {"p10": 0.126, "p25": 0.2649, "p50": 0.4946, "p75": 0.7322, "p90": 0.886, "p99": 0.9868},
    }),
}


def _bq_sequence(results):
    bq = MagicMock()
    jobs = []
    for rows in results:
        job = MagicMock()
        job.result.return_value = rows
        jobs.append(job)
    bq.query.side_effect = jobs
    return bq


def _db_with_index_count(count=307412):
    db = MagicMock()
    meta_snap = MagicMock()
    meta_snap.exists = count is not None
    meta_snap.to_dict.return_value = {"data": {"format": "gz_v1", "count": count}} if count is not None else {}

    def collection_side_effect(name):
        col = MagicMock()
        if name == dataset_stats.SEARCH_INDEX_COLLECTION:
            col.document.return_value.get.return_value = meta_snap
        return col

    db.collection.side_effect = collection_side_effect
    return db


def test_queries_reference_gs_tables_and_views():
    ov_sql = dataset_stats.overview_freshness_query()
    assert "`scholar-version2.gs_data.authors_latest`" in ov_sql
    assert "`scholar-version2.gs_data.retired_profiles`" in ov_sql
    assert "`scholar-version2.gs_data.wikidata_authors`" in ov_sql
    assert "active_authors" not in ov_sql  # must use analytics total_publications, not raw num_publications
    assert "`scholar-version2.gs_data.authors_latest`" in dataset_stats.freshness_buckets_query()
    assert "s.source = 'serpapi'" in dataset_stats.daily_crawls_query()
    assert "`scholar-version2.gs_data.authors_latest`" in dataset_stats.top_domains_query()
    an_sql = dataset_stats.analytics_summary_query()
    assert "`scholar-version2.gs_statistics.stats_author_current`" in an_sql
    assert "`scholar-version2.gs_statistics.stats_author_pip_scores_current`" in an_sql
    assert "`scholar-version2.gs_statistics.author_fields`" in an_sql
    assert "(SELECT COUNTIF(is_active) FROM base) AS active_authors" in an_sql


def test_collect_stats_builds_complete_payload_with_zero_filled_buckets():
    bq = _bq_sequence([[OVERVIEW_ROW], BUCKET_ROWS, DAILY_ROWS, DOMAIN_ROWS, [ANALYTICS_ROW]])
    db = _db_with_index_count(307412)

    stats = dataset_stats.collect_stats(bq=bq, db=db)

    assert stats["overview"]["total_authors"] == 17864
    assert stats["overview"]["active_authors"] == 17805
    assert stats["overview"]["searchable_authors"] == 307412
    assert stats["discovery"]["wikidata_eligible"] == 109731
    assert stats["discovery"]["coauthors_eligible"] == 24353
    assert stats["freshness"]["median_age_days"] == 25
    assert stats["freshness"]["oldest_fetch"] == "2026-11-04T23:27:21+00:00"
    assert stats["freshness"]["newest_fetch"] == "2026-12-30T02:35:58+00:00"
    # All 8 canonical buckets present in order, with missing ones zero-filled.
    assert [b["label"] for b in stats["freshness"]["buckets"]] == list(dataset_stats.AGE_BUCKETS)
    assert dict((b["label"], b["authors"]) for b in stats["freshness"]["buckets"])["7–13d"] == 0
    assert dict((b["label"], b["authors"]) for b in stats["freshness"]["buckets"])["365d+"] == 0
    assert stats["freshness"]["daily_crawls"] == DAILY_ROWS
    assert stats["fields"][0]["field_group"] == "Computer Science"
    assert stats["cohorts"][0]["start_year"] == 2000
    assert stats["quantiles"]["hindex"]["p50"] == 41
    assert stats["top_domains"][0]["domain"] == "stanford.edu"


def test_honor_coverage_ledger_is_part_of_the_payload(monkeypatch):
    ledger = {"summary": {"honors": 87}, "rolls": [{"honor": "acm_fellow", "crawled": 757}], "fields": []}
    asked = []
    monkeypatch.setattr(dataset_stats.honor_coverage, "run", lambda client=None: asked.append(client) or ledger)
    bq = _bq_sequence([[OVERVIEW_ROW], BUCKET_ROWS, DAILY_ROWS, DOMAIN_ROWS, [ANALYTICS_ROW]])

    stats = dataset_stats.collect_stats(bq=bq, db=_db_with_index_count())

    assert stats["honors"] == ledger
    assert asked == [bq]  # computed with the same BigQuery client


def test_a_failing_honor_ledger_leaves_the_other_statistics_alone(monkeypatch):
    def fail(client=None):
        raise RuntimeError("Not found: Table gs_data.wikidata_honor_holders")

    monkeypatch.setattr(dataset_stats.honor_coverage, "run", fail)
    bq = _bq_sequence([[OVERVIEW_ROW], BUCKET_ROWS, DAILY_ROWS, DOMAIN_ROWS, [ANALYTICS_ROW]])

    stats = dataset_stats.collect_stats(bq=bq, db=_db_with_index_count())

    assert stats["honors"] is None
    assert stats["overview"]["total_authors"] == 17864


def test_run_writes_stats_document_to_firestore():
    bq = _bq_sequence([[OVERVIEW_ROW], BUCKET_ROWS, DAILY_ROWS, DOMAIN_ROWS, [ANALYTICS_ROW]])
    db = MagicMock()
    meta_snap = MagicMock(exists=False)
    write_doc = MagicMock()

    def collection(name):
        col = MagicMock()
        if name == dataset_stats.SEARCH_INDEX_COLLECTION:
            col.document.return_value.get.return_value = meta_snap
        elif name == DATASET_STATS_COLLECTION:
            col.document.return_value = write_doc
        return col

    db.collection.side_effect = collection

    assert dataset_stats.run(bq=bq, db=db) == 17864
    write_doc.set.assert_called_once()
    stored = write_doc.set.call_args.args[0]
    assert "timestamp" in stored
    assert stored["data"]["overview"]["total_authors"] == 17864
    assert stored["data"]["overview"]["searchable_authors"] is None


def test_run_keeps_stored_document_when_query_is_empty():
    bq = _bq_sequence([[{"total_authors": 0}]])
    db = MagicMock()
    assert dataset_stats.run(bq=bq, db=db) == 0
    db.collection.assert_not_called()


def test_collection_names_match_frontend():
    import os
    path = os.path.join(os.path.dirname(__file__), "..", "..", "frontend", "cache.py")
    source = open(path).read()
    assert f'DATASET_STATS_COLLECTION = "{DATASET_STATS_COLLECTION}"' in source
    assert f'DATASET_STATS_DOC_ID = "{DATASET_STATS_DOC_ID}"' in source


def test_refresh_dataset_stats_logs_failures():
    with patch.object(main.dataset_stats, "run", side_effect=RuntimeError("boom")):
        assert main.refresh_dataset_stats() == 0


@pytest.mark.parametrize("mode", ["percentiles", "materialize", "wikidata"])
def test_scheduled_modes_rebuild_dataset_stats(monkeypatch, mode):
    monkeypatch.setenv("CRAWL_MODE", mode)
    with patch.object(main, "rebuild_percentiles"), \
         patch.object(main.wikidata, "run", return_value=1), \
         patch.object(main, "refresh_search_index"), \
         patch.object(main, "refresh_featured"), \
         patch.object(main, "refresh_export"), \
         patch.object(main, "refresh_dataset_stats") as refresh:
        main.main()
    refresh.assert_called_once()


def test_dataset_stats_mode_fails_when_nothing_stored(monkeypatch):
    monkeypatch.setenv("CRAWL_MODE", "dataset_stats")
    with patch.object(main.dataset_stats, "run", return_value=0), pytest.raises(SystemExit):
        main.main()
    with patch.object(main.dataset_stats, "run", return_value=100):
        main.main()


def test_tests_cannot_reach_real_dataset_stats():
    with pytest.raises(AssertionError):
        dataset_stats.run()

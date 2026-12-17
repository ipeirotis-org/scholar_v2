"""Tests for export.py (the public CSV behind the app's /data page) and the modes that run it."""

import csv
import io
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import pytest

from gs_crawler import export, main
from gs_crawler.config import Config


def _row(**overrides):
    row = dict(
        scholar_id="PA9La6oAAAAJ", name="Panos Ipeirotis", affiliation="New York University",
        email_domain="@stern.nyu.edu", hindex=59, hindex5y=35, citedby=30046, citedby5y=10264,
        i10index=107, i10index5y=61, total_publications=187, total_publications_with_citations=171,
        year_of_first_pub=2000, last_updated=datetime(2026, 12, 6, 10, 27, 20, tzinfo=timezone.utc),
        hindex_percentile=0.758, citedby_percentile=0.83, i10index_percentile=0.71,
        total_publications_percentile=0.68, total_publications_with_citations_percentile=0.7,
        pip_auc_score=0.3881, pip_auc_score_percentile=0.705, pip_score=0.7287, pip_score_percentile=0.746,
    )
    row.update(overrides)
    return row


def _bq(rows):
    bq = MagicMock()
    bq.query.return_value.result.return_value = rows
    return bq


def _gcs(current=None, archived=None):
    """A storage client whose bucket holds `current` as the export and `archived` under archive/."""
    gcs = MagicMock()
    bucket = gcs.bucket.return_value
    bucket.get_blob.side_effect = lambda name: current if name == Config.EXPORT_BLOB else archived
    return gcs, bucket


def _parse(data):
    return list(csv.reader(io.StringIO(data.decode("utf-8"))))


def test_columns():
    assert len(export.COLUMNS) == 23 and len(set(export.COLUMNS)) == 23
    assert export.COLUMNS[:4] == ["scholar_id", "name", "affiliation", "email_domain"]
    assert export.COLUMNS[-4:] == ["pip_auc_score", "pip_auc_score_percentile", "pip_score", "pip_score_percentile"]
    # The views fill these with a constant 0.0, so they are not published.
    assert not [c for c in export.COLUMNS if c.endswith("5y_percentile")]
    assert set(_row()) == set(export.COLUMNS)


def test_query_reads_the_views_the_app_serves():
    sql = export.export_query()
    assert "`scholar-version2.gs_statistics.ranked_author_current` a" in sql
    assert "LEFT JOIN `scholar-version2.gs_statistics.ranked_author_pip_scores_current` p USING (scholar_id)" in sql
    assert "a.year_of_first_pub" in sql and "p.pip_score_percentile" in sql
    assert "ORDER BY a.scholar_id" in sql
    assert "5y_percentile" not in sql


def test_csv_has_a_header_and_one_line_per_author():
    rows = [_row(), _row(scholar_id="X" * 12, name="A, B", affiliation='Dept. of "Things"\nSomewhere',
                         email_domain=None, year_of_first_pub=None, pip_score=None, pip_score_percentile=None,
                         pip_auc_score=None, pip_auc_score_percentile=None)]
    data = export.build_csv(rows)
    assert data.count(b"\n") == 3  # header + 2 authors, no line break inside a row
    header, first, second = _parse(data)
    assert header == export.COLUMNS
    record = dict(zip(header, first))
    assert record["last_updated"] == "2026-12-06 10:27:20"
    assert record["pip_score"] == "0.7287" and record["hindex_percentile"] == "0.758"
    assert record["hindex"] == "59"
    record = dict(zip(header, second))
    assert record["name"] == "A, B"
    assert record["affiliation"] == 'Dept. of "Things" Somewhere'
    assert record["email_domain"] == "" and record["pip_score"] == "" and record["year_of_first_pub"] == ""


def test_run_archives_the_previous_file_then_writes(monkeypatch):
    monkeypatch.setattr(Config, "EXPORT_MIN_ROWS", 2)
    current = MagicMock(updated=datetime(2026, 11, 5, 18, 10, 55, tzinfo=timezone.utc))
    gcs, bucket = _gcs(current=current)
    assert export.run(bq=_bq([_row(), _row(scholar_id="Y" * 12)]), gcs=gcs) == 2
    gcs.bucket.assert_called_once_with("scholar_data_share")
    bucket.copy_blob.assert_called_once_with(current, bucket, "archive/all_authors_stats.2026-11-05.csv")
    bucket.blob.assert_called_once_with("all_authors_stats.csv")
    blob = bucket.blob.return_value
    assert blob.metadata == {"rows": "2", "columns": "23"}
    data = blob.upload_from_string.call_args.args[0]
    assert blob.upload_from_string.call_args.kwargs == {"content_type": "text/csv; charset=utf-8"}
    assert len(_parse(data)) == 3


def test_run_keeps_the_first_archived_copy_of_a_day(monkeypatch):
    monkeypatch.setattr(Config, "EXPORT_MIN_ROWS", 1)
    current = MagicMock(updated=datetime(2026, 12, 17, 9, 0, tzinfo=timezone.utc))
    gcs, bucket = _gcs(current=current, archived=MagicMock())
    export.run(bq=_bq([_row()]), gcs=gcs)
    bucket.copy_blob.assert_not_called()
    bucket.blob.return_value.upload_from_string.assert_called_once()


def test_run_without_a_previous_file(monkeypatch):
    monkeypatch.setattr(Config, "EXPORT_MIN_ROWS", 1)
    gcs, bucket = _gcs()
    assert export.run(bq=_bq([_row()]), gcs=gcs) == 1
    bucket.copy_blob.assert_not_called()


def test_run_does_not_publish_a_short_result():
    """A view read while its tables are being rebuilt must not replace the public file."""
    gcs, bucket = _gcs(current=MagicMock())
    with pytest.raises(RuntimeError, match="EXPORT_MIN_ROWS"):
        export.run(bq=_bq([_row()]), gcs=gcs)
    gcs.bucket.assert_not_called()
    bucket.blob.assert_not_called()


def test_materialize_mode_writes_the_export_last(monkeypatch):
    monkeypatch.setenv("CRAWL_MODE", "materialize")
    calls = []
    with patch.object(main, "rebuild_percentiles", side_effect=lambda: calls.append("percentiles")), \
         patch.object(main, "refresh_search_index", side_effect=lambda: calls.append("index")), \
         patch.object(main, "refresh_featured", side_effect=lambda: calls.append("featured")), \
         patch.object(main.export, "run", side_effect=lambda: calls.append("export") or 3):
        main.main()
    assert calls == ["percentiles", "index", "featured", "export"]


@pytest.mark.parametrize("mode", ["percentiles", "wikidata", "featured"])
def test_other_scheduled_modes_leave_the_export_alone(monkeypatch, mode):
    monkeypatch.setenv("CRAWL_MODE", mode)
    with patch.object(main, "rebuild_percentiles"), patch.object(main, "refresh_search_index"), \
         patch.object(main, "refresh_featured"), patch.object(main.wikidata, "run", return_value=1), \
         patch.object(main.featured, "run", return_value=1), patch.object(main.featured, "refresh_recent"), \
         patch.object(main.export, "run") as run:
        main.main()
    run.assert_not_called()


def test_weekly_run_survives_a_failed_export():
    with patch.object(main.export, "run", side_effect=RuntimeError("boom")):
        assert main.refresh_export() == 0


def test_export_mode_fails_loudly(monkeypatch):
    monkeypatch.setenv("CRAWL_MODE", "export")
    with patch.object(main.export, "run", return_value=5) as run:
        main.main()
    run.assert_called_once_with()
    with patch.object(main.export, "run", side_effect=RuntimeError("boom")), pytest.raises(RuntimeError):
        main.main()


def test_tests_cannot_reach_the_real_file():
    with pytest.raises(AssertionError):
        export.run()

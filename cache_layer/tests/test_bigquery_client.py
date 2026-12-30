"""Tests for cache_layer BigQuery client."""

import json
from datetime import datetime, timezone
from unittest import mock

import pytest

from cache_layer.bigquery_client import BigQueryClient


def _make_client(rows=None):
    """Create a BigQueryClient with a mocked BQ client returning row dicts."""
    mock_bq = mock.MagicMock()
    if rows is not None:
        mock_bq.query.return_value.result.return_value = rows
    return BigQueryClient(client=mock_bq), mock_bq


class TestGetAuthorPubStats:
    def test_returns_records(self):
        client, _ = _make_client([
            {"author_pub_id": "abc:1", "title": "Paper 1", "num_citations_percentile": 0.8},
        ])
        result = client.get_author_pub_stats("abc123")
        assert len(result) == 1
        assert result[0]["title"] == "Paper 1"

    def test_deduplicates_by_author_pub_id(self):
        client, _ = _make_client([
            {"author_pub_id": "abc:1", "title": "Paper 1", "num_citations_percentile": 0.8},
            {"author_pub_id": "abc:1", "title": "Paper 1", "num_citations_percentile": 0.8},
            {"author_pub_id": "abc:2", "title": "Paper 2", "num_citations_percentile": 0.6},
        ])
        result = client.get_author_pub_stats("abc123")
        assert len(result) == 2
        pub_ids = [r["author_pub_id"] for r in result]
        assert pub_ids == ["abc:1", "abc:2"]

    def test_sanitizes_nan_and_inf_values(self):
        client, _ = _make_client([
            {"author_pub_id": "abc:1", "title": "Paper 1", "num_citations_percentile": float("nan")},
        ])
        result = client.get_author_pub_stats("abc123")
        assert result[0]["num_citations_percentile"] is None

    def test_failure_is_not_an_empty_list(self):
        """None tells the cache to keep a stored list; [] tells it the author has no publications."""
        mock_bq = mock.MagicMock()
        mock_bq.query.side_effect = Exception("BQ error")
        client = BigQueryClient(client=mock_bq)
        assert client.get_author_pub_stats("abc123") is None
        assert client.last_query_failed is True
        client, _ = _make_client([])
        assert client.get_author_pub_stats("abc123") == []
        assert client.last_query_failed is False


class TestGetAuthorStats:
    def test_returns_single_dict(self):
        client, _ = _make_client([
            {"scholar_id": "abc123", "name": "Test", "hindex": 10, "pip_auc_score": 0.7},
        ])
        result = client.get_author_stats("abc123")
        assert result["name"] == "Test"
        assert result["pip_auc_score"] == 0.7

    def test_returns_none_if_empty(self):
        client, _ = _make_client([])
        result = client.get_author_stats("abc123")
        assert result is None

    def test_field_percentiles_json_becomes_a_list(self):
        client, _ = _make_client([{
            "scholar_id": "abc123", "name": "Test", "field_group": "Computer Science",
            "field_percentiles_json": '[{"field_group":"Computer Science","cohort_start":1998,'
                                      '"cohort_end":2002,"peer_count":450,"percentile":0.655},'
                                      '{"field_group":"Engineering","cohort_start":1997,'
                                      '"cohort_end":2003,"peer_count":12,"percentile":null}]',
        }])
        result = client.get_author_stats("abc123")
        assert "field_percentiles_json" not in result
        assert result["field_percentiles"] == [
            {"field_group": "Computer Science", "cohort_start": 1998, "cohort_end": 2002,
             "peer_count": 450, "percentile": 0.655},
            {"field_group": "Engineering", "cohort_start": 1997, "cohort_end": 2003,
             "peer_count": 12, "percentile": None},
        ]

    def test_field_metric_percentiles_fold_into_each_field(self):
        client, _ = _make_client([{
            "scholar_id": "abc123",
            "field_metric_percentiles_json": '[{"field_group":"Computer Science","hindex_percentile":0.73,'
                                             '"citedby_percentile":0.82,"i10index_percentile":0.62,'
                                             '"total_publications_with_citations_percentile":0.65}]',
            "field_percentiles_json": '[{"field_group":"Computer Science","cohort_start":1998,'
                                      '"cohort_end":2002,"peer_count":450,"percentile":0.655},'
                                      '{"field_group":"Engineering","cohort_start":1997,'
                                      '"cohort_end":2003,"peer_count":136,"percentile":0.756}]',
        }])
        result = client.get_author_stats("abc123")
        assert "field_metric_percentiles_json" not in result
        cs, eng = result["field_percentiles"]
        assert cs == {"field_group": "Computer Science", "cohort_start": 1998, "cohort_end": 2002,
                      "peer_count": 450, "percentile": 0.655, "hindex_percentile": 0.73,
                      "citedby_percentile": 0.82, "i10index_percentile": 0.62,
                      "total_publications_with_citations_percentile": 0.65}
        assert "hindex_percentile" not in eng  # no metric entry for that field: PiP only

    def test_field_pip_score_and_standing_round_trip(self):
        import json
        curve = [round(0.9 - j * 0.01, 4) for j in range(40)]
        payload = json.dumps([
            {"field_group": "Economics & Business", "cohort_start": 1998, "cohort_end": 2002,
             "peer_count": 260, "percentile": 0.903, "field_pip_score": 0.8835,
             "field_pip_standing": curve},
            {"field_group": "Physics & Astronomy", "cohort_start": 1990, "cohort_end": 2010,
             "peer_count": 14, "percentile": None, "field_pip_score": None,
             "field_pip_standing": None},
        ])
        client, _ = _make_client([{
            "scholar_id": "abc123",
            "field_percentiles_json": payload,
            "field_metric_percentiles_json": json.dumps([
                {"field_group": "Economics & Business", "hindex_percentile": 0.92}
            ]),
        }])
        result = client.get_author_stats("abc123")
        econ, phys = result["field_percentiles"]
        assert econ["field_pip_score"] == 0.8835
        assert econ["field_pip_standing"] == curve
        assert econ["hindex_percentile"] == 0.92
        assert phys["field_pip_score"] is None
        assert phys["field_pip_standing"] is None

    def test_json_null_reads_as_empty(self):
        client, _ = _make_client([{"scholar_id": "a", "field_percentiles_json": "null",
                                   "field_metric_percentiles_json": "null"}])
        assert client.get_author_stats("a")["field_percentiles"] == []

    def test_missing_field_percentiles(self):
        # NULL JSON (no PiP score) reads back as NaN or None
        for raw in (float("nan"), None):
            client, _ = _make_client([{"scholar_id": "a", "field_percentiles_json": raw}])
            assert client.get_author_stats("a")["field_percentiles"] == []
        # A view without the field columns (S2 mode, or GS before the deploy)
        client, _ = _make_client([{"scholar_id": "a", "pip_auc_score": 0.5}])
        assert "field_percentiles" not in client.get_author_stats("a")

    def test_pip_standing_json_becomes_a_plain_float_list(self):
        curve = [round(1.0 - j / 40, 6) for j in range(40)]
        client, _ = _make_client([{
            "scholar_id": "abc123",
            "pip_score": 0.2375,
            "pip_standing_json": json.dumps(curve),
        }])
        result = client.get_author_stats("abc123")
        assert "pip_standing_json" not in result
        assert isinstance(result["pip_standing"], list)
        assert result["pip_standing"] == curve

    def test_missing_or_null_pip_standing_json(self):
        for raw in ("null", float("nan"), None):
            client, _ = _make_client([{"scholar_id": "a", "pip_standing_json": raw}])
            assert client.get_author_stats("a")["pip_standing"] == []
        client, _ = _make_client([{"scholar_id": "a", "pip_auc_score": 0.5}])
        assert "pip_standing" not in client.get_author_stats("a")


class TestGetPublicationStats:
    def test_returns_records(self):
        client, _ = _make_client([
            {"citation_year": 2020, "yearly_citations": 5},
            {"citation_year": 2021, "yearly_citations": 8},
        ])
        result = client.get_publication_stats("abc:123")
        assert len(result) == 2

    def test_returns_empty_on_failure(self):
        mock_bq = mock.MagicMock()
        mock_bq.query.side_effect = Exception("BQ error")
        client = BigQueryClient(client=mock_bq)
        result = client.get_publication_stats("abc:123")
        assert result == []


class TestGetAuthorTemporalStats:
    def test_returns_records(self):
        client, _ = _make_client([
            {"state_year": 2020, "hindex": 5},
            {"state_year": 2021, "hindex": 7},
        ])
        result = client.get_author_temporal_stats("abc123")
        assert len(result) == 2


class TestGetAuthorFreshness:
    def test_author_exists(self):
        ts = datetime(2026, 1, 15, tzinfo=timezone.utc)
        client, _ = _make_client([{"last_updated": ts}])
        exists, last_updated = client.get_author_freshness("abc123")
        assert exists is True
        assert last_updated == ts

    def test_author_not_found(self):
        client, _ = _make_client([])
        exists, last_updated = client.get_author_freshness("unknown")
        assert exists is False
        assert last_updated is None

    def test_author_exists_no_timestamp(self):
        client, _ = _make_client([{"last_updated": None}])
        exists, last_updated = client.get_author_freshness("s2_author_123")
        assert exists is True
        assert last_updated is None

    def test_query_failure(self):
        mock_bq = mock.MagicMock()
        mock_bq.query.side_effect = Exception("BQ error")
        client = BigQueryClient(client=mock_bq)
        exists, last_updated = client.get_author_freshness("abc123")
        assert exists is False
        assert last_updated is None
        assert client.last_query_failed is True


class TestSqlValidation:
    """Validate SQL syntax invariants and @param bindings across all BigQueryClient queries."""

    @staticmethod
    def _assert_valid_sql_and_params(sql, job_config):
        import re

        assert sql.strip(), "Empty SQL"
        assert sql.count("(") == sql.count(")"), f"Unbalanced parentheses in SQL:\n{sql}"
        assert sql.count("`") % 2 == 0, f"Unbalanced backticks in SQL:\n{sql}"
        # Every @param in SQL must match a declared QueryJobConfig parameter, and vice versa.
        sql_params = set(re.findall(r"@([a-zA-Z_][a-zA-Z0-9_]*)", sql))
        bound_params = {p.name for p in (getattr(job_config, "query_parameters", None) or [])}
        assert sql_params == bound_params, f"SQL params {sql_params} != bound params {bound_params}"

    @pytest.mark.parametrize("is_gs", [False, True])
    def test_all_client_queries_have_matching_params_and_balanced_syntax(self, is_gs, monkeypatch):
        from cache_layer.config import Config

        monkeypatch.setattr(Config, "IS_GS", is_gs)
        client, mock_bq = _make_client([])

        with mock.patch(
            "cache_layer.bigquery_client.bigquery.QueryJobConfig",
            side_effect=lambda: mock.MagicMock(),
        ):
            client.get_author_pub_stats("abc123")
            client.get_author_stats("abc123")
            client.get_publication_stats("abc123:pub1")
            client.get_author_temporal_stats("abc123")
            client.is_retired("abc123")
            client.get_author_freshness("abc123")

        assert mock_bq.query.call_count >= 4
        for call in mock_bq.query.call_args_list:
            sql = call.args[0]
            job_config = call.kwargs.get("job_config")
            self._assert_valid_sql_and_params(sql, job_config)


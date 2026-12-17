"""Tests for cache_layer BigQuery client."""

from datetime import datetime, timezone
from unittest import mock

import pytest

from cache_layer.bigquery_client import BigQueryClient


def _make_client(query_result=None):
    """Create a BigQueryClient with a mocked BQ client."""
    mock_bq = mock.MagicMock()
    if query_result is not None:
        mock_bq.query.return_value.result.return_value.to_dataframe.return_value = query_result
    return BigQueryClient(client=mock_bq), mock_bq


class TestGetAuthorPubStats:
    def test_returns_records(self):
        import pandas as pd
        df = pd.DataFrame([
            {"author_pub_id": "abc:1", "title": "Paper 1", "num_citations_percentile": 0.8},
        ])
        client, _ = _make_client(df)
        result = client.get_author_pub_stats("abc123")
        assert len(result) == 1
        assert result[0]["title"] == "Paper 1"

    def test_deduplicates_by_author_pub_id(self):
        import pandas as pd
        df = pd.DataFrame([
            {"author_pub_id": "abc:1", "title": "Paper 1", "num_citations_percentile": 0.8},
            {"author_pub_id": "abc:1", "title": "Paper 1", "num_citations_percentile": 0.8},
            {"author_pub_id": "abc:2", "title": "Paper 2", "num_citations_percentile": 0.6},
        ])
        client, _ = _make_client(df)
        result = client.get_author_pub_stats("abc123")
        assert len(result) == 2
        pub_ids = [r["author_pub_id"] for r in result]
        assert pub_ids == ["abc:1", "abc:2"]

    def test_failure_is_not_an_empty_list(self):
        """None tells the cache to keep a stored list; [] tells it the author has no publications."""
        import pandas as pd
        mock_bq = mock.MagicMock()
        mock_bq.query.side_effect = Exception("BQ error")
        client = BigQueryClient(client=mock_bq)
        assert client.get_author_pub_stats("abc123") is None
        client, _ = _make_client(pd.DataFrame(columns=["author_pub_id", "title"]))
        assert client.get_author_pub_stats("abc123") == []


class TestGetAuthorStats:
    def test_returns_single_dict(self):
        import pandas as pd
        df = pd.DataFrame([
            {"scholar_id": "abc123", "name": "Test", "hindex": 10, "pip_auc_score": 0.7},
        ])
        client, _ = _make_client(df)
        result = client.get_author_stats("abc123")
        assert result["name"] == "Test"
        assert result["pip_auc_score"] == 0.7

    def test_returns_none_if_empty(self):
        import pandas as pd
        client, _ = _make_client(pd.DataFrame())
        result = client.get_author_stats("abc123")
        assert result is None

    def test_field_percentiles_json_becomes_a_list(self):
        import pandas as pd
        df = pd.DataFrame([{
            "scholar_id": "abc123", "name": "Test", "field_group": "Computer Science",
            "field_percentiles_json": '[{"field_group":"Computer Science","cohort_start":1998,'
                                      '"cohort_end":2002,"peer_count":450,"percentile":0.655},'
                                      '{"field_group":"Engineering","cohort_start":1997,'
                                      '"cohort_end":2003,"peer_count":12,"percentile":null}]',
        }])
        client, _ = _make_client(df)
        result = client.get_author_stats("abc123")
        assert "field_percentiles_json" not in result
        assert result["field_percentiles"] == [
            {"field_group": "Computer Science", "cohort_start": 1998, "cohort_end": 2002,
             "peer_count": 450, "percentile": 0.655},
            {"field_group": "Engineering", "cohort_start": 1997, "cohort_end": 2003,
             "peer_count": 12, "percentile": None},
        ]

    def test_field_metric_percentiles_fold_into_each_field(self):
        import pandas as pd
        df = pd.DataFrame([{
            "scholar_id": "abc123",
            "field_metric_percentiles_json": '[{"field_group":"Computer Science","hindex_percentile":0.73,'
                                             '"citedby_percentile":0.82,"i10index_percentile":0.62,'
                                             '"total_publications_with_citations_percentile":0.65}]',
            "field_percentiles_json": '[{"field_group":"Computer Science","cohort_start":1998,'
                                      '"cohort_end":2002,"peer_count":450,"percentile":0.655},'
                                      '{"field_group":"Engineering","cohort_start":1997,'
                                      '"cohort_end":2003,"peer_count":136,"percentile":0.756}]',
        }])
        client, _ = _make_client(df)
        result = client.get_author_stats("abc123")
        assert "field_metric_percentiles_json" not in result
        cs, eng = result["field_percentiles"]
        assert cs == {"field_group": "Computer Science", "cohort_start": 1998, "cohort_end": 2002,
                      "peer_count": 450, "percentile": 0.655, "hindex_percentile": 0.73,
                      "citedby_percentile": 0.82, "i10index_percentile": 0.62,
                      "total_publications_with_citations_percentile": 0.65}
        assert "hindex_percentile" not in eng  # no metric entry for that field: PiP only

    def test_json_null_reads_as_empty(self):
        import pandas as pd
        df = pd.DataFrame([{"scholar_id": "a", "field_percentiles_json": "null",
                            "field_metric_percentiles_json": "null"}])
        client, _ = _make_client(df)
        assert client.get_author_stats("a")["field_percentiles"] == []

    def test_missing_field_percentiles(self):
        import pandas as pd
        # NULL JSON (no PiP score) reads back as NaN or None
        for raw in (float("nan"), None):
            client, _ = _make_client(pd.DataFrame([{"scholar_id": "a", "field_percentiles_json": raw}]))
            assert client.get_author_stats("a")["field_percentiles"] == []
        # A view without the field columns (S2 mode, or GS before the deploy)
        client, _ = _make_client(pd.DataFrame([{"scholar_id": "a", "pip_auc_score": 0.5}]))
        assert "field_percentiles" not in client.get_author_stats("a")

    def test_pip_standing_json_becomes_a_plain_float_list(self):
        import json
        import pandas as pd
        curve = [round(1.0 - j / 40, 6) for j in range(40)]
        df = pd.DataFrame([{
            "scholar_id": "abc123",
            "pip_score": 0.2375,
            "pip_standing_json": json.dumps(curve),
        }])
        client, _ = _make_client(df)
        result = client.get_author_stats("abc123")
        assert "pip_standing_json" not in result
        assert isinstance(result["pip_standing"], list)
        assert result["pip_standing"] == curve

    def test_missing_or_null_pip_standing_json(self):
        import pandas as pd
        for raw in ("null", float("nan"), None):
            client, _ = _make_client(pd.DataFrame([{"scholar_id": "a", "pip_standing_json": raw}]))
            assert client.get_author_stats("a")["pip_standing"] == []
        client, _ = _make_client(pd.DataFrame([{"scholar_id": "a", "pip_auc_score": 0.5}]))
        assert "pip_standing" not in client.get_author_stats("a")


class TestGetPublicationStats:
    def test_returns_records(self):
        import pandas as pd
        df = pd.DataFrame([
            {"citation_year": 2020, "yearly_citations": 5},
            {"citation_year": 2021, "yearly_citations": 8},
        ])
        client, _ = _make_client(df)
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
        import pandas as pd
        df = pd.DataFrame([
            {"state_year": 2020, "hindex": 5},
            {"state_year": 2021, "hindex": 7},
        ])
        client, _ = _make_client(df)
        result = client.get_author_temporal_stats("abc123")
        assert len(result) == 2


class TestGetAuthorFreshness:
    def test_author_exists(self):
        import pandas as pd
        ts = datetime(2026, 1, 15, tzinfo=timezone.utc)
        df = pd.DataFrame([{"last_updated": ts}])
        client, _ = _make_client(df)
        exists, last_updated = client.get_author_freshness("abc123")
        assert exists is True
        assert last_updated == ts

    def test_author_not_found(self):
        import pandas as pd
        # S2 stats view returns empty — author doesn't exist
        df = pd.DataFrame()
        client, _ = _make_client(df)
        exists, last_updated = client.get_author_freshness("unknown")
        assert exists is False
        assert last_updated is None

    def test_author_exists_no_timestamp(self):
        import pandas as pd
        # Author exists in S2 but last_updated is None
        df = pd.DataFrame([{"last_updated": None}])
        client, _ = _make_client(df)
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

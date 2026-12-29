"""Tests for FirestoreCache, including recent-author tracking."""

from unittest import mock

import pytest
from google.api_core.exceptions import ServiceUnavailable

from frontend.cache import FirestoreCache, MAX_RECENT_AUTHORS
from frontend.config import Config


def _make_cache():
    """Create a FirestoreCache with a mocked Firestore client."""
    client = mock.MagicMock()
    return FirestoreCache(client=client), client


def _author(scholar_id, name="Author"):
    return {
        "scholar_id": scholar_id,
        "name": name,
        "affiliation": "Univ",
        "hindex": 10,
        "citedby": 100,
        "pip_auc_score": 0.5,
        "pip_auc_score_percentile": 0.75,
    }


class TestRecordRecentAuthor:
    """Tests for the transactional recent-author tracker.

    `record_recent_author` uses `@firestore.transactional`, which requires
    a real Transaction instance to run the retry loop. We patch the
    decorator with a passthrough so the wrapped function runs directly
    against the mocked transaction, then assert that reads and writes go
    through the transaction (not the plain document reference).
    """

    @pytest.fixture(autouse=True)
    def _passthrough_transactional(self):
        with mock.patch(
            "frontend.cache.firestore.transactional",
            side_effect=lambda fn: fn,
        ):
            yield

    @staticmethod
    def _setup_transaction(client, existing=None):
        """Wire client mocks so the transactional reader sees `existing`.

        Returns (transaction_mock, doc_ref_mock) for assertions.
        """
        doc_ref = client.collection.return_value.document.return_value
        snapshot = mock.MagicMock()
        if existing is None:
            snapshot.exists = False
        else:
            snapshot.exists = True
            snapshot.to_dict.return_value = {"data": existing}
        doc_ref.get.return_value = snapshot

        transaction = mock.MagicMock(name="transaction")
        client.transaction.return_value = transaction
        return transaction, doc_ref

    def test_adds_author_to_empty_list(self):
        cache, client = _make_cache()
        transaction, doc_ref = self._setup_transaction(client, existing=None)

        cache.record_recent_author(_author("a1", "Alice"))

        # Read must go through the transaction (transactional read).
        doc_ref.get.assert_called_once_with(transaction=transaction)
        # Write must go through the transaction, not doc_ref.set directly.
        doc_ref.set.assert_not_called()
        transaction.set.assert_called_once()
        written_ref, written_payload = transaction.set.call_args[0]
        assert written_ref is doc_ref
        assert len(written_payload["data"]) == 1
        assert written_payload["data"][0]["scholar_id"] == "a1"
        assert "timestamp" in written_payload

    def test_moves_existing_author_to_front(self):
        cache, client = _make_cache()
        existing = [_author("a2", "Bob"), _author("a1", "Alice")]
        transaction, _ = self._setup_transaction(client, existing=existing)

        cache.record_recent_author(_author("a1", "Alice Updated"))

        written = transaction.set.call_args[0][1]
        assert written["data"][0]["scholar_id"] == "a1"
        assert written["data"][0]["name"] == "Alice Updated"
        assert written["data"][1]["scholar_id"] == "a2"
        assert len(written["data"]) == 2

    def test_truncates_to_max(self):
        cache, client = _make_cache()
        existing = [_author(f"a{i}") for i in range(MAX_RECENT_AUTHORS)]
        transaction, _ = self._setup_transaction(client, existing=existing)

        cache.record_recent_author(_author("new", "New Author"))

        written = transaction.set.call_args[0][1]
        assert len(written["data"]) == MAX_RECENT_AUTHORS
        assert written["data"][0]["scholar_id"] == "new"

    def test_skips_if_no_scholar_id(self):
        cache, client = _make_cache()
        self._setup_transaction(client, existing=None)

        cache.record_recent_author({"name": "No ID"})

        # No transaction opened, no read, no write.
        client.transaction.assert_not_called()
        client.collection.return_value.document.return_value.set.assert_not_called()

    def test_ignores_non_list_existing_data(self):
        cache, client = _make_cache()
        doc_ref = client.collection.return_value.document.return_value
        snapshot = mock.MagicMock()
        snapshot.exists = True
        snapshot.to_dict.return_value = {"data": "corrupted"}
        doc_ref.get.return_value = snapshot
        transaction = mock.MagicMock(name="transaction")
        client.transaction.return_value = transaction

        cache.record_recent_author(_author("a1", "Alice"))

        written = transaction.set.call_args[0][1]
        assert len(written["data"]) == 1
        assert written["data"][0]["scholar_id"] == "a1"

    def test_handles_exception_gracefully(self):
        cache, client = _make_cache()
        transaction = mock.MagicMock(name="transaction")
        client.transaction.return_value = transaction
        doc_ref = client.collection.return_value.document.return_value
        doc_ref.get.side_effect = ServiceUnavailable("boom")

        # Should not raise
        cache.record_recent_author(_author("a1"))

    @pytest.fixture
    def api_errors(self, monkeypatch):
        """Stand-ins for the google.api_core exception classes, which conftest replaces with mocks."""
        class GoogleAPICallError(Exception):
            pass

        class Aborted(GoogleAPICallError):
            pass

        class ServiceUnavailable(GoogleAPICallError):
            pass

        class RetryError(Exception):
            pass

        for cls in (GoogleAPICallError, Aborted, RetryError):
            monkeypatch.setattr("frontend.cache." + cls.__name__, cls)
        return {"aborted": Aborted("Aborted due to cross-transaction contention."),
                "retries_exhausted": ValueError("Failed to commit transaction in 5 attempts."),
                "unavailable": ServiceUnavailable("boom")}

    def _record_with_failing_read(self, error, caplog):
        cache, client = _make_cache()
        client.transaction.return_value = mock.MagicMock(name="transaction")
        client.collection.return_value.document.return_value.get.side_effect = error
        with caplog.at_level("WARNING", logger="frontend.cache"):
            cache.record_recent_author(_author("a1"))  # must not raise
        (record,) = caplog.records
        return record

    @pytest.mark.parametrize("kind", ["aborted", "retries_exhausted"])
    def test_contention_is_a_warning_without_traceback(self, kind, api_errors, caplog):
        record = self._record_with_failing_read(api_errors[kind], caplog)
        assert record.levelname == "WARNING" and record.exc_info is None
        assert "a1" in record.getMessage() and str(api_errors[kind]) in record.getMessage()

    def test_other_firestore_failures_stay_errors(self, api_errors, caplog):
        record = self._record_with_failing_read(api_errors["unavailable"], caplog)
        assert record.levelname == "ERROR" and record.exc_info is not None

    def test_skips_s2_id_in_gs_mode(self, monkeypatch):
        monkeypatch.setattr(Config, "DATA_SOURCE", "gs")
        cache, client = _make_cache()
        self._setup_transaction(client, existing=None)

        cache.record_recent_author(_author("1688882", "Yann LeCun"))

        client.transaction.assert_not_called()

    def test_drops_stored_s2_entries_in_gs_mode(self, monkeypatch):
        monkeypatch.setattr(Config, "DATA_SOURCE", "gs")
        cache, client = _make_cache()
        existing = [_author("1688882", "Yann LeCun"), _author("-Km63D4AAAAJ", "Foster Provost")]
        transaction, _ = self._setup_transaction(client, existing=existing)

        cache.record_recent_author(_author("WLN3QrAAAAAJ", "Yann LeCun"))

        written = transaction.set.call_args[0][1]
        assert [a["scholar_id"] for a in written["data"]] == ["WLN3QrAAAAAJ", "-Km63D4AAAAJ"]

    def test_keeps_s2_ids_in_s2_mode(self):
        cache, client = _make_cache()
        transaction, _ = self._setup_transaction(client, existing=[_author("2942126")])

        cache.record_recent_author(_author("1688882", "Yann LeCun"))

        written = transaction.set.call_args[0][1]
        assert [a["scholar_id"] for a in written["data"]] == ["1688882", "2942126"]

    def test_opens_a_new_transaction_per_call(self):
        cache, client = _make_cache()
        self._setup_transaction(client, existing=None)

        cache.record_recent_author(_author("a1", "Alice"))
        cache.record_recent_author(_author("a2", "Bob"))

        assert client.transaction.call_count == 2

    def test_records_pip_score_and_percentile_when_present(self):
        cache, client = _make_cache()
        transaction, _ = self._setup_transaction(client, existing=None)

        stats = dict(_author("a1", "Alice"), pip_score=0.0, pip_score_percentile=0.05)
        cache.record_recent_author(stats)

        entry = transaction.set.call_args[0][1]["data"][0]
        assert entry["pip_score"] == 0.0
        assert entry["pip_percentile"] == 0.05
        assert entry["pip_auc_score"] == 0.5

    def test_omits_pip_score_for_legacy_stats_without_pip_score(self):
        cache, client = _make_cache()
        transaction, _ = self._setup_transaction(client, existing=None)

        cache.record_recent_author(_author("a1", "Alice"))

        entry = transaction.set.call_args[0][1]["data"][0]
        assert "pip_score" not in entry
        assert entry["pip_auc_score"] == 0.5
        assert entry["pip_auc_percentile"] == 0.75


class TestLogQuery:
    """log_query writes in a background thread; run it inline to inspect the entry."""

    def _logged(self, *args, **kwargs):
        cache, client = _make_cache()
        with mock.patch("frontend.cache._log_pool") as pool:
            cache.log_query(*args, **kwargs)
            pool.submit.call_args[0][0]()
        collection = client.collection
        collection.assert_called_with(Config.CACHE_QUERY_LOG)
        return collection.return_value.add.call_args[0][0]

    def test_search_entry_with_visitor(self):
        entry = self._logged("search", "viral acharaya", result_count=1, match="fuzzy",
                             visitor={"user_agent": "Mozilla/5.0", "ip_hash": "0123456789abcdef",
                                      "referrer": "", "bot": False})
        assert entry.pop("timestamp") is not None
        assert entry == {"type": "search", "query": "viral acharaya", "result_count": 1, "typeahead": False,
                         "scholar": False, "match": "fuzzy", "user_agent": "Mozilla/5.0",
                         "ip_hash": "0123456789abcdef", "bot": False}

    def test_profile_view_without_ip_hash(self):
        """No hashing key configured: the entry simply has no ip_hash."""
        entry = self._logged("profile_view", "Yann LeCun", author_id="WLN3QrAAAAAJ",
                             visitor={"user_agent": "", "ip_hash": None, "referrer": "www.google.com",
                                      "bot": True})
        assert entry["author_id"] == "WLN3QrAAAAAJ" and entry["bot"] is True
        assert entry["referrer"] == "www.google.com"
        assert "ip_hash" not in entry and "user_agent" not in entry and "match" not in entry

    def test_entry_without_visitor(self):
        entry = self._logged("search", "someone", result_count=0)
        assert set(entry) == {"timestamp", "type", "query", "result_count", "typeahead", "scholar"}


class TestGetManyWithTimestamps:
    def test_batches_reads_in_single_get_all_rpc(self):
        from datetime import datetime, timezone
        cache, client = _make_cache()
        ts = datetime(2026, 12, 1, tzinfo=timezone.utc)
        snap1 = mock.MagicMock(exists=True, id="A")
        snap1.reference.parent.id = "v3_author_stats"
        snap1.to_dict.return_value = {"data": {"name": "Alice"}, "timestamp": ts}
        snap2 = mock.MagicMock(exists=False, id="A")
        snap2.reference.parent.id = "v3_author_temporal"
        client.get_all.return_value = [snap2, snap1]  # intentionally out of order

        result = cache.get_many_with_timestamps(
            [
                ("v3_author_stats", "A"),
                ("v3_author_temporal", "A"),
            ],
            timeout=10,
        )

        client.get_all.assert_called_once()
        assert client.get_all.call_args.kwargs == {"timeout": 10}
        assert result == [({"name": "Alice"}, ts), (None, None)]

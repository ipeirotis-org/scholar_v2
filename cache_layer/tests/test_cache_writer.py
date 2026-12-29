"""Tests for CacheWriter."""

from unittest import mock

from cache_layer.cache_writer import CacheWriter


def _make_writer():
    mock_db = mock.MagicMock()
    return CacheWriter(client=mock_db), mock_db


class TestWrite:
    def test_writes_with_timestamp(self):
        writer, db = _make_writer()
        result = writer.write("v3_author_stats", "abc123", {"name": "Test"})
        assert result is True
        db.collection.assert_called_once_with("v3_author_stats")
        db.collection().document.assert_called_once_with("abc123")
        call_args = db.collection().document().set.call_args[0][0]
        assert call_args["data"] == {"name": "Test"}
        assert "timestamp" in call_args

    def test_empty_doc_id_returns_false(self):
        writer, db = _make_writer()
        assert writer.write("col", "", {"data": 1}) is False
        assert writer.write("col", "  ", {"data": 1}) is False
        db.collection.assert_not_called()

    def test_firestore_error_returns_false(self):
        writer, db = _make_writer()
        db.collection().document().set.side_effect = Exception("Firestore down")
        result = writer.write("col", "doc", {"data": 1})
        assert result is False


class TestDelete:
    def test_deletes_one_entry(self):
        writer, db = _make_writer()
        assert writer.delete("v3_author_pub_stats", "abc123") is True
        db.collection.assert_called_once_with("v3_author_pub_stats")
        db.collection().document.assert_called_once_with("abc123")
        db.collection().document().delete.assert_called_once_with()

    def test_empty_doc_id_returns_false(self):
        writer, db = _make_writer()
        assert writer.delete("col", " ") is False
        db.collection.assert_not_called()

    def test_firestore_error_returns_false(self):
        writer, db = _make_writer()
        db.collection().document().delete.side_effect = Exception("Firestore down")
        assert writer.delete("col", "doc") is False


class TestWriteBatch:
    def test_empty_writes(self):
        writer, _ = _make_writer()
        assert writer.write_batch([]) == 0

    def test_batch_writes(self):
        writer, db = _make_writer()
        writes = [
            ("col1", "doc1", {"a": 1}),
            ("col2", "doc2", {"b": 2}),
            ("col3", "doc3", {"c": 3}),
        ]
        result = writer.write_batch(writes)
        assert result == 3
        db.batch().commit.assert_called_once()

    def test_skips_empty_doc_ids(self):
        writer, db = _make_writer()
        writes = [
            ("col1", "", {"a": 1}),
            ("col2", "doc2", {"b": 2}),
        ]
        result = writer.write_batch(writes)
        assert result == 1

    def test_batch_commits_at_500(self):
        writer, db = _make_writer()
        writes = [("col", f"doc{i}", {"i": i}) for i in range(501)]
        result = writer.write_batch(writes)
        assert result == 501
        # Should commit twice: once at 500, once for the final 1
        assert db.batch().commit.call_count == 2

    def test_batch_commit_failure_returns_zero_for_failed_batch(self):
        """When batch.commit() fails, those items should NOT be counted."""
        writer, db = _make_writer()
        db.batch().commit.side_effect = Exception("Firestore down")
        writes = [("col", f"doc{i}", {"i": i}) for i in range(3)]
        result = writer.write_batch(writes)
        assert result == 0

    def test_batch_partial_commit_failure(self):
        """When the first 500 succeed but the final batch fails, count only 500."""
        writer, db = _make_writer()
        # First commit succeeds, second fails
        db.batch().commit.side_effect = [None, Exception("Firestore down")]
        writes = [("col", f"doc{i}", {"i": i}) for i in range(501)]
        result = writer.write_batch(writes)
        assert result == 500

    def test_batch_first_fails_second_succeeds(self):
        """When the first 500 fail but remaining items succeed, count only the remainder."""
        writer, db = _make_writer()
        db.batch().commit.side_effect = [Exception("Firestore down"), None]
        writes = [("col", f"doc{i}", {"i": i}) for i in range(501)]
        result = writer.write_batch(writes)
        assert result == 1


class TestDeleteCollection:
    def test_uses_empty_select_projection_and_deletes_batches(self):
        writer, db = _make_writer()
        doc = mock.MagicMock()
        stream = db.collection.return_value.select.return_value.limit.return_value.stream
        stream.side_effect = [[doc, doc], []]
        deleted = writer.delete_collection("v3_author_stats")
        assert deleted == 2
        db.collection.return_value.select.assert_called_with([])

    def test_propagates_errors_to_caller(self):
        import pytest
        writer, db = _make_writer()
        db.collection.return_value.select.return_value.limit.return_value.stream.side_effect = RuntimeError("boom")
        with pytest.raises(RuntimeError, match="boom"):
            writer.delete_collection("v3_author_stats")

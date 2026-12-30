"""Tests for frontend queue_client module."""

from unittest import mock

from frontend.config import Config
from frontend.queue_client import enqueue_cache_populate, get_queues_status


class TestEnqueueCachePopulate:
    @mock.patch.object(Config, "CACHE_LAYER_URL", "")
    def test_skips_when_no_url(self):
        result = enqueue_cache_populate("populate_author_profile", {"scholar_id": "abc"})
        assert result is False

    @mock.patch("frontend.queue_client._get_client")
    @mock.patch.object(Config, "CACHE_LAYER_URL", "https://cache.example.com")
    def test_enqueues_task(self, mock_get_client):
        mock_client = mock.MagicMock()
        mock_get_client.return_value = mock_client

        result = enqueue_cache_populate(
            "populate_author_profile", {"scholar_id": "abc123"},
        )

        assert result is True
        mock_client.create_task.assert_called_once()

    @mock.patch("frontend.queue_client._get_client")
    @mock.patch.object(Config, "CACHE_LAYER_URL", "https://cache.example.com")
    def test_handles_failure(self, mock_get_client):
        mock_client = mock.MagicMock()
        mock_client.create_task.side_effect = Exception("Network error")
        mock_get_client.return_value = mock_client

        result = enqueue_cache_populate(
            "populate_author_profile", {"scholar_id": "abc123"},
        )
        assert result is False


class TestGetQueuesStatus:
    @mock.patch("frontend.queue_client._get_client")
    def test_returns_queue_state_rate_limits_and_task_count(self, mock_get_client):
        mock_client = mock.MagicMock()
        queue_obj = mock.MagicMock()
        queue_obj.state.name = "RUNNING"
        queue_obj.rate_limits.max_dispatches_per_second = 10.0
        queue_obj.rate_limits.max_concurrent_dispatches = 5
        mock_client.get_queue.return_value = queue_obj

        page = mock.MagicMock()
        page.tasks = [object()] * 100
        page.next_page_token = "tok"
        mock_client.list_tasks.return_value.pages = [page]
        mock_get_client.return_value = mock_client

        res = get_queues_status(["cache-priority"])
        assert res["cache-priority"] == {
            "state": "RUNNING",
            "task_count": 100,
            "task_count_more": True,
            "rate_limits": {
                "max_dispatches_per_second": 10.0,
                "max_concurrent_dispatches": 5,
            },
        }

    @mock.patch("frontend.queue_client._get_client")
    def test_degrades_cleanly_on_error(self, mock_get_client):
        mock_client = mock.MagicMock()
        mock_client.get_queue.side_effect = RuntimeError("permission denied")
        mock_get_client.return_value = mock_client

        res = get_queues_status(["cache-priority"])
        assert res["cache-priority"]["state"] == "ERROR"
        assert res["cache-priority"]["error"] == "RuntimeError"

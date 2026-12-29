"""Thin client to enqueue tasks to Cloud Tasks queues.

Enqueues cache population tasks to the cache-priority queue
when the frontend encounters a cache miss.
"""

import json
import logging
import threading

from google.cloud import tasks_v2

from frontend.config import Config

logger = logging.getLogger(__name__)

_client = None
_client_lock = threading.Lock()


def _get_client():
    global _client
    if _client is None:
        with _client_lock:
            if _client is None:
                _client = tasks_v2.CloudTasksClient()
    return _client


def _queue_path(queue_name=None):
    queue_name = queue_name or Config.QUEUE_NAME_CACHE_PRIORITY
    return (
        f"projects/{Config.PROJECT_ID}"
        f"/locations/{Config.QUEUE_LOCATION}"
        f"/queues/{queue_name}"
    )


def enqueue_cache_populate(request_type, payload):
    """Enqueue a cache population task to the priority queue.

    Args:
        request_type: e.g. "populate_author_profile", "populate_publication_detail"
        payload: dict with task-specific fields (scholar_id, author_pub_id, etc.)

    Returns True if enqueued, False on failure.
    """
    cache_layer_url = Config.CACHE_LAYER_URL
    if not cache_layer_url:
        logger.warning("CACHE_LAYER_URL not configured, cannot enqueue cache task")
        return False

    target_url = f"{cache_layer_url.rstrip('/')}/tasks/priority"

    task_body = {"type": request_type}
    task_body.update(payload)

    task = {
        "http_request": {
            "http_method": tasks_v2.HttpMethod.POST,
            "url": target_url,
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps(task_body).encode(),
            "oidc_token": {
                "service_account_email": Config.CLOUD_TASKS_SA_EMAIL,
                "audience": cache_layer_url.rstrip("/"),
            },
        },
    }

    try:
        _get_client().create_task(parent=_queue_path(), task=task)
        logger.info("Enqueued cache task: %s %s", request_type, payload)
        return True
    except Exception:
        logger.exception("Failed to enqueue cache task: %s", request_type)
        return False

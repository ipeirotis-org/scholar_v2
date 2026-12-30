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


def get_queues_status(queue_names=None, timeout=3.0):
    """Fetch Cloud Tasks queue state, rate limits, and bounded task counts.

    Returns a dict keyed by queue name; failures for any queue degrade cleanly
    to an ERROR entry so /health-dashboard never crashes.
    """
    names = list(queue_names or [Config.QUEUE_NAME_CACHE_PRIORITY, Config.QUEUE_NAME_CACHE_BATCH])
    if not names:
        return {}
    try:
        client = _get_client()
    except Exception as exc:
        logger.warning("Cloud Tasks client unavailable for health dashboard: %s", exc)
        return {name: {"state": "ERROR", "error": "Cloud Tasks client unavailable"} for name in names}

    status = {}
    for name in names:
        path = _queue_path(name)
        try:
            queue = client.get_queue(name=path, timeout=timeout)
            state_obj = getattr(queue, "state", None)
            state_name = getattr(state_obj, "name", None)
            if isinstance(state_name, str):
                state = state_name
            elif isinstance(state_obj, str):
                state = state_obj
            else:
                state = "UNKNOWN"
            rl = getattr(queue, "rate_limits", None)
            rate_limits = None
            if rl is not None:
                dps = getattr(rl, "max_dispatches_per_second", None)
                conc = getattr(rl, "max_concurrent_dispatches", None)
                if isinstance(dps, (int, float)) or isinstance(conc, (int, float)):
                    rate_limits = {
                        "max_dispatches_per_second": dps if isinstance(dps, (int, float)) else None,
                        "max_concurrent_dispatches": conc if isinstance(conc, (int, float)) else None,
                    }
            task_count = None
            task_count_more = False
            try:
                pager = client.list_tasks(
                    request={"parent": path, "page_size": 100},
                    timeout=timeout,
                )
                first_page = next(iter(pager.pages), None)
                if first_page is not None:
                    task_count = len(getattr(first_page, "tasks", []) or [])
                    task_count_more = bool(getattr(first_page, "next_page_token", ""))
                else:
                    task_count = 0
            except Exception as exc:
                logger.debug("Could not count tasks in queue %s: %s", name, exc)
            status[name] = {
                "state": state,
                "task_count": task_count,
                "task_count_more": task_count_more,
                "rate_limits": rate_limits,
            }
        except Exception as exc:
            logger.warning("Could not inspect queue %s: %s", name, exc)
            status[name] = {"state": "ERROR", "error": type(exc).__name__}
    return status

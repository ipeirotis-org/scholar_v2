"""Crawl a full Google Scholar profile (all publication pages) via SerpApi."""

import logging
from dataclasses import dataclass, field

from gs_crawler import serpapi_client
from gs_crawler.config import Config

logger = logging.getLogger(__name__)


@dataclass
class CrawlResult:
    scholar_id: str
    pages: list = field(default_factory=list)
    searches: int = 0
    error: str = None
    # True when retrying cannot help (no such profile); starts the failure cooldown.
    permanent: bool = False

    @property
    def ok(self):
        return self.error is None and bool(self.pages)


def crawl_author(scholar_id, max_searches=None):
    """Fetch every profile page for `scholar_id`, 100 articles per search.

    Stops when a page has fewer than 100 articles. A profile is only returned
    as ok if every page succeeded: a partial publication list would bias the
    author's percentiles, so it is reported as an error instead.
    """
    limit = (
        Config.MAX_PAGES_PER_AUTHOR
        if max_searches is None
        else min(Config.MAX_PAGES_PER_AUTHOR, max(0, max_searches))
    )
    result = CrawlResult(scholar_id)
    start = 0
    while True:
        if result.searches >= limit:
            result.error = f"search limit {limit} reached at start={start}"
            break
        try:
            page = serpapi_client.fetch_author_page(scholar_id, start)
        except serpapi_client.SerpApiError as exc:
            # Count every attempt against this run's budget so retried failures
            # cannot exceed the configured search cap.
            result.searches += getattr(exc, "attempts", 1)
            result.error = str(exc)
            result.permanent = not exc.transient
            break
        result.searches += 1
        articles = page.get("articles") or []
        if start > 0 and not articles:
            break  # past the end of the list
        result.pages.append(page)
        if len(articles) < Config.PAGE_SIZE:
            break
        start += Config.PAGE_SIZE
    if result.error:
        logger.warning("Crawl of %s incomplete after %d searches: %s", scholar_id, result.searches, result.error)
    return result

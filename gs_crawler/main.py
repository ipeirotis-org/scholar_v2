"""Cloud Run Job entry point for the Google Scholar profile crawler.

Modes (CRAWL_MODE):
  - refresh: crawl queued on-demand authors, then the stalest profiles, within
    MAX_SEARCHES_PER_RUN and never dipping below SERPAPI_SEARCH_RESERVE.
  - authors: crawl the comma-separated GS_AUTHOR_IDS now (may use the reserve).
  - percentiles: rebuild gs_statistics distribution tables (percentile breakpoints)
    and drop the cached author profiles, which carry the old percentiles.
  - materialize: the same, then the app's author search index, featured authors and
    the public CSV export.
  - deploy: create/replace all gs_statistics views and tables.
  - wikidata: reload gs_data.wikidata_authors (GS IDs from Wikidata, for name search
    and ingestion priority) and the honor rosters (gs_data.wikidata_honor_holders: everyone
    who holds a registry honor; gs_data.wikidata_honors: those with a GS ID, crawled first),
    then the app's author search index and featured authors, and last the discovery report
    (gs_data.honor_candidates: honors the registry does not track yet).
  - honors: reload only the honor rosters.
  - honor_discovery: rebuild only the discovery report.
  - featured: rebuild only the homepage's featured and recent authors.
  - dataset_stats: rebuild only the public GS dataset statistics for /data.
  - export: rewrite only the public CSV of author-level statistics (/data download).
  - invalidate_legacy_pip: evict cached GS author profiles that predate pip_score.

Profiles only: publication lists and per-paper totals, no per-paper citation
histograms (see docs/google-scholar-data-sources.md).
"""

import logging
import os
import sys
import time
from datetime import datetime, timezone

from gs_crawler import (
    cache_invalidate,
    dataset_stats,
    export,
    featured,
    honor_discovery,
    honors,
    materialize,
    scheduler,
    serpapi_client,
    wikidata,
    writer,
)
from gs_crawler.config import Config
from gs_crawler.crawler import crawl_author
from gs_crawler.parser import parse_author

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(name)s %(levelname)s %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)


def searches_left():
    return int(serpapi_client.get_account().get("total_searches_left") or 0)


def archive_raw_pages(scholar_id, fetched_at, pages, attempts=3):
    """Keep the raw SerpApi pages in GCS. They are only needed for reprocessing, so after a
    few tries a failed upload is logged and the run goes on: the profile is still stored."""
    for attempt in range(attempts):
        try:
            writer.write_raw_pages(scholar_id, fetched_at, pages)
            return True
        except Exception:
            if attempt + 1 < attempts:
                time.sleep(2 ** attempt)
            else:
                logger.exception("Raw pages of %s (%s) not archived", scholar_id, fetched_at)
    return False


def crawl_and_store(author_ids, budget, new_ids=(), new_budget=None):
    """Crawl authors in order until `budget` searches are used. Returns a summary dict.

    Authors in `new_ids` (never crawled, from Wikidata or co-author lists) share
    `new_budget` searches: no new author is started once `new_budget` has been
    reached, but a profile already started may finish within the run's remaining
    total `budget` (up to MAX_PAGES_PER_AUTHOR) instead of aborting mid-profile
    and discarding paid searches. Any profile that exceeds MAX_PAGES_PER_AUTHOR
    is recorded as a failure and waits out the cooldown rather than being retried
    (and paid for) every run.

    No profile is started after RUN_TIME_LIMIT_SECONDS, so the run ends before the
    job's task timeout. Snapshots are loaded every STORE_EVERY_AUTHORS profiles and
    when the run ends, also if it ends in an error: every profile fetched is paid for.
    Each chunk is sent to BigQuery once (see store).
    A profile whose pages cannot be parsed is recorded as a failure and waits out the
    cooldown; raised, it would stop every later run at the same profile.
    """
    deadline = time.monotonic() + Config.RUN_TIME_LIMIT_SECONDS
    new_ids = set(new_ids)
    author_rows, pub_rows, crawled_ids, gone_ids, failures = [], [], [], [], []
    summary = {"crawled": 0, "failed": 0, "searches": 0, "skipped": 0, "new_searches": 0}

    def failure(scholar_id, error):
        return {"scholar_id": scholar_id, "error": (error or "")[:500],
                "failed_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}

    def store(also_invalidate=()):
        """Load the profiles crawled since the last call, then mark their cached pages stale.

        The buffers are emptied before the load, so a load that fails is never sent again:
        load_snapshots is two appends (publications, then authors), and repeating it after the
        first one succeeded would leave every publication of the chunk in BigQuery twice,
        which publications_latest would count twice. A failed load ends the run and costs
        at most this chunk; publications without their author snapshot are never read.
        """
        nonlocal author_rows, pub_rows, crawled_ids
        authors, pubs, ids = author_rows, pub_rows, crawled_ids
        author_rows, pub_rows, crawled_ids = [], [], []
        writer.load_snapshots(authors, pubs)
        # Only after the snapshots are in BigQuery, so a repopulation sees the new data.
        cache_invalidate.invalidate_authors(ids)
        # A profile gone from Google Scholar must not be shown from its stored copy.
        if also_invalidate:
            cache_invalidate.invalidate_authors(list(also_invalidate), purge=True)

    try:
        for scholar_id in author_ids:
            is_new = scholar_id in new_ids
            if is_new and new_budget is not None and summary["new_searches"] >= new_budget:
                summary["skipped"] += 1
                continue
            cap = budget - summary["searches"]
            if cap <= 0 or time.monotonic() >= deadline:
                summary["skipped"] += 1
                continue
            result = crawl_author(scholar_id, max_searches=cap)
            summary["searches"] += result.searches
            if is_new:
                summary["new_searches"] += result.searches
            if not result.ok:
                summary["failed"] += 1
                hit_page_cap = (
                    (result.error or "").startswith("search limit")
                    and cap >= Config.MAX_PAGES_PER_AUTHOR
                )
                if result.permanent and serpapi_client.is_missing_profile(result.error):
                    gone_ids.append(scholar_id)
                if result.permanent or hit_page_cap:
                    failures.append(failure(scholar_id, result.error))
                continue
            fetched_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
            try:
                author_row, pubs = parse_author(result.pages, scholar_id, fetched_at)
            except Exception as exc:
                logger.exception("Pages of %s could not be parsed", scholar_id)
                summary["failed"] += 1
                failures.append(failure(scholar_id, f"parse error: {type(exc).__name__}: {exc}"))
                continue
            archive_raw_pages(scholar_id, fetched_at, result.pages)
            author_rows.append(author_row)
            pub_rows.extend(pubs)
            crawled_ids.append(scholar_id)
            summary["crawled"] += 1
            if len(author_rows) >= Config.STORE_EVERY_AUTHORS:
                store()
    finally:
        try:
            writer.record_failures(failures)
        except Exception:
            logger.exception("Could not record %d crawl failures", len(failures))
        # Profiles found gone are now in gs_data.retired_profiles (the failures above); clearing
        # their cache makes the next visit show the "no longer on Google Scholar" page
        # instead of the last cached metrics.
        store(also_invalidate=gone_ids)
    return summary


def refresh_search_index():
    """Rebuild the frontend's author name index (Firestore) so newly crawled and
    Wikidata authors become searchable. Needs DATA_SOURCE=gs; failures are logged."""
    from author_search.config import Config as SearchConfig
    if not SearchConfig.IS_GS:
        logger.info("DATA_SOURCE is not gs; leaving the search index alone")
        return 0
    from author_search.search_service import refresh_author_index
    try:
        count = refresh_author_index()
    except Exception:
        logger.exception("Search index rebuild failed")
        return 0
    logger.info("Search index rebuilt: %d authors", count)
    return count


def refresh_featured():
    """Rebuild the homepage's featured authors and refresh recent-author scores; failures are logged."""
    count = 0
    try:
        count = featured.run()
    except Exception:
        logger.exception("Featured authors rebuild failed")
    try:
        featured.refresh_recent()
    except Exception:
        logger.exception("Recent authors score refresh failed")
    return count


def refresh_honors():
    """Reload the Wikidata honor rosters (crawl order and the coverage ledger) within the monthly
    run: one QLever query, without the ten-minute fallback that CRAWL_MODE=honors has. Failures are
    logged (the tables then keep their previous contents)."""
    try:
        return honors.run(fallback=False)
    except Exception:
        logger.exception("Wikidata honors reload failed")
        return 0


def refresh_honor_discovery():
    """Look for honors the registry does not track (the discovery report) at the end of the monthly run,
    with the rosters reloaded. Failures are logged: gs_data.honor_candidates then keeps last month's list."""
    try:
        return honor_discovery.run()["summary"]["candidates"]
    except Exception:
        logger.exception("Honor discovery failed")
        return 0


def refresh_export():
    """Rewrite the public CSV of author-level statistics; failures are logged."""
    try:
        return export.run()
    except Exception:
        logger.exception("Public CSV export failed")
        return 0


def refresh_dataset_stats():
    """Rebuild the public GS dataset statistics summary for /data; failures are logged."""
    try:
        return dataset_stats.run()
    except Exception:
        logger.exception("Dataset stats rebuild failed")
        return 0


def rebuild_percentiles():
    """Rebuild the distribution tables, then mark stale the cached profiles that hold the old percentiles."""
    logger.info("Rebuilt: %s", materialize.run(kinds=("table",)))
    cache_invalidate.invalidate_all_gs()


def run_refresh():
    left = searches_left()
    budget = min(Config.MAX_SEARCHES_PER_RUN, left - Config.SEARCH_RESERVE)
    logger.info("SerpApi searches left: %d; refresh budget: %d", left, budget)
    batch = scheduler.select_batch(budget)
    return crawl_and_store([sid for sid, _, _ in batch], budget,
                           new_ids=[sid for sid, _, is_new in batch if is_new],
                           new_budget=scheduler.new_author_budget(budget))


def run_authors(author_ids):
    left = searches_left()
    budget = min(left, Config.MAX_PAGES_PER_AUTHOR * len(author_ids))
    logger.info("On-demand crawl of %d authors; budget %d (searches left %d)", len(author_ids), budget, left)
    return crawl_and_store(author_ids, budget)


def main():
    mode = os.environ.get("CRAWL_MODE", "refresh")
    if mode == "refresh":
        summary = run_refresh()
    elif mode == "authors":
        ids = [s.strip() for s in os.environ.get("GS_AUTHOR_IDS", "").split(",") if s.strip()]
        if not ids:
            raise SystemExit("CRAWL_MODE=authors requires GS_AUTHOR_IDS")
        summary = run_authors(ids)
    elif mode == "percentiles":
        rebuild_percentiles()
        # The homepage lists carry scores too: rebuilt with the percentiles, so they match
        # what a profile shows (2026-12-17: a weekly list next to a daily rebuild showed one
        # author with two scores on the homepage).
        refresh_featured()
        refresh_dataset_stats()
        return
    elif mode == "materialize":
        rebuild_percentiles()
        refresh_search_index()
        refresh_featured()
        refresh_dataset_stats()
        refresh_export()
        return
    elif mode == "deploy":
        logger.info("Deployed: %s", materialize.run(kinds=("view", "table")))
        return
    elif mode == "wikidata":
        logger.info("Wikidata GS IDs loaded: %d", wikidata.run())
        refresh_honors()
        refresh_search_index()
        refresh_featured()
        refresh_dataset_stats()
        # Last: it may wait minutes on QLever's query budget, and nothing on the site depends on it.
        refresh_honor_discovery()
        return
    elif mode == "honors":
        logger.info("Wikidata honor holders loaded: %d", honors.run())
        return
    elif mode == "honor_discovery":
        logger.info("Honor candidates: %d", honor_discovery.run()["summary"]["candidates"])
        return
    elif mode == "featured":
        count = featured.run()
        try:
            featured.refresh_recent()
        except Exception:
            logger.exception("Recent authors score refresh failed")
        if not count:
            sys.exit(1)
        return
    elif mode == "dataset_stats":
        if not dataset_stats.run():
            sys.exit(1)
        return
    elif mode == "export":
        logger.info("Public CSV export: %d authors", export.run())
        return
    elif mode == "invalidate_legacy_pip":
        logger.info("Invalidated pre-PiP GS profiles: %d", cache_invalidate.invalidate_missing_pip())
        return
    else:
        raise SystemExit(f"Unknown CRAWL_MODE: {mode}")
    logger.info("Crawl summary: %s", summary)
    if summary["failed"] and not summary["crawled"]:
        sys.exit(1)


if __name__ == "__main__":
    main()

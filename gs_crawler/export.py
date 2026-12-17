"""The public CSV of author-level statistics (the download on the app's /data page).

One row per profiled Google Scholar author, from the same two gs_statistics
views the app serves: the profile's metrics and their percentiles
(`ranked_author_current`) and the PiP and PiP-AUC scores
(`ranked_author_pip_scores_current`).

The file is rewritten in place (`gs://scholar_data_share/all_authors_stats.csv`);
the copy it replaces is kept under `archive/`, named by the day it was written.
Run after the weekly percentile rebuild (materialize mode), so a row agrees with
the author's profile page, or on its own with CRAWL_MODE=export.

History: the file was a one-off until 2026-12-17 (written 2026-03-14 by the old
app, rebuilt by hand on 2026-11-05). The three `*5y_percentile` columns it had
are gone: the GS views fill them with a constant 0.0 (no five-year distribution).
"""

import csv
import io
import logging
from datetime import timezone

from google.cloud import bigquery, storage

from gs_crawler.config import Config

logger = logging.getLogger(__name__)

# Column order of the file. The first 21 are the columns of the earlier exports,
# in their order, so files of different dates line up.
AUTHOR_COLUMNS = [
    "scholar_id", "name", "affiliation", "email_domain",
    "hindex", "hindex5y", "citedby", "citedby5y", "i10index", "i10index5y",
    "total_publications", "total_publications_with_citations",
    "year_of_first_pub", "last_updated",
    "hindex_percentile", "citedby_percentile", "i10index_percentile",
    "total_publications_percentile", "total_publications_with_citations_percentile",
]
SCORE_COLUMNS = ["pip_auc_score", "pip_auc_score_percentile", "pip_score", "pip_score_percentile"]
COLUMNS = AUTHOR_COLUMNS + SCORE_COLUMNS


def export_query():
    authors = Config.stats_table_ref("ranked_author_current")
    pip = Config.stats_table_ref("ranked_author_pip_scores_current")
    select = ",\n          ".join([f"a.{c}" for c in AUTHOR_COLUMNS] + [f"p.{c}" for c in SCORE_COLUMNS])
    return f"""
        SELECT
          {select}
        FROM {authors} a
        LEFT JOIN {pip} p USING (scholar_id)
        ORDER BY a.scholar_id
    """


def _cell(value):
    if value is None:
        return ""
    if hasattr(value, "strftime"):  # last_updated, in UTC
        if value.tzinfo is not None:
            value = value.astimezone(timezone.utc)
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, str):
        # One author per line: a line break inside a name or affiliation becomes a space.
        return " ".join(value.split())
    return value


def build_csv(rows):
    """The file's bytes: UTF-8, a header row, one line per author."""
    out = io.StringIO(newline="")
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(COLUMNS)
    for row in rows:
        writer.writerow([_cell(row[c]) for c in COLUMNS])
    return out.getvalue().encode("utf-8")


def archive_name(blob):
    """Where the copy being replaced goes: archive/all_authors_stats.<day it was written>.csv."""
    stem, _, ext = Config.EXPORT_BLOB.rpartition(".")
    return f"{Config.EXPORT_ARCHIVE_PREFIX}{stem}.{blob.updated.astimezone(timezone.utc):%Y-%m-%d}.{ext}"


def run(bq=None, gcs=None):
    """Rewrite the public file. Returns the number of authors written.

    A result with fewer than EXPORT_MIN_ROWS authors is not written (a view
    read while its tables are being rebuilt): the public file stays as it is.
    """
    bq = bq or bigquery.Client(project=Config.PROJECT_ID)
    rows = list(bq.query(export_query()).result())
    if len(rows) < Config.EXPORT_MIN_ROWS:
        raise RuntimeError(
            f"Export has {len(rows)} authors, fewer than EXPORT_MIN_ROWS={Config.EXPORT_MIN_ROWS}; file not written")
    data = build_csv(rows)

    gcs = gcs or storage.Client(project=Config.PROJECT_ID)
    bucket = gcs.bucket(Config.BUCKET_NAME)
    current = bucket.get_blob(Config.EXPORT_BLOB)
    if current is not None:
        kept = archive_name(current)
        # A second run on the same day keeps the first archived copy of that day.
        if bucket.get_blob(kept) is None:
            bucket.copy_blob(current, bucket, kept)
            logger.info("Previous export kept as gs://%s/%s", Config.BUCKET_NAME, kept)

    blob = bucket.blob(Config.EXPORT_BLOB)
    blob.metadata = {"rows": str(len(rows)), "columns": str(len(COLUMNS))}
    blob.upload_from_string(data, content_type="text/csv; charset=utf-8")
    logger.info("Export written: gs://%s/%s, %d authors, %d columns, %d bytes",
                Config.BUCKET_NAME, Config.EXPORT_BLOB, len(rows), len(COLUMNS), len(data))
    return len(rows)

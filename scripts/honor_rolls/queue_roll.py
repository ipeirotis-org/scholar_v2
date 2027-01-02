#!/usr/bin/env python3
"""Load a resolved honor roll into `gs_data.honor_rolls` and queue its unprofiled people for crawling.

Input: a `*_resolved.csv` (honor, name, year, deceased, affiliation, scholar_id, match_source, review, note,
source_url). Rows without a scholar_id are loaded too: they are the names still to be looked up. A roll in
which one Scholar ID stands under two different people is refused.

Queued: people with a scholar_id who are not marked deceased (by the society or on Wikidata), have no profile
in `gs_data.authors_latest`, were not retired (profile gone from Google Scholar), and are not already waiting
in `gs_data.refresh_queue`. The daily refresh run crawls queued authors before anything else, with the whole
run's budget, so a roll of N people holds back regular refreshes for about N x 3 / MAX_SEARCHES_PER_RUN days.

Usage:
  python3 scripts/honor_rolls/queue_roll.py data/informs_fellows_resolved.csv            # dry run: counts only
  python3 scripts/honor_rolls/queue_roll.py data/informs_fellows_resolved.csv --apply    # load and queue
"""
import argparse
import csv
import json
import os
import re
import subprocess
import tempfile
from datetime import datetime, timezone

from match_roll import shared_ids

PROJECT = "scholar-version2"
ROLLS = f"{PROJECT}.gs_data.honor_rolls"
QUEUE = f"{PROJECT}.gs_data.refresh_queue"
# Column order of gs_data.honor_rolls (bigquery/gs_data/01_tables.sql): the load uses the table's schema.
COLUMNS = ["honor", "name", "year", "deceased", "affiliation", "scholar_id", "match_source", "review", "note",
           "source_url", "loaded_at"]
GS_ID = re.compile(r"^[A-Za-z0-9_-]{12}$")
# Every honor the project tracks (gs_crawler/honors_registry.py). The coverage ledger reads an honor's
# counts from gs_data.honor_rolls only when its registry row says `roster` = `society`.
REGISTRY = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "gs_crawler", "honors_registry.csv")


def registered_roster(honor, registry=REGISTRY):
    """The registry's roster for this honor ('society' or 'wikidata'), or None if it is not registered."""
    with open(registry, encoding="utf-8", newline="") as f:
        return next((row["roster"] for row in csv.DictReader(f) if row["honor"] == honor), None)


def bq(*args, stdin=None):
    # A placeholder token in the environment would override the activated service account.
    env = {k: v for k, v in os.environ.items() if k != "CLOUDSDK_AUTH_ACCESS_TOKEN"}
    done = subprocess.run(["bq", f"--project_id={PROJECT}", *args], input=stdin, capture_output=True, text=True,
                          env=env)
    if done.returncode:
        raise SystemExit(f"bq {args[0]} failed:\n{done.stdout}\n{done.stderr}")
    return done.stdout


def query(sql):
    out = bq("query", "--use_legacy_sql=false", "--format=json", "--max_rows=100000", stdin=sql)
    start = out.find("[")
    return json.loads(out[start:]) if start >= 0 else []


def read_roll(path):
    with open(path, encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    honors = {r["honor"] for r in rows}
    if len(honors) != 1 or not re.fullmatch(r"[a-z0-9_]+", next(iter(honors))):
        raise SystemExit(f"{path}: expected one honor slug (lowercase, digits, underscores), found {sorted(honors)}")
    for r in rows:
        if r["scholar_id"] and not GS_ID.match(r["scholar_id"]):
            raise SystemExit(f"{path}: {r['name']}: '{r['scholar_id']}' is not a Google Scholar ID")
        r["deceased"] = "true" if r["deceased"] in ("1", "true", "True") else "false"
    shared = shared_ids(rows)
    if shared:
        raise SystemExit(f"{path}: one Scholar ID under two different people, so one of them is wrong: "
                         + "; ".join(f"{scholar_id}: {', '.join(names)}" for scholar_id, names in shared)
                         + ". Clear the wrong one (or, for one person under two names, add the short form "
                           "to SHORT_FORMS in match_roll.py).")
    honor = next(iter(honors))
    if registered_roster(honor) != "society":
        raise SystemExit(f"{path}: '{honor}' has no row with roster 'society' in gs_crawler/honors_registry.csv. "
                         "Add it there first (name, kind, field, source_url), so the coverage ledger counts this roll.")
    return honor, rows


def eligible_sql(honor, count_only):
    select = "COUNT(*) AS n" if count_only else f"scholar_id, CURRENT_TIMESTAMP(), '{honor}s'"
    return f"""
        SELECT {select} FROM (
          SELECT DISTINCT scholar_id FROM `{ROLLS}`
          WHERE honor = '{honor}' AND NULLIF(scholar_id, '') IS NOT NULL AND deceased IS NOT TRUE
            AND scholar_id NOT IN (SELECT scholar_id FROM `{PROJECT}.gs_data.authors_latest`)
            AND scholar_id NOT IN (SELECT scholar_id FROM `{PROJECT}.gs_data.retired_profiles`)
            AND scholar_id NOT IN (SELECT scholar_id FROM `{PROJECT}.gs_data.wikidata_authors` WHERE died IS TRUE)
            AND scholar_id NOT IN (
              -- still waiting in the queue (same test as gs_crawler/scheduler.py)
              SELECT q.scholar_id FROM `{QUEUE}` q
              LEFT JOIN `{PROJECT}.gs_data.authors_latest` a USING (scholar_id)
              WHERE a.fetched_at IS NULL OR a.fetched_at < q.requested_at))"""


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("resolved", help="the roll's *_resolved.csv")
    parser.add_argument("--apply", action="store_true", help="write to BigQuery (default: report only)")
    args = parser.parse_args()
    honor, rows = read_roll(args.resolved)
    living = [r for r in rows if r["deceased"] == "false"]
    print(f"{honor}: {len(rows)} on the roll, {len(rows) - len(living)} deceased, "
          f"{sum(1 for r in living if r['scholar_id'])} living with a Scholar ID, "
          f"{sum(1 for r in living if not r['scholar_id'])} living still to be looked up")
    if not args.apply:
        ids = sorted({r["scholar_id"] for r in living if r["scholar_id"]})
        profiled = query(f"SELECT COUNT(*) AS n FROM `{PROJECT}.gs_data.authors_latest` "
                         f"WHERE scholar_id IN UNNEST({json.dumps(ids)})")[0]["n"] if ids else 0
        print(f"dry run: {profiled} already profiled, up to {len(ids) - int(profiled)} would be queued "
              f"(retired and already-queued IDs are left out on --apply)")
        return
    # Replace this honor's rows, then queue from the table so the queue and the roll cannot disagree.
    bq("query", "--use_legacy_sql=false", stdin=f"DELETE FROM `{ROLLS}` WHERE honor = '{honor}'")
    loaded_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    for r in rows:
        r["loaded_at"] = loaded_at
    with tempfile.NamedTemporaryFile("w", suffix=".csv", newline="", encoding="utf-8", delete=False) as f:
        writer = csv.DictWriter(f, fieldnames=COLUMNS, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    try:
        bq("load", "--source_format=CSV", "--skip_leading_rows=1", "--allow_quoted_newlines",
           ROLLS.replace(".", ":", 1), f.name)
    finally:
        os.unlink(f.name)
    to_queue = int(query(eligible_sql(honor, count_only=True))[0]["n"])
    if to_queue:
        bq("query", "--use_legacy_sql=false",
           stdin=f"INSERT INTO `{QUEUE}` (scholar_id, requested_at, source) {eligible_sql(honor, count_only=False)}")
    print(f"loaded {len(rows)} rows into {ROLLS}; queued {to_queue} authors (source '{honor}s'), "
          f"about {to_queue * 3} searches")


if __name__ == "__main__":
    main()

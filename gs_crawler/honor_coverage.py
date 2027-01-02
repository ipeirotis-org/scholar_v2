"""The honor coverage ledger: for each honor in the registry, how much of its roll is in the dataset.

Why it exists. Every percentile on the site compares an author with the profiled authors. Fellows and
academy members are brought in on purpose (honors.py, scripts/honor_rolls/), but a roll is only as good
as its missing part: the fellows nobody has tied to a Google Scholar profile are the senior ones (of the
living fellows on the society rolls elected before 1990, 15% had a Scholar ID on 2027-01-02, against 52%
of those elected in the 2020s), so a comparison with "the fellows in the data" flatters everyone. The
ledger counts the whole roll, so the missing part is a number instead of a blind spot.

Per honor (one row of the ledger):

  on_roll          people on the roster. The roster is the society's own roll (gs_data.honor_rolls) when
                   the registry says `society`, else everyone Wikidata records as holding the honor
                   (gs_data.wikidata_honor_holders)
  deceased         marked dead by the source or by Wikidata, or presumed dead: born PRESUMED_DEAD_AGE years
                   ago or more, or, with no birth year, honored PRESUMED_DEAD_YEARS years ago or more.
                   Rolls that do not mark deaths (gs_data.honor_rolls from some societies) overstate `living`
  living           on_roll - deceased: the people who could be in the dataset
  with_scholar_id  living people tied to a Google Scholar ID
  crawled          of those, in the dataset (gs_data.authors_latest)
  gone             of those, the profile no longer exists on Google Scholar (gs_data.retired_profiles)
  waiting          with_scholar_id - crawled - gone: known, not crawled yet
  no_scholar_id    living - with_scholar_id: nobody has looked, or they have no profile. A paid name
                   lookup will split this number (TASKS.md, "Honor holders")
  latest_year      the newest class on the roster; a roll whose newest class is old has stopped updating
  official_count   what the conferring body itself states (registry), with its scope and date
  roster_share     roster / official count (living against living, or everyone against everyone): how much
                   of the real roll the roster holds. Wikidata has a fraction of the largest fellowships
  denominator      the larger of `living` and a living official count: the people the honor really has
  coverage         crawled / denominator. The number to look at before comparing anyone with "the fellows"

The ledger is recomputed with the dataset statistics (daily), shown on /data, and appended to
gs_data.honor_coverage, so the catch-up crawl can be followed over time.
"""

import logging
from datetime import datetime, timezone

from google.cloud import bigquery

from gs_crawler import honors_registry
from gs_crawler.config import Config

logger = logging.getLogger(__name__)

PRESUMED_DEAD_AGE = 100    # born this many years ago or more, no death recorded
PRESUMED_DEAD_YEARS = 70   # no birth year: honored this many years ago or more
COUNTS = ("on_roll", "deceased", "living", "with_scholar_id", "crawled", "gone")

HISTORY_SCHEMA = [
    bigquery.SchemaField("computed_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("honor", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("roster", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("on_roll", "INTEGER", mode="REQUIRED"),
    bigquery.SchemaField("deceased", "INTEGER", mode="REQUIRED"),
    bigquery.SchemaField("living", "INTEGER", mode="REQUIRED"),
    bigquery.SchemaField("with_scholar_id", "INTEGER", mode="REQUIRED"),
    bigquery.SchemaField("crawled", "INTEGER", mode="REQUIRED"),
    bigquery.SchemaField("gone", "INTEGER", mode="REQUIRED"),
    bigquery.SchemaField("latest_year", "INTEGER"),
    bigquery.SchemaField("denominator", "INTEGER", mode="REQUIRED"),
    bigquery.SchemaField("coverage", "FLOAT"),
]


def rolls_query():
    """One row per honor and roster source ('wikidata' or 'society') with the ledger's counts."""
    holders = Config.bq_table_ref(Config.WIKIDATA_HONOR_HOLDERS_TABLE)
    rolls = Config.bq_table_ref(Config.HONOR_ROLLS_TABLE)
    wikidata = Config.bq_table_ref(Config.WIKIDATA_AUTHORS_TABLE)
    latest = Config.bq_table_ref(Config.AUTHORS_LATEST_VIEW)
    retired = Config.bq_table_ref("retired_profiles")
    this_year = "EXTRACT(YEAR FROM CURRENT_DATE())"
    return f"""
        WITH profiled AS (
          SELECT scholar_id FROM {latest}
        ),
        retired AS (
          SELECT DISTINCT scholar_id FROM {retired}
        ),
        wikidata_people AS (
          -- One row per person and honor: a person with two Scholar IDs has two rows in the table.
          SELECT h.honor, h.wikidata_id,
                 LOGICAL_OR(h.died) AS died, MIN(h.birth_year) AS birth_year, MIN(h.year) AS year,
                 LOGICAL_OR(h.scholar_id IS NOT NULL) AS has_id,
                 LOGICAL_OR(a.scholar_id IS NOT NULL) AS crawled,
                 LOGICAL_OR(r.scholar_id IS NOT NULL) AS gone
          FROM {holders} h
          LEFT JOIN profiled a ON a.scholar_id = h.scholar_id
          LEFT JOIN retired r ON r.scholar_id = h.scholar_id
          GROUP BY h.honor, h.wikidata_id
        ),
        wikidata_deaths AS (
          SELECT scholar_id FROM {wikidata} WHERE died IS TRUE GROUP BY scholar_id
        ),
        people AS (
          SELECT 'wikidata' AS roster, honor, year, has_id, crawled, gone,
                 NOT died
                 AND (birth_year IS NULL OR birth_year > {this_year} - {PRESUMED_DEAD_AGE})
                 AND (birth_year IS NOT NULL OR year IS NULL OR year > {this_year} - {PRESUMED_DEAD_YEARS})
                   AS living
          FROM wikidata_people
          UNION ALL
          SELECT 'society' AS roster, s.honor, s.year,
                 NULLIF(s.scholar_id, '') IS NOT NULL AS has_id,
                 a.scholar_id IS NOT NULL AS crawled,
                 r.scholar_id IS NOT NULL AS gone,
                 s.deceased IS NOT TRUE AND d.scholar_id IS NULL
                 AND (s.year IS NULL OR s.year > {this_year} - {PRESUMED_DEAD_YEARS}) AS living
          FROM {rolls} s
          LEFT JOIN profiled a ON a.scholar_id = s.scholar_id
          LEFT JOIN retired r ON r.scholar_id = s.scholar_id
          LEFT JOIN wikidata_deaths d ON d.scholar_id = s.scholar_id
        )
        SELECT roster, honor,
               COUNT(*) AS on_roll,
               COUNTIF(NOT living) AS deceased,
               COUNTIF(living) AS living,
               COUNTIF(living AND has_id) AS with_scholar_id,
               COUNTIF(living AND crawled) AS crawled,
               COUNTIF(living AND has_id AND NOT crawled AND gone) AS gone,
               MAX(year) AS latest_year
        FROM people
        GROUP BY roster, honor
    """


def fields_query():
    """Per field group: profiled authors, and how many of them hold any honor of the registry."""
    holders = Config.bq_table_ref(Config.WIKIDATA_HONOR_HOLDERS_TABLE)
    rolls = Config.bq_table_ref(Config.HONOR_ROLLS_TABLE)
    latest = Config.bq_table_ref(Config.AUTHORS_LATEST_VIEW)
    fields = Config.stats_table_ref("author_fields")
    return f"""
        WITH honored AS (
          SELECT scholar_id FROM {holders} WHERE scholar_id IS NOT NULL
          UNION DISTINCT
          SELECT scholar_id FROM {rolls} WHERE NULLIF(scholar_id, '') IS NOT NULL
        )
        SELECT COALESCE(f.field_group, 'Unclassified') AS field_group,
               COUNT(*) AS authors,
               COUNTIF(h.scholar_id IS NOT NULL) AS honor_holders,
               (SELECT COUNT(*) FROM honored) AS scholar_ids_known,
               (SELECT MAX(fetched_at) FROM {holders}) AS wikidata_fetched_at
        FROM {latest} a
        LEFT JOIN {fields} f USING (scholar_id)
        LEFT JOIN honored h USING (scholar_id)
        GROUP BY field_group
    """


def _share(part, whole):
    return round(part / whole, 4) if whole else None


def ledger_row(honor, counted, wikidata_counted=None):
    """One honor's ledger entry from its counts on the roster the registry names. `wikidata_counted`
    is what Wikidata lists for an honor whose roster is the society's roll (a cross-check)."""
    counts = {key: int((counted or {}).get(key) or 0) for key in COUNTS}
    living, crawled = counts["living"], counts["crawled"]
    official = honor.official_count
    roster_share = None
    denominator, denominator_source = living, "roster"
    if official and honor.official_scope == "living":
        roster_share = _share(living, official)
        if official > living:
            denominator, denominator_source = official, "official"
    elif official:
        roster_share = _share(counts["on_roll"], official)
    latest_year = (counted or {}).get("latest_year")
    return {
        "honor": honor.slug, "name": honor.name, "kind": honor.kind, "field": honor.field_label,
        "roster": honor.roster, "source_url": honor.source_url or None,
        **counts,
        "waiting": max(counts["with_scholar_id"] - crawled - counts["gone"], 0),
        "no_scholar_id": living - counts["with_scholar_id"],
        "latest_year": int(latest_year) if latest_year is not None else None,
        "wikidata_on_roll": int(wikidata_counted["on_roll"]) if wikidata_counted else None,
        "official_count": official, "official_scope": honor.official_scope or None,
        "official_as_of": honor.official_as_of or None, "official_source": honor.official_source or None,
        "roster_share": roster_share,
        "denominator": denominator, "denominator_source": denominator_source,
        "coverage": _share(crawled, denominator),
        "note": honor.note or None,
    }


def collect(client=None, registry=None):
    """The ledger: {"generated_at", "summary", "rolls": [one per registry honor], "fields": [...]}."""
    client = client or bigquery.Client(project=Config.PROJECT_ID)
    registry = registry if registry is not None else honors_registry.load()
    counted = {(row["roster"], row["honor"]): dict(row.items()) for row in client.query(rolls_query()).result()}
    rolls = []
    for honor in registry:
        wikidata_counted = counted.get(("wikidata", honor.slug)) if honor.roster == "society" else None
        rolls.append(ledger_row(honor, counted.get((honor.roster, honor.slug)), wikidata_counted))
    rolls.sort(key=lambda r: (-r["denominator"], r["name"]))

    field_honors = {group: sum(1 for honor in registry if group in honor.fields)
                    for group in honors_registry.FIELD_GROUPS}
    fields, scholar_ids_known, wikidata_fetched_at = [], 0, None
    for row in client.query(fields_query()).result():
        authors, holders = int(row["authors"] or 0), int(row["honor_holders"] or 0)
        scholar_ids_known = int(row["scholar_ids_known"] or 0)
        wikidata_fetched_at = row["wikidata_fetched_at"]
        fields.append({"field_group": row["field_group"], "authors": authors, "honor_holders": holders,
                       "share": _share(holders, authors), "field_honors": field_honors.get(row["field_group"], 0)})
    fields.sort(key=lambda f: (-f["authors"], f["field_group"]))
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "summary": {
            "honors": len(rolls),
            "with_official_count": sum(1 for r in rolls if r["official_count"]),
            # People are counted once per honor they hold in these three.
            "living": sum(r["living"] for r in rolls),
            "with_scholar_id": sum(r["with_scholar_id"] for r in rolls),
            "crawled": sum(r["crawled"] for r in rolls),
            # Distinct people.
            "scholar_ids_known": scholar_ids_known,
            "authors_with_honor": sum(f["honor_holders"] for f in fields),
            # When the Wikidata rosters were last read (the monthly run, or CRAWL_MODE=honors).
            "wikidata_fetched_at": (wikidata_fetched_at.isoformat(timespec="seconds")
                                    if hasattr(wikidata_fetched_at, "isoformat") else wikidata_fetched_at),
        },
        "rolls": rolls,
        "fields": fields,
    }


def record(ledger, client=None):
    """Append the ledger's rows to gs_data.honor_coverage (created on the first run)."""
    client = client or bigquery.Client(project=Config.PROJECT_ID)
    rows = [{"computed_at": ledger["generated_at"], "honor": r["honor"], "roster": r["roster"],
             **{key: r[key] for key in COUNTS}, "latest_year": r["latest_year"],
             "denominator": r["denominator"], "coverage": r["coverage"]} for r in ledger["rolls"]]
    job_config = bigquery.LoadJobConfig(schema=HISTORY_SCHEMA, write_disposition="WRITE_APPEND")
    client.load_table_from_json(rows, Config.bq_table(Config.HONOR_COVERAGE_TABLE), job_config=job_config).result()
    return len(rows)


def run(client=None):
    """Compute the ledger and append it to its history table; a failed append is only logged."""
    client = client or bigquery.Client(project=Config.PROJECT_ID)
    ledger = collect(client)
    try:
        record(ledger, client)
    except Exception:
        logger.exception("Could not append the honor coverage ledger to its history table")
    logger.info("Honor coverage: %d honors, %d of %d living holders in the dataset",
                ledger["summary"]["honors"], ledger["summary"]["crawled"], ledger["summary"]["living"])
    return ledger

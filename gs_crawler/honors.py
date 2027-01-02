"""Who holds which scientific honor, from Wikidata: every holder, with or without a Google Scholar ID.

Two tables come out of one fetch:

  gs_data.wikidata_honors         holders who have a Google Scholar ID on Wikidata. The refresh scheduler
                                  crawls these before the other unprofiled Wikidata authors
                                  (gs_crawler/scheduler.py). 13.2K people on 2027-01-02.
  gs_data.wikidata_honor_holders  everyone Wikidata records as holding the honor, with the death flag, the
                                  birth year and the year of the honor when Wikidata gives them. This is the
                                  roster the coverage ledger (honor_coverage.py) counts against: without it,
                                  the holders who have no Scholar ID are never counted, and a roll looks
                                  complete when half of it is missing.

Which honors: the registry, gs_crawler/honors_registry.csv (honors_registry.py). Honors are read from
"award received" (P166) and "member of" (P463), for humans only. The first list was the one curated for
the paper's validation (paper/honors/fetch_wikidata_honors.py: national academies, learned-society
fellowships, major prizes), plus the economics and operations research prizes and a few society
fellowships missing there. Wikidata holds almost nothing on the business-school societies (INFORMS,
Academy of Management, AIS, AFA, POMS: no honor with even 5 holders who have a GS ID); those rolls are
read from the societies' own pages instead (scripts/honor_rolls/).

One query on QLever; if that fails, the Wikidata Query Service, one query per honor and property (all
honors in one query run into its 60 s limit and come back cut short). That fallback takes about ten
minutes, so the monthly wikidata run goes without it (fetch(fallback=False)) and CRAWL_MODE=honors has it.
"""

import csv
import io
import logging
import re
import time
from datetime import datetime, timezone

import requests
from google.cloud import bigquery

from gs_crawler import honors_registry
from gs_crawler.config import Config
from gs_crawler.wikidata import GS_ID_RE, QLEVER_URL, SPARQL_URL, USER_AGENT, WikidataError

logger = logging.getLogger(__name__)

# A load is refused below these sizes, or when it would shrink a table by more than half.
MIN_PEOPLE = 6000    # holders with a GS ID (13.2K on 2027-01-02)
MIN_HOLDERS = 50000  # holders in all, one per person and honor (136K on 2027-01-02)
WDQS_PAUSE = 1.0  # seconds between the per-honor queries
WDQS_ATTEMPTS = 3

# {Wikidata item: name of the honor it belongs to}. Several items can be one honor (the award and the body).
HONORS = {qid: honor.name for qid, honor in honors_registry.by_wikidata_item().items()}
_SLUGS = {qid: honor.slug for qid, honor in honors_registry.by_wikidata_item().items()}

SCHEMA = [
    bigquery.SchemaField("scholar_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("honor_qid", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("honor", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("fetched_at", "TIMESTAMP", mode="REQUIRED"),
]
# One row per honor, person and Scholar ID (a person with no Scholar ID has one row, with scholar_id NULL;
# the few people with two IDs on Wikidata have two rows, so count people with COUNT(DISTINCT wikidata_id)).
HOLDERS_SCHEMA = [
    bigquery.SchemaField("honor", "STRING", mode="REQUIRED"),        # registry slug, e.g. 'acm_fellow'
    bigquery.SchemaField("wikidata_id", "STRING", mode="REQUIRED"),  # the person, e.g. 'Q92602'
    bigquery.SchemaField("name", "STRING"),
    bigquery.SchemaField("scholar_id", "STRING"),
    bigquery.SchemaField("died", "BOOLEAN", mode="REQUIRED"),        # Wikidata has a date of death
    bigquery.SchemaField("birth_year", "INTEGER"),
    bigquery.SchemaField("year", "INTEGER"),                         # year of the honor, when Wikidata dates it
    bigquery.SchemaField("fetched_at", "TIMESTAMP", mode="REQUIRED"),
]

_PREFIXES = """PREFIX wd: <http://www.wikidata.org/entity/>
PREFIX wdt: <http://www.wikidata.org/prop/direct/>
PREFIX p: <http://www.wikidata.org/prop/>
PREFIX ps: <http://www.wikidata.org/prop/statement/>
PREFIX pq: <http://www.wikidata.org/prop/qualifier/>
PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>
"""
# The year of the honor is a qualifier of the statement: "point in time" on an award, "start time" on a membership.
_YEAR_QUALIFIER = {"P166": "P585", "P463": "P580"}
# About the person. Wikidata is moving names to the language-neutral "mul" label, so some people have no English one.
_PERSON = """?p wdt:P31 wd:Q5 .
  OPTIONAL { ?p rdfs:label ?en . FILTER(LANG(?en) = "en") }
  OPTIONAL { ?p rdfs:label ?mul . FILTER(LANG(?mul) = "mul") }
  OPTIONAL { ?p wdt:P1960 ?g }
  OPTIONAL { ?p wdt:P570 ?death }
  OPTIONAL { ?p wdt:P569 ?birth }"""
_YEAR_RE = re.compile(r"^(\d{4})-")  # "unknown value" dates come back as blank nodes, not dates
_PERSON_RE = re.compile(r"^Q\d+$")


def _query_all():
    values = " ".join("wd:" + qid for qid in HONORS)
    branches = " UNION ".join(
        f"{{ ?p wdt:{prop} ?h . OPTIONAL {{ ?p p:{prop} ?st . ?st ps:{prop} ?h ; pq:{qualifier} ?when }} }}"
        for prop, qualifier in _YEAR_QUALIFIER.items())
    return _PREFIXES + f"""
SELECT ?p ?h ?en ?mul ?g ?death ?birth ?when WHERE {{
  VALUES ?h {{ {values} }}
  {branches}
  {_PERSON}
}}"""


def _query_one(qid, prop):
    return _PREFIXES + f"""
SELECT ?p ?en ?mul ?g ?death ?birth ?when WHERE {{
  ?p wdt:{prop} wd:{qid} .
  OPTIONAL {{ ?p p:{prop} ?st . ?st ps:{prop} wd:{qid} ; pq:{_YEAR_QUALIFIER[prop]} ?when }}
  {_PERSON}
}}"""


def _year(value):
    """The year of a Wikidata date, or None: for "unknown value" and for a year in the future
    (on 2027-01-02 one IEEE Fellow was dated 2911, which made it the roll's newest class)."""
    match = _YEAR_RE.match((value or "").strip())
    year = int(match.group(1)) if match else None
    return year if year is not None and year <= datetime.now(timezone.utc).year + 1 else None


def parse_holders(text, qid=None):
    """Result rows -> one dict per row: honor_qid, wikidata_id, name, scholar_id, died, birth_year, year.
    Rows for an honor outside the registry are dropped; a malformed GS ID counts as none. With `qid`,
    the result has no ?h column. A person appears once per combination of the values Wikidata holds
    (two Scholar IDs, two dates): combine() folds them."""
    records = []
    for row in csv.DictReader(io.StringIO(text)):
        person = (row.get("p") or "").rsplit("/", 1)[-1]
        honor_qid = qid or (row.get("h") or "").rsplit("/", 1)[-1]
        if not _PERSON_RE.match(person) or honor_qid not in HONORS:
            continue
        scholar_id = (row.get("g") or "").strip()
        records.append({
            "honor_qid": honor_qid, "wikidata_id": person,
            "name": (row.get("en") or "").strip() or (row.get("mul") or "").strip() or None,
            "scholar_id": scholar_id if GS_ID_RE.match(scholar_id) else None,
            "died": bool((row.get("death") or "").strip()),
            "birth_year": _year(row.get("birth")), "year": _year(row.get("when")),
        })
    return records


def scholar_pairs(records):
    """(scholar_id, honor_qid) for the holders with a Google Scholar ID: the rows of gs_data.wikidata_honors."""
    return {(r["scholar_id"], r["honor_qid"]) for r in records if r["scholar_id"]}


def combine(records):
    """{(honor slug, wikidata_id): holder}: one entry per person and honor. The items of one honor are
    merged, and so are a person's repeated rows: any death date counts, the earliest birth year and the
    earliest year of the honor are kept, and every Scholar ID."""
    holders = {}
    for r in records:
        holder = holders.setdefault((_SLUGS[r["honor_qid"]], r["wikidata_id"]), {
            "name": None, "scholar_ids": set(), "died": False, "birth_year": None, "year": None})
        holder["name"] = holder["name"] or r["name"]
        holder["died"] = holder["died"] or r["died"]
        if r["scholar_id"]:
            holder["scholar_ids"].add(r["scholar_id"])
        for key in ("birth_year", "year"):
            if r[key] is not None and (holder[key] is None or r[key] < holder[key]):
                holder[key] = r[key]
    return holders


def _complete(records):
    """Whether a result has the size of a full answer (a cut-short QLever result does not)."""
    return (len({sid for sid, _ in scholar_pairs(records)}) >= MIN_PEOPLE
            and len({(r["honor_qid"], r["wikidata_id"]) for r in records}) >= MIN_HOLDERS)


def _fetch_qlever(session):
    try:
        r = session.get(QLEVER_URL, params={"query": _query_all()},
                        headers={"Accept": "text/csv", "User-Agent": USER_AGENT}, timeout=300)
    except requests.RequestException as e:
        logger.warning("QLever honors query: %s", type(e).__name__)
        return None
    if r.status_code != 200:
        logger.warning("QLever honors query: HTTP %d", r.status_code)
        return None
    records = parse_holders(r.text)
    if not _complete(records):
        logger.warning("QLever honors query looks incomplete: %d rows", len(records))
        return None
    return records


def _fetch_wdqs(session, pause=WDQS_PAUSE):
    """One query per honor and property (164 queries, about 10 minutes). A query that keeps failing
    raises: a partial table would drop that honor's holders from the priority tier and from the ledger."""
    records = []
    for qid in HONORS:
        for prop in _YEAR_QUALIFIER:
            for attempt in range(WDQS_ATTEMPTS):
                try:
                    r = session.get(SPARQL_URL, params={"query": _query_one(qid, prop)},
                                    headers={"Accept": "text/csv", "User-Agent": USER_AGENT}, timeout=90)
                    # A timed-out query answers 200 with the rows so far and a Java exception at the end.
                    if r.status_code == 200 and "Exception" not in r.text[-2000:]:
                        records.extend(parse_holders(r.text, qid=qid))
                        break
                    logger.warning("WDQS %s/%s: HTTP %d (attempt %d)", qid, prop, r.status_code, attempt + 1)
                except requests.RequestException as e:
                    logger.warning("WDQS %s/%s: %s (attempt %d)", qid, prop, type(e).__name__, attempt + 1)
                time.sleep(30 * (attempt + 1))
            else:
                raise WikidataError(f"Wikidata query for {qid} ({HONORS[qid]}) / {prop} kept failing")
            time.sleep(pause)
    return records


def fetch(session=None, fallback=True):
    """Every holder of every registry honor, as parse_holders() rows. Without `fallback`, only QLever
    is asked: the monthly wikidata run spends most of its hour on pageviews and has no room for the
    ten minutes the Wikidata Query Service needs."""
    session = session or requests.Session()
    records = _fetch_qlever(session)
    if records is None:
        if not fallback:
            raise WikidataError("QLever did not answer the honors query; rosters left as they are "
                                "(CRAWL_MODE=honors also tries the Wikidata Query Service)")
        records = _fetch_wdqs(session)
    return records


def _current(client, table, count):
    try:
        return next(iter(client.query(f"SELECT {count} AS n FROM `{table}`").result()))["n"]
    except Exception:
        return 0  # first load: the table does not exist yet


def run(client=None, session=None, fallback=True):
    """Reload gs_data.wikidata_honor_holders and gs_data.wikidata_honors. Returns the number of honor
    holders with a Google Scholar ID. Nothing is loaded unless both results pass their size checks."""
    records = fetch(session, fallback=fallback)
    pairs, holders = scholar_pairs(records), combine(records)
    people = len({scholar_id for scholar_id, _ in pairs})
    if people < MIN_PEOPLE:
        raise WikidataError(f"Only {people} honor holders found (expected at least {MIN_PEOPLE}); table left as is")
    if len(holders) < MIN_HOLDERS:
        raise WikidataError(f"Only {len(holders)} holders in all (expected at least {MIN_HOLDERS}); tables left as is")
    client = client or bigquery.Client(project=Config.PROJECT_ID)
    honors_table = Config.bq_table(Config.WIKIDATA_HONORS_TABLE)
    holders_table = Config.bq_table(Config.WIKIDATA_HONOR_HOLDERS_TABLE)
    current = _current(client, honors_table, "COUNT(DISTINCT scholar_id)")
    if people < current / 2:
        raise WikidataError(f"{people} honor holders against {current} in the table; table left as is")
    current = _current(client, holders_table, "COUNT(DISTINCT CONCAT(honor, ' ', wikidata_id))")
    if len(holders) < current / 2:
        raise WikidataError(f"{len(holders)} holders in all against {current} in the table; tables left as is")
    fetched_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    holder_rows = [
        {"honor": slug, "wikidata_id": wikidata_id, "name": holder["name"], "scholar_id": scholar_id,
         "died": holder["died"], "birth_year": holder["birth_year"], "year": holder["year"], "fetched_at": fetched_at}
        for (slug, wikidata_id), holder in sorted(holders.items())
        for scholar_id in (sorted(holder["scholar_ids"]) or [None])]
    rows = [{"scholar_id": scholar_id, "honor_qid": qid, "honor": HONORS[qid], "fetched_at": fetched_at}
            for scholar_id, qid in sorted(pairs)]
    client.load_table_from_json(holder_rows, holders_table, job_config=bigquery.LoadJobConfig(
        schema=HOLDERS_SCHEMA, write_disposition="WRITE_TRUNCATE")).result()
    client.load_table_from_json(rows, honors_table, job_config=bigquery.LoadJobConfig(
        schema=SCHEMA, write_disposition="WRITE_TRUNCATE")).result()
    logger.info("Wikidata honors loaded: %d holders of %d honors, %d of them with a Google Scholar ID (%d honor rows)",
                len(holders), len({slug for slug, _ in holders}), people, len(rows))
    return people

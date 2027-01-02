"""Scientific honors of people with a Google Scholar ID on Wikidata, for ingestion priority.

The refresh job spends part of each run on Wikidata authors it has never crawled
(gs_crawler/scheduler.py). Ordered by Wikipedia pageviews alone, that tier reaches
the famous first; fellows of the learned societies and academy members wait behind
them (2027-01-02: 13.2K holders of the honors below have a GS ID; 9.5K of them were
living and had no profile). This module loads who holds which honor into `gs_data.wikidata_honors`,
and the scheduler then takes honor holders before the other Wikidata candidates.

Honors are read from "award received" (P166) and "member of" (P463). The list is the
one curated for the paper's validation (paper/honors/fetch_wikidata_honors.py:
national academies, learned-society fellowships, major prizes), plus the economics
and operations research prizes and a few society fellowships missing there.
Wikidata holds almost nothing on the business-school societies (INFORMS, Academy of
Management, AIS, AFA, POMS: no honor with even 5 holders who have a GS ID); those
rolls are read from the societies' own pages instead (scripts/honor_rolls/).

One query on QLever; if that fails, the Wikidata Query Service, one query per honor
and property (all honors in one query run into its 60 s limit and come back cut short).
"""

import csv
import io
import logging
import time
from datetime import datetime, timezone

import requests
from google.cloud import bigquery

from gs_crawler.config import Config
from gs_crawler.wikidata import GS_ID_RE, QLEVER_URL, SPARQL_URL, USER_AGENT, WikidataError

logger = logging.getLogger(__name__)

# A load is refused below this many people (13.2K on 2027-01-02), or when it would
# shrink the table by more than half.
MIN_PEOPLE = 6000
WDQS_PAUSE = 1.0  # seconds between the per-honor queries
WDQS_ATTEMPTS = 3

HONORS = {
    # National academies and cross-field societies
    "Q270794": "National Academy of Sciences",
    "Q1493021": "National Academy of Engineering",
    "Q4352382": "National Academy of Medicine",
    "Q463303": "American Academy of Arts and Sciences",
    "Q52382875": "Fellow of the American Academy of Arts and Sciences",
    "Q5442484": "Fellow of the American Association for the Advancement of Science",
    "Q466089": "American Philosophical Society",
    "Q123885": "Royal Society of London",
    "Q15631401": "Fellow of the Royal Society",
    "Q14906020": "Foreign Member of the Royal Society",
    "Q723551": "British Academy",
    "Q27988727": "Fellow of the British Academy",
    "Q24081923": "Fellow of the Academy of Medical Sciences",
    "Q4671531": "Academy of Social Sciences",
    "Q117467": "Royal Society of Edinburgh",
    "Q5438598": "Fellow of the Royal Society of Edinburgh",
    "Q371160": "Learned Society of Wales",
    "Q59772620": "Fellow of the Learned Society of Wales",
    "Q110587": "Royal Irish Academy",
    "Q94301": "Royal Society of Canada",
    "Q3305342": "Fellow of the Royal Society of Canada",
    "Q59260322": "Fellow of the Australian Academy of Science",
    "Q59771847": "Fellow of the Australian Academy of the Humanities",
    "Q337234": "Academia Europaea",
    "Q543804": "German Academy of Sciences Leopoldina",
    "Q219989": "Berlin-Brandenburg Academy of Sciences and Humanities",
    "Q684415": "Bavarian Academy of Sciences and Humanities",
    "Q414188": "Göttingen Academy of Sciences and Humanities",
    "Q1202021": "German Academy of Science and Engineering",
    "Q188771": "French Academy of Sciences",
    "Q337526": "Académie des Inscriptions et Belles-Lettres",
    "Q253439": "Royal Netherlands Academy of Arts and Sciences",
    "Q191583": "Royal Swedish Academy of Sciences",
    "Q299015": "Austrian Academy of Sciences",
    "Q338432": "Accademia Nazionale dei Lincei",
    "Q265058": "Hungarian Academy of Sciences",
    "Q83172": "Russian Academy of Sciences",
    "Q530471": "Chinese Academy of Sciences",
    "Q337352": "The World Academy of Sciences",
    "Q26268243": "EMBO Membership",
    "Q1376791": "European Molecular Biology Organization",
    # Society fellowships
    "Q111734": "IEEE Fellow",
    "Q18748039": "ACM Fellow",
    "Q61679753": "ACM Distinguished Member",
    "Q18748042": "AAAI Fellow",
    "Q41955909": "Fellow of the American Physical Society",
    "Q61744405": "Fellow of the American Chemical Society",
    "Q61744980": "Fellow of the American Mathematical Society",
    "Q30636749": "Fellow of the Society for Industrial and Applied Mathematics",
    "Q61744587": "Fellow of the American Statistical Association",
    "Q59767712": "Fellow of the Institute of Mathematical Statistics",
    "Q61663688": "Fellow of the American Geophysical Union",
    "Q59766840": "Fellow of the Econometric Society",
    "Q59766247": "Distinguished Fellow of the American Economic Association",
    "Q126308454": "Fellow of the Academy of International Business",
    "Q117311892": "Fellow of the Medieval Academy of America",
    # Prizes and fellowships
    "Q47170": "Prize in Economic Sciences in Memory of Alfred Nobel",
    "Q38104": "Nobel Prize in Physics",
    "Q44585": "Nobel Prize in Chemistry",
    "Q80061": "Nobel Prize in Physiology or Medicine",
    "Q185667": "Turing Award",
    "Q28835": "Fields Medal",
    "Q188184": "Abel Prize",
    "Q839677": "John Bates Clark Medal",
    "Q1320666": "Frisch Medal",
    "Q741683": "Fischer Black Prize",
    "Q511102": "John von Neumann Theory Prize",
    "Q1452764": "Frederick W. Lanchester Prize",
    "Q737051": "National Medal of Science",
    "Q1543268": "MacArthur Fellows Program",
    "Q1316544": "Guggenheim Fellowship",
    "Q7541057": "Sloan Research Fellowship",
    "Q60667392": "Alfred P. Sloan Fellow",
    "Q703205": "Gottfried Wilhelm Leibniz Prize",
    "Q873412": "Humboldt Prize",
    "Q3332287": "CNRS silver medal",
    "Q6085042": "BBVA Foundation Frontiers of Knowledge Award",
    "Q1031994": "Canada Gairdner International Award",
    "Q5019489": "Breakthrough Prize in Life Sciences",
    "Q18357422": "The Brain Prize",
    "Q1630682": "Penrose Medal",
    "Q8010631": "William H. Twenhofel Medal",
}

SCHEMA = [
    bigquery.SchemaField("scholar_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("honor_qid", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("honor", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("fetched_at", "TIMESTAMP", mode="REQUIRED"),
]

_PREFIXES = """PREFIX wd: <http://www.wikidata.org/entity/>
PREFIX wdt: <http://www.wikidata.org/prop/direct/>
"""


def _query_all():
    values = " ".join("wd:" + qid for qid in HONORS)
    return _PREFIXES + f"""
SELECT DISTINCT ?g ?h WHERE {{
  VALUES ?h {{ {values} }}
  {{ ?p wdt:P166 ?h }} UNION {{ ?p wdt:P463 ?h }}
  ?p wdt:P1960 ?g .
}}"""


def _query_one(qid, prop):
    return _PREFIXES + f"SELECT DISTINCT ?g WHERE {{ ?p wdt:{prop} wd:{qid} ; wdt:P1960 ?g . }}"


def parse_pairs(text, qid=None):
    """(scholar_id, honor_qid) pairs from a CSV result; rows with a malformed GS ID or an
    honor outside HONORS are dropped. With `qid`, the result has only the ?g column."""
    pairs = set()
    for row in csv.DictReader(io.StringIO(text)):
        scholar_id = (row.get("g") or "").strip()
        honor = qid or (row.get("h") or "").rsplit("/", 1)[-1]
        if GS_ID_RE.match(scholar_id) and honor in HONORS:
            pairs.add((scholar_id, honor))
    return pairs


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
    pairs = parse_pairs(r.text)
    if len({scholar_id for scholar_id, _ in pairs}) < MIN_PEOPLE:
        logger.warning("QLever honors query looks incomplete: %d pairs", len(pairs))
        return None
    return pairs


def _fetch_wdqs(session, pause=WDQS_PAUSE):
    """One query per honor and property. A query that keeps failing raises: a partial
    table would drop that honor's holders from the priority tier."""
    pairs = set()
    for qid in HONORS:
        for prop in ("P166", "P463"):
            for attempt in range(WDQS_ATTEMPTS):
                try:
                    r = session.get(SPARQL_URL, params={"query": _query_one(qid, prop)},
                                    headers={"Accept": "text/csv", "User-Agent": USER_AGENT}, timeout=90)
                    # A timed-out query answers 200 with the rows so far and a Java exception at the end.
                    if r.status_code == 200 and "Exception" not in r.text:
                        pairs |= parse_pairs(r.text, qid=qid)
                        break
                    logger.warning("WDQS %s/%s: HTTP %d (attempt %d)", qid, prop, r.status_code, attempt + 1)
                except requests.RequestException as e:
                    logger.warning("WDQS %s/%s: %s (attempt %d)", qid, prop, type(e).__name__, attempt + 1)
                time.sleep(30 * (attempt + 1))
            else:
                raise WikidataError(f"Wikidata query for {qid} ({HONORS[qid]}) / {prop} kept failing")
            time.sleep(pause)
    return pairs


def fetch(session=None):
    session = session or requests.Session()
    pairs = _fetch_qlever(session)
    if pairs is None:
        pairs = _fetch_wdqs(session)
    return pairs


def run(client=None, session=None):
    """Reload gs_data.wikidata_honors. Returns the number of honor holders."""
    pairs = fetch(session)
    people = len({scholar_id for scholar_id, _ in pairs})
    if people < MIN_PEOPLE:
        raise WikidataError(f"Only {people} honor holders found (expected at least {MIN_PEOPLE}); table left as is")
    client = client or bigquery.Client(project=Config.PROJECT_ID)
    table = Config.bq_table(Config.WIKIDATA_HONORS_TABLE)
    try:
        current = next(iter(client.query(
            f"SELECT COUNT(DISTINCT scholar_id) AS n FROM `{table}`").result()))["n"]
    except Exception:
        current = 0  # first load: the table does not exist yet
    if people < current / 2:
        raise WikidataError(f"{people} honor holders against {current} in the table; table left as is")
    fetched_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    rows = [{"scholar_id": scholar_id, "honor_qid": qid, "honor": HONORS[qid], "fetched_at": fetched_at}
            for scholar_id, qid in sorted(pairs)]
    job_config = bigquery.LoadJobConfig(schema=SCHEMA, write_disposition="WRITE_TRUNCATE")
    client.load_table_from_json(rows, table, job_config=job_config).result()
    logger.info("Wikidata honors loaded: %d people, %d honor rows", people, len(rows))
    return people

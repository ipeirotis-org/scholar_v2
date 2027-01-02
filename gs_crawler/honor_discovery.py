"""The discovery report: honors the registry does not track yet, for a person to accept or reject.

Why it exists. The registry (honors_registry.csv) grew from one list: the national academies, and the
societies of computer science and the business school. The coverage ledger (honor_coverage.py) measures
the rolls the registry names and is silent about honors nobody thought of, so a field whose fellowships
are missing from the registry looks no worse there than a field that has them all. This report looks for
the missing honors, every month, in two places.

  1. The Wikidata census. One query reads every award (P166) and every membership (P463) of every
     person who has a Google Scholar ID on Wikidata (73.8K statements, 10.7K honors, 29K people on
     2027-01-02). An honor with MIN_HOLDERS such people or more that is neither in the registry nor
     rejected before is a candidate (the Wikidata items of one honor, each with MERGE_MIN_HOLDERS such
     people or more, are put together first). Each comes with: how many people Wikidata lists for it in all, how
     many have a Scholar ID, how many of those are living, in the dataset, without any tracked honor
     (the people it would add to the honor holders) and of those not crawled yet; the field its
     profiled holders work in; and where its profiled holders stand among our authors, as a sanity check.

     Most of what the census finds is not an honor of distinction: state orders, honorary doctorates,
     grants and scholarships, plain memberships. `screen` names the reason when the item's class or
     name on Wikidata shows one; those are kept apart, not dropped, since the rules can be wrong.
     An honor that would add fewer than MIN_GAIN people (PRIZE_MIN_GAIN for a prize, whose laureates
     mostly hold a tracked honor already) is set apart too: it would not change what gets crawled.
     An item that looks like a second Wikidata item of an honor already tracked (the body next to the
     award, "Member of the National Academy of Medicine" next to "National Academy of Medicine") is
     listed separately: it belongs in the `wikidata` column of that honor's registry row.

  2. Leads on file. Wikidata holds almost nothing on many society fellowships (psychology, the
     engineering societies). Those are found by a web search per field, done by hand or by a Claude
     session with the prompt in scripts/honor_rolls/README.md, and recorded in honors_reviewed.csv with
     the page that lists the holders. The report lists them by field until they enter the registry,
     with what Wikidata holds of each roll when its items are known. A lead whose roll Wikidata holds
     well enough stays among the candidates.

Per field the report also says how many of our own top authors hold a tracked honor, how many hold
only a candidate one, and how many are on Wikidata at all: where few are, the census cannot see the
field's honors and the leads have to come from the web search. And it names the untracked honors most
of the field's top authors hold, whatever they would add: for a field with no honor of its own in the
registry, such an honor is what its coverage can be measured against.

Nothing enters the registry from here. To accept a candidate, add a row to honors_registry.csv (and
delete its row in honors_reviewed.csv if it was a lead); to reject it, add a row to honors_reviewed.csv
with status `rejected` and the reason. Either way it leaves the report.

The candidates are written to gs_data.honor_candidates (replaced on every run; `first_seen` is kept, so
a month's new candidates can be told from the ones still undecided). The monthly wikidata run does this
after reloading the rosters; `python3 -m gs_crawler.honor_discovery --out report.md` writes the report
for reading.
"""

import argparse
import csv
import io
import logging
import re
import statistics
import time
import unicodedata
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone

import requests
from google.api_core.exceptions import NotFound
from google.cloud import bigquery

from gs_crawler import honors_registry, honors_reviewed
from gs_crawler.config import Config
from gs_crawler.wikidata import GS_ID_RE, QLEVER_URL, USER_AGENT, WikidataError

logger = logging.getLogger(__name__)

MIN_HOLDERS = 10         # people with a Scholar ID who hold an honor, for the honor to be proposed
MERGE_MIN_HOLDERS = 3    # ... and who hold one Wikidata item, for the item to be looked at: an honor kept under
                         # several items (the academy, its fellowship) is put together before MIN_HOLDERS applies
MIN_STATEMENTS = 30000   # a census smaller than this is refused as incomplete (73.8K on 2027-01-02)
TOP_PERCENTILE = 0.9     # "top authors" of a field: PiP percentile at or above this
FIELD_MIN_HOLDERS = 3    # profiled holders with a field, for the field of an honor to be read off them
FIELD_SHARE = 0.25       # a field is named for an honor when this share of those holders works in it
ONE_FIELD_SHARE = 0.4    # below this share for the largest field, the honor is taken to span all fields
TOP_HONORS = 8           # untracked honors listed per field, by how many of its top authors hold them
TOP_HONOR_MIN = 3        # ... each held by at least this many of them
NEW_LOGGED = 25          # new candidates named in the job's log
MIN_GAIN = 10            # living holders with a Scholar ID and no tracked honor, for a roll to be proposed
PRIZE_MIN_GAIN = 20      # the same for a prize: Wikidata has hundreds of small ones
QLEVER_ATTEMPTS = 4
QLEVER_MAX_WAIT = 90     # seconds; QLever says how long to wait when a client's query budget is spent

SCHEMA = [
    bigquery.SchemaField("computed_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("item", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("name", "STRING"),
    bigquery.SchemaField("description", "STRING"),
    bigquery.SchemaField("classes", "STRING"),
    bigquery.SchemaField("conferred_by", "STRING"),
    bigquery.SchemaField("country", "STRING"),
    bigquery.SchemaField("kind", "STRING"),
    bigquery.SchemaField("field", "STRING"),
    bigquery.SchemaField("holders", "INTEGER"),
    bigquery.SchemaField("with_scholar_id", "INTEGER", mode="REQUIRED"),
    bigquery.SchemaField("living", "INTEGER", mode="REQUIRED"),
    bigquery.SchemaField("in_dataset", "INTEGER", mode="REQUIRED"),
    bigquery.SchemaField("without_tracked_honor", "INTEGER", mode="REQUIRED"),
    bigquery.SchemaField("to_crawl", "INTEGER", mode="REQUIRED"),
    bigquery.SchemaField("median_percentile", "FLOAT"),
    bigquery.SchemaField("top_share", "FLOAT"),
    bigquery.SchemaField("screen", "STRING"),
    bigquery.SchemaField("related", "STRING"),
    bigquery.SchemaField("first_seen", "DATE", mode="REQUIRED"),
]

# Reasons a candidate is set apart (`screen`). A person can still accept one.
SCREEN_TRACKED_BODY = "plain membership of the body behind a tracked honor"
SCREEN_ORDER = "state order, decoration or honorary title"
SCREEN_DEGREE = "honorary degree"
SCREEN_GRANT = "grant or scholarship"
SCREEN_EARLY = "early-career honor"
SCREEN_MEMBERSHIP = "membership of an organization, not known to be by election"
SCREEN_LIST = "media list, paper award or similar"
SCREEN_UNNAMED = "no English name on Wikidata"
SCREEN_SMALL = "would add few people"

_ENTITY = "http://www.wikidata.org/entity/"
_PREFIXES = """PREFIX wd: <http://www.wikidata.org/entity/>
PREFIX wdt: <http://www.wikidata.org/prop/direct/>
PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>
PREFIX schema: <http://schema.org/>"""

_ORDER_CLASS_RE = re.compile(
    r"\border\b|decoration|\bbadge\b|honorary title|title of honor|jubilee medal|cross of merit|class of award|"
    r"certificate of honou?r")
_ORDER_NAME_RE = re.compile(
    r"\border of\b|\bknight\b|\bdame\b|\bcommander\b|\bofficer of the\b|\bcompanion of\b|cross of merit|"
    r"legion of honou?r|medal of the order|\bhonou?red\b|\bmerited\b|certificate of hono|honorary diploma|"
    r"^medal \"", re.I)
_DEGREE_NAME_RE = re.compile(r"honorary (doctor|degree|professor)|honoris causa", re.I)
_GRANT_CLASS_RE = re.compile(r"scholarship|\bgrant\b|government program|research fellowship|\bstipend")
_GRANT_NAME_RE = re.compile(r"\bscholarship\b|\bgrants?\b|\bstipend\b|\bcareer award\b|research fellowship", re.I)
_EARLY_RE = re.compile(
    r"early[- ]career|\byoung\b|\bjunior\b|\bjunge\b|\bjonge\b|\bnew horizons\b|\brising star|\bnew investigator|"
    r"\bunder \d\d\b|\bdissertation\b|\bthesis\b|\bph\.?d\b|\bdoctoral\b|\bpostdoc", re.I)
_EARLY_CLASS_RE = re.compile(r"early career|thesis award")
_LIST_CLASS_RE = re.compile(r"(^| \| )list( \| |$)|ironic award")
_LIST_NAME_RE = re.compile(r"\bbest paper\b|\bpaper award\b", re.I)
# "academic publisher" is a class of many societies, so the word has to be the noun.
_ACADEMY_RE = re.compile(r"\bacadem(y|ies|ia|ie)\b|\bacadémie\b|\bakademi|\baccademia\b", re.I)
_FELLOW_RE = re.compile(r"\bfellows?\b", re.I)
_PRIZE_RE = re.compile(r"\b(award|awards|prize|medal|lecture|lectureship)\b", re.I)

# Words that say what a person is to a body, not which body: "Fellow of the Royal Society" and
# "Royal Society" are one honor.
_ROLE_WORDS = frozenset({"fellow", "fellows", "member", "members", "foreign", "honorary", "corresponding",
                         "international", "of", "the", "or", "fellowship", "membership"})
# ... and the ones that make an item a membership or fellowship of a body.
_MEMBER_WORDS = frozenset({"fellow", "fellows", "member", "members", "fellowship", "membership"})
# Words that say what kind of thing an honor is, not which one: Wikidata's own "award" and "fellowship award"
# are held as awards by a few dozen people each.
_KIND_WORDS = frozenset({"award", "awards", "prize", "prizes", "medal", "medals", "honor", "honour", "distinction"})

# The field of an honor whose profiled holders are too few to tell: what Wikidata calls the award.
_CLASS_FIELDS = (
    ("computer science", "Computer Science"), ("mathemat", "Mathematics & Statistics"),
    ("statistic", "Mathematics & Statistics"), ("physic", "Physics & Astronomy"),
    ("astronom", "Physics & Astronomy"), ("biochem", "Biology & Neuroscience"),
    ("chemi", "Chemistry & Materials"), ("econom", "Economics & Business"),
    ("medic", "Medicine & Health"), ("cancer", "Medicine & Health"), ("biolog", "Biology & Neuroscience"),
    ("neuro", "Biology & Neuroscience"), ("psycholog", "Psychology & Cognitive Science"),
    ("engineering", "Engineering"), ("geolog", "Earth & Environmental Sciences"),
    ("geophys", "Earth & Environmental Sciences"), ("environment", "Earth & Environmental Sciences"),
)


@dataclass(frozen=True)
class Item:
    """What Wikidata says about an honor."""
    qid: str
    name: str = ""
    description: str = ""
    classes: tuple = ()      # "instance of", English labels, lowercase
    bodies: tuple = ()       # "conferred by": ((item, English label), ...)
    country: str = ""
    holders: int = 0         # people Wikidata lists for it, with or without a Scholar ID


# ---------------------------------------------------------------------------
# Wikidata
# ---------------------------------------------------------------------------

def statements_query():
    """Every award and membership of every person with a Scholar ID: one row per person, ID and honor."""
    return _PREFIXES + """
SELECT ?p ?g ?h ?prop ?death WHERE {
  ?p wdt:P1960 ?g .
  ?p wdt:P31 wd:Q5 .
  { ?p wdt:P166 ?h . BIND("P166" AS ?prop) } UNION { ?p wdt:P463 ?h . BIND("P463" AS ?prop) }
  OPTIONAL { ?p wdt:P570 ?death }
}"""


def items_query(qids):
    """Name, description, classes, conferring bodies, country and the number of holders of each item.
    One row per combination of class, body and country; parse_items() folds them."""
    values = " ".join("wd:" + qid for qid in sorted(qids))
    return _PREFIXES + f"""
SELECT ?h ?label ?description ?class ?by ?byLabel ?country ?holders WHERE {{
  {{ SELECT ?h (COUNT(DISTINCT ?p) AS ?holders) WHERE {{
      VALUES ?h {{ {values} }}
      {{ ?p wdt:P166 ?h }} UNION {{ ?p wdt:P463 ?h }}
      ?p wdt:P31 wd:Q5 .
  }} GROUP BY ?h }}
  OPTIONAL {{ ?h rdfs:label ?label . FILTER(LANG(?label) = "en") }}
  OPTIONAL {{ ?h schema:description ?description . FILTER(LANG(?description) = "en") }}
  OPTIONAL {{ ?h wdt:P31 ?c . ?c rdfs:label ?class . FILTER(LANG(?class) = "en") }}
  OPTIONAL {{ ?h wdt:P1027 ?by . OPTIONAL {{ ?by rdfs:label ?byLabel . FILTER(LANG(?byLabel) = "en") }} }}
  OPTIONAL {{ ?h wdt:P17 ?cc . ?cc rdfs:label ?country . FILTER(LANG(?country) = "en") }}
}}"""


def groups_query(groups):
    """How many people hold any item of each group: {key: [items]} -> one row per key. An honor that
    Wikidata keeps under several items (one prize per field, a body and its fellowship) is counted once."""
    pairs = " ".join(f'("{key}" wd:{qid})' for key, qids in sorted(groups.items()) for qid in sorted(qids))
    return _PREFIXES + f"""
SELECT ?key (COUNT(DISTINCT ?p) AS ?holders) WHERE {{
  VALUES (?key ?h) {{ {pairs} }}
  {{ ?p wdt:P166 ?h }} UNION {{ ?p wdt:P463 ?h }}
  ?p wdt:P31 wd:Q5 .
}} GROUP BY ?key"""


def _qlever(session, query, sleep=time.sleep):
    """One query on QLever, answered as CSV text. QLever meters query time per client address and answers
    429 with the seconds to wait once the budget is spent; wait that long and ask again."""
    for attempt in range(QLEVER_ATTEMPTS):
        try:
            r = session.post(QLEVER_URL, data={"query": query},
                             headers={"Accept": "text/csv", "User-Agent": USER_AGENT}, timeout=300)
        except requests.RequestException as e:
            raise WikidataError(f"QLever did not answer: {type(e).__name__}") from e
        if r.status_code == 200:
            return r.text
        if r.status_code != 429 or attempt == QLEVER_ATTEMPTS - 1:
            raise WikidataError(f"QLever answered HTTP {r.status_code}")
        wait = re.search(r"retry in (\d+)\s*s", r.text or "")
        seconds = min(int(wait.group(1)) + 1 if wait else 30, QLEVER_MAX_WAIT)
        logger.info("QLever query budget spent, asking again in %d s", seconds)
        sleep(seconds)
    raise WikidataError("QLever did not answer")  # not reached


def _qid(uri):
    uri = (uri or "").strip()
    return uri[len(_ENTITY):] if uri.startswith(_ENTITY + "Q") else ""


def parse_statements(text):
    """The census CSV -> [(person, scholar_id, honor, is_membership, died)]. Rows whose Scholar ID is
    not an ID, or whose honor is "unknown value", are dropped."""
    statements = []
    for row in csv.DictReader(io.StringIO(text)):
        person, honor = _qid(row.get("p")), _qid(row.get("h"))
        scholar_id = (row.get("g") or "").strip()
        if person and honor and GS_ID_RE.match(scholar_id):
            statements.append((person, scholar_id, honor, (row.get("prop") or "").strip() == "P463",
                               bool((row.get("death") or "").strip())))
    return statements


def parse_items(text):
    """The items CSV -> {item: Item}."""
    rows = defaultdict(list)
    for row in csv.DictReader(io.StringIO(text)):
        qid = _qid(row.get("h"))
        if qid:
            rows[qid].append(row)
    items = {}
    for qid, group in rows.items():
        def first(column, group=group):
            return next((r[column].strip() for r in group if (r.get(column) or "").strip()), "")

        bodies = {}
        for r in group:
            body = _qid(r.get("by"))
            if body:
                bodies[body] = bodies.get(body) or (r.get("byLabel") or "").strip()
        holders = first("holders")
        items[qid] = Item(
            qid=qid, name=first("label"), description=first("description"),
            classes=tuple(sorted({r["class"].strip().lower() for r in group if (r.get("class") or "").strip()})),
            bodies=tuple(sorted(bodies.items())), country=first("country"),
            holders=int(holders) if holders.isdigit() else 0)
    return items


def fetch_statements(session):
    statements = parse_statements(_qlever(session, statements_query()))
    if len(statements) < MIN_STATEMENTS:
        raise WikidataError(f"the honors census looks incomplete: {len(statements)} statements")
    return statements


def fetch_items(session, qids):
    return parse_items(_qlever(session, items_query(qids))) if qids else {}


def fetch_lead_holders(session, reviewed):
    """{lead name: people Wikidata lists under any of its items}, for the leads with several items.
    A refinement only: when the query fails, the report shows the largest item's count instead."""
    rows = [row for row in reviewed if row.status == "lead" and len(row.wikidata) > 1]
    if not rows:
        return {}
    try:
        text = _qlever(session, groups_query({str(n): row.wikidata for n, row in enumerate(rows)}))
    except WikidataError as e:
        logger.warning("Holders of the leads with several Wikidata items not counted: %s", e)
        return {}
    counts = {}
    for line in csv.DictReader(io.StringIO(text)):
        key, holders = (line.get("key") or "").strip(), (line.get("holders") or "").strip()
        if key.isdigit() and int(key) < len(rows) and holders.isdigit():
            counts[rows[int(key)].name] = int(holders)
    return counts


# ---------------------------------------------------------------------------
# Reading the census
# ---------------------------------------------------------------------------

def census(statements):
    """{honor: {person: {"ids": {Scholar IDs}, "died": bool, "member": bool}}}. A person counts once per
    honor however many Scholar IDs they have; `member` says the honor was read from "member of" only."""
    holders = defaultdict(dict)
    for person, scholar_id, honor, member, died in statements:
        entry = holders[honor].setdefault(person, {"ids": set(), "died": False, "member": True})
        entry["ids"].add(scholar_id)
        entry["died"] = entry["died"] or died
        entry["member"] = entry["member"] and member
    return holders


def _member_share(people):
    return sum(1 for entry in people.values() if entry["member"]) / len(people)


def merge_same_honor(seen, items):
    """Honors of the census that are one honor under several Wikidata items: [(Item, people)].

    Wikidata often has the academy ("member of") and its fellowship ("award received") as two items.
    Items whose names agree once the role words are set aside (core_name) are merged when each is an
    academy or an award and one of them is named as a fellowship or membership; a society's plain
    membership stays apart from its fellowship. Two prizes that merely share a name stay apart: the Darwin
    Medal of the Royal Society is not the Darwin Medal of the reef-studies society. The merged item carries
    every item ("Q1|Q2", most holders first), so it can go into a registry row as it is."""
    groups = defaultdict(list)
    for qid, people in seen.items():
        item = items.get(qid) or Item(qid=qid)
        core = core_name(item.name)
        named = core and not set(core.split()) <= _KIND_WORDS   # "fellow", "award": the name of no honor
        mergeable = named and (is_academy(item) or _member_share(people) < 0.5)
        groups[core if mergeable else qid].append((item, people))
    merged = []
    for members in groups.values():
        members.sort(key=lambda m: (-len(m[1]), m[0].qid))
        first = members[0][0]
        if len(members) == 1 or not any(_names_membership(item.name) for item, _ in members):
            merged.extend(members)
            continue
        people = {}
        for _, part in members:
            for person, entry in part.items():
                into = people.setdefault(person, {"ids": set(), "died": False, "member": True})
                into["ids"] |= entry["ids"]
                into["died"] = into["died"] or entry["died"]
                into["member"] = into["member"] and entry["member"]
        bodies = {}
        for item, _ in members:
            for body, label in item.bodies:
                bodies[body] = bodies.get(body) or label
        merged.append((Item(
            qid="|".join(item.qid for item, _ in members), name=first.name, description=first.description,
            classes=tuple(sorted({c for item, _ in members for c in item.classes})),
            bodies=tuple(sorted(bodies.items())),
            country=next((item.country for item, _ in members if item.country), ""),
            # The items overlap (a fellow is usually also listed as a member), so the largest one.
            holders=max(item.holders for item, _ in members)), people))
    return merged


def _names_membership(name):
    """Whether a name says "fellow" or "member": the item is what a person is to a body, not a prize."""
    return bool(_MEMBER_WORDS & set(re.sub(r"[^a-z]+", " ", name.lower()).split()))


def core_name(name):
    """A name without the words that say what a holder is to the body, so that "Fellow of the Royal
    Society" and "Royal Society" compare equal: lowercase, unaccented, no parenthesis, no role words
    at either end."""
    text = unicodedata.normalize("NFKD", name or "")
    text = "".join(c for c in text if not unicodedata.combining(c)).lower()
    words = re.sub(r"[^a-z0-9]+", " ", re.sub(r"\([^)]*\)", " ", text)).split()
    while words and words[0] in _ROLE_WORDS:
        words.pop(0)
    while words and words[-1] in _ROLE_WORDS:
        words.pop()
    return " ".join(words)


def tracked_names(registry, items):
    """Who a candidate may turn out to be: ({core name: registry slug}, {body item: registry slug}), from
    the registry's names, the Wikidata names of its items and, for academies and fellowships, the bodies
    that confer them."""
    names, bodies = {}, {}
    # Academies and fellowships first: a body that gives both a fellowship and a medal is the fellowship's.
    for honor in sorted(registry, key=lambda h: h.kind == "prize"):
        names.setdefault(core_name(honor.name), honor.slug)
        for qid in honor.wikidata:
            item = items.get(qid)
            if not item:
                continue
            names.setdefault(core_name(item.name), honor.slug)
            if honor.kind == "prize":
                continue  # the academy that gives a prize is another honor, not the prize
            for body, label in item.bodies:
                bodies.setdefault(body, honor.slug)
                names.setdefault(core_name(label), honor.slug)
    names.pop("", None)
    return names, bodies


def related_honor(item, kind, names, bodies, tracked):
    """The slug of the tracked honor this item probably belongs to, or "". Three signs: it is the body
    that confers a tracked fellowship; it carries the same name once "Fellow of", "Member of" and the
    like are set aside; or it is a membership or fellowship conferred by a tracked academy ("TWAS fellow",
    conferred by The World Academy of Sciences). `tracked` is {Wikidata item: registry honor}."""
    for qid in item.qid.split("|"):
        if qid in bodies:
            return bodies[qid]
    slug = names.get(core_name(item.name), "")
    if slug:
        return slug
    if kind in ("academy", "fellowship"):
        for body, _ in item.bodies:
            honor = tracked.get(body)
            if honor and honor.kind != "prize":
                return honor.slug
    return ""


def is_academy(item):
    """An academy, or the membership of one; not a prize an academy gives."""
    if _PRIZE_RE.search(item.name):
        return False
    return bool(_ACADEMY_RE.search(item.name) or any(_ACADEMY_RE.search(c) for c in item.classes))


def is_early_career(item):
    return bool(_EARLY_RE.search(item.name) or _EARLY_CLASS_RE.search(" | ".join(item.classes)))


def screen(item, member_share, related_kind=None):
    """Why a person would probably pass this item over, or "" when nothing on Wikidata says so.
    `member_share` is the share of its holders read from "member of"; `related_kind` the kind of the
    tracked honor the item is related to, if any."""
    classes = " | ".join(item.classes)
    membership = member_share >= 0.5
    if related_kind:
        # The body of a tracked fellowship or prize: its members are not its fellows. The body of a
        # tracked academy, or a second award item, is the same honor.
        return SCREEN_TRACKED_BODY if membership and related_kind != "academy" else ""
    if not item.name:
        return SCREEN_UNNAMED
    if _DEGREE_NAME_RE.search(item.name):
        return SCREEN_DEGREE
    if _ORDER_NAME_RE.search(item.name) or (_ORDER_CLASS_RE.search(classes) and not _FELLOW_RE.search(item.name)):
        return SCREEN_ORDER
    if is_early_career(item):
        return SCREEN_EARLY
    if _GRANT_CLASS_RE.search(classes) or _GRANT_NAME_RE.search(item.name):
        return SCREEN_GRANT
    if _LIST_CLASS_RE.search(classes) or _LIST_NAME_RE.search(item.name):
        return SCREEN_LIST
    if membership and not is_academy(item):
        return SCREEN_MEMBERSHIP
    return ""


def kind_guess(item, member_share):
    """academy | fellowship | prize | early_career, or "" for a membership nothing is known about."""
    if is_early_career(item):
        return "early_career"
    if is_academy(item):
        return "academy"
    if _PRIZE_RE.search(item.name):
        return "prize"
    if _FELLOW_RE.search(item.name) or any("fellowship award" in c for c in item.classes):
        return "fellowship"
    return "" if member_share >= 0.5 else "prize"


def field_guess(field_counts, item):
    """(field label, how it was found): from the fields of the profiled holders when there are enough
    ("holders"), else from what Wikidata calls the award ("class"), else ("", "")."""
    classified = sum(field_counts.values())
    if classified >= FIELD_MIN_HOLDERS:
        ranked = field_counts.most_common()
        if ranked[0][1] / classified < ONE_FIELD_SHARE:
            return honors_registry.ALL_FIELDS, "holders"
        named = [field for field, count in ranked[:2] if count / classified >= FIELD_SHARE]
        return " | ".join(named), "holders"
    text = " | ".join(item.classes) + " | " + item.name.lower()
    for word, field in _CLASS_FIELDS:
        if word in text:
            return field, "class"
    return "", ""


def holder_counts(people, authors, tracked_people):
    """Counts for a set of holders (an entry of census()): people with a Scholar ID, the living, those in
    the dataset, the living without a tracked honor and those of them not in the dataset; plus the
    profiled holders themselves, and the people behind the last two counts."""
    profiled = []   # one entry per holder in the dataset, whichever of their Scholar IDs is profiled
    for entry in people.values():
        known = sorted(scholar_id for scholar_id in entry["ids"] if scholar_id in authors)
        if known:
            profiled.append(authors[known[0]])
    living = {person for person, entry in people.items() if not entry["died"]}
    untracked = living - tracked_people
    to_crawl = {person for person in untracked if not any(i in authors for i in people[person]["ids"])}
    return ({"with_scholar_id": len(people), "living": len(living), "in_dataset": len(profiled),
             "without_tracked_honor": len(untracked), "to_crawl": len(to_crawl)}, profiled, (untracked, to_crawl))


def candidate_row(item, people, authors, tracked_people, related="", related_kind=None):
    """One honor's line of the report. `people` is its entry in census(); `authors` the profiled authors
    {scholar_id: {"field_group", "percentile"}}; `tracked_people` the Wikidata people who hold a tracked honor."""
    member_share = _member_share(people)
    counts, profiled, _ = holder_counts(people, authors, tracked_people)
    percentiles = [a["percentile"] for a in profiled if a.get("percentile") is not None]
    field, field_source = field_guess(Counter(a["field_group"] for a in profiled if a.get("field_group")), item)
    kind = kind_guess(item, member_share)
    reason = screen(item, member_share, related_kind)
    if (not reason and not related
            and counts["without_tracked_honor"] < (PRIZE_MIN_GAIN if kind == "prize" else MIN_GAIN)):
        reason = SCREEN_SMALL
    return {
        "item": item.qid, "name": item.name, "description": item.description,
        "classes": " | ".join(item.classes), "conferred_by": " | ".join(label or body for body, label in item.bodies),
        "country": item.country,
        "kind": kind, "field": field, "field_source": field_source,
        "holders": max(item.holders, len(people)),
        **counts,
        "median_percentile": round(statistics.median(percentiles), 3) if percentiles else None,
        "top_share": (round(sum(1 for p in percentiles if p >= TOP_PERCENTILE) / len(percentiles), 3)
                      if percentiles else None),
        "screen": reason, "related": related,
    }


def field_rows(authors, holders, tracked_ids, tracked_items, open_items, registry, candidates, leads):
    """Per field group: the top authors and what honors they hold, and what is on the table for the field.
    `open_items` are the items of the proposed candidates (not set apart, and not a second item of a tracked
    honor). `top_honors` lists the untracked honors most
    of the field's top authors hold, also those that would add few people: such an honor does not help the
    crawl, but it gives a field without honors of its own a roll to measure coverage against."""
    listed = {}    # item -> the candidate, for honors a person might still accept
    for candidate in candidates:
        if not candidate["related"] and candidate["screen"] in ("", SCREEN_SMALL):
            for qid in candidate["item"].split("|"):
                listed[qid] = candidate
    top_held = {group: Counter() for group in honors_registry.FIELD_GROUPS}
    honors_of = defaultdict(set)   # Scholar ID -> the honors Wikidata gives its owner
    for honor, people in holders.items():
        for entry in people.values():
            for scholar_id in entry["ids"]:
                honors_of[scholar_id].add(honor)
    counts = {group: Counter() for group in honors_registry.FIELD_GROUPS}
    for scholar_id, author in authors.items():
        count = counts.get(author.get("field_group"))
        if count is None:
            continue
        count["authors"] += 1
        if author.get("percentile") is None or author["percentile"] < TOP_PERCENTILE:
            continue
        count["top_authors"] += 1
        count["top_on_wikidata"] += bool(author.get("on_wikidata"))
        held = honors_of.get(scholar_id, set())
        if scholar_id in tracked_ids or held & tracked_items:
            count["top_tracked"] += 1
        elif held & open_items:
            count["top_candidate"] += 1
        top_held[author["field_group"]].update({listed[honor]["item"] for honor in held if honor in listed})
    by_item = {candidate["item"]: candidate for candidate in listed.values()}
    rows = []
    for group in honors_registry.FIELD_GROUPS:
        count = counts[group]
        rows.append({
            "field_group": group, "authors": count["authors"], "top_authors": count["top_authors"],
            "top_tracked": count["top_tracked"], "top_candidate": count["top_candidate"],
            "top_on_wikidata": count["top_on_wikidata"],
            "field_honors": sum(1 for honor in registry if group in honor.fields),
            "candidates": sum(1 for c in candidates
                              if not c["screen"] and not c["related"] and group in c["field"].split(" | ")),
            "leads": sum(1 for lead in leads if group in lead["fields"]),
            "top_honors": [
                {"item": item, "name": by_item[item]["name"], "top_holders": held,
                 "without_tracked_honor": by_item[item]["without_tracked_honor"]}
                for item, held in sorted(top_held[group].items(), key=lambda pair: (-pair[1], pair[0]))
                if held >= TOP_HONOR_MIN][:TOP_HONORS],
        })
    rows.sort(key=lambda r: (-r["authors"], r["field_group"]))
    return rows


# ---------------------------------------------------------------------------
# BigQuery
# ---------------------------------------------------------------------------

def authors_query():
    """The profiled authors with their field group, PiP percentile and whether Wikidata knows them."""
    latest = Config.bq_table_ref(Config.AUTHORS_LATEST_VIEW)
    fields = Config.stats_table_ref("author_fields")
    scores = Config.stats_table_ref("ranked_author_pip_scores_current")
    wikidata = Config.bq_table_ref(Config.WIKIDATA_AUTHORS_TABLE)
    return f"""
        SELECT a.scholar_id, f.field_group, s.pip_score_percentile AS percentile,
               a.scholar_id IN (SELECT scholar_id FROM {wikidata}) AS on_wikidata
        FROM {latest} a
        LEFT JOIN {fields} f USING (scholar_id)
        LEFT JOIN {scores} s USING (scholar_id)
    """


def tracked_query():
    """The Scholar IDs of everyone who holds an honor of the registry, on Wikidata or on a society roll."""
    holders = Config.bq_table_ref(Config.WIKIDATA_HONOR_HOLDERS_TABLE)
    rolls = Config.bq_table_ref(Config.HONOR_ROLLS_TABLE)
    return f"""
        SELECT scholar_id FROM {holders} WHERE scholar_id IS NOT NULL
        UNION DISTINCT
        SELECT scholar_id FROM {rolls} WHERE NULLIF(scholar_id, '') IS NOT NULL
    """


def _first_seen(client):
    """{Wikidata item: the day its honor was first listed}, from the previous run; empty before the first
    run. A candidate made of several items is stored as "Q1|Q2" in an order that follows the holder counts,
    so the day is kept per item."""
    try:
        table = Config.bq_table_ref(Config.HONOR_CANDIDATES_TABLE)
        rows = client.query(f"SELECT item, first_seen FROM {table}").result()
    except NotFound:
        return {}
    seen = {}
    for row in rows:
        day = str(row["first_seen"])
        for qid in row["item"].split("|"):
            seen[qid] = min(day, seen.get(qid, day))
    return seen


# ---------------------------------------------------------------------------
# The report
# ---------------------------------------------------------------------------

def build(statements, items, authors, tracked_ids, registry, reviewed, first_seen=None, today=None,
          lead_holders=None):
    """The report from its inputs: {"generated_at", "summary", "fields", "candidates", "leads"}.
    `candidates` holds every honor of the census that is neither tracked nor rejected, the screened-out
    ones included, most people to crawl first. A lead on file stays a candidate when Wikidata has its
    roster: the census then says how many people it would add."""
    today = today or datetime.now(timezone.utc).date().isoformat()
    first_seen = first_seen or {}
    lead_holders = lead_holders or {}
    holders = census(statements)
    tracked = honors_registry.by_wikidata_item(registry)
    tracked_items = set(tracked)
    rejected_items = {qid for row in reviewed if row.status == "rejected" for qid in row.wikidata}
    kinds = {honor.slug: honor.kind for honor in registry}
    names, bodies = tracked_names(registry, items)

    # A person holds a tracked honor when Wikidata says so now, or when one of their Scholar IDs is on a
    # roster already loaded (the society rolls are not on Wikidata).
    tracked_people = set()
    for honor, people in holders.items():
        for person, entry in people.items():
            if honor in tracked_items or entry["ids"] & tracked_ids:
                tracked_people.add(person)

    seen = {honor: people for honor, people in holders.items() if len(people) >= MIN_HOLDERS}
    # The items of one honor are put together first, then the threshold applies to the honor: an academy
    # with 9 such members and its fellowship item with 9 others is one honor with 18 holders.
    undecided = {honor: people for honor, people in holders.items()
                 if len(people) >= MERGE_MIN_HOLDERS and honor not in tracked_items and honor not in rejected_items}
    candidates = []
    added, to_crawl = set(), set()   # the people the proposed candidates would add, each counted once
    for item, people in merge_same_honor(undecided, items):
        if len(people) < MIN_HOLDERS:
            continue
        related = related_honor(item, kind_guess(item, _member_share(people)), names, bodies, tracked)
        row = candidate_row(item, people, authors, tracked_people, related, kinds.get(related))
        # By item, whatever their order: the first item of "Q1|Q2" is the one with most holders this month.
        row["first_seen"] = min((first_seen[qid] for qid in item.qid.split("|") if qid in first_seen),
                                default=today)
        candidates.append(row)
        if not row["screen"] and not row["related"]:
            untracked, uncrawled = holder_counts(people, authors, tracked_people)[2]
            added |= untracked
            to_crawl |= uncrawled
    candidates.sort(key=lambda c: (-c["to_crawl"], -c["without_tracked_honor"], c["name"], c["item"]))

    proposed = [c for c in candidates if not c["screen"] and not c["related"]]
    proposed_items = {qid for c in proposed for qid in c["item"].split("|")}
    leads = []
    for lead in reviewed:
        if lead.status != "lead":
            continue
        people = {}   # the lead's holders on Wikidata, when it names items: they say how far that roster goes
        for qid in lead.wikidata:
            for person, entry in holders.get(qid, {}).items():
                people.setdefault(person, entry)
        counts = holder_counts(people, authors, tracked_people)[0] if people else {}
        on_wikidata = lead_holders.get(lead.name) or max(
            (items[qid].holders for qid in lead.wikidata if qid in items), default=None)
        leads.append({"name": lead.name, "body": lead.body, "field": lead.field_label, "fields": list(lead.fields),
                      "kind": lead.kind, "wikidata": "|".join(lead.wikidata), "roster_url": lead.roster_url,
                      "roster_form": lead.roster_form, "holders": lead.holders,
                      "on_wikidata": on_wikidata, "with_scholar_id": counts.get("with_scholar_id"),
                      "without_tracked_honor": counts.get("without_tracked_honor"),
                      "to_crawl": counts.get("to_crawl"), "candidate": bool(proposed_items & set(lead.wikidata)),
                      "note": lead.note, "reviewed_on": lead.reviewed_on})
    fields = field_rows(authors, holders, tracked_ids, tracked_items, proposed_items, registry, candidates, leads)
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "day": today,
        "summary": {
            "statements": len(statements),
            "people": len({person for person, *_ in statements}),
            "honors_on_wikidata": len(holders),
            "honors_seen": len(seen),
            "tracked": sum(1 for honor in seen if honor in tracked_items),
            "rejected_seen": sum(1 for honor in seen if honor in rejected_items),
            "candidates": len(proposed),
            "new": sum(1 for c in proposed if c["first_seen"] == today),
            "people_added": len(added),
            "people_to_crawl": len(to_crawl),
            "related": sum(1 for c in candidates if c["related"] and not c["screen"]),
            "screened": sum(1 for c in candidates if c["screen"]),
            "leads": len(leads),
            "rejected": sum(1 for row in reviewed if row.status == "rejected"),
        },
        "fields": fields,
        "candidates": candidates,
        "leads": leads,
    }


def collect(client=None, session=None, registry=None, reviewed=None):
    """Read Wikidata and BigQuery and build the report."""
    client = client or bigquery.Client(project=Config.PROJECT_ID)
    session = session or requests.Session()
    registry = registry if registry is not None else honors_registry.load()
    reviewed = reviewed if reviewed is not None else honors_reviewed.load()
    statements = fetch_statements(session)
    counts = Counter()
    for honor, people in census(statements).items():
        counts[honor] = len(people)
    wanted = {honor for honor, count in counts.items() if count >= MERGE_MIN_HOLDERS}
    items = fetch_items(session, wanted | set(honors_registry.by_wikidata_item(registry))
                        | set(honors_reviewed.by_wikidata_item(reviewed)))
    lead_holders = fetch_lead_holders(session, reviewed)
    authors = {row["scholar_id"]: {"field_group": row["field_group"], "percentile": row["percentile"],
                                   "on_wikidata": row["on_wikidata"]}
               for row in client.query(authors_query()).result()}
    tracked_ids = {row["scholar_id"] for row in client.query(tracked_query()).result()}
    return build(statements, items, authors, tracked_ids, registry, reviewed, first_seen=_first_seen(client),
                 lead_holders=lead_holders)


def record(report, client=None):
    """Replace gs_data.honor_candidates with the report's candidates (created on the first run)."""
    client = client or bigquery.Client(project=Config.PROJECT_ID)
    columns = [field.name for field in SCHEMA if field.name != "computed_at"]
    rows = [{"computed_at": report["generated_at"], **{column: c[column] for column in columns}}
            for c in report["candidates"]]
    job_config = bigquery.LoadJobConfig(schema=SCHEMA, write_disposition="WRITE_TRUNCATE")
    client.load_table_from_json(rows, Config.bq_table(Config.HONOR_CANDIDATES_TABLE),
                                job_config=job_config).result()
    return len(rows)


def run(client=None, session=None):
    """Build the report and store its candidates; a failed store is only logged."""
    client = client or bigquery.Client(project=Config.PROJECT_ID)
    report = collect(client, session)
    try:
        record(report, client)
    except Exception:
        logger.exception("Could not store the honor candidates")
    summary = report["summary"]
    logger.info("Honor discovery: %d candidates (%d new), %d possibly a second item of a tracked honor, "
                "%d set apart by the screen, %d leads on file",
                summary["candidates"], summary["new"], summary["related"], summary["screened"], summary["leads"])
    new = [c["name"] or c["item"] for c in report["candidates"]
           if not c["screen"] and not c["related"] and c["first_seen"] == report["day"]]
    if new:
        logger.info("New honor candidates: %s%s", "; ".join(new[:NEW_LOGGED]),
                    f" and {len(new) - NEW_LOGGED} more" if len(new) > NEW_LOGGED else "")
    return report


# ---------------------------------------------------------------------------
# Markdown, for reading
# ---------------------------------------------------------------------------

def _cell(value):
    if value is None or value == "":
        return ""
    return str(value).replace("|", "/").replace("\n", " ")


def _table(header, rows):
    lines = ["| " + " | ".join(header) + " |", "|" + "|".join(" --- " for _ in header) + "|"]
    lines += ["| " + " | ".join(_cell(value) for value in row) + " |" for row in rows]
    return "\n".join(lines)


def _percent(part, whole):
    return f"{100 * part / whole:.0f}%" if whole else ""


def _wikidata_link(name, items):
    """The honor's name linked to its first Wikidata item, with a count of the others."""
    qids = items.split("|")
    more = f" (+{len(qids) - 1} item{'s' if len(qids) > 2 else ''})" if len(qids) > 1 else ""
    return f"[{_cell(name) or qids[0]}](https://www.wikidata.org/wiki/{qids[0]}){more}"


def _candidate_cells(c):
    median = f"{c['median_percentile']:.2f}" if c["median_percentile"] is not None else ""
    return [_wikidata_link(c["name"], c["item"]), c["kind"], c["field"], c["conferred_by"] or c["country"],
            c["holders"], c["with_scholar_id"], c["in_dataset"], c["without_tracked_honor"], c["to_crawl"], median]


_CANDIDATE_HEADER = ["Honor", "Kind", "Field of its holders", "Body or country", "On Wikidata", "With Scholar ID",
                     "In dataset", "No tracked honor", "To crawl", "Median percentile"]
_LEAD_HEADER = ["Honor", "Body", "Kind", "Holders stated", "Roll", "On Wikidata", "With Scholar ID",
                "No tracked honor", "Note"]


def _lead_cells(lead):
    name = _wikidata_link(lead["name"], lead["wikidata"]) if lead["wikidata"] else lead["name"]
    roll = f"[{lead['roster_form'] or 'page'}]({lead['roster_url']})" if lead["roster_url"] else ""
    return [name, lead["body"], lead["kind"], lead["holders"], roll, lead["on_wikidata"], lead["with_scholar_id"],
            lead["without_tracked_honor"], lead["note"]]


def markdown(report, per_reason=6):
    """The report as Markdown: fields, candidates, second items of tracked honors, leads, the screened-out."""
    summary, candidates = report["summary"], report["candidates"]
    proposed = [c for c in candidates if not c["screen"] and not c["related"]]
    rolls = [c for c in proposed if c["kind"] != "prize"]
    prizes = [c for c in proposed if c["kind"] == "prize"]
    related = [c for c in candidates if c["related"] and not c["screen"]]
    lead_items = {qid for lead in report["leads"] for qid in lead["wikidata"].split("|") if qid}
    both = sum(1 for lead in report["leads"] if lead["candidate"])
    out = [
        f"# Honor discovery report, {report['day']}",
        "",
        f"Wikidata records {summary['statements']:,} awards and memberships for {summary['people']:,} people "
        f"with a Google Scholar ID, across {summary['honors_on_wikidata']:,} honors. {summary['honors_seen']:,} "
        f"honors have {MIN_HOLDERS} such holders or more; {summary['tracked']} of them are in the registry "
        f"and {summary['rejected_seen']} were rejected before. With the Wikidata items of one honor put "
        "together, the others come to",
        "",
        f"- **{summary['candidates']} candidates** ({summary['new']} new in this run): {len(rolls)} academies "
        f"and fellowships, {len(prizes)} prizes. Together they would add {summary['people_added']:,} living "
        f"people with a Scholar ID who hold no tracked honor, {summary['people_to_crawl']:,} of them not in "
        "the dataset,",
        f"- {summary['related']} that look like a second Wikidata item of an honor already tracked,",
        f"- {summary['screened']} set apart by the screen (orders, grants, plain memberships, honors that "
        "would add few people).",
        "",
        f"On file: {summary['leads']} leads from web searches waiting for a decision ({both} of them also "
        f"among the candidates), {summary['rejected']} honors rejected.",
        "",
        "Columns: *On Wikidata* everyone Wikidata lists for the honor; *With Scholar ID* those with a Google "
        "Scholar ID; *In dataset* profiled authors among them; *No tracked honor* living holders with a Scholar "
        "ID who hold no honor of the registry (the people the honor would add); *To crawl* those of them not in "
        "the dataset; *Median percentile* the PiP percentile of the holders in the dataset, a check on whether "
        "the honor marks senior people (it should not decide acceptance).",
        "",
        f"A roll is proposed when it would add {MIN_GAIN} people or more, a prize {PRIZE_MIN_GAIN}.",
        "To accept a candidate add a row to `gs_crawler/honors_registry.csv` (the item goes into its `wikidata` "
        "column as printed by `gs_data.honor_candidates`); to reject it add a row to "
        "`gs_crawler/honors_reviewed.csv` with the reason.",
        "",
        "## Fields",
        "",
        f"Top authors are the profiled authors of a field at or above the {TOP_PERCENTILE:.0%} PiP percentile. "
        "Where few of them are on Wikidata, the census cannot see the field's honors and the leads have to come "
        "from a web search.",
        "",
        _table(["Field", "Honors in registry", "Candidates", "Leads", "Top authors", "Hold a tracked honor",
                "Hold only a candidate", "On Wikidata"],
               [[f["field_group"], f["field_honors"], f["candidates"], f["leads"], f["top_authors"],
                 f"{f['top_tracked']} ({_percent(f['top_tracked'], f['top_authors'])})", f["top_candidate"],
                 f"{f['top_on_wikidata']} ({_percent(f['top_on_wikidata'], f['top_authors'])})"]
                for f in report["fields"]]),
        "",
        f"## Candidates: academies and fellowships ({len(rolls)})",
        "",
        "Most people to crawl first.",
        "",
        _table(_CANDIDATE_HEADER, [_candidate_cells(c) for c in rolls]) if rolls else "None.",
        "",
        f"## Candidates: prizes ({len(prizes)})",
        "",
        _table(_CANDIDATE_HEADER, [_candidate_cells(c) for c in prizes]) if prizes else "None.",
        "",
        "## Possibly a second Wikidata item of a tracked honor",
        "",
        "Same body or same name as an honor of the registry. If it is the same honor, add the item to the "
        "`wikidata` column of that row: its holders then count on that roll.",
        "",
        _table(["Item", "Tracked honor", "On Wikidata", "With Scholar ID", "No tracked honor"],
               [[_wikidata_link(c["name"], c["item"]), f"`{c['related']}`", c["holders"], c["with_scholar_id"],
                 c["without_tracked_honor"]] for c in related]) if related else "None.",
        "",
        "## By field",
        "",
        "Three lists per field. *Held by the field's top authors*: honors the registry lacks, by how many of "
        "the field's top authors hold them (in parentheses; honors that would add few people are included, "
        "since they still give the field a roll to measure coverage against). *From Wikidata*: the candidates "
        "whose holders in the dataset work in the field (people to crawl in parentheses). The table: the "
        "leads on file (a candidate that is also a lead is in the table only). The three "
        "Wikidata columns are filled for a lead whose Wikidata items are known: they show how much of the roll "
        "Wikidata holds, and how many people it would add, before anyone reads the body's page.",
        "",
    ]
    for group in (*honors_registry.FIELD_GROUPS, honors_registry.ALL_FIELDS):
        if group == honors_registry.ALL_FIELDS:
            mine = [c for c in proposed if c["field"] in (group, "") and not lead_items & set(c["item"].split("|"))]
            field_leads = [lead for lead in report["leads"] if not lead["fields"]]
            heading = "All fields, or field unknown"
        else:
            mine = [c for c in proposed
                    if group in c["field"].split(" | ") and not lead_items & set(c["item"].split("|"))]
            field_leads = [lead for lead in report["leads"] if group in lead["fields"]]
            heading = group
        out += [f"### {heading}", ""]
        top_honors = next((f["top_honors"] for f in report["fields"] if f["field_group"] == group), [])
        if top_honors:
            out += ["Held by the field's top authors: " + "; ".join(
                f"{h['name'] or h['item']} ({h['top_holders']})" for h in top_honors) + ".", ""]
        if mine:
            out += ["From Wikidata: " + "; ".join(f"{c['name'] or c['item']} ({c['to_crawl']})" for c in mine) + ".",
                    ""]
        if field_leads:
            out += [_table(_LEAD_HEADER, [_lead_cells(lead) for lead in field_leads]), ""]
        if not mine and not field_leads and not top_honors:
            out += ["Nothing found.", ""]
    out += ["## Set apart by the screen", "",
            "Not proposed, because of what the item's class or name on Wikidata says, or because it would add "
            "few people. The largest of each kind are shown so that a wrong rule can be spotted (people with a "
            "Scholar ID in parentheses).", ""]
    reasons = Counter(c["screen"] for c in candidates if c["screen"])
    for reason, count in reasons.most_common():
        examples = sorted((c for c in candidates if c["screen"] == reason),
                          key=lambda c: -c["with_scholar_id"])[:per_reason]
        out.append(f"- **{reason}** ({count}): " + "; ".join(
            f"{c['name'] or c['item']} ({c['with_scholar_id']})" for c in examples))
    out.append("")
    return "\n".join(out)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Honors the registry does not track yet, as a Markdown report.")
    parser.add_argument("--out", help="write the report here (default: print it)")
    parser.add_argument("--store", action="store_true", help="also replace gs_data.honor_candidates")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    report = run() if args.store else collect()
    text = markdown(report)
    if args.out:
        with open(args.out, "w", encoding="utf-8") as f:
            f.write(text)
    else:
        print(text)


if __name__ == "__main__":
    main()

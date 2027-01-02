"""The registry of scientific honors the system tracks: `honors_registry.csv`, one row per honor.

Everything that deals with honors reads this one list: the Wikidata loader (honors.py) takes its
Wikidata items from it, the coverage ledger (honor_coverage.py) its names, fields and official counts,
and `scripts/honor_rolls/queue_roll.py` refuses a roll whose slug is not in it.

Columns:
  honor           slug, the key everywhere else (`gs_data.wikidata_honor_holders.honor`,
                  `gs_data.honor_rolls.honor`): lowercase letters, digits, underscores
  name            as shown to people
  kind            academy | fellowship | prize | early_career
  field           "All fields", or one or more of the 11 field groups of gs_statistics.author_fields,
                  separated by "|"
  roster          where the list of holders comes from:
                    wikidata  everyone Wikidata records as holding one of the items in `wikidata`
                    society   the society's own roll, read with scripts/honor_rolls/ into gs_data.honor_rolls
  wikidata        Wikidata items of the honor, separated by "|": the award ("Fellow of the Royal Society",
                  read from "award received", P166) and the body ("Royal Society", read from "member of",
                  P463) are one honor here. Society rolls may name theirs too: those holders are then
                  crawled first like any other, and counted next to the roll as a cross-check
  source_url      the conferring body's page for the roll
  official_count  how many holders the conferring body itself states, with
  official_scope    living | all_time (what that figure counts),
  official_as_of    the date it refers to (YYYY or YYYY-MM-DD) and
  official_source   the page that states it. Empty when nobody has looked it up
  note            anything a reader of the ledger should know

To add an honor: add a row (for a society roll, also read the roll, see scripts/honor_rolls/README.md).
The tests check every row, so a mistyped field or a Wikidata item listed twice fails CI.
"""

import csv
import functools
import os
import re
from dataclasses import dataclass

PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "honors_registry.csv")

ALL_FIELDS = "All fields"
# The field groups of gs_statistics.author_fields (bigquery/gs_statistics/author_interest_fields.sql).
FIELD_GROUPS = (
    "Computer Science", "Medicine & Health", "Biology & Neuroscience", "Economics & Business",
    "Social Sciences & Humanities", "Physics & Astronomy", "Engineering", "Psychology & Cognitive Science",
    "Earth & Environmental Sciences", "Chemistry & Materials", "Mathematics & Statistics",
)
KINDS = ("academy", "fellowship", "prize", "early_career")
ROSTERS = ("wikidata", "society")
SCOPES = ("living", "all_time")
COLUMNS = ("honor", "name", "kind", "field", "roster", "wikidata", "source_url", "official_count", "official_scope",
           "official_as_of", "official_source", "note")

_SLUG_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_QID_RE = re.compile(r"^Q[1-9]\d*$")
_DATE_RE = re.compile(r"^\d{4}(-\d{2}-\d{2})?$")


class RegistryError(ValueError):
    pass


@dataclass(frozen=True)
class Honor:
    slug: str
    name: str
    kind: str
    fields: tuple          # field groups; empty for an honor open to all fields
    roster: str
    wikidata: tuple        # Wikidata items, possibly none for a society roll
    source_url: str
    official_count: int | None
    official_scope: str
    official_as_of: str
    official_source: str
    note: str

    @property
    def field_label(self):
        return ", ".join(self.fields) if self.fields else ALL_FIELDS


def _split(value):
    return tuple(part.strip() for part in (value or "").split("|") if part.strip())


def parse(rows):
    """Registry rows (dicts keyed by COLUMNS) -> [Honor], or RegistryError naming the first bad row."""
    honors, slugs, qids = [], set(), {}
    for number, row in enumerate(rows, start=2):  # line 1 is the header
        slug = (row.get("honor") or "").strip()

        def bad(problem, slug=slug, number=number):
            return RegistryError(f"honors registry line {number} ({slug or 'no slug'}): {problem}")

        if not _SLUG_RE.match(slug):
            raise bad("the slug needs lowercase letters, digits and underscores, starting with a letter")
        if slug in slugs:
            raise bad("this slug is already used")
        slugs.add(slug)
        name = (row.get("name") or "").strip()
        if not name:
            raise bad("no name")
        kind, roster = (row.get("kind") or "").strip(), (row.get("roster") or "").strip()
        if kind not in KINDS:
            raise bad(f"kind '{kind}' is not one of {', '.join(KINDS)}")
        if roster not in ROSTERS:
            raise bad(f"roster '{roster}' is not one of {', '.join(ROSTERS)}")
        fields = _split(row.get("field"))
        if fields == (ALL_FIELDS,):
            fields = ()
        unknown = [f for f in fields if f not in FIELD_GROUPS]
        if unknown or not (row.get("field") or "").strip():
            raise bad(f"field must be '{ALL_FIELDS}' or field groups separated by '|' (got '{row.get('field')}')")
        wikidata = _split(row.get("wikidata"))
        for qid in wikidata:
            if not _QID_RE.match(qid):
                raise bad(f"'{qid}' is not a Wikidata item")
            if qid in qids:
                raise bad(f"{qid} is already listed under {qids[qid]}")
            qids[qid] = slug
        if roster == "wikidata" and not wikidata:
            raise bad("a Wikidata roster needs at least one Wikidata item")
        count = (row.get("official_count") or "").strip()
        scope = (row.get("official_scope") or "").strip()
        as_of = (row.get("official_as_of") or "").strip()
        source = (row.get("official_source") or "").strip()
        if count:
            if not count.isdigit() or int(count) == 0:
                raise bad(f"official_count '{count}' is not a positive whole number")
            if scope not in SCOPES:
                raise bad(f"an official count needs official_scope ({' or '.join(SCOPES)})")
            if not _DATE_RE.match(as_of):
                raise bad("an official count needs official_as_of (YYYY or YYYY-MM-DD)")
            if not source.startswith("http"):
                raise bad("an official count needs official_source, the page that states it")
        elif scope or as_of or source:
            raise bad("official_scope, official_as_of and official_source go with an official_count")
        honors.append(Honor(
            slug=slug, name=name, kind=kind, fields=fields, roster=roster, wikidata=wikidata,
            source_url=(row.get("source_url") or "").strip(), official_count=int(count) if count else None,
            official_scope=scope, official_as_of=as_of, official_source=source, note=(row.get("note") or "").strip()))
    if not honors:
        raise RegistryError("the honors registry is empty")
    return honors


@functools.lru_cache(maxsize=None)
def load(path=PATH):
    """Every honor in the registry, in file order (read once per process)."""
    with open(path, encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        if tuple(reader.fieldnames or ()) != COLUMNS:
            raise RegistryError(f"honors registry columns must be {', '.join(COLUMNS)}")
        return tuple(parse(reader))


def by_wikidata_item(honors=None):
    """{Wikidata item: Honor} for every item in the registry."""
    return {qid: honor for honor in (honors if honors is not None else load()) for qid in honor.wikidata}

"""Honors somebody has looked at that are not in the registry: `honors_reviewed.csv`, one row per honor.

The discovery report (honor_discovery.py) proposes honors every month. What a person decides about a
proposal is kept here, so that the report does not propose it again:

  lead      worth tracking, not in the registry yet. Mostly honors found by a web search per field that
            Wikidata does not hold, whose roll has to be read from the body's own page first
            (scripts/honor_rolls/). When the honor enters the registry, its row here is deleted
  rejected  not an honor of distinction by the registry's rule (plain membership, a grant, an outreach
            programme, a state decoration), or out of scope. The note says why

An honor that is accepted gets a row in honors_registry.csv and none here.

Columns:
  name         the honor, as shown to people
  body         the awarding body
  field        "All fields", or field groups separated by "|" (as in the registry)
  kind         academy | fellowship | prize | early_career (as in the registry); may be empty when rejected
  status       lead | rejected
  wikidata     Wikidata items of the honor, separated by "|", when it has any. The discovery report leaves
               these items out of its proposals
  roster_url   the page of the body's own site that lists the holders (https), when one was found
  roster_form  how that list is published: "single page", "paginated directory", "PDF", ...
  holders      how many holders the body states
  note         for a lead, what to know before reading the roll; for a rejection, the reason (required)
  reviewed_on  the day somebody looked (YYYY-MM-DD)

The tests check every row, so a mistyped field or an item that is also in the registry fails CI.
"""

import csv
import functools
import os
import re
from dataclasses import dataclass

from gs_crawler import honors_registry

PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "honors_reviewed.csv")

STATUSES = ("lead", "rejected")
COLUMNS = ("name", "body", "field", "kind", "status", "wikidata", "roster_url", "roster_form", "holders", "note",
           "reviewed_on")

_QID_RE = re.compile(r"^Q[1-9]\d*$")
_DAY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


class ReviewedError(ValueError):
    pass


@dataclass(frozen=True)
class Reviewed:
    name: str
    body: str
    fields: tuple          # field groups; empty for an honor open to all fields
    kind: str
    status: str
    wikidata: tuple
    roster_url: str
    roster_form: str
    holders: int | None
    note: str
    reviewed_on: str

    @property
    def field_label(self):
        return ", ".join(self.fields) if self.fields else honors_registry.ALL_FIELDS


def _split(value):
    return tuple(part.strip() for part in (value or "").split("|") if part.strip())


def parse(rows, registry=None):
    """Rows (dicts keyed by COLUMNS) -> [Reviewed], or ReviewedError naming the first bad row.
    `registry` is the honors registry the rows are checked against (the one on file by default)."""
    registry = registry if registry is not None else honors_registry.load()
    tracked_items = honors_registry.by_wikidata_item(registry)
    tracked_names = {honor.name.casefold(): honor.slug for honor in registry}
    reviewed, names, qids = [], set(), {}
    for number, row in enumerate(rows, start=2):  # line 1 is the header
        name = (row.get("name") or "").strip()

        def bad(problem, name=name, number=number):
            return ReviewedError(f"reviewed honors line {number} ({name or 'no name'}): {problem}")

        if not name:
            raise bad("no name")
        if name.casefold() in names:
            raise bad("this honor is listed twice")
        names.add(name.casefold())
        if name.casefold() in tracked_names:
            raise bad(f"is in the registry as {tracked_names[name.casefold()]}: delete this row")
        status = (row.get("status") or "").strip()
        if status not in STATUSES:
            raise bad(f"status '{status}' is not one of {', '.join(STATUSES)}")
        note = (row.get("note") or "").strip()
        if status == "rejected" and not note:
            raise bad("a rejection needs its reason in the note")
        kind = (row.get("kind") or "").strip()
        if kind not in honors_registry.KINDS and (kind or status == "lead"):
            raise bad(f"kind '{kind}' is not one of {', '.join(honors_registry.KINDS)}")
        fields = _split(row.get("field"))
        if fields == (honors_registry.ALL_FIELDS,):
            fields = ()
        unknown = [f for f in fields if f not in honors_registry.FIELD_GROUPS]
        if unknown or not (row.get("field") or "").strip():
            raise bad(f"field must be '{honors_registry.ALL_FIELDS}' or field groups separated by '|' "
                      f"(got '{row.get('field')}')")
        wikidata = _split(row.get("wikidata"))
        for qid in wikidata:
            if not _QID_RE.match(qid):
                raise bad(f"'{qid}' is not a Wikidata item")
            if qid in tracked_items:
                raise bad(f"{qid} is in the registry under {tracked_items[qid].slug}: delete this row")
            if qid in qids:
                raise bad(f"{qid} is already listed under {qids[qid]}")
            qids[qid] = name
        roster_url = (row.get("roster_url") or "").strip()
        if roster_url and not roster_url.startswith("https://"):
            raise bad("roster_url must start with https://")
        holders = (row.get("holders") or "").strip()
        if holders and (not holders.isdigit() or int(holders) == 0):
            raise bad(f"holders '{holders}' is not a positive whole number")
        reviewed_on = (row.get("reviewed_on") or "").strip()
        if not _DAY_RE.match(reviewed_on):
            raise bad("reviewed_on must be a day, YYYY-MM-DD")
        reviewed.append(Reviewed(
            name=name, body=(row.get("body") or "").strip(), fields=fields, kind=kind, status=status,
            wikidata=wikidata, roster_url=roster_url, roster_form=(row.get("roster_form") or "").strip(),
            holders=int(holders) if holders else None, note=note, reviewed_on=reviewed_on))
    return reviewed


@functools.lru_cache(maxsize=None)
def load(path=PATH):
    """Every reviewed honor, in file order (read once per process)."""
    with open(path, encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        if tuple(reader.fieldnames or ()) != COLUMNS:
            raise ReviewedError(f"reviewed honors columns must be {', '.join(COLUMNS)}")
        return tuple(parse(reader))


def by_wikidata_item(reviewed=None):
    """{Wikidata item: Reviewed} for every item named in the file."""
    return {qid: row for row in (reviewed if reviewed is not None else load()) for qid in row.wikidata}

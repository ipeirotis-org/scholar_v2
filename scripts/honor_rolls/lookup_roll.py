#!/usr/bin/env python3
"""Look up on Google Scholar the people on an honor roll who still have no Scholar ID (one paid search a name).

match_roll.py only finds people the system already knows. For the rest, a Google Scholar search for the
name returns a "User profiles for <name>" block (through SerpApi, as the app's live search does:
author_search/gs_search_client.py). This script searches each living name without a Scholar ID and accepts
a profile only when all of these hold:

  - its name fits: the full given name agrees, or two initials do ("WB Powell" for Warren B. Powell), or the
    surname is rare;
  - at least two of the papers the same search lists under it are in the field (a field word in the title
    or journal), four when the results show another profile under the name, and no namesake has any;
  - it has at least MIN_CITATIONS citations, when the result shows a count (a namesake is often a student).

Failing the second test, a profile is still accepted when it is the only one shown, its full given name
agrees, and the rule of match_roll.confidence holds (the roll's institution in the profile's affiliation or
e-mail domain, a field keyword, a shared middle initial, a rare surname), unless three or more of its papers
are listed and none is in the field. Everything else is left for review in <roll>_lookups.csv (not committed).

The roll's *_resolved.csv is updated in place: an accepted profile gets match_source "gs_search" and review
"lookup"; a name searched without a certain match gets a note "searched <date>: ...", so it is not paid for
again (--again judges every searched name anew, from the cache while it lasts). A row whose hand review left
it without an ID (the candidates known then were namesakes) is searched too: its note is kept, and an ID the
note names is never proposed again. The same goes for a row whose ID turned out to have no profile behind
it (the crawl failed with "profile not found", gs_data.retired_profiles): each run clears such IDs, marks
the rows "gone" and searches the names, without the cached search, which dates from before the profile
went. An ID that another row of the roll holds under a different name is not
accepted either: a profile belongs to one person. A row changes only once its own search has come back, so
--limit and a failed search leave the other rows as they were. Raw results are cached in --cache, so a name
on several rolls is searched once. Then run queue_roll.py as usual.

Usage:
  python3 scripts/honor_rolls/lookup_roll.py data/ais_fellows_resolved.csv [--limit 20] [--dry-run]
Field words come from keywords.json (by the honor in the file), or from --keywords and --paper-keywords.
The SerpApi key comes from $SERPAPI_KEY, else from Secret Manager through gcloud.
"""
import argparse
import collections
import csv
import datetime
import json
import os
import re
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor

import requests

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".."))

from author_search.gs_search_client import SERPAPI_SEARCH_URL, parse_profiles  # noqa: E402
from match_roll import (  # noqa: E402
    AFFILIATION_SHARE, RARE_SURNAME, RESOLVED_FIELDS, confidence, export_pools, field_keywords, given_match,
    institution_words, load_pools, name_words, one_person, same_middle, surname,
)

PROJECT = "scholar-version2"
KEY_SECRET = "serpapi-key"
MIN_CITATIONS = 500
PAPERS_FOR_A_MOVE = 2
PAPERS_AMONG_NAMESAKES = 4
PAPERS_ELSEWHERE = 3
SEARCHED = "searched "  # in a note: the name was looked up on this date, do not pay for it again
HAND_PREFIX = "hand review of the known candidates: "
# A row whose earlier ID has no profile behind it any more (review "gone"); its note starts with this.
GONE = "no profile any more: "
GS_ID_IN_NOTE = re.compile(r"(?<![\w-])[\w-]{7}AAAAJ(?![\w-])")
LOOKUP_FIELDS = ["name", "affiliation", "confidence", "scholar_id", "match_name", "kind", "match_affiliation",
                 "email_domain", "cited_by", "field_papers", "known_as", "other_candidates"]


def api_key():
    key = os.environ.get("SERPAPI_KEY", "").strip()
    if key:
        return key
    # A placeholder token in the environment would override the activated service account.
    env = {k: v for k, v in os.environ.items() if k != "CLOUDSDK_AUTH_ACCESS_TOKEN"}
    return subprocess.run(["gcloud", "secrets", "versions", "access", "latest", f"--secret={KEY_SECRET}",
                           f"--project={PROJECT}"], check=True, capture_output=True, text=True, env=env).stdout.strip()


def query_for(name):
    """The name as typed into Google Scholar: no nicknames in brackets or quotes, no "Jr."."""
    name = re.sub(r"\(.*?\)|\".*?\"|“.*?”", " ", name)
    name = re.sub(r",?\s+(Jr|Sr|II|III|IV)\.?$", "", name.strip())
    return " ".join(name.split())


def cache_path(directory, query):
    return os.path.join(directory, "-".join(name_words(query)) + ".json")


def search(query, key, directory, fresh=False):
    """Profiles Google Scholar shows for a name, and the papers it lists with their linked authors; cached.
    With `fresh`, a cached search is not used, and the new one replaces it.
    Returns ({"candidates": [...], "papers": [...]}, paid), or (None, False) when the search failed."""
    path = cache_path(directory, query)
    if os.path.exists(path) and not fresh:
        with open(path, encoding="utf-8") as f:
            return json.load(f), False
    params = {"engine": "google_scholar", "q": query, "hl": "en", "num": 20, "api_key": key}
    try:
        data = requests.get(SERPAPI_SEARCH_URL, params=params, timeout=60).json()
    except (requests.RequestException, ValueError) as exc:
        # Not the exception text: the request URL in it carries the API key.
        print(f"  search failed for {query!r}: {type(exc).__name__}", file=sys.stderr)
        return None, False
    error = data.get("error") if isinstance(data, dict) else "unexpected response"
    if error and "hasn't returned any results" not in str(error):
        print(f"  search failed for {query!r}: {error}", file=sys.stderr)
        return None, False
    if not error and (data.get("search_metadata") or {}).get("status") != "Success":
        print(f"  search did not complete for {query!r}", file=sys.stderr)
        return None, False
    result = {"query": query, "searched_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
              "candidates": [], "papers": []}
    if not error:
        result["candidates"] = parse_profiles(data, query, max_results=10)
        for paper in data.get("organic_results") or []:
            info = paper.get("publication_info") or {}
            result["papers"].append({
                "text": f"{paper.get('title') or ''} | {info.get('summary') or ''}",
                "author_ids": [a.get("author_id") for a in info.get("authors") or [] if a.get("author_id")]})
    with open(path, "w", encoding="utf-8") as f:
        json.dump(result, f, ensure_ascii=False)
    return result, True


def candidate_words(name):
    """name_words for a name as Google Scholar prints it: a block of initials ("BF Hobbs", "RT Rockafellar")
    is split into letters."""
    tokens = re.sub(r"\(.*?\)", " ", name or "").split()
    return name_words(" ".join(" ".join(t) if re.fullmatch(r"[A-Z]{2,3}", t) and i < len(tokens) - 1 else t
                               for i, t in enumerate(tokens)))


def given_words(words):
    """The given names, a hyphenated one as two ("Yu-Chi" against "Y. C.")."""
    return [part for w in words[:-1] for part in w.split("-") if part]


def rank(person, found, keywords, paper_keywords):
    """The found authors whose name fits the roll's; most papers in the field first, then profiles before
    authors known only from a byline."""
    words = name_words(person["name"])
    family, given_roll = surname(words), given_words(words)
    places = institution_words(person)
    ranked = []
    for c in found["candidates"]:
        cwords = candidate_words(c["name"])
        if len(cwords) >= 3 and surname(cwords) != family and "".join(cwords[-2:]).replace("-", "") == family:
            cwords = cwords[:-2] + [family]  # "a ben tal" for Ben-Tal
        if len(cwords) < 2 or surname(cwords) != family:
            continue
        given_found = given_words(cwords)
        given = given_match(given_roll, given_found)
        if not given:
            continue
        initials = 0  # leading initials that agree: "B F" of "BF Hobbs" against Benjamin F.
        for x, y in zip(given_roll, given_found):
            if x[0] != y[0]:
                break
            initials += 1
        byline = c.get("citedby") is None and (c.get("affiliation") or "").startswith("Author of")
        text = "" if byline else f"{c.get('affiliation') or ''} {c.get('email_domain') or ''}".lower()
        # Papers of this search that link to the profile and carry a field word in their title or journal.
        linked = [p for p in found["papers"] if c["scholar_id"] in p["author_ids"]]
        field_papers = sum(1 for p in linked if any(k in p["text"].lower() for k in paper_keywords))
        ranked.append({
            "scholar_id": c["scholar_id"], "name": c["name"], "kind": "byline" if byline else "profile",
            "given": given, "initials": initials, "middle": same_middle(given_roll, given_found),
            "field_papers": field_papers, "linked_papers": len(linked),
            "keywords": sum(1 for k in keywords if k in text) + field_papers,
            "affiliation": sum(1 for w in places if w in text) / len(places) if places else 0.0,
            "described": bool(text.strip()), "citedby": c.get("citedby") or 0,
            "info": c.get("affiliation") or "", "email_domain": c.get("email_domain") or ""})
    return sorted(ranked, key=lambda c: (-c["field_papers"], c["kind"] != "profile", -c["affiliation"],
                                         -c["keywords"], -c["given"], -c["citedby"]))


def lookup_confidence(ranked, surname_count, roll_names_institution):
    if not ranked:
        return "none"
    best = ranked[0]
    cited = best["kind"] == "byline" or best["citedby"] >= MIN_CITATIONS  # a byline shows no citation count
    # Papers in the field under this profile and under no namesake's. The name must agree in full, or in
    # two initials ("WB Powell" for Warren B. Powell), or be rare.
    name_fits = best["given"] == 2 or best["initials"] >= 2 or surname_count <= RARE_SURNAME
    # With another profile under the name in the results, two papers are too few: field words are broad
    # ("market", "income"), and a sociologist's two papers once passed for an economist's.
    namesakes = any(c["kind"] == "profile" for c in ranked[1:])
    needed = PAPERS_AMONG_NAMESAKES if namesakes else PAPERS_FOR_A_MOVE
    if (best["field_papers"] >= needed and not any(c["field_papers"] for c in ranked[1:])
            and name_fits and cited):
        return "high"
    profiles = [c for c in ranked if c["kind"] == "profile"]
    if len(profiles) != 1 or profiles[0] is not best or best["given"] != 2 or not cited:
        return "review"
    if best["linked_papers"] >= PAPERS_ELSEWHERE and not best["field_papers"] and best["affiliation"] < 1:
        return "review"  # the profile's papers are there, and none is in the field
    # What the profile says of itself has to fit: "Professor of Linguistics" is not a decision scientist,
    # however rare the name and whatever one paper's title says.
    in_words = dict(best, keywords=best["keywords"] - best["field_papers"])
    if best["described"] and not in_words["keywords"] and best["affiliation"] < AFFILIATION_SHARE:
        return "review"
    return confidence([in_words], surname_count, roll_names_institution)


def retired_ids():
    """Scholar IDs whose profile Google Scholar no longer serves: the crawler's latest try found none
    (gs_data.retired_profiles)."""
    env = {k: v for k, v in os.environ.items() if k != "CLOUDSDK_AUTH_ACCESS_TOKEN"}
    out = subprocess.run(["bq", f"--project_id={PROJECT}", "query", "--use_legacy_sql=false", "--format=csv",
                          "--max_rows=1000000", f"SELECT scholar_id FROM `{PROJECT}.gs_data.retired_profiles`"],
                         check=True, capture_output=True, text=True, env=env).stdout
    return set(out[out.find("scholar_id"):].split()[1:])


def mark_gone(rows, retired, today):
    """Rows whose Scholar ID has no profile any more (IDs on Wikidata and in co-author lists go stale: 24
    of the 1,261 queued on 2027-01-02) lose the ID and get review "gone", with the ID in the note, so the
    name is searched and the old ID is not proposed again. Returns how many rows changed."""
    changed = 0
    for r in rows:
        if r["scholar_id"] and r["scholar_id"] in retired:
            # Without the outcome of a search made before: it is out of date, and to_look_up would take
            # it to mean that the name needs no search.
            kept = " | ".join(part for part in (r.get("note") or "").split(" | ") if not part.startswith(SEARCHED))
            earlier = f"; earlier note: {kept}" if kept else ""
            r.update(note=f"{GONE}{r['scholar_id']} (from {r.get('match_source') or 'an earlier match'}), "
                          f"checked {today}{earlier}",
                     scholar_id="", match_source="", review="gone")
            changed += 1
    return changed


def needs_fresh_search(row):
    """A row whose ID is gone and that was not searched since: a search cached before that shows Google
    Scholar as it was while the old profile was there (for an ID that a lookup found, the very search
    that found it), so the cache is not used. That search replaces the cached one, and a later run with
    --again judges the row from it."""
    return row.get("review") == "gone" and SEARCHED not in row.get("note", "")


def to_look_up(rows, again=False, limit=None):
    """The rows to search: living people without a Scholar ID who were not searched before. With `again`,
    also those searched before, with or without a match. Nothing changes here: a row keeps what it has
    until its own search has come back (judge), so rows beyond `limit` and rows whose search fails stay
    as they were."""
    todo = [r for r in rows
            if r.get("deceased", "0").lower() not in ("1", "true") and len(name_words(r["name"])) >= 2
            and (again and r.get("review") == "lookup"
                 or not r["scholar_id"] and (again or SEARCHED not in r.get("note", "")))]
    return todo if limit is None else todo[:limit]


def without_lookup(row):
    """Put a row back as it stood before a lookup gave it an ID, a hand review that had left it without
    one included."""
    if row.get("review") != "lookup":
        return
    note = row.get("note", "")
    by_hand = note.startswith(HAND_PREFIX)
    row.update(scholar_id="", match_source="",
               review="hand" if by_hand else "gone" if note.startswith(GONE) else "",
               note=note[len(HAND_PREFIX):] if by_hand else note)


def judge(row, found, rows, keywords, paper_keywords, surname_count, today):
    """Decide one row from what its search returned, and update it. Returns (confidence, ranked)."""
    without_lookup(row)
    # A row without an ID that carries a hand review, or whose earlier ID is gone: the candidates known
    # then were rejected. It is searched like the others, its note is kept, and an ID that the note names
    # is not proposed again.
    by_hand, gone = row.get("review") == "hand", row.get("review") == "gone"
    earlier = row.get("note", "").split(f" | {SEARCHED}")[0] if by_hand or gone else ""
    rejected = set(GS_ID_IN_NOTE.findall(earlier))
    ranked = [c for c in rank(row, found, keywords, paper_keywords) if c["scholar_id"] not in rejected]
    level = lookup_confidence(ranked, surname_count, bool(institution_words(row)))
    if level == "high":
        # A profile belongs to one person. When another row of the roll holds this ID under another name,
        # one of the two is wrong (a byline linked to a namesake's profile): both need a look.
        holder = next((r for r in rows if r is not row and r["scholar_id"] == ranked[0]["scholar_id"]
                       and not one_person(r["name"], row["name"])), None)
        if holder:
            print(f"  {row['name']}: {ranked[0]['scholar_id']} is already the ID of {holder['name']}; "
                  "left for review, check both", file=sys.stderr)
            level = "review"
    if level == "high":
        row.update(scholar_id=ranked[0]["scholar_id"], match_source="gs_search", review="lookup",
                   note=HAND_PREFIX + earlier if by_hand else earlier)
    else:
        outcome = (f"{SEARCHED}{today}: {len(ranked)} candidates, none certain" if ranked
                   else f"{SEARCHED}{today}: no profile found")
        row["note"] = f"{earlier} | {outcome}" if earlier else outcome
    return level, ranked


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("resolved", help="the roll's *_resolved.csv (updated in place)")
    parser.add_argument("--keywords", help="comma-separated field words expected in an affiliation")
    parser.add_argument("--paper-keywords", help="field words expected in a paper's title or journal")
    parser.add_argument("--cache", default="/tmp/honor_roll_lookups", help="directory for the cached searches")
    parser.add_argument("--pools", default="/tmp/honor_roll_pools", help="directory of match_roll.py's pools")
    parser.add_argument("--limit", type=int, help="search at most this many names (the rest stay as they are)")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--again", action="store_true",
                        help="also names already searched, with or without a match (free while they are cached)")
    parser.add_argument("--dry-run", action="store_true", help="only count the searches this would pay for")
    args = parser.parse_args()
    os.makedirs(args.cache, exist_ok=True)
    with open(args.resolved, encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    honor = rows[0]["honor"] if rows else ""
    keywords, paper_keywords = [
        field_keywords(honor, kind) if given is None else [k.strip().lower() for k in given.split(",") if k.strip()]
        for kind, given in (("keywords", args.keywords), ("paper_keywords", args.paper_keywords))]
    if not keywords or not paper_keywords:
        raise SystemExit(f"no field words for {honor!r}: add it to keywords.json or pass --keywords and "
                         "--paper-keywords")
    gone = mark_gone(rows, retired_ids(), datetime.date.today().isoformat())
    if gone:
        print(f"{gone} rows held an ID with no profile behind it any more: cleared, the names are searched")
    todo = to_look_up(rows, args.again, args.limit)
    cached = sum(not needs_fresh_search(r) and os.path.exists(cache_path(args.cache, query_for(r["name"])))
                 for r in todo)
    print(f"{len(todo)} names to look up, {cached} already in the cache: up to {len(todo) - cached} paid searches")
    if args.dry_run or not (todo or gone):
        return

    key = api_key()
    export_pools(args.pools)
    by_surname = load_pools(args.pools)
    known = {c["scholar_id"]: c["pool"] for people in by_surname.values() for c in reversed(people)}
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        results = list(pool.map(lambda r: search(query_for(r["name"]), key, args.cache, needs_fresh_search(r)),
                                todo))

    today = datetime.date.today().isoformat()
    counts, paid, report = collections.Counter(), 0, []
    for row, (found, was_paid) in zip(todo, results):
        paid += was_paid
        if found is None:
            counts["failed"] += 1
            continue  # the row stays as it was, with any ID an earlier lookup gave it
        people = len({c["scholar_id"] for c in by_surname.get(surname(name_words(row["name"])), [])})
        level, ranked = judge(row, found, rows, keywords, paper_keywords, people, today)
        counts[level] += 1
        best = ranked[0] if ranked else {}
        others = " || ".join(f"{c['scholar_id']} {c['name']} [{c['kind']}, {c['citedby']}] {c['info'][:60]}"
                             for c in ranked[1:5])
        report.append({"name": row["name"], "affiliation": row.get("affiliation", ""), "confidence": level,
                       "scholar_id": best.get("scholar_id", ""), "match_name": best.get("name", ""),
                       "kind": best.get("kind", ""), "match_affiliation": best.get("info", ""),
                       "email_domain": best.get("email_domain", ""), "cited_by": best.get("citedby", ""),
                       "field_papers": best.get("field_papers", ""),
                       "known_as": known.get(best.get("scholar_id"), ""), "other_candidates": others})

    with open(args.resolved, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=RESOLVED_FIELDS, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    report_path = re.sub(r"_resolved\.csv$", "", args.resolved) + "_lookups.csv"
    earlier = []
    if os.path.exists(report_path):
        with open(report_path, encoding="utf-8") as f:
            names = {r["name"] for r in report}
            earlier = [r for r in csv.DictReader(f) if r["name"] not in names]
    with open(report_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=LOOKUP_FIELDS)
        writer.writeheader()
        writer.writerows(earlier + report)
    print(f"{paid} paid searches: {counts['high']} accepted, {counts['review']} to review, {counts['none']} without "
          f"a profile, {counts['failed']} failed -> {args.resolved}, {report_path}")


if __name__ == "__main__":
    main()

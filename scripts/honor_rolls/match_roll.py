#!/usr/bin/env python3
"""Match the names on an honor roll to Google Scholar IDs the system already knows, without paid lookups.

Three pools, all from BigQuery: profiled authors (`gs_data.authors_latest`), people with a GS ID on Wikidata
(`gs_data.wikidata_authors`) and unprofiled co-authors listed on profiled authors' pages. A candidate has the
same surname and a compatible given name (same first name or a known short form, or matching initials).

A name alone is not enough: of 241 INFORMS Fellows with a candidate (2027-01-02), 24 pointed at a namesake
(a pediatrician for William W. Cooper, a physicist for Benjamin Lev). So each match gets a confidence:

  high    one candidate only, its full given name agrees, and something more ties it to the roll:
          - the roll's institution is in the candidate's description, or
          - the roll names no institution (or the candidate has no description) and one of: a field keyword
            in the description, the same middle initial on both sides (unless more than COMMON_SURNAME
            people in the pools share the surname), a surname at most RARE_SURNAME people carry, or
          - the candidate describes itself without the roll's institution (people move): a field keyword
            and one of the two name signs
          On INFORMS, 146 high, 145 of them the person the hand review settled on (the other is a
          biomedical engineer with the same name). Namesakes with the same full name still get
          through now and then.
  review  any other candidate: check by hand before queueing
  none    no candidate: needs a lookup (a Scholar search through SerpApi, one paid search per name)

Usage:
  python3 scripts/honor_rolls/match_roll.py data/informs_fellows.csv --honor informs_fellow
  (field words from keywords.json by honor, or --keywords "operations,optimization,...")
  -> data/informs_fellows_candidates.csv   every name with its candidates, for review (not committed)
  -> data/informs_fellows_resolved.csv     with --honor: the roll plus the high-confidence IDs (review "auto");
                                           rows reviewed by hand (review "hand"), found by lookup_roll.py
                                           ("lookup") or whose ID has no profile any more ("gone") are
                                           kept as they are, and so is the note of a
                                           name already searched without a match
  Pools are cached in --pools (default /tmp/honor_roll_pools); delete the directory to refresh them.
"""
import argparse
import collections
import csv
import difflib
import json
import os
import re
import subprocess
import unicodedata

PROJECT = "scholar-version2"
RARE_SURNAME = 3
COMMON_SURNAME = 30  # a shared middle initial says little for a Hall or a Smith
AFFILIATION_SHARE = 0.6  # "California, Los Angeles" against "Southern California" is not a match
NEARLY_THE_SAME = 0.85  # two spellings of a name, by difflib's ratio ("hirschheim" / "hirscheim": 0.95)
POOL_QUERIES = {
    "profiled": f"""SELECT scholar_id, name, affiliation, email_domain, ARRAY_TO_STRING(interests, '; ') AS interests
                    FROM `{PROJECT}.gs_data.authors_latest`""",
    # Not the IDs a crawl found to have no profile any more (retired_profiles): they would be matched again.
    "wikidata": f"""SELECT scholar_id, name, description, died FROM `{PROJECT}.gs_data.wikidata_authors`
                    WHERE scholar_id NOT IN (SELECT scholar_id FROM `{PROJECT}.gs_data.retired_profiles`)""",
    "coauthor": f"""SELECT c.scholar_id, ANY_VALUE(c.name) AS name, ANY_VALUE(c.affiliation) AS affiliation
                    FROM `{PROJECT}.gs_data.author_snapshots` s, UNNEST(s.coauthors) c
                    WHERE c.scholar_id IS NOT NULL
                      AND c.scholar_id NOT IN (SELECT scholar_id FROM `{PROJECT}.gs_data.authors_latest`)
                      AND c.scholar_id NOT IN (SELECT scholar_id FROM `{PROJECT}.gs_data.retired_profiles`)
                    GROUP BY 1""",
}
POOL_RANK = {"profiled": 0, "wikidata": 1, "coauthor": 2}
RESOLVED_FIELDS = ["honor", "name", "year", "deceased", "affiliation", "scholar_id", "match_source", "review", "note",
                   "source_url"]
FOLD = str.maketrans({"ø": "o", "ł": "l", "đ": "d", "ß": "ss", "æ": "ae", "œ": "oe", "ı": "i"})
SUFFIXES = {"jr", "sr", "ii", "iii", "iv", "phd", "md", "dr", "prof", "professor"}
SHORT_FORMS = {
    "bob": "robert", "rob": "robert", "bill": "william", "will": "william", "ken": "kenneth", "jim": "james",
    "tom": "thomas", "mike": "michael", "dick": "richard", "rick": "richard", "dave": "david", "dan": "daniel",
    "steve": "stephen", "steven": "stephen", "chris": "christopher", "don": "donald", "ed": "edward",
    "larry": "lawrence", "laurence": "lawrence", "joe": "joseph", "ron": "ronald", "tim": "timothy",
    "jeff": "jeffrey", "geoff": "geoffrey", "andy": "andrew", "tony": "anthony", "sam": "samuel", "pete": "peter",
    "greg": "gregory", "matt": "matthew", "nick": "nicholas", "nikolaos": "nicholas", "alex": "alexander",
    "ben": "benjamin", "fred": "frederick", "hal": "harold", "jack": "john", "kathy": "katherine",
    "kate": "katherine", "sue": "susan", "liz": "elizabeth", "beth": "elizabeth", "pat": "patrick",
    "phil": "philip", "phillip": "philip", "ray": "raymond", "stan": "stanley", "ted": "theodore",
    "art": "arthur", "gene": "eugene", "jerry": "gerald", "marty": "martin", "mel": "melvin", "russ": "russell",
    "panos": "panagiotis", "dimitris": "dimitrios", "yannis": "ioannis",
}
# Words of an affiliation that say nothing about which institution it is.
GENERIC = {"professor", "university", "department", "school", "engineering", "systems", "management", "science",
           "sciences", "research", "distinguished", "operations", "industrial", "director", "institute",
           "technology", "chair", "emeritus", "college", "business", "state", "national", "center", "centre"}


def field_keywords(honor, kind="keywords"):
    """The field words saved for an honor in keywords.json ('keywords' or 'paper_keywords'), or []."""
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "keywords.json")
    with open(path, encoding="utf-8") as f:
        table = json.load(f)
    entry = table.get(honor or "", {})
    entry = table.get(entry.get("same_as"), entry)
    return [k.strip().lower() for k in entry.get(kind, "").split(",") if k.strip()]


def name_words(name):
    """Lowercase name words without accents, titles, degrees or nicknames in brackets or quotes."""
    name = re.sub(r"\(.*?\)|\".*?\"|“.*?”", " ", name or "")
    text = unicodedata.normalize("NFKD", name.lower().translate(FOLD))
    text = "".join(c for c in text if not unicodedata.combining(c))
    text = re.sub(r"[^a-z\s'-]", " ", text).replace("'", "")
    return [w for w in text.split() if w not in SUFFIXES]


def surname(words):
    return words[-1].replace("-", "") if words else ""


def same_given_word(x, y):
    """Two given-name words that can stand for the same name: one is the other's initial, or they are the
    same name once short forms are written out ("Bill", "William"), or one begins the other ("Jon")."""
    x, y = SHORT_FORMS.get(x, x), SHORT_FORMS.get(y, y)
    if len(x) == 1 or len(y) == 1:
        return x[0] == y[0]
    return x == y or (min(len(x), len(y)) >= 3 and (x.startswith(y) or y.startswith(x)))


def given_match(a, b):
    """Compare two given-name word lists. 0: different people, 1: only initials agree, 2: a full given name agrees."""
    if not a or not b:
        return 0
    # Short forms written out, so that "Bill" and "William" also agree in their initial.
    a, b = [SHORT_FORMS.get(w, w) for w in a], [SHORT_FORMS.get(w, w) for w in b]
    full_a, full_b = [w for w in a if len(w) > 1], [w for w in b if len(w) > 1]
    if full_a and full_b:
        common = set(full_a) & set(full_b)
        if not common:
            # "chun-hung" against "chun hung"
            return 2 if "".join(a).replace("-", "") == "".join(b).replace("-", "") else 0
        # The words the two names do not share must not contradict each other: each one of the shorter
        # remainder needs a counterpart in the longer. "Robert A." is not "Robert B.", "John Robert" is not
        # "James Robert"; "E. Burton" and "Burton", or "Mary Elizabeth" and "Mary E.", are fine.
        rest_a, rest_b = [w for w in a if w not in common], [w for w in b if w not in common]
        short, long_ = sorted((rest_a, rest_b), key=len)
        if not all(any(same_given_word(x, y) for y in long_) for x in short):
            return 0
        return 2
    initials_a, initials_b = [w[0] for w in a], [w[0] for w in b]
    short, long_ = (initials_a, initials_b) if not full_a else (initials_b, initials_a)
    return 1 if short == long_[:len(short)] else 0


def one_person(a, b):
    """Could two roll entries name the same person? Rolls spell a name differently now and then ("Darrell
    Duffie" and "Darell Duffie", "Rudy Hirschheim" and "Rudy Hirscheim", "Marshall L. Fisher" and "Marshall
    J. Fisher"), so this is looser than given_match: surnames that are nearly the same, and given names that
    agree, share a full word, or start with nearly the same word."""
    a, b = name_words(a), name_words(b)
    if len(a) < 2 or len(b) < 2:
        return a == b
    if difflib.SequenceMatcher(None, surname(a), surname(b)).ratio() < NEARLY_THE_SAME:
        return False
    given_a, given_b = [SHORT_FORMS.get(w, w) for w in a[:-1]], [SHORT_FORMS.get(w, w) for w in b[:-1]]
    if {w for w in given_a if len(w) > 1} & {w for w in given_b if len(w) > 1}:
        return True
    return (bool(given_match(given_a, given_b))
            or difflib.SequenceMatcher(None, given_a[0], given_b[0]).ratio() >= NEARLY_THE_SAME)


def shared_ids(rows):
    """Scholar IDs that stand under two different people, as [(scholar_id, [names])]. A profile belongs to
    one person, so at least one of the rows is wrong: Google Scholar linked David Romer's textbook to Paul
    Romer's profile, and for a while both economists carried that ID."""
    names = collections.defaultdict(list)
    for r in rows:
        if r.get("scholar_id") and r["name"] not in names[r["scholar_id"]]:
            names[r["scholar_id"]].append(r["name"])
    return [(scholar_id, held) for scholar_id, held in names.items()
            if any(not one_person(x, y) for i, x in enumerate(held) for y in held[i + 1:])]


def same_middle(a, b):
    """Both names carry a middle name or initial, and it agrees."""
    return len(a) > 1 and len(b) > 1 and a[0][0] == b[0][0] and a[1][0] == b[1][0]


def export_pools(directory):
    """Download the three pools with `bq` (once; delete the directory to refresh)."""
    os.makedirs(directory, exist_ok=True)
    # A placeholder token in the environment would override the activated service account.
    env = {k: v for k, v in os.environ.items() if k != "CLOUDSDK_AUTH_ACCESS_TOKEN"}
    for pool, sql in POOL_QUERIES.items():
        path = os.path.join(directory, pool + ".csv")
        if os.path.exists(path):
            continue
        out = subprocess.run(["bq", "query", "--use_legacy_sql=false", "--format=csv", "--max_rows=1000000", sql],
                             check=True, capture_output=True, text=True, env=env).stdout
        with open(path, "w", encoding="utf-8") as f:
            f.write(out[out.find("scholar_id"):])


def load_pools(directory):
    by_surname = collections.defaultdict(list)
    for pool in POOL_QUERIES:
        with open(os.path.join(directory, pool + ".csv"), encoding="utf-8") as f:
            for row in csv.DictReader(f):
                words = name_words(row["name"])
                if len(words) < 2:
                    continue
                text = " ".join(row.get(k) or "" for k in ("affiliation", "interests", "description", "email_domain"))
                by_surname[surname(words)].append({
                    "scholar_id": row["scholar_id"], "name": row["name"], "pool": pool, "words": words,
                    "text": text.lower(), "info": (row.get("affiliation") or row.get("description") or "")[:100],
                    "died": row.get("died") == "true"})
    return by_surname


def institution_words(person):
    """The distinctive words of the roll's affiliation ("Carnegie", "Mellon"), if it gives one."""
    return {w for w in re.findall(r"[a-z]{4,}", (person.get("affiliation") or "").lower()) if w not in GENERIC}


def candidates(person, by_surname, keywords):
    """Candidates for one roll entry, best first; one entry per Scholar ID (the best-ranked pool wins)."""
    words = name_words(person["name"])
    places = institution_words(person)
    found = {}
    for c in by_surname.get(surname(words), []):
        given = given_match(words[:-1], c["words"][:-1])
        if not given:
            continue
        entry = {"scholar_id": c["scholar_id"], "name": c["name"], "pool": c["pool"], "given": given,
                 "keywords": sum(1 for k in keywords if k in c["text"]),
                 # share of the institution's distinctive words found in the candidate's description
                 "affiliation": sum(1 for w in places if w in c["text"]) / len(places) if places else 0.0,
                 "described": bool(c["text"].strip()),
                 "middle": same_middle(words[:-1], c["words"][:-1]), "info": c["info"], "died": c["died"]}
        seen = found.get(c["scholar_id"])
        if seen:
            for key in ("keywords", "affiliation", "described"):
                entry[key] = max(entry[key], seen[key])
            entry["died"] = entry["died"] or seen["died"]
            entry["middle"] = entry["middle"] or seen["middle"]
            if POOL_RANK[seen["pool"]] < POOL_RANK[entry["pool"]]:
                entry.update(pool=seen["pool"], name=seen["name"], info=seen["info"] or entry["info"])
        found[c["scholar_id"]] = entry
    return sorted(found.values(), key=lambda c: (-c["affiliation"], -c["keywords"], -c["given"], POOL_RANK[c["pool"]]))


def confidence(ranked, surname_count, roll_names_institution):
    if not ranked:
        return "none"
    best = ranked[0]
    if len(ranked) != 1 or best["given"] != 2:
        return "review"
    name_sign = surname_count <= RARE_SURNAME or (best["middle"] and surname_count <= COMMON_SURNAME)
    if best["affiliation"] >= AFFILIATION_SHARE:
        return "high"
    if roll_names_institution and best["described"]:
        return "high" if best["keywords"] and name_sign else "review"
    return "high" if best["keywords"] or name_sign else "review"


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("roll", help="CSV with a name column (and optionally affiliation, deceased)")
    parser.add_argument("--keywords", help="comma-separated field words expected in a description "
                                           "(default: the honor's entry in keywords.json)")
    parser.add_argument("--pools", default="/tmp/honor_roll_pools", help="directory for the cached pools")
    parser.add_argument("--honor", help="honor slug (e.g. informs_fellow): also write <roll>_resolved.csv")
    args = parser.parse_args()
    keywords = (field_keywords(args.honor) if args.keywords is None
                else [k.strip().lower() for k in args.keywords.split(",") if k.strip()])
    export_pools(args.pools)
    by_surname = load_pools(args.pools)
    stem = re.sub(r"\.csv$", "", args.roll)
    out_path, resolved_path = stem + "_candidates.csv", stem + "_resolved.csv"
    by_hand, searched = {}, {}
    if args.honor and os.path.exists(resolved_path):
        with open(resolved_path, encoding="utf-8") as f:
            earlier = list(csv.DictReader(f))
        by_hand = {r["name"]: r for r in earlier if r.get("review") in ("hand", "lookup", "gone")}
        searched = {r["name"]: r["note"] for r in earlier if r.get("note", "").startswith("searched")}
    counts, resolved = collections.Counter(), []
    with open(args.roll, encoding="utf-8") as f, open(out_path, "w", newline="", encoding="utf-8") as out:
        writer = csv.writer(out)
        writer.writerow(["name", "confidence", "scholar_id", "match_name", "match_source", "match_info", "died",
                         "other_candidates"])
        for person in csv.DictReader(f):
            ranked = candidates(person, by_surname, keywords)
            people = len({c["scholar_id"] for c in by_surname.get(surname(name_words(person["name"])), [])})
            level = confidence(ranked, people, bool(institution_words(person)))
            counts[level] += 1
            best = ranked[0] if ranked else {}
            others = " || ".join(f"{c['scholar_id']} {c['name']} [{c['pool']}] {c['info'][:50]}" for c in ranked[1:5])
            writer.writerow([person["name"], level, best.get("scholar_id", ""), best.get("name", ""),
                             best.get("pool", ""), best.get("info", ""), int(bool(best.get("died"))), others])
            accepted = level == "high"
            resolved.append(by_hand.get(person["name"]) or {
                "honor": args.honor, "name": person["name"], "year": person.get("year", ""),
                "deceased": person.get("deceased", "0") or "0", "affiliation": person.get("affiliation", ""),
                "scholar_id": best["scholar_id"] if accepted else "",
                "match_source": best["pool"] if accepted else "", "review": "auto" if accepted else "",
                "note": "" if accepted else searched.get(person["name"], ""),
                "source_url": person.get("source_url", "")})
    print(f"{sum(counts.values())} names: {counts['high']} high, {counts['review']} review, {counts['none']} none"
          f" -> {out_path}")
    if args.honor:
        with open(resolved_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=RESOLVED_FIELDS, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(resolved)
        print(f"{sum(1 for r in resolved if r['scholar_id'])} with a Scholar ID ({len(by_hand)} rows kept from the "
              f"hand review and the lookups) -> {resolved_path}")


if __name__ == "__main__":
    main()

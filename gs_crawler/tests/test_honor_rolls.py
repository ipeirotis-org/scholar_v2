"""Name matching of the honor-roll scripts (scripts/honor_rolls): wrong matches put the wrong person in the
crawl queue, so the rules are tested here, where CI runs."""
import csv
import glob
import os
import sys

import pytest

ROLLS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "scripts", "honor_rolls")
sys.path.insert(0, ROLLS)

import lookup_roll  # noqa: E402
import match_roll  # noqa: E402
import queue_roll  # noqa: E402


def given(a, b):
    return match_roll.given_match(match_roll.name_words(a), match_roll.name_words(b))


@pytest.mark.parametrize("a, b", [
    ("John Robert", "John Robert"),
    ("Mary Elizabeth", "Mary E."),
    ("E. Burton", "Burton"),            # known by the middle name
    ("Hsing Kenneth", "Kenneth"),
    ("Richard Thomas", "Richard"),
    ("Bill", "William"),                # a short form that changes the initial
    ("Bob J.", "Robert"),
    ("Steven M.", "Stephen"),
    ("Chun-Hung", "Chun Hung"),
    ("Jon Robert", "Jonathan Robert"),
])
def test_given_names_that_agree_in_full(a, b):
    assert given(a, b) == 2
    assert given(b, a) == 2


@pytest.mark.parametrize("a, b", [
    ("John Robert", "James Robert"),    # a shared middle name does not make them one person
    ("Robert A.", "Robert B."),
    ("Richard Thomas", "Richard A."),
    ("A. Robert", "B. Robert"),
    ("John Q. Robert", "James Q. Robert"),
    ("Nancy", "Norma"),
    ("Bill", "Robert"),
])
def test_given_names_of_different_people(a, b):
    assert given(a, b) == 0
    assert given(b, a) == 0


@pytest.mark.parametrize("a, b", [("W. B.", "Warren B."), ("Warren", "W."), ("Bill", "W."), ("J.", "John Robert")])
def test_given_names_that_agree_only_in_initials(a, b):
    assert given(a, b) == 1
    assert given(b, a) == 1


def test_initials_in_another_order_do_not_agree():
    assert given("B. W.", "Warren B.") == 0


def test_a_single_candidate_with_a_rare_surname_and_the_full_name_is_accepted():
    best = {"given": 2, "middle": False, "affiliation": 0.0, "keywords": 0, "described": False}
    assert match_roll.confidence([best], 1, False) == "high"
    assert match_roll.confidence([best], 50, False) == "review"
    assert match_roll.confidence([best, dict(best)], 1, False) == "review"
    assert match_roll.confidence([], 1, False) == "none"


def test_every_honor_on_file_has_field_words():
    rolls = os.path.join(os.path.dirname(match_roll.__file__), "data")
    honors = set()
    for name in os.listdir(rolls):
        if name.endswith("_resolved.csv"):
            with open(os.path.join(rolls, name), encoding="utf-8") as f:
                f.readline()
                honors.add(f.readline().split(",")[0])
    assert honors
    for honor in honors:
        assert match_roll.field_keywords(honor), honor
        assert match_roll.field_keywords(honor, "paper_keywords"), honor


# --- lookup_roll: judging what a Google Scholar search returned ---

FIELD = ["operations research", "queue", "inventory"]


def profile(scholar_id, name, citedby=5000, affiliation="", email=""):
    return {"scholar_id": scholar_id, "name": name, "affiliation": affiliation, "email_domain": email,
            "citedby": citedby, "hindex": None, "source": "gs_live"}


def byline(scholar_id, name, title="a paper"):
    return {"scholar_id": scholar_id, "name": name, "affiliation": f"Author of “{title}”", "email_domain": "",
            "citedby": None, "hindex": None, "source": "gs_live"}


def papers(scholar_id, *texts):
    return [{"text": t, "author_ids": [scholar_id]} for t in texts]


def judge(name, candidates, found_papers, surname_count=100, affiliation=""):
    person = {"name": name, "affiliation": affiliation}
    ranked = lookup_roll.rank(person, {"candidates": candidates, "papers": found_papers}, ["operations"], FIELD)
    return lookup_roll.lookup_confidence(ranked, surname_count, bool(affiliation)), ranked


def test_candidate_names_as_google_scholar_prints_them():
    assert lookup_roll.candidate_words("BF Hobbs") == ["b", "f", "hobbs"]
    assert lookup_roll.candidate_words("Keng L. SIAU") == ["keng", "l", "siau"]
    assert lookup_roll.candidate_words("Prof. Paul Benjamin Lowry") == ["paul", "benjamin", "lowry"]
    assert lookup_roll.candidate_words("Li") == ["li"]  # a two-letter surname is not a block of initials


def test_a_profile_with_papers_in_the_field_is_accepted():
    level, ranked = judge("Jane Smith", [profile("A", "Jane Smith")],
                          papers("A", "Queues in heavy traffic | Operations Research, 1999", "An inventory model"))
    assert level == "high"
    assert ranked[0]["scholar_id"] == "A" and ranked[0]["field_papers"] == 2


def test_a_namesake_in_another_field_is_left_for_review():
    level, _ = judge("Jane Smith", [profile("A", "Jane Smith", affiliation="Professor of Neurobiology")],
                     papers("A", "Cortical maps", "Synaptic plasticity", "Neurons in the retina"), surname_count=1)
    assert level == "review"


def test_the_namesake_without_field_papers_does_not_block_the_one_with_them():
    people = [profile("B", "Jane Smith", citedby=90000), profile("A", "Jane A. Smith")]
    four = papers("A", "Queues in heavy traffic", "An inventory model", "A queue with vacations", "Inventory pooling")
    level, ranked = judge("Jane Smith", people, four + papers("B", "Cortical maps"))
    assert level == "high"
    assert ranked[0]["scholar_id"] == "A"
    # two papers are enough for a lone profile, not among namesakes
    assert judge("Jane Smith", people, four[:2] + papers("B", "Cortical maps"))[0] == "review"
    assert judge("Jane Smith", people[1:], four[:2])[0] == "high"


def test_two_namesakes_who_both_publish_in_the_field_are_left_for_review():
    level, _ = judge(
        "Jane Smith", [profile("A", "Jane Smith"), profile("B", "Jane Smith")],
        papers("A", "Queues in heavy traffic", "An inventory model") + papers("B", "A queue with vacations"))
    assert level == "review"


def test_a_profile_with_few_citations_is_left_for_review():
    level, _ = judge("Jane Smith", [profile("A", "Jane Smith", citedby=120)],
                     papers("A", "Queues in heavy traffic", "An inventory model"))
    assert level == "review"


def test_an_author_known_from_bylines_needs_two_initials_or_a_rare_surname():
    found = papers("A", "Queues in heavy traffic", "An inventory model")
    assert judge("Warren B. Powell", [byline("A", "WB Powell")], found)[0] == "high"
    assert judge("Warren Powell", [byline("A", "W Powell")], found)[0] == "review"
    assert judge("Warren Powell", [byline("A", "W Powell")], found, surname_count=2)[0] == "high"


def test_a_different_first_name_is_not_a_candidate():
    level, ranked = judge("Jane Smith", [profile("A", "Joan Smith")], papers("A", "Queues", "An inventory model"))
    assert level == "none" and not ranked


def test_a_surname_printed_in_two_words_is_recognized():
    level, _ = judge("Aharon Ben-Tal", [profile("A", "a ben tal", email="technion.ac.il")],
                     papers("A", "Robust optimization | Operations Research", "An inventory model"), surname_count=1)
    assert level == "high"


def test_what_a_lone_profile_says_of_itself_has_to_fit():
    found = papers("A", "A queue")  # one paper in the field is not enough by itself
    linguist = profile("A", "Jane Smith", affiliation="Professor of Linguistics, Some University")
    assert judge("Jane Smith", [linguist], found, surname_count=1)[0] == "review"
    fits = profile("A", "Jane Smith", affiliation="Professor of Operations, Some University")
    assert judge("Jane Smith", [fits], found, surname_count=100)[0] == "high"
    silent = profile("A", "Jane Smith")
    assert judge("Jane Smith", [silent], found, surname_count=1)[0] == "high"


# --- one profile, one person ---

@pytest.mark.parametrize("a, b", [
    ("Darrell Duffie", "Darell Duffie"),
    ("Rudy Hirschheim", "Rudy Hirscheim"),
    ("Marshall L. Fisher", "Marshall J. Fisher"),
    ("Luk Van Wassenhove", "Luk Von Wassenhove"),
    ("Bill Cooper", "William W. Cooper"),
    ("Nancy Adler", "Nancy Adler"),
])
def test_two_spellings_of_one_name(a, b):
    assert match_roll.one_person(a, b)


@pytest.mark.parametrize("a, b", [
    ("David Romer", "Paul Romer"),
    ("David Romer", "Christina Romer"),
    ("David Romer", "David Kreps"),
    ("David Romer", "Daniel Romer"),
])
def test_two_people(a, b):
    assert not match_roll.one_person(a, b)


def test_an_id_under_two_people_is_reported():
    rows = [{"name": "David Romer", "scholar_id": "b5oj894AAAAJ"}, {"name": "Paul Romer", "scholar_id": "b5oj894AAAAJ"},
            {"name": "Darrell Duffie", "scholar_id": "ElAtiUsAAAAJ"}, {"name": "Darell Duffie", "scholar_id": "ElAtiUsAAAAJ"},
            {"name": "Christina Romer", "scholar_id": ""}, {"name": "Claudia Goldin", "scholar_id": ""}]
    assert match_roll.shared_ids(rows) == [("b5oj894AAAAJ", ["David Romer", "Paul Romer"])]


def test_no_profile_stands_for_two_people_on_the_committed_rolls():
    rows = []
    for path in sorted(glob.glob(os.path.join(ROLLS, "data", "*_resolved.csv"))):
        with open(path, encoding="utf-8") as f:
            rows += list(csv.DictReader(f))
    assert len(rows) > 3000
    assert match_roll.shared_ids(rows) == []


def test_a_roll_with_an_id_under_two_people_is_not_loaded(tmp_path):
    path = tmp_path / "x_resolved.csv"
    path.write_text("honor,name,year,deceased,affiliation,scholar_id,match_source,review,note,source_url\n"
                    "x_fellow,David Romer,,0,,b5oj894AAAAJ,gs_search,hand,,\n"
                    "x_fellow,Paul Romer,,0,,b5oj894AAAAJ,gs_search,lookup,,\n", encoding="utf-8")
    with pytest.raises(SystemExit, match="b5oj894AAAAJ: David Romer, Paul Romer"):
        queue_roll.read_roll(str(path))


# --- lookup_roll: which rows a run touches ---

def roll_row(name, scholar_id="", review="", note="", deceased="0"):
    return {"honor": "informs_fellow", "name": name, "year": "", "deceased": deceased, "affiliation": "",
            "scholar_id": scholar_id, "match_source": "gs_search" if review == "lookup" else "", "review": review,
            "note": note, "source_url": ""}


def test_only_unsearched_living_names_are_looked_up():
    rows = [roll_row("Ann Queue"), roll_row("Ben Queue", note="searched 2027-01-02: no profile found"),
            roll_row("Cal Queue", "cccccccAAAAJ", "lookup"), roll_row("Dee Queue", "dddddddAAAAJ", "auto"),
            roll_row("Eve Queue", deceased="1"), roll_row("Madonna")]
    assert [r["name"] for r in lookup_roll.to_look_up(rows)] == ["Ann Queue"]
    assert [r["name"] for r in lookup_roll.to_look_up(rows, again=True)] == ["Ann Queue", "Ben Queue", "Cal Queue"]


def test_a_limited_rerun_leaves_the_other_rows_as_they_were():
    rows = [roll_row("Ann Queue", "aaaaaaaAAAAJ", "lookup"), roll_row("Cal Queue", "cccccccAAAAJ", "lookup"),
            roll_row("Fay Queue", "fffffffAAAAJ", "lookup", lookup_roll.HAND_PREFIX + "the candidate is a namesake")]
    before = [dict(r) for r in rows]
    todo = lookup_roll.to_look_up(rows, again=True, limit=1)
    assert [r["name"] for r in todo] == ["Ann Queue"]
    assert rows == before  # choosing the batch changes nothing: a failed search leaves an earlier match too
    found = {"candidates": [profile("aaaaaaaAAAAJ", "Ann Queue")], "papers": []}
    level, _ = lookup_roll.judge(rows[0], found, rows, ["operations"], FIELD, 100, "2027-01-03")
    assert level == "review"  # judged anew: no papers in the field this time
    assert rows[0]["scholar_id"] == "" and rows[0]["note"] == "searched 2027-01-03: 1 candidates, none certain"
    assert rows[1:] == before[1:]


def test_a_rerun_restores_the_hand_review_that_a_lookup_replaced():
    row = roll_row("Fay Queue", "fffffffAAAAJ", "lookup",
                   lookup_roll.HAND_PREFIX + "the candidate (gggggggAAAAJ) is a namesake")
    level, _ = lookup_roll.judge(row, {"candidates": [], "papers": []}, [row], ["operations"], FIELD, 100,
                                 "2027-01-03")
    assert level == "none"
    assert (row["scholar_id"], row["review"]) == ("", "hand")
    assert row["note"] == "the candidate (gggggggAAAAJ) is a namesake | searched 2027-01-03: no profile found"


def test_an_id_held_by_another_person_on_the_roll_is_not_accepted():
    found = {"candidates": [byline("ppppppqAAAAJ", "DH Queue")],
             "papers": papers("ppppppqAAAAJ", "A queue | DH Queue - Operations Research", "An inventory | DH Queue")}
    alone = roll_row("David H. Queue")
    assert lookup_roll.judge(alone, found, [alone], ["operations"], FIELD, 100, "2027-01-03")[0] == "high"
    other, row = roll_row("Paul Queue", "ppppppqAAAAJ", "lookup"), roll_row("David H. Queue")
    assert lookup_roll.judge(row, found, [other, row], ["operations"], FIELD, 100, "2027-01-03")[0] == "review"
    assert row["scholar_id"] == "" and other["scholar_id"] == "ppppppqAAAAJ"


# --- an ID with no profile behind it any more ---

def test_a_row_whose_id_is_gone_loses_it_and_is_searched():
    rows = [roll_row("Ann Queue", "aaaaaaaAAAAJ", "auto"), roll_row("Ben Queue", "bbbbbbbAAAAJ", "hand", "picked by hand"),
            roll_row("Cal Queue", "cccccccAAAAJ", "auto")]
    rows[0]["match_source"], rows[1]["match_source"] = "wikidata", "coauthor"
    assert lookup_roll.mark_gone(rows, {"aaaaaaaAAAAJ", "bbbbbbbAAAAJ", "zzzzzzzAAAAJ"}, "2027-01-02") == 2
    assert (rows[0]["scholar_id"], rows[0]["match_source"], rows[0]["review"]) == ("", "", "gone")
    assert rows[0]["note"] == "no profile any more: aaaaaaaAAAAJ (from wikidata), checked 2027-01-02"
    assert rows[1]["note"] == ("no profile any more: bbbbbbbAAAAJ (from coauthor), checked 2027-01-02"
                               "; earlier note: picked by hand")
    assert rows[2]["scholar_id"] == "cccccccAAAAJ"
    assert [r["name"] for r in lookup_roll.to_look_up(rows)] == ["Ann Queue", "Ben Queue"]


def test_the_gone_id_is_not_proposed_again_and_a_new_profile_keeps_the_note():
    gone_note = "no profile any more: aaaaaaaAAAAJ (from wikidata), checked 2027-01-02"
    in_field = ["A queue | Operations Research", "An inventory | Management Science"]
    old_only = {"candidates": [profile("aaaaaaaAAAAJ", "Ann Queue")], "papers": papers("aaaaaaaAAAAJ", *in_field)}
    row = roll_row("Ann Queue", review="gone", note=gone_note)
    assert lookup_roll.judge(row, old_only, [row], ["operations"], FIELD, 100, "2027-01-03")[0] == "none"
    assert (row["scholar_id"], row["review"]) == ("", "gone")
    assert row["note"] == gone_note + " | searched 2027-01-03: no profile found"

    with_new = {"candidates": old_only["candidates"] + [profile("nnnnnnnAAAAJ", "Ann Queue")],
                "papers": papers("nnnnnnnAAAAJ", *in_field)}
    row = roll_row("Ann Queue", review="gone", note=gone_note)
    assert lookup_roll.judge(row, with_new, [row], ["operations"], FIELD, 100, "2027-01-03")[0] == "high"
    assert (row["scholar_id"], row["review"], row["note"]) == ("nnnnnnnAAAAJ", "lookup", gone_note)
    lookup_roll.without_lookup(row)  # a re-run starts from the row as it stood before the lookup
    assert (row["scholar_id"], row["review"], row["note"]) == ("", "gone", gone_note)


def test_a_search_made_before_the_id_went_is_not_used_again(tmp_path, monkeypatch):
    gone_note = "no profile any more: aaaaaaaAAAAJ (from gs_search), checked 2027-01-02"
    row = roll_row("Ann Queue", review="gone", note=gone_note)
    assert lookup_roll.needs_fresh_search(row)
    # Once the name has been searched since, or a lookup has found a new profile, the cache is current.
    assert not lookup_roll.needs_fresh_search(dict(row, note=gone_note + " | searched 2027-01-03: no profile found"))
    assert not lookup_roll.needs_fresh_search(dict(row, review="lookup", scholar_id="nnnnnnnAAAAJ"))
    assert not lookup_roll.needs_fresh_search(roll_row("Ben Queue"))

    calls = []

    class Response:
        def json(self):
            return {"search_metadata": {"status": "Success"}, "organic_results": [
                {"title": "A queue", "publication_info": {"summary": "A Queue - Operations Research",
                                                          "authors": [{"author_id": "nnnnnnnAAAAJ"}]}}]}

    monkeypatch.setattr(lookup_roll.requests, "get", lambda *a, **k: calls.append(1) or Response())
    path = lookup_roll.cache_path(str(tmp_path), "Ann Queue")
    with open(path, "w", encoding="utf-8") as f:
        f.write('{"query": "Ann Queue", "candidates": [], "papers": [{"text": "old", "author_ids": ["aaaaaaaAAAAJ"]}]}')
    found, paid = lookup_roll.search("Ann Queue", "key", str(tmp_path))
    assert (found["papers"][0]["text"], paid, calls) == ("old", False, [])
    found, paid = lookup_roll.search("Ann Queue", "key", str(tmp_path), fresh=True)
    assert (found["papers"][0]["author_ids"], paid, calls) == (["nnnnnnnAAAAJ"], True, [1])
    found, paid = lookup_roll.search("Ann Queue", "key", str(tmp_path))  # the new search is the cached one now
    assert (found["papers"][0]["author_ids"], paid, calls) == (["nnnnnnnAAAAJ"], False, [1])


def test_a_gone_row_drops_the_outcome_of_an_earlier_search():
    row = roll_row("Ann Queue", "aaaaaaaAAAAJ", "hand", "picked by hand | searched 2026-12-20: 2 candidates, none certain")
    row["match_source"] = "coauthor"
    assert lookup_roll.mark_gone([row], {"aaaaaaaAAAAJ"}, "2027-01-02") == 1
    assert row["note"] == ("no profile any more: aaaaaaaAAAAJ (from coauthor), checked 2027-01-02"
                           "; earlier note: picked by hand")
    assert lookup_roll.to_look_up([row]) == [row] and lookup_roll.needs_fresh_search(row)

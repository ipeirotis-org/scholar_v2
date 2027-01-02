"""Name matching of the honor-roll scripts (scripts/honor_rolls): wrong matches put the wrong person in the
crawl queue, so the rules are tested here, where CI runs."""
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "scripts", "honor_rolls"))

import lookup_roll  # noqa: E402
import match_roll  # noqa: E402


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

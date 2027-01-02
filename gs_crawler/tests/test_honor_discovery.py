"""Tests for honor_discovery.py: the report of honors the registry does not track yet."""

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
import requests
from google.api_core.exceptions import NotFound

from gs_crawler import honor_discovery as discovery
from gs_crawler import honors_registry, honors_reviewed, main
from gs_crawler.wikidata import WikidataError

WD = "http://www.wikidata.org/entity/"


def gs(n):
    """A Google Scholar ID (12 characters) for person n."""
    return f"AAAAAAAAAA{n:02d}"


def _honor(**changes):
    row = {"honor": "acm_fellow", "name": "ACM Fellow", "kind": "fellowship", "field": "Computer Science",
           "roster": "wikidata", "wikidata": "Q18748039", "source_url": "", "official_count": "",
           "official_scope": "", "official_as_of": "", "official_source": "", "note": ""}
    row.update(changes)
    return row


REGISTRY = tuple(honors_registry.parse([
    _honor(),
    _honor(honor="nas_member", name="National Academy of Sciences (US)", kind="academy", field="All fields",
           wikidata="Q270794"),
    _honor(honor="abel_prize", name="Abel Prize", kind="prize", field="Mathematics & Statistics",
           wikidata="Q188184"),
]))


def _reviewed(*rows):
    base = {"name": "", "body": "", "field": "All fields", "kind": "prize", "status": "lead", "wikidata": "",
            "roster_url": "https://example.org/roll", "roster_form": "single page", "holders": "", "note": "n/a",
            "reviewed_on": "2027-01-02"}
    return tuple(honors_reviewed.parse([{**base, **row} for row in rows], registry=REGISTRY))


def _item(qid, name="", classes=(), bodies=(), holders=0, **more):
    return discovery.Item(qid=qid, name=name, classes=tuple(classes), bodies=tuple(bodies), holders=holders, **more)


def _people(*numbers, member=False, died=()):
    return {f"Q{n}": {"ids": {gs(n)}, "died": n in died, "member": member} for n in numbers}


class TestQueries:
    def test_the_census_reads_awards_and_memberships_of_people_with_a_scholar_id(self):
        sql = discovery.statements_query()
        for part in ("wdt:P1960", "wdt:P31 wd:Q5", "wdt:P166", "wdt:P463", "wdt:P570"):
            assert part in sql

    def test_the_items_query_names_every_item_once_in_order(self):
        sql = discovery.items_query({"Q9", "Q10", "Q2"})
        assert "VALUES ?h { wd:Q10 wd:Q2 wd:Q9 }" in sql
        for part in ("rdfs:label", "schema:description", "wdt:P1027", "wdt:P17", "COUNT(DISTINCT ?p)"):
            assert part in sql

    def test_the_groups_query_pairs_each_key_with_its_items(self):
        sql = discovery.groups_query({"0": ("Q845333", "Q968876"), "1": ("Q1094530",)})
        assert 'VALUES (?key ?h) { ("0" wd:Q845333) ("0" wd:Q968876) ("1" wd:Q1094530) }' in sql
        assert "COUNT(DISTINCT ?p)" in sql and "GROUP BY ?key" in sql

    def test_the_authors_query_joins_fields_scores_and_wikidata(self):
        sql = discovery.authors_query()
        for table in ("gs_data.authors_latest", "gs_statistics.author_fields",
                      "gs_statistics.ranked_author_pip_scores_current", "gs_data.wikidata_authors"):
            assert table in sql

    def test_tracked_people_come_from_wikidata_and_from_the_society_rolls(self):
        sql = discovery.tracked_query()
        assert "gs_data.wikidata_honor_holders" in sql and "gs_data.honor_rolls" in sql


class TestParsing:
    def test_statements(self):
        text = "\n".join([
            "p,g,h,prop,death",
            f"{WD}Q1,{gs(1)},{WD}Q900,P166,",
            f"{WD}Q2,{gs(2)},{WD}Q901,P463,1999-04-01T00:00:00Z",
            f"{WD}Q3,not-an-id,{WD}Q900,P166,",                 # a Scholar ID that is not one
            f"{WD}Q4,{gs(4)},_:unknown-value,P166,",            # "unknown value" as the honor
        ])
        assert discovery.parse_statements(text) == [
            ("Q1", gs(1), "Q900", False, False),
            ("Q2", gs(2), "Q901", True, True),
        ]

    def test_items_fold_their_rows(self):
        text = "\n".join([
            "h,label,description,class,by,byLabel,country,holders",
            f"{WD}Q900,Fellow of X,a fellowship,Fellowship Award,{WD}Q50,Society X,Denmark,120",
            f"{WD}Q900,Fellow of X,a fellowship,science award,{WD}Q50,Society X,Denmark,120",
            f"{WD}Q900,Fellow of X,a fellowship,science award,{WD}Q51,,Denmark,120",
            f"{WD}Q901,,,,,,,7",
        ])
        items = discovery.parse_items(text)
        assert items["Q900"] == discovery.Item(
            qid="Q900", name="Fellow of X", description="a fellowship", classes=("fellowship award", "science award"),
            bodies=(("Q50", "Society X"), ("Q51", "")), country="Denmark", holders=120)
        assert items["Q901"] == discovery.Item(qid="Q901", holders=7)


class TestQlever:
    def _session(self, *responses):
        session = MagicMock()
        session.post.side_effect = list(responses)
        return session

    def test_an_answer(self):
        session = self._session(SimpleNamespace(status_code=200, text="h\n"))
        assert discovery._qlever(session, "SELECT 1") == "h\n"
        assert session.post.call_args.kwargs["data"] == {"query": "SELECT 1"}
        assert session.post.call_args.kwargs["headers"]["Accept"] == "text/csv"

    def test_a_spent_budget_is_waited_out(self):
        busy = SimpleNamespace(status_code=429, text='{"exception": "... Please retry in 42s"}')
        session = self._session(busy, SimpleNamespace(status_code=200, text="ok"))
        waits = []
        assert discovery._qlever(session, "q", sleep=waits.append) == "ok"
        assert waits == [43]

    def test_the_wait_is_capped(self):
        busy = SimpleNamespace(status_code=429, text="Please retry in 3000s")
        session = self._session(busy, SimpleNamespace(status_code=200, text="ok"))
        waits = []
        discovery._qlever(session, "q", sleep=waits.append)
        assert waits == [discovery.QLEVER_MAX_WAIT]

    def test_it_gives_up_after_a_few_waits(self):
        busy = SimpleNamespace(status_code=429, text="no hint")
        session = self._session(*[busy] * discovery.QLEVER_ATTEMPTS)
        waits = []
        with pytest.raises(WikidataError, match="HTTP 429"):
            discovery._qlever(session, "q", sleep=waits.append)
        assert waits == [30] * (discovery.QLEVER_ATTEMPTS - 1)

    def test_another_error_is_not_retried(self):
        session = self._session(SimpleNamespace(status_code=500, text=""))
        with pytest.raises(WikidataError, match="HTTP 500"):
            discovery._qlever(session, "q")
        assert session.post.call_count == 1

    def test_no_connection(self):
        session = MagicMock()
        session.post.side_effect = requests.ConnectionError("down")
        with pytest.raises(WikidataError, match="ConnectionError"):
            discovery._qlever(session, "q")

    def test_a_short_census_is_refused(self):
        session = self._session(SimpleNamespace(status_code=200, text=f"p,g,h,prop,death\n{WD}Q1,{gs(1)},{WD}Q9,P166,\n"))
        with pytest.raises(WikidataError, match="incomplete: 1 statements"):
            discovery.fetch_statements(session)

    def test_leads_with_several_items_are_counted_once(self):
        reviewed = _reviewed({"name": "Wolf Prize", "wikidata": "Q845333|Q968876"},
                             {"name": "Kavli Prize", "wikidata": "Q1094530|Q18889778"},
                             {"name": "Priestley Medal", "wikidata": "Q826100"},     # one item: nothing to add up
                             {"name": "No prize", "status": "rejected", "wikidata": "Q1|Q2"})
        session = self._session(SimpleNamespace(status_code=200, text="key,holders\n1,83\n0,329\n7,5\n"))
        assert discovery.fetch_lead_holders(session, reviewed) == {"Wolf Prize": 329, "Kavli Prize": 83}
        asked = session.post.call_args.kwargs["data"]["query"]
        assert '("0" wd:Q845333) ("0" wd:Q968876) ("1" wd:Q1094530) ("1" wd:Q18889778)' in asked
        assert "Q826100" not in asked and "wd:Q1)" not in asked

    def test_a_failed_count_of_the_leads_is_only_logged(self, caplog):
        reviewed = _reviewed({"name": "Wolf Prize", "wikidata": "Q845333|Q968876"})
        session = self._session(SimpleNamespace(status_code=500, text=""))
        assert discovery.fetch_lead_holders(session, reviewed) == {}
        assert "not counted" in caplog.text

    def test_no_lead_with_several_items_no_query(self):
        session = MagicMock()
        assert discovery.fetch_lead_holders(session, _reviewed({"name": "Priestley Medal", "wikidata": "Q826100"})) == {}
        session.post.assert_not_called()

    def test_no_items_no_query(self):
        session = MagicMock()
        assert discovery.fetch_items(session, set()) == {}
        session.post.assert_not_called()


class TestCensus:
    def test_a_person_counts_once_per_honor(self):
        holders = discovery.census([
            ("Q1", gs(1), "Q900", False, False),
            ("Q1", gs(2), "Q900", False, True),    # the same person under a second Scholar ID
            ("Q3", gs(3), "Q900", True, False),
        ])
        assert holders["Q900"]["Q1"] == {"ids": {gs(1), gs(2)}, "died": True, "member": False}
        assert holders["Q900"]["Q3"]["member"] is True

    def test_an_award_and_a_membership_of_one_body_make_an_award(self):
        holders = discovery.census([("Q1", gs(1), "Q900", True, False), ("Q1", gs(1), "Q900", False, False)])
        assert holders["Q900"]["Q1"]["member"] is False


class TestNames:
    @pytest.mark.parametrize("name, core", [
        ("Fellow of the Royal Society", "royal society"),
        ("Royal Society", "royal society"),
        ("Fellow or Foreign Member of the Royal Society", "royal society"),
        ("Member of the National Academy of Medicine", "national academy of medicine"),
        ("National Academy of Medicine (US)", "national academy of medicine"),
        ("Corresponding Fellow of the British Academy", "british academy"),
        ("ACM Fellow", "acm"),
        ("Académie des sciences", "academie des sciences"),
        ("Fellow of the Royal Society of Chemistry", "royal society of chemistry"),
        ("Associate Fellow of the African Academy of Sciences", "associate fellow of the african academy of sciences"),
        ("", ""),
    ])
    def test_core_name(self, name, core):
        assert discovery.core_name(name) == core

    def _tracked(self):
        items = {
            "Q18748039": _item("Q18748039", "ACM Fellow", bodies=[("Q127992", "Association for Computing Machinery")]),
            "Q270794": _item("Q270794", "National Academy of Sciences"),
            "Q188184": _item("Q188184", "Abel Prize", bodies=[("Q1423356", "Norwegian Academy of Science and Letters")]),
        }
        names, bodies = discovery.tracked_names(REGISTRY, items)
        return names, bodies, honors_registry.by_wikidata_item(REGISTRY)

    def test_the_body_of_a_tracked_fellowship(self):
        names, bodies, tracked = self._tracked()
        item = _item("Q127992", "Association for Computing Machinery")
        assert discovery.related_honor(item, "", names, bodies, tracked) == "acm_fellow"

    def test_the_same_name_once_the_role_is_set_aside(self):
        names, bodies, tracked = self._tracked()
        item = _item("Q58837332", "Member of the National Academy of Sciences")
        assert discovery.related_honor(item, "academy", names, bodies, tracked) == "nas_member"

    def test_a_fellowship_conferred_by_a_tracked_academy(self):
        names, bodies, tracked = self._tracked()
        item = _item("Q77", "NAS international associate", bodies=[("Q270794", "National Academy of Sciences")])
        assert discovery.related_honor(item, "fellowship", names, bodies, tracked) == "nas_member"
        # A prize the academy gives is another honor.
        assert discovery.related_honor(item, "prize", names, bodies, tracked) == ""

    def test_the_academy_behind_a_tracked_prize_is_another_honor(self):
        names, bodies, tracked = self._tracked()
        item = _item("Q1423356", "Norwegian Academy of Science and Letters")
        assert discovery.related_honor(item, "academy", names, bodies, tracked) == ""

    def test_an_unrelated_honor(self):
        names, bodies, tracked = self._tracked()
        assert discovery.related_honor(_item("Q5", "Fellow of the Royal Society of Chemistry"), "fellowship",
                                       names, bodies, tracked) == ""

    def test_any_item_of_a_merged_honor_counts(self):
        names, bodies, tracked = self._tracked()
        item = _item("Q5|Q127992", "Something else")
        assert discovery.related_honor(item, "", names, bodies, tracked) == "acm_fellow"


class TestScreen:
    @pytest.mark.parametrize("name, classes, member_share, reason", [
        ("Officer of the Order of Australia", ["grade of an order"], 0, discovery.SCREEN_ORDER),
        ("Knight of the Legion of Honour", [], 0, discovery.SCREEN_ORDER),
        ("Honored Scientist of Ukraine", ["honorary title of ukraine"], 0, discovery.SCREEN_ORDER),
        ("Silver Cross of Merit", ["class of award"], 0, discovery.SCREEN_ORDER),
        ("Honorary Diploma of the Cabinet of Ministers", ["certificate of honour"], 0, discovery.SCREEN_ORDER),
        ("honorary doctorate of Hasselt University", ["award"], 0, discovery.SCREEN_DEGREE),
        ("Rhodes Scholarship", ["scholarship"], 0, discovery.SCREEN_GRANT),
        ("Packard Fellowship for Science and Engineering", ["fellowship grant"], 0, discovery.SCREEN_GRANT),
        ("National Science Foundation CAREER Award", ["group of awards"], 0, discovery.SCREEN_GRANT),
        ("Presidential Early Career Award for Scientists and Engineers", ["science award"], 0, discovery.SCREEN_EARLY),
        ("Global Young Academy", ["academy of sciences"], 1, discovery.SCREEN_EARLY),
        ("Innovators Under 35", ["award"], 0, discovery.SCREEN_EARLY),
        ("Arnold Zellner Thesis Award", ["thesis award"], 0, discovery.SCREEN_EARLY),
        ("Plasma Physics Division PhD Research Award", ["physics award"], 0, discovery.SCREEN_EARLY),
        ("Forbes 30 Under 30", ["award", "list"], 0, discovery.SCREEN_EARLY),
        ("BBC 100 Women list", ["list"], 0, discovery.SCREEN_LIST),
        ("Ig Nobel Prize", ["ironic award"], 0, discovery.SCREEN_LIST),
        ("Best Paper Award", [], 0, discovery.SCREEN_LIST),
        ("International Astronomical Union", ["scientific organization"], 1, discovery.SCREEN_MEMBERSHIP),
        # A society that publishes is an "academic publisher" on Wikidata: not an academy.
        ("American Astronomical Society", ["academic publisher"], 1, discovery.SCREEN_MEMBERSHIP),
        ("", ["award"], 0, discovery.SCREEN_UNNAMED),
        ("Royal Danish Academy of Sciences and Letters", ["academy of sciences"], 1, ""),
        ("Fellow of the Royal Academy of Engineering", ["fellowship award"], 0, ""),
        ("Fellow of the Academy of Social Sciences", ["title of honor", "fellowship award"], 0, ""),
        ("Israel Prize", ["award"], 0, ""),
        ("State Prize of Ukraine in Science and Technology", ["science award", "state prize"], 0, ""),
    ])
    def test_what_wikidata_says_an_item_is(self, name, classes, member_share, reason):
        assert discovery.screen(_item("Q1", name, classes), member_share) == reason

    def test_the_members_of_the_body_behind_a_tracked_fellowship_are_not_its_fellows(self):
        acm = _item("Q127992", "Association for Computing Machinery", ["scientific society"])
        assert discovery.screen(acm, 1.0, related_kind="fellowship") == discovery.SCREEN_TRACKED_BODY

    def test_the_members_of_a_tracked_academy_hold_the_honor(self):
        academy = _item("Q514105", "Australian Academy of Science", ["academy of sciences"])
        assert discovery.screen(academy, 1.0, related_kind="academy") == ""

    def test_a_second_award_item_of_a_tracked_honor_is_kept(self):
        award = _item("Q58837332", "Member of the National Academy of Medicine", ["fellowship award"])
        assert discovery.screen(award, 0.0, related_kind="academy") == ""

    @pytest.mark.parametrize("name, classes, member_share, kind", [
        ("Royal Danish Academy of Sciences and Letters", ["academy of sciences"], 1, "academy"),
        ("Fellow of the Australian Academy of Health and Medical Sciences", ["fellowship award"], 0, "academy"),
        ("Academy Award of the Hungarian Academy of Sciences", ["science award"], 0, "prize"),
        ("ISCB Fellow", ["fellowship award"], 0, "fellowship"),
        ("Fellow of the Royal Society of Chemistry", ["chemistry award"], 0, "fellowship"),
        ("APS William James Fellow Award", ["award"], 0, "prize"),
        ("Israel Prize", ["award"], 0, "prize"),
        ("Philip Leverhulme Prize", ["science award", "early career award"], 0, "early_career"),
        ("International Astronomical Union", ["scientific organization"], 1, ""),
    ])
    def test_kind_guess(self, name, classes, member_share, kind):
        assert discovery.kind_guess(_item("Q1", name, classes), member_share) == kind


class TestFieldGuess:
    def test_from_the_holders_in_the_dataset(self):
        counts = discovery.Counter({"Psychology & Cognitive Science": 18, "Medicine & Health": 2})
        assert discovery.field_guess(counts, _item("Q1", "Boyd McCandless Award")) == \
            ("Psychology & Cognitive Science", "holders")

    def test_two_fields(self):
        counts = discovery.Counter({"Biology & Neuroscience": 14, "Engineering": 15, "Computer Science": 3})
        assert discovery.field_guess(counts, _item("Q1", "AIMBE Fellow")) == \
            ("Engineering | Biology & Neuroscience", "holders")

    def test_an_honor_spread_over_many_fields(self):
        counts = discovery.Counter({"Computer Science": 3, "Biology & Neuroscience": 3, "Engineering": 2,
                                    "Medicine & Health": 2})
        assert discovery.field_guess(counts, _item("Q1", "Royal Danish Academy")) == ("All fields", "holders")

    def test_from_the_class_when_the_holders_are_too_few(self):
        counts = discovery.Counter({"Computer Science": 1})
        item = _item("Q1", "Harrison-Meldola Memorial Prize", ["chemistry award"])
        assert discovery.field_guess(counts, item) == ("Chemistry & Materials", "class")

    def test_unknown(self):
        assert discovery.field_guess(discovery.Counter(), _item("Q1", "Kirk Bryan Award", ["award"])) == ("", "")


class TestMerge:
    def test_an_academy_and_its_fellowship_are_one_honor(self):
        seen = {"Q4671563": _people(1, 2, member=True), "Q59771498": _people(2, 3, 4)}
        items = {
            "Q4671563": _item("Q4671563", "Academy of the Social Sciences in Australia", ["academy of sciences"],
                              holders=53),
            "Q59771498": _item("Q59771498", "Fellow of the Academy of the Social Sciences in Australia",
                               ["fellowship award"], bodies=[("Q4671563", "ASSA")], country="Australia", holders=591),
        }
        ((item, people),) = discovery.merge_same_honor(seen, items)
        assert item.qid == "Q59771498|Q4671563"          # most holders with a Scholar ID first
        assert item.name == "Fellow of the Academy of the Social Sciences in Australia"
        assert item.classes == ("academy of sciences", "fellowship award")
        assert item.country == "Australia" and item.holders == 591
        assert set(people) == {"Q1", "Q2", "Q3", "Q4"}
        assert people["Q1"]["member"] is True and people["Q2"]["member"] is False

    def test_a_societys_members_are_not_its_fellows(self):
        seen = {"Q1503216": _people(1, 2, member=True), "Q61744931": _people(3, 4)}
        items = {"Q1503216": _item("Q1503216", "Geological Society of America", ["scientific society"]),
                 "Q61744931": _item("Q61744931", "Fellow of the Geological Society of America", ["fellowship award"])}
        merged = discovery.merge_same_honor(seen, items)
        assert sorted(item.qid for item, _ in merged) == ["Q1503216", "Q61744931"]

    def test_two_prizes_that_share_a_name_stay_apart(self):
        # Several bodies give a "Darwin Medal"; nothing in the names says they are one honor.
        seen = {"Q756994": _people(1, 2), "Q47507798": _people(3, 4)}
        items = {"Q756994": _item("Q756994", "Darwin Medal", ["science award"]),
                 "Q47507798": _item("Q47507798", "Darwin Medal", ["science award"])}
        merged = discovery.merge_same_honor(seen, items)
        assert sorted(item.qid for item, _ in merged) == ["Q47507798", "Q756994"]

    def test_two_items_of_one_fellowship_are_one_honor(self):
        seen = {"Q59765913": _people(1, 2, 3), "Q110454352": _people(3, 4)}
        items = {"Q59765913": _item("Q59765913", "ACL Fellow", ["fellowship award"]),
                 "Q110454352": _item("Q110454352", "ACL Fellow", ["award"])}
        ((item, people),) = discovery.merge_same_honor(seen, items)
        assert item.qid == "Q59765913|Q110454352" and len(people) == 4

    def test_a_name_that_is_only_a_role_is_no_honor_to_merge_on(self):
        # Wikidata's generic items "fellow" and "member" are used as awards now and then.
        seen = {"Q1404101": _people(1, 2), "Q10519151": _people(3, 4)}
        items = {"Q1404101": _item("Q1404101", "fellow"), "Q10519151": _item("Q10519151", "Fellow")}
        merged = discovery.merge_same_honor(seen, items)
        assert sorted(item.qid for item, _ in merged) == ["Q10519151", "Q1404101"]

    def test_a_name_that_is_only_a_kind_of_honor_is_no_honor_to_merge_on(self):
        seen = {"Q618779": _people(1, 2), "Q20006438": _people(3, 4)}
        items = {"Q618779": _item("Q618779", "award"), "Q20006438": _item("Q20006438", "fellowship award")}
        merged = discovery.merge_same_honor(seen, items)
        assert sorted(item.qid for item, _ in merged) == ["Q20006438", "Q618779"]

    def test_items_without_a_name_stay_apart(self):
        merged = discovery.merge_same_honor({"Q1": _people(1, 2), "Q2": _people(3, 4)}, {})
        assert sorted(item.qid for item, _ in merged) == ["Q1", "Q2"]


def _statements():
    """Nine people. Q18748039 (ACM Fellow) is tracked; see each honor's comment."""
    rows = []

    def hold(honor, *people, member=False, died=()):
        rows.extend((f"Q{n}", gs(n), honor, member, n in died) for n in people)

    hold("Q18748039", 1, 2)                 # tracked
    hold("Q900", 1, 3, 4, 5, died=(5,))     # a fellowship: the candidate
    hold("Q901", 3, 4)                      # a state order
    hold("Q127992", 6, 7, member=True)      # the body behind the tracked fellowship
    hold("Q902", 6, 7, 8)                   # a prize that adds too few people
    hold("Q903", 8, 9)                      # a second item of the tracked academy
    hold("Q904", 8, 9)                      # rejected before
    hold("Q905", 9)                         # one holder only
    hold("Q906", 9)                         # the item of a lead on file
    return rows


ITEMS = {
    "Q18748039": _item("Q18748039", "ACM Fellow", bodies=[("Q127992", "Association for Computing Machinery")]),
    "Q270794": _item("Q270794", "National Academy of Sciences", ["academy of sciences"]),
    "Q900": _item("Q900", "Fellow of the Danish Society", ["fellowship award"], bodies=[("Q50", "Danish Society")],
                  country="Denmark", holders=120),
    "Q901": _item("Q901", "Order of Merit", ["grade of an order"]),
    "Q127992": _item("Q127992", "Association for Computing Machinery", ["scientific society"], holders=1599),
    "Q902": _item("Q902", "Small Prize", ["science award"]),
    "Q903": _item("Q903", "Member of the National Academy of Sciences", ["fellowship award"], holders=64),
    "Q906": _item("Q906", "Wolf Prize in Physics", ["physics award"], holders=391),
}
AUTHORS = {
    gs(1): {"field_group": "Computer Science", "percentile": 0.95, "on_wikidata": True},
    gs(3): {"field_group": "Computer Science", "percentile": 0.92, "on_wikidata": True},
    "ZZZZZZZZZZZZ": {"field_group": "Computer Science", "percentile": 0.99, "on_wikidata": False},
    "YYYYYYYYYYYY": {"field_group": "Computer Science", "percentile": 0.40, "on_wikidata": False},
    "XXXXXXXXXXXX": {"field_group": None, "percentile": None, "on_wikidata": False},
}
REVIEWED = _reviewed(
    {"name": "Media list", "status": "rejected", "wikidata": "Q904", "note": "A media list.", "kind": ""},
    {"name": "Wolf Prize", "body": "Wolf Foundation", "field": "Physics & Astronomy", "wikidata": "Q906",
     "holders": "391"},
    {"name": "SPSP Fellow", "body": "SPSP", "field": "Psychology & Cognitive Science", "kind": "fellowship"},
)


@pytest.fixture
def small_thresholds(monkeypatch):
    monkeypatch.setattr(discovery, "MIN_HOLDERS", 2)
    monkeypatch.setattr(discovery, "MERGE_MIN_HOLDERS", 2)
    monkeypatch.setattr(discovery, "MIN_GAIN", 2)
    monkeypatch.setattr(discovery, "PRIZE_MIN_GAIN", 3)
    monkeypatch.setattr(discovery, "FIELD_MIN_HOLDERS", 2)
    monkeypatch.setattr(discovery, "MIN_STATEMENTS", 5)
    monkeypatch.setattr(discovery, "TOP_HONOR_MIN", 2)


def _build(**changes):
    args = {"statements": _statements(), "items": ITEMS, "authors": AUTHORS, "tracked_ids": {gs(7)},
            "registry": REGISTRY, "reviewed": REVIEWED, "first_seen": {"Q900": "2026-12-03"}, "today": "2027-01-02"}
    args.update(changes)
    return discovery.build(**args)


@pytest.mark.usefixtures("small_thresholds")
class TestBuild:
    def test_the_candidate(self):
        by_item = {c["item"]: c for c in _build()["candidates"]}
        assert by_item["Q900"] == {
            "item": "Q900", "name": "Fellow of the Danish Society", "description": "",
            "classes": "fellowship award", "conferred_by": "Danish Society", "country": "Denmark",
            "kind": "fellowship", "field": "Computer Science", "field_source": "holders",
            "holders": 120,
            "with_scholar_id": 4,
            "living": 3,                       # person 5 died
            "in_dataset": 2,                   # persons 1 and 3
            "without_tracked_honor": 2,        # 3 and 4: person 1 is an ACM Fellow
            "to_crawl": 1,                     # person 4
            "median_percentile": 0.935, "top_share": 1.0,
            "screen": "", "related": "", "first_seen": "2026-12-03",
        }

    def test_what_is_set_apart_and_why(self):
        by_item = {c["item"]: c for c in _build()["candidates"]}
        assert by_item["Q901"]["screen"] == discovery.SCREEN_ORDER
        assert by_item["Q127992"]["screen"] == discovery.SCREEN_TRACKED_BODY
        assert by_item["Q127992"]["related"] == "acm_fellow"
        # Person 7 is on a society roll (tracked_ids), so the prize adds persons 6 and 8 only: under 3.
        assert by_item["Q902"]["without_tracked_honor"] == 2
        assert by_item["Q902"]["screen"] == discovery.SCREEN_SMALL

    def test_a_second_item_of_a_tracked_honor_is_kept_however_few_it_adds(self):
        by_item = {c["item"]: c for c in _build()["candidates"]}
        assert by_item["Q903"]["related"] == "nas_member" and by_item["Q903"]["screen"] == ""

    def test_tracked_rejected_and_rare_honors_are_left_out(self):
        items = {c["item"] for c in _build()["candidates"]}
        assert items == {"Q900", "Q901", "Q127992", "Q902", "Q903"}

    def test_most_people_to_crawl_first(self):
        candidates = _build()["candidates"]
        assert [c["to_crawl"] for c in candidates] == sorted((c["to_crawl"] for c in candidates), reverse=True)

    def test_the_threshold_applies_to_the_honor_not_to_each_of_its_items(self, monkeypatch):
        # An academy with one member and its fellowship item with another: one honor with two holders.
        monkeypatch.setattr(discovery, "MERGE_MIN_HOLDERS", 1)
        statements = [("Q10", gs(10), "Q910", True, False), ("Q11", gs(11), "Q911", False, False),
                      ("Q12", gs(12), "Q912", False, False)]
        items = {"Q910": _item("Q910", "Ghana Academy of Arts and Sciences", ["academy of sciences"], holders=5),
                 "Q911": _item("Q911", "Fellow of the Ghana Academy of Arts and Sciences", ["fellowship award"],
                               holders=217),
                 "Q912": _item("Q912", "Lone Prize", ["science award"])}
        (candidate,) = _build(statements=statements, items=items, reviewed=())["candidates"]
        assert candidate["item"] == "Q910|Q911" and candidate["with_scholar_id"] == 2
        assert candidate["holders"] == 217 and candidate["kind"] == "academy" and candidate["screen"] == ""

    def test_an_item_with_too_few_holders_is_not_put_together(self):
        # The fixture's MERGE_MIN_HOLDERS is 2: neither item is looked at.
        statements = [("Q10", gs(10), "Q910", True, False), ("Q11", gs(11), "Q911", False, False)]
        items = {"Q910": _item("Q910", "Ghana Academy of Arts and Sciences", ["academy of sciences"]),
                 "Q911": _item("Q911", "Fellow of the Ghana Academy of Arts and Sciences", ["fellowship award"])}
        assert _build(statements=statements, items=items, reviewed=())["candidates"] == []

    def test_first_seen_survives_a_change_in_the_order_or_number_of_merged_items(self, monkeypatch):
        monkeypatch.setattr(discovery, "MERGE_MIN_HOLDERS", 1)
        statements = [("Q10", gs(10), "Q910", True, False), ("Q11", gs(11), "Q911", False, False),
                      ("Q12", gs(12), "Q911", False, False)]
        items = {"Q910": _item("Q910", "Ghana Academy of Arts and Sciences", ["academy of sciences"]),
                 "Q911": _item("Q911", "Fellow of the Ghana Academy of Arts and Sciences", ["fellowship award"])}
        # Stored last month as "Q910|Q911" (the academy had more holders then), or under one item only.
        for first_seen in ({"Q910": "2026-12-03", "Q911": "2026-12-03"}, {"Q910": "2026-12-03"},
                           {"Q911": "2026-11-03", "Q910": "2026-12-03"}):
            (candidate,) = _build(statements=statements, items=items, reviewed=(), first_seen=first_seen)["candidates"]
            assert candidate["item"] == "Q911|Q910"
            assert candidate["first_seen"] == min(first_seen.values())

    def test_a_second_item_of_a_tracked_honor_is_not_a_candidate_held(self):
        # Person 8 is a top author whose only honors are a prize set apart, a second item of the National
        # Academy of Sciences and a rejected list: not "holds only a candidate".
        authors = {**AUTHORS, gs(8): {"field_group": "Computer Science", "percentile": 0.97, "on_wikidata": True}}
        fields = {f["field_group"]: f for f in _build(authors=authors)["fields"]}
        cs = fields["Computer Science"]
        assert (cs["top_authors"], cs["top_tracked"], cs["top_candidate"]) == (4, 1, 1)

    def test_a_candidate_seen_for_the_first_time_is_dated_today(self):
        by_item = {c["item"]: c for c in _build(first_seen={})["candidates"]}
        assert by_item["Q900"]["first_seen"] == "2027-01-02"

    def test_the_summary(self):
        report = _build()
        assert report["day"] == "2027-01-02"
        assert report["summary"] == {
            "statements": 19, "people": 9, "honors_on_wikidata": 9,
            "honors_seen": 7, "tracked": 1, "rejected_seen": 1,
            "candidates": 1, "new": 0, "people_added": 2, "people_to_crawl": 1, "related": 1, "screened": 3,
            "leads": 2, "rejected": 1,
        }
        assert _build(first_seen={})["summary"]["new"] == 1

    def test_the_fields(self):
        fields = {f["field_group"]: f for f in _build()["fields"]}
        assert fields["Computer Science"] == {
            "field_group": "Computer Science", "authors": 4,
            "top_authors": 3,        # 0.95, 0.92 and 0.99
            "top_tracked": 1,        # person 1
            "top_candidate": 1,      # person 3 holds only the candidate fellowship
            "top_on_wikidata": 2,
            "field_honors": 1, "candidates": 1, "leads": 0,
            # Persons 1 (0.95) and 3 (0.92) hold the fellowship.
            "top_honors": [{"item": "Q900", "name": "Fellow of the Danish Society", "top_holders": 2,
                            "without_tracked_honor": 2}],
        }
        assert fields["Psychology & Cognitive Science"]["leads"] == 1
        assert fields["Physics & Astronomy"]["leads"] == 1
        assert [f["field_group"] for f in _build()["fields"]][0] == "Computer Science"   # most authors first

    def test_a_lead_with_wikidata_items_shows_how_far_that_roster_goes(self):
        leads = {lead["name"]: lead for lead in _build()["leads"]}
        wolf = leads["Wolf Prize"]
        assert (wolf["on_wikidata"], wolf["with_scholar_id"], wolf["to_crawl"]) == (391, 1, 1)
        assert wolf["wikidata"] == "Q906" and wolf["holders"] == 391 and wolf["fields"] == ["Physics & Astronomy"]
        spsp = leads["SPSP Fellow"]
        assert (spsp["on_wikidata"], spsp["with_scholar_id"]) == (None, None)
        assert "Media list" not in leads
        assert not wolf["candidate"] and not spsp["candidate"]

    def test_a_lead_with_several_items_takes_the_count_of_their_union(self):
        leads = {lead["name"]: lead for lead in _build(lead_holders={"Wolf Prize": 329})["leads"]}
        assert leads["Wolf Prize"]["on_wikidata"] == 329

    def test_a_lead_whose_roster_is_on_wikidata_stays_a_candidate(self):
        reviewed = _reviewed({"name": "Danish Society Fellow", "field": "Computer Science", "kind": "fellowship",
                              "wikidata": "Q900"})
        report = _build(reviewed=reviewed)
        assert "Q900" in {c["item"] for c in report["candidates"] if not c["screen"]}
        (lead,) = report["leads"]
        assert lead["candidate"] is True
        assert (lead["on_wikidata"], lead["with_scholar_id"], lead["without_tracked_honor"], lead["to_crawl"]) == \
            (120, 4, 2, 1)
        text = discovery.markdown(report)
        assert "1 leads from web searches waiting for a decision (1 of them also among the candidates)" in text
        section = text[text.index("### Computer Science"):text.index("### Medicine & Health")]
        assert "From Wikidata:" not in section            # listed once, in the table
        assert ("| [Danish Society Fellow](https://www.wikidata.org/wiki/Q900) |  | fellowship |  | "
                "[single page](https://example.org/roll) | 120 | 4 | 2 | n/a |") in section

    def test_an_item_without_a_name_is_still_listed(self):
        items = {qid: item for qid, item in ITEMS.items() if qid != "Q900"}
        by_item = {c["item"]: c for c in _build(items=items)["candidates"]}
        assert by_item["Q900"]["screen"] == discovery.SCREEN_UNNAMED and by_item["Q900"]["holders"] == 4


def _csv(header, rows):
    return "\n".join([header, *(",".join(row) for row in rows)]) + "\n"


def _statements_csv():
    return _csv("p,g,h,prop,death", [
        (WD + person, scholar_id, WD + honor, "P463" if member else "P166", "1999-01-01T00:00:00Z" if died else "")
        for person, scholar_id, honor, member, died in _statements()])


def _items_csv():
    rows = []
    for item in ITEMS.values():
        body, label = item.bodies[0] if item.bodies else ("", "")
        rows.append((WD + item.qid, item.name, "", item.classes[0] if item.classes else "",
                     WD + body if body else "", label, item.country, str(item.holders)))
    return _csv("h,label,description,class,by,byLabel,country,holders", rows)


def _session():
    session = MagicMock()
    session.post.side_effect = [SimpleNamespace(status_code=200, text=_statements_csv()),
                                SimpleNamespace(status_code=200, text=_items_csv())]
    return session


def _client(first_seen=()):
    client = MagicMock()
    author_rows = [{"scholar_id": scholar_id, **author} for scholar_id, author in AUTHORS.items()]
    results = [author_rows, [{"scholar_id": gs(7)}], list(first_seen)]
    jobs = []
    for rows in results:
        job = MagicMock()
        job.result.return_value = rows
        jobs.append(job)
    client.query.side_effect = jobs
    return client


@pytest.mark.usefixtures("small_thresholds")
class TestCollectAndStore:
    def test_collect_reads_wikidata_then_bigquery(self):
        session, client = _session(), _client([{"item": "Q900", "first_seen": "2026-12-03"}])
        report = discovery.collect(client, session, registry=REGISTRY, reviewed=REVIEWED)
        assert report["summary"]["candidates"] == 1
        by_item = {c["item"]: c for c in report["candidates"]}
        assert by_item["Q900"]["first_seen"] == "2026-12-03"
        assert by_item["Q900"]["to_crawl"] == 1
        # The second query asks for the honors with enough holders, the registry's items and the leads' items.
        asked = session.post.call_args_list[1].kwargs["data"]["query"]
        for qid in ("Q900", "Q902", "Q18748039", "Q270794", "Q188184", "Q906", "Q904"):
            assert f"wd:{qid} " in asked
        assert "wd:Q905 " not in asked          # one holder, nobody's item
        queries = [call.args[0] for call in client.query.call_args_list]
        assert "authors_latest" in queries[0] and "honor_rolls" in queries[1] and "honor_candidates" in queries[2]

    def test_first_seen_is_kept_per_item(self):
        client = MagicMock()
        client.query.return_value.result.return_value = [
            {"item": "Q1|Q2", "first_seen": "2026-12-03"}, {"item": "Q2", "first_seen": "2026-11-03"},
            {"item": "Q3|Q1", "first_seen": "2027-01-03"}]
        assert discovery._first_seen(client) == {"Q1": "2026-12-03", "Q2": "2026-11-03", "Q3": "2027-01-03"}

    def test_before_the_first_run_there_is_no_table_to_read(self):
        client = MagicMock()
        client.query.side_effect = NotFound("no such table")
        assert discovery._first_seen(client) == {}

    def test_record_replaces_the_table(self):
        client = MagicMock()
        report = _build()
        assert discovery.record(report, client) == 5
        rows, table = client.load_table_from_json.call_args.args
        assert table == "scholar-version2.gs_data.honor_candidates"
        assert client.load_table_from_json.call_args.kwargs["job_config"].write_disposition == "WRITE_TRUNCATE"
        assert {field.name for field in discovery.SCHEMA} == set(rows[0])
        row = next(r for r in rows if r["item"] == "Q900")
        assert row["computed_at"] == report["generated_at"] and row["first_seen"] == "2026-12-03"
        assert row["without_tracked_honor"] == 2 and "field_source" not in row

    def test_run_stores_the_candidates_and_names_the_new_ones_in_the_log(self, caplog):
        session, client = _session(), _client()
        with caplog.at_level("INFO"), \
             patch.object(discovery.honors_registry, "load", return_value=REGISTRY), \
             patch.object(discovery.honors_reviewed, "load", return_value=REVIEWED):
            report = discovery.run(client, session)
        assert report["summary"]["candidates"] == 1
        client.load_table_from_json.assert_called_once()
        assert "Honor discovery: 1 candidates (1 new)" in caplog.text
        assert "New honor candidates: Fellow of the Danish Society" in caplog.text

    def test_a_month_without_new_candidates_names_none(self, caplog):
        session = _session()
        client = _client([{"item": "Q900", "first_seen": "2026-12-03"}])
        with caplog.at_level("INFO"), \
             patch.object(discovery.honors_registry, "load", return_value=REGISTRY), \
             patch.object(discovery.honors_reviewed, "load", return_value=REVIEWED):
            discovery.run(client, session)
        assert "Honor discovery: 1 candidates (0 new)" in caplog.text
        assert "New honor candidates" not in caplog.text

    def test_a_failed_store_is_only_logged(self, caplog):
        session, client = _session(), _client()
        client.load_table_from_json.side_effect = RuntimeError("quota")
        with patch.object(discovery.honors_registry, "load", return_value=REGISTRY), \
             patch.object(discovery.honors_reviewed, "load", return_value=REVIEWED):
            report = discovery.run(client, session)
        assert report["summary"]["candidates"] == 1
        assert "Could not store the honor candidates" in caplog.text


@pytest.mark.usefixtures("small_thresholds")
class TestMarkdown:
    def test_the_sections(self):
        text = discovery.markdown(_build())
        for heading in ("# Honor discovery report, 2027-01-02", "## Fields",
                        "## Candidates: academies and fellowships (1)", "## Candidates: prizes (0)",
                        "## Possibly a second Wikidata item of a tracked honor", "## By field",
                        "### Computer Science", "## Set apart by the screen"):
            assert heading in text
        assert "**1 candidates** (0 new in this run)" in text
        assert "Together they would add 2 living people with a Scholar ID who hold no tracked honor, 1 of them" in text

    def test_a_candidate_links_to_wikidata(self):
        text = discovery.markdown(_build())
        assert ("| [Fellow of the Danish Society](https://www.wikidata.org/wiki/Q900) | fellowship | "
                "Computer Science | Danish Society | 120 | 4 | 2 | 2 | 1 | 0.94 |") in text
        assert "From Wikidata: Fellow of the Danish Society (1)." in text
        assert "Held by the field's top authors: Fellow of the Danish Society (2)." in text

    def test_a_second_item_names_its_tracked_honor(self):
        text = discovery.markdown(_build())
        assert ("| [Member of the National Academy of Sciences](https://www.wikidata.org/wiki/Q903) | "
                "`nas_member` | 64 | 2 | 2 |") in text

    def test_leads_are_listed_under_their_field(self):
        text = discovery.markdown(_build())
        physics = text[text.index("### Physics & Astronomy"):text.index("### Engineering")]
        assert ("| [Wolf Prize](https://www.wikidata.org/wiki/Q906) | Wolf Foundation | prize | 391 | "
                "[single page](https://example.org/roll) | 391 | 1 | 1 | n/a |") in physics
        psychology = text[text.index("### Psychology & Cognitive Science"):text.index("### Earth")]
        assert "| SPSP Fellow | SPSP | fellowship |  | [single page](https://example.org/roll) |  |  |  | n/a |" \
            in psychology
        assert "Nothing found." in text[text.index("### Medicine & Health"):text.index("### Biology")]

    def test_the_screened_out_are_summarized_by_reason(self):
        text = discovery.markdown(_build())
        tail = text[text.index("## Set apart by the screen"):]
        assert f"- **{discovery.SCREEN_ORDER}** (1): Order of Merit (2)" in tail
        assert f"- **{discovery.SCREEN_TRACKED_BODY}** (1): Association for Computing Machinery (2)" in tail
        assert f"- **{discovery.SCREEN_SMALL}** (1): Small Prize (3)" in tail

    def test_a_merged_honor_says_how_many_items_it_has(self):
        assert discovery._wikidata_link("Fellow of X", "Q1|Q2|Q3") == \
            "[Fellow of X](https://www.wikidata.org/wiki/Q1) (+2 items)"
        assert discovery._wikidata_link("", "Q1") == "[Q1](https://www.wikidata.org/wiki/Q1)"

    def test_a_pipe_in_a_name_does_not_break_the_table(self):
        assert discovery._cell("A | B\nC") == "A / B C"
        assert discovery._cell(None) == "" and discovery._cell(0) == "0"

    def test_the_command_writes_the_report(self, tmp_path):
        out = tmp_path / "report.md"
        with patch.object(discovery, "collect", return_value=_build()) as collect, \
             patch.object(discovery, "run") as run:
            discovery.main(["--out", str(out)])
        collect.assert_called_once()
        run.assert_not_called()                      # nothing is stored without --store
        assert out.read_text(encoding="utf-8").startswith("# Honor discovery report, 2027-01-02")

    def test_the_command_stores_when_asked(self, capsys):
        with patch.object(discovery, "run", return_value=_build()) as run:
            discovery.main(["--store"])
        run.assert_called_once()
        assert "# Honor discovery report" in capsys.readouterr().out


class TestJobModes:
    def test_the_monthly_run_looks_for_new_honors_last(self, monkeypatch):
        # After the rosters are reloaded, and after everything the site needs: it may wait on QLever.
        monkeypatch.setenv("CRAWL_MODE", "wikidata")
        order = []
        with patch.object(main.wikidata, "run", return_value=1), \
             patch.object(main, "refresh_honors", side_effect=lambda: order.append("honors")), \
             patch.object(main, "refresh_honor_discovery", side_effect=lambda: order.append("discovery")), \
             patch.object(main, "refresh_search_index", side_effect=lambda: order.append("search")), \
             patch.object(main, "refresh_featured", side_effect=lambda: order.append("featured")), \
             patch.object(main, "refresh_dataset_stats", side_effect=lambda: order.append("stats")):
            main.main()
        assert order == ["honors", "search", "featured", "stats", "discovery"]

    def test_its_own_mode(self, monkeypatch):
        monkeypatch.setenv("CRAWL_MODE", "honor_discovery")
        with patch.object(main.honor_discovery, "run", return_value={"summary": {"candidates": 96}}) as run, \
             patch.object(main.wikidata, "run") as wikidata_run:
            main.main()
        run.assert_called_once()
        wikidata_run.assert_not_called()

    def test_a_failure_does_not_stop_the_monthly_run(self):
        with patch.object(main.honor_discovery, "run", side_effect=WikidataError("QLever answered HTTP 429")):
            assert main.refresh_honor_discovery() == 0

    def test_the_count_of_candidates_is_returned(self):
        with patch.object(main.honor_discovery, "run", return_value={"summary": {"candidates": 96}}):
            assert main.refresh_honor_discovery() == 96

"""Tests for honors_reviewed.py: the honors somebody looked at that are not in the registry."""

import pytest

from gs_crawler import honors_registry, honors_reviewed


def _row(**changes):
    row = {"name": "SPSP Fellow", "body": "Society for Personality and Social Psychology",
           "field": "Psychology & Cognitive Science", "kind": "fellowship", "status": "lead", "wikidata": "",
           "roster_url": "https://spsp.org/membership/fellows", "roster_form": "single page", "holders": "",
           "note": "About 766 names.", "reviewed_on": "2027-01-02"}
    row.update(changes)
    return row


def _registry():
    return honors_registry.parse([{
        "honor": "acm_fellow", "name": "ACM Fellow", "kind": "fellowship", "field": "Computer Science",
        "roster": "wikidata", "wikidata": "Q18748039", "source_url": "", "official_count": "", "official_scope": "",
        "official_as_of": "", "official_source": "", "note": ""}])


def _parse(*rows):
    return honors_reviewed.parse(list(rows), registry=_registry())


class TestTheFile:
    def test_it_loads(self):
        rows = honors_reviewed.load()
        assert {row.status for row in rows} <= set(honors_reviewed.STATUSES)
        assert any(row.status == "lead" for row in rows)

    def test_no_reviewed_item_is_in_the_registry(self):
        tracked = honors_registry.by_wikidata_item()
        assert not set(honors_reviewed.by_wikidata_item()) & set(tracked)

    def test_every_lead_says_where_its_roll_is_or_names_its_wikidata_items(self):
        for row in honors_reviewed.load():
            if row.status == "lead":
                assert row.roster_url or row.wikidata, row.name

    def test_every_rejection_gives_a_reason(self):
        for row in honors_reviewed.load():
            if row.status == "rejected":
                assert len(row.note) > 10, row.name


class TestParse:
    def test_a_lead(self):
        (lead,) = _parse(_row(field="Psychology & Cognitive Science|Economics & Business", holders="766",
                              wikidata="Q1|Q2"))
        assert lead.fields == ("Psychology & Cognitive Science", "Economics & Business")
        assert lead.field_label == "Psychology & Cognitive Science, Economics & Business"
        assert lead.holders == 766 and lead.wikidata == ("Q1", "Q2")
        assert honors_reviewed.by_wikidata_item([lead]) == {"Q1": lead, "Q2": lead}

    def test_an_honor_open_to_all_fields(self):
        (lead,) = _parse(_row(field="All fields"))
        assert lead.fields == () and lead.field_label == "All fields"

    def test_a_rejection_needs_no_kind_or_roll(self):
        (row,) = _parse(_row(status="rejected", kind="", roster_url="", note="A media list."))
        assert row.status == "rejected" and row.kind == ""

    @pytest.mark.parametrize("changes, problem", [
        ({"name": ""}, "no name"),
        ({"status": "maybe"}, "status 'maybe'"),
        ({"status": "rejected", "note": ""}, "needs its reason"),
        ({"kind": ""}, "kind ''"),
        ({"kind": "club"}, "kind 'club'"),
        ({"status": "rejected", "kind": "club"}, "kind 'club'"),
        ({"field": ""}, "field must be"),
        ({"field": "Alchemy"}, "field must be"),
        ({"wikidata": "18748039"}, "is not a Wikidata item"),
        ({"wikidata": "Q18748039"}, "is in the registry under acm_fellow"),
        ({"name": "acm fellow"}, "is in the registry as acm_fellow"),
        ({"roster_url": "http://spsp.org/fellows"}, "must start with https://"),
        ({"holders": "about 700"}, "not a positive whole number"),
        ({"holders": "0"}, "not a positive whole number"),
        ({"reviewed_on": "January 2027"}, "reviewed_on must be a day"),
    ])
    def test_a_bad_row_is_named(self, changes, problem):
        with pytest.raises(honors_reviewed.ReviewedError) as error:
            _parse(_row(**changes))
        assert problem in str(error.value)
        assert "line 2" in str(error.value)

    def test_an_honor_listed_twice(self):
        with pytest.raises(honors_reviewed.ReviewedError, match="line 3.*listed twice"):
            _parse(_row(), _row(name="spsp fellow"))

    def test_an_item_under_two_honors(self):
        with pytest.raises(honors_reviewed.ReviewedError, match="Q5 is already listed under SPSP Fellow"):
            _parse(_row(wikidata="Q5"), _row(name="SIOP Fellow", wikidata="Q5"))

    def test_the_header_is_checked(self, tmp_path):
        path = tmp_path / "reviewed.csv"
        path.write_text("name,status\nX,lead\n", encoding="utf-8")
        with pytest.raises(honors_reviewed.ReviewedError, match="columns must be"):
            honors_reviewed.load(str(path))

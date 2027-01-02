"""Tests for the honors registry (gs_crawler/honors_registry.csv and its loader)."""

import csv
import glob
import os

import pytest

from gs_crawler import honors_registry
from gs_crawler.honors_registry import RegistryError, parse

ROLL_DATA = os.path.join(os.path.dirname(__file__), "..", "..", "scripts", "honor_rolls", "data")


def _row(**changes):
    row = {"honor": "acm_fellow", "name": "ACM Fellow", "kind": "fellowship", "field": "Computer Science",
           "roster": "wikidata", "wikidata": "Q18748039", "source_url": "", "official_count": "",
           "official_scope": "", "official_as_of": "", "official_source": "", "note": ""}
    row.update(changes)
    return row


class TestTheRegistryFile:
    def test_it_loads_and_every_slug_and_wikidata_item_is_used_once(self):
        honors = honors_registry.load()
        assert len(honors) >= 87
        assert len({h.slug for h in honors}) == len(honors)
        items = [qid for h in honors for qid in h.wikidata]
        assert len(items) == len(set(items)) >= 82

    def test_every_society_roll_in_the_repository_is_registered_as_a_society_roster(self):
        rolls = set()
        for path in glob.glob(os.path.join(ROLL_DATA, "*_resolved.csv")):
            with open(path, encoding="utf-8") as f:
                rolls |= {row["honor"] for row in csv.DictReader(f)}
        assert len(rolls) >= 17
        society = {h.slug for h in honors_registry.load() if h.roster == "society"}
        assert rolls <= society

    def test_the_award_and_the_body_are_one_honor(self):
        by_item = honors_registry.by_wikidata_item()
        # "Royal Society" (member of), "Fellow of the Royal Society" and "Foreign Member" (award received).
        assert {by_item[q].slug for q in ("Q123885", "Q15631401", "Q14906020")} == {"royal_society_fellow"}

    def test_fields_are_the_field_groups_of_the_statistics(self):
        with open(os.path.join(os.path.dirname(__file__), "..", "..", "bigquery", "gs_statistics",
                               "author_interest_fields.sql"), encoding="utf-8") as f:
            sql = f.read()
        assert all(f"'{group}'" in sql for group in honors_registry.FIELD_GROUPS)
        ieee = next(h for h in honors_registry.load() if h.slug == "ieee_fellow")
        assert ieee.fields == ("Engineering", "Computer Science") and ieee.field_label == "Engineering, Computer Science"
        nas = next(h for h in honors_registry.load() if h.slug == "nas_member")
        assert nas.fields == () and nas.field_label == "All fields"

    def test_an_official_count_comes_with_its_scope_date_and_source(self):
        counted = [h for h in honors_registry.load() if h.official_count]
        assert counted
        for h in counted:
            assert h.official_scope in honors_registry.SCOPES and h.official_as_of and h.official_source.startswith("http")


class TestParse:
    def test_a_good_row(self):
        (honor,) = parse([_row(official_count="1627", official_scope="all_time", official_as_of="2026",
                               official_source="https://awards.acm.org/fellows")])
        assert (honor.slug, honor.wikidata, honor.official_count) == ("acm_fellow", ("Q18748039",), 1627)

    @pytest.mark.parametrize("changes, problem", [
        ({"honor": "ACM Fellow"}, "slug"),
        ({"name": ""}, "no name"),
        ({"kind": "medal"}, "kind"),
        ({"roster": "wikipedia"}, "roster"),
        ({"field": ""}, "field"),
        ({"field": "Computing"}, "field"),
        ({"field": "All fields|Engineering"}, "field"),
        ({"wikidata": "18748039"}, "not a Wikidata item"),
        ({"wikidata": ""}, "needs at least one Wikidata item"),
        ({"official_count": "about 1600"}, "official_count"),
        ({"official_count": "1627"}, "official_scope"),
        ({"official_count": "1627", "official_scope": "living"}, "official_as_of"),
        ({"official_count": "1627", "official_scope": "living", "official_as_of": "2026"}, "official_source"),
        ({"official_scope": "living"}, "go with an official_count"),
    ])
    def test_a_bad_row_is_named(self, changes, problem):
        with pytest.raises(RegistryError, match=problem) as error:
            parse([_row(**changes)])
        assert "line 2" in str(error.value)

    def test_a_slug_or_a_wikidata_item_used_twice(self):
        with pytest.raises(RegistryError, match="already used"):
            parse([_row(), _row(wikidata="Q1")])
        with pytest.raises(RegistryError, match="Q18748039 is already listed under acm_fellow"):
            parse([_row(), _row(honor="acm_fellow_again")])

    def test_a_society_roll_needs_no_wikidata_item(self):
        (honor,) = parse([_row(honor="informs_fellow", roster="society", wikidata="")])
        assert honor.wikidata == () and honor.roster == "society"

    def test_an_empty_registry_is_refused(self):
        with pytest.raises(RegistryError, match="empty"):
            parse([])


class TestQueueScriptNeedsARegisteredRoll:
    """scripts/honor_rolls/queue_roll.py refuses a roll the ledger would not count."""

    @pytest.fixture
    def queue_roll(self):
        import importlib.util
        path = os.path.join(os.path.dirname(__file__), "..", "..", "scripts", "honor_rolls", "queue_roll.py")
        spec = importlib.util.spec_from_file_location("queue_roll", path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module

    def _roll(self, tmp_path, honor):
        path = tmp_path / "roll_resolved.csv"
        path.write_text("honor,name,year,deceased,affiliation,scholar_id,match_source,review,note,source_url\n"
                        f"{honor},A Name,2020,0,,AAAAAAAAAAAJ,profiled,auto,,https://example.org\n", encoding="utf-8")
        return str(path)

    def test_a_registered_society_roll_is_read(self, queue_roll, tmp_path):
        honor, rows = queue_roll.read_roll(self._roll(tmp_path, "informs_fellow"))
        assert honor == "informs_fellow" and len(rows) == 1

    @pytest.mark.parametrize("honor", ["brand_new_fellow", "acm_fellow"])  # unknown; registered, roster wikidata
    def test_an_unregistered_roll_is_refused(self, queue_roll, tmp_path, honor):
        with pytest.raises(SystemExit, match="honors_registry.csv"):
            queue_roll.read_roll(self._roll(tmp_path, honor))

    def test_the_script_and_the_loader_read_the_same_file(self, queue_roll):
        assert os.path.samefile(queue_roll.REGISTRY, honors_registry.PATH)

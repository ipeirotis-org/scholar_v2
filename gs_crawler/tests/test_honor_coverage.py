"""Tests for honor_coverage.py: the ledger of how much of each honor roll is in the dataset."""

from datetime import datetime, timezone
from unittest.mock import MagicMock

from gs_crawler import honor_coverage, honors_registry


def _honor(**changes):
    row = {"honor": "acm_fellow", "name": "ACM Fellow", "kind": "fellowship", "field": "Computer Science",
           "roster": "wikidata", "wikidata": "Q18748039", "source_url": "", "official_count": "",
           "official_scope": "", "official_as_of": "", "official_source": "", "note": ""}
    row.update(changes)
    return honors_registry.parse([row])[0]


def _counts(on_roll=1516, deceased=164, living=1352, with_scholar_id=811, crawled=757, gone=12, latest_year=2025):
    return {"on_roll": on_roll, "deceased": deceased, "living": living, "with_scholar_id": with_scholar_id,
            "crawled": crawled, "gone": gone, "latest_year": latest_year}


def _client(roll_rows, field_rows):
    client = MagicMock()
    jobs = []
    for rows in (roll_rows, field_rows):
        job = MagicMock()
        job.result.return_value = rows
        jobs.append(job)
    client.query.side_effect = jobs
    return client


FETCHED = datetime(2027, 1, 2, 4, 16, tzinfo=timezone.utc)
REGISTRY = (
    _honor(),
    _honor(honor="ieee_fellow", name="IEEE Fellow", field="Engineering|Computer Science", wikidata="Q111734",
           official_count="7867", official_scope="living", official_as_of="2025", official_source="https://ieee.org/x"),
    _honor(honor="informs_fellow", name="INFORMS Fellow", field="Economics & Business", roster="society", wikidata=""),
    _honor(honor="nas_member", name="National Academy of Sciences (US)", kind="academy", field="All fields",
           wikidata="Q270794"),
)
ROLL_ROWS = [
    {"roster": "wikidata", "honor": "acm_fellow", **_counts()},
    {"roster": "wikidata", "honor": "ieee_fellow",
     **_counts(on_roll=2243, deceased=352, living=1891, with_scholar_id=885, crawled=276, gone=6, latest_year=2026)},
    {"roster": "society", "honor": "informs_fellow",
     **_counts(on_roll=469, deceased=71, living=398, with_scholar_id=263, crawled=180, gone=6, latest_year=2026)},
]
FIELD_ROWS = [
    {"field_group": "Medicine & Health", "authors": 2889, "honor_holders": 141, "scholar_ids_known": 14478,
     "wikidata_fetched_at": FETCHED},
    {"field_group": "Computer Science", "authors": 3673, "honor_holders": 914, "scholar_ids_known": 14478,
     "wikidata_fetched_at": FETCHED},
    {"field_group": "Unclassified", "authors": 297, "honor_holders": 34, "scholar_ids_known": 14478,
     "wikidata_fetched_at": FETCHED},
]


class TestQueries:
    def test_the_roll_query_reads_both_rosters_and_the_dataset(self):
        sql = honor_coverage.rolls_query()
        for table in ("gs_data.wikidata_honor_holders", "gs_data.honor_rolls", "gs_data.authors_latest",
                      "gs_data.retired_profiles", "gs_data.wikidata_authors"):
            assert f"`scholar-version2.{table}`" in sql
        # People, not rows: a holder with two Scholar IDs has two rows in the table.
        assert "GROUP BY h.honor, h.wikidata_id" in sql
        assert "LOGICAL_OR(a.scholar_id IS NOT NULL) AS crawled" in sql

    def test_nobody_is_counted_as_living_forever(self):
        sql = honor_coverage.rolls_query()
        assert f"birth_year > EXTRACT(YEAR FROM CURRENT_DATE()) - {honor_coverage.PRESUMED_DEAD_AGE}" in sql
        assert f"year > EXTRACT(YEAR FROM CURRENT_DATE()) - {honor_coverage.PRESUMED_DEAD_YEARS}" in sql
        # A society roll: its own mark, Wikidata's death date for the matched profile, or the same age rule.
        assert "s.deceased IS NOT TRUE AND d.scholar_id IS NULL" in sql

    def test_only_the_living_count_toward_coverage(self):
        sql = honor_coverage.rolls_query()
        assert "COUNTIF(living AND crawled) AS crawled" in sql
        assert "COUNTIF(living AND has_id) AS with_scholar_id" in sql

    def test_the_field_query_counts_holders_from_both_rosters(self):
        sql = honor_coverage.fields_query()
        assert "FROM `scholar-version2.gs_data.wikidata_honor_holders` WHERE scholar_id IS NOT NULL" in sql
        assert "FROM `scholar-version2.gs_data.honor_rolls` WHERE NULLIF(scholar_id, '') IS NOT NULL" in sql
        assert "`scholar-version2.gs_statistics.author_fields`" in sql


class TestLedgerRow:
    def test_counts_and_what_is_left(self):
        row = honor_coverage.ledger_row(_honor(), _counts())
        assert (row["on_roll"], row["living"], row["with_scholar_id"], row["crawled"], row["gone"]) == (
            1516, 1352, 811, 757, 12)
        assert row["waiting"] == 811 - 757 - 12
        assert row["no_scholar_id"] == 1352 - 811
        assert (row["denominator"], row["denominator_source"]) == (1352, "roster")
        assert row["coverage"] == round(757 / 1352, 4)
        assert row["roster_share"] is None and row["official_count"] is None
        assert (row["field"], row["latest_year"]) == ("Computer Science", 2025)

    def test_an_official_count_of_the_living_is_the_denominator_when_it_is_larger(self):
        # Wikidata lists 1,891 living IEEE Fellows; the IEEE directory holds 7,867.
        honor = REGISTRY[1]
        row = honor_coverage.ledger_row(honor, ROLL_ROWS[1])
        assert (row["denominator"], row["denominator_source"]) == (7867, "official")
        assert row["coverage"] == round(276 / 7867, 4)
        assert row["roster_share"] == round(1891 / 7867, 4)
        assert row["field"] == "Engineering, Computer Science"

    def test_a_smaller_official_count_does_not_shrink_the_denominator(self):
        honor = _honor(official_count="1300", official_scope="living", official_as_of="2026",
                       official_source="https://acm.org/x")
        row = honor_coverage.ledger_row(honor, _counts())
        assert (row["denominator"], row["denominator_source"]) == (1352, "roster")
        assert row["roster_share"] == round(1352 / 1300, 4)

    def test_an_all_time_official_count_measures_the_roster_only(self):
        honor = _honor(official_count="1627", official_scope="all_time", official_as_of="2026",
                       official_source="https://acm.org/x")
        row = honor_coverage.ledger_row(honor, _counts())
        assert row["roster_share"] == round(1516 / 1627, 4)
        assert (row["denominator"], row["denominator_source"]) == (1352, "roster")

    def test_a_society_roll_carries_what_wikidata_lists_as_a_cross_check(self):
        honor = _honor(honor="econometric_society_fellow", roster="society", wikidata="Q59766840")
        row = honor_coverage.ledger_row(honor, _counts(on_roll=1280), _counts(on_roll=1214))
        assert (row["roster"], row["on_roll"], row["wikidata_on_roll"]) == ("society", 1280, 1214)

    def test_an_honor_with_no_roster_yet_is_all_zeros(self):
        row = honor_coverage.ledger_row(_honor(), None)
        assert row["on_roll"] == row["living"] == row["crawled"] == row["waiting"] == row["no_scholar_id"] == 0
        assert row["coverage"] is None and row["latest_year"] is None


class TestCollect:
    def test_every_registered_honor_has_a_row(self):
        ledger = honor_coverage.collect(_client(ROLL_ROWS, FIELD_ROWS), registry=REGISTRY)
        # Largest real roll first: IEEE by its official count, then ACM, INFORMS, and the honor with no roster.
        assert [r["honor"] for r in ledger["rolls"]] == ["ieee_fellow", "acm_fellow", "informs_fellow", "nas_member"]
        assert ledger["rolls"][2]["roster"] == "society" and ledger["rolls"][2]["crawled"] == 180
        assert ledger["rolls"][3]["on_roll"] == 0

    def test_a_society_honor_does_not_take_the_wikidata_counts(self):
        registry = (_honor(honor="econometric_society_fellow", roster="society", wikidata="Q59766840"),)
        rows = [{"roster": "wikidata", "honor": "econometric_society_fellow", **_counts(on_roll=1214, crawled=1)},
                {"roster": "society", "honor": "econometric_society_fellow", **_counts(on_roll=1280, crawled=281)}]
        (row,) = honor_coverage.collect(_client(rows, FIELD_ROWS), registry=registry)["rolls"]
        assert (row["on_roll"], row["crawled"], row["wikidata_on_roll"]) == (1280, 281, 1214)

    def test_fields_and_summary(self):
        ledger = honor_coverage.collect(_client(ROLL_ROWS, FIELD_ROWS), registry=REGISTRY)
        assert [f["field_group"] for f in ledger["fields"]] == ["Computer Science", "Medicine & Health", "Unclassified"]
        cs, medicine, _ = ledger["fields"]
        assert (cs["authors"], cs["honor_holders"], cs["share"]) == (3673, 914, round(914 / 3673, 4))
        # Honors of the registry that belong to the field: ACM and IEEE for computer science, none for medicine.
        assert (cs["field_honors"], medicine["field_honors"]) == (2, 0)
        assert ledger["summary"] == {
            "honors": 4, "with_official_count": 1, "living": 1352 + 1891 + 398, "with_scholar_id": 811 + 885 + 263,
            "crawled": 757 + 276 + 180, "scholar_ids_known": 14478, "authors_with_honor": 914 + 141 + 34,
            "wikidata_fetched_at": "2027-01-02T04:16:00+00:00"}
        assert ledger["generated_at"]


class TestRecordAndRun:
    def test_record_appends_one_row_per_honor(self):
        ledger = honor_coverage.collect(_client(ROLL_ROWS, FIELD_ROWS), registry=REGISTRY)
        client = MagicMock()
        assert honor_coverage.record(ledger, client) == 4
        rows, table = client.load_table_from_json.call_args.args
        assert table == "scholar-version2.gs_data.honor_coverage"
        assert client.load_table_from_json.call_args.kwargs["job_config"].write_disposition == "WRITE_APPEND"
        ieee = next(r for r in rows if r["honor"] == "ieee_fellow")
        assert ieee == {"computed_at": ledger["generated_at"], "honor": "ieee_fellow", "roster": "wikidata",
                        "on_roll": 2243, "deceased": 352, "living": 1891, "with_scholar_id": 885, "crawled": 276,
                        "gone": 6, "latest_year": 2026, "denominator": 7867, "coverage": round(276 / 7867, 4)}
        assert {field.name for field in honor_coverage.HISTORY_SCHEMA} == set(ieee)

    def test_run_returns_the_ledger_even_when_the_history_cannot_be_written(self, monkeypatch):
        monkeypatch.setattr(honor_coverage.honors_registry, "load", lambda: REGISTRY)
        client = _client(ROLL_ROWS, FIELD_ROWS)
        client.load_table_from_json.side_effect = RuntimeError("no such dataset")
        ledger = honor_coverage.run(client)
        assert len(ledger["rolls"]) == 4
        client.load_table_from_json.assert_called_once()

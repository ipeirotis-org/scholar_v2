"""Tests for honors.py (who holds which honor, from Wikidata: every holder, and those with a Google
Scholar ID) and the scheduler's honors-first order."""

from unittest.mock import MagicMock, patch

import pytest

from gs_crawler import honors, main, scheduler
from gs_crawler.wikidata import QLEVER_URL, SPARQL_URL, WikidataError

NAS, ACM = "Q270794", "Q18748039"
ROYAL_SOCIETY, FRS = "Q123885", "Q15631401"  # the body and the award: one honor in the registry
WD = "http://www.wikidata.org/entity/"
HEADER = "p,h,en,mul,g,death,birth,when\n"


def _resp(status=200, text=""):
    r = MagicMock()
    r.status_code = status
    r.text = text
    return r


def _ids(n, start=0):
    return [f"{i:011d}J" for i in range(start, start + n)]


def _row(person, qid=NAS, name="A Name", scholar_id="", death="", birth="", when="", mul=""):
    return f"{WD}{person},{WD}{qid},{name},{mul},{scholar_id},{death},{birth},{when}\n"


def _qlever_csv(scholar_ids, qid=NAS):
    """One holder per Scholar ID, numbered from Q1."""
    return HEADER + "".join(_row(f"Q{i + 1}", qid, scholar_id=sid) for i, sid in enumerate(scholar_ids))


def _records(with_id, without_id=0, qid=NAS):
    """parse_holders() rows: `with_id` holders with a Scholar ID, then `without_id` without one."""
    ids = _ids(with_id) + [None] * without_id
    return [{"honor_qid": qid, "wikidata_id": f"Q{i + 1}", "name": f"Person {i + 1}", "scholar_id": sid,
             "died": False, "birth_year": None, "year": None} for i, sid in enumerate(ids)]


@pytest.fixture
def small_floors(monkeypatch):
    """Size checks that a handful of test rows can pass."""
    monkeypatch.setattr(honors, "MIN_PEOPLE", 3)
    monkeypatch.setattr(honors, "MIN_HOLDERS", 5)


class TestParseHolders:
    def test_keeps_holders_without_a_scholar_id_and_drops_unlisted_honors(self):
        text = HEADER + _row("Q1", scholar_id="AAAAAAAAAAAJ") + _row("Q2") + _row("Q3", qid="Q1") \
            + _row("Q4", scholar_id="too-short") + _row("not-an-item")
        records = honors.parse_holders(text)
        assert [(r["wikidata_id"], r["scholar_id"]) for r in records] == [
            ("Q1", "AAAAAAAAAAAJ"), ("Q2", None), ("Q4", None)]
        assert all(r["honor_qid"] == NAS for r in records)

    def test_death_years_and_the_language_neutral_name(self):
        text = HEADER + _row("Q1", name="", mul="Niklaus Wirth", death="2024-01-01T00:00:00Z",
                             birth="1934-02-15T00:00:00Z", when="1994-01-01T00:00:00Z") + _row("Q2", name="")
        first, second = honors.parse_holders(text)
        assert first["name"] == "Niklaus Wirth" and first["died"] is True
        assert (first["birth_year"], first["year"]) == (1934, 1994)
        assert second["name"] is None and second["died"] is False and second["year"] is None

    @pytest.mark.parametrize("value", ["2911-01-01T00:00:00Z", "_:b0", "http://www.wikidata.org/.well-known/genid/x", ""])
    def test_a_year_in_the_future_or_an_unknown_date_is_no_year(self, value):
        assert honors.parse_holders(HEADER + _row("Q1", when=value))[0]["year"] is None

    def test_single_honor_result_has_no_honor_column(self):
        text = "p,en,mul,g,death,birth,when\n" + f"{WD}Q1,A Name,,AAAAAAAAAAAJ,,,\n{WD}Q2,B Name,,,,,\n"
        records = honors.parse_holders(text, qid=ACM)
        assert [(r["honor_qid"], r["wikidata_id"], r["scholar_id"]) for r in records] == [
            (ACM, "Q1", "AAAAAAAAAAAJ"), (ACM, "Q2", None)]

    def test_every_listed_honor_is_a_wikidata_item_with_a_label(self):
        assert all(qid[0] == "Q" and qid[1:].isdigit() and label for qid, label in honors.HONORS.items())


class TestCombine:
    def test_the_items_of_one_honor_and_a_persons_repeated_rows_are_folded(self):
        text = HEADER \
            + _row("Q1", ROYAL_SOCIETY, scholar_id="AAAAAAAAAAAJ", birth="1950-01-01T00:00:00Z", when="2001-01-01T00:00:00Z") \
            + _row("Q1", FRS, scholar_id="BBBBBBBBBBBJ", death="2020-01-01T00:00:00Z", when="1999-01-01T00:00:00Z") \
            + _row("Q2", FRS)
        holders = honors.combine(honors.parse_holders(text))
        assert set(holders) == {("royal_society_fellow", "Q1"), ("royal_society_fellow", "Q2")}
        assert holders[("royal_society_fellow", "Q1")] == {
            "name": "A Name", "scholar_ids": {"AAAAAAAAAAAJ", "BBBBBBBBBBBJ"}, "died": True, "birth_year": 1950,
            "year": 1999}
        assert holders[("royal_society_fellow", "Q2")]["scholar_ids"] == set()

    def test_scholar_pairs_are_the_holders_with_an_id_per_wikidata_item(self):
        text = HEADER + _row("Q1", NAS, scholar_id="AAAAAAAAAAAJ") + _row("Q1", ACM, scholar_id="AAAAAAAAAAAJ") + _row("Q2")
        assert honors.scholar_pairs(honors.parse_holders(text)) == {("AAAAAAAAAAAJ", NAS), ("AAAAAAAAAAAJ", ACM)}


class TestFetch:
    def test_one_qlever_query_when_it_is_complete(self, small_floors):
        session = MagicMock()
        session.get.return_value = _resp(text=_qlever_csv(_ids(5)))
        records = honors.fetch(session)
        assert len(records) == 5
        assert session.get.call_count == 1 and session.get.call_args.args[0] == QLEVER_URL
        query = session.get.call_args.kwargs["params"]["query"]
        for part in ("wdt:P166", "wdt:P463", "wdt:P1960", "wdt:P570", "wdt:P569", "pq:P585", "pq:P580",
                     "?p wdt:P31 wd:Q5"):
            assert part in query
        assert all("wd:" + qid in query for qid in honors.HONORS)
        # Holders without a Scholar ID must come back too: the ID is optional in the query.
        assert "OPTIONAL { ?p wdt:P1960 ?g }" in query

    @pytest.mark.parametrize("qlever", [_resp(status=429), _resp(text=_qlever_csv(_ids(2)))])
    def test_falls_back_to_one_wdqs_query_per_honor_and_property(self, qlever, small_floors):
        def get(url, params=None, **kwargs):
            if url == QLEVER_URL:
                return qlever
            assert url == SPARQL_URL
            answer = f"{WD}Q1,A Name,,AAAAAAAAAAAJ,,,\n" if f"wd:{NAS} " in params["query"] else ""
            return _resp(text="p,en,mul,g,death,birth,when\n" + answer)

        session = MagicMock()
        session.get.side_effect = get
        records = honors.fetch(session)
        # NAS is asked under both properties; the person is folded into one holder later.
        assert {(r["honor_qid"], r["wikidata_id"], r["scholar_id"]) for r in records} == {(NAS, "Q1", "AAAAAAAAAAAJ")}
        assert session.get.call_count == 1 + 2 * len(honors.HONORS)

    def test_without_the_fallback_a_failed_qlever_query_raises(self):
        session = MagicMock()
        session.get.return_value = _resp(status=429)
        with pytest.raises(WikidataError, match="QLever did not answer"):
            honors.fetch(session, fallback=False)
        assert session.get.call_count == 1

    def test_wdqs_query_cut_short_by_the_timeout_is_not_accepted(self):
        session = MagicMock()
        session.get.return_value = _resp(
            text=f"p,en,mul,g,death,birth,when\n{WD}Q1,A Name,,AAAAAAAAAAAJ,,,\njava.util.concurrent.TimeoutException\n")
        with pytest.raises(WikidataError, match="kept failing"):
            honors._fetch_wdqs(session)
        assert session.get.call_count == honors.WDQS_ATTEMPTS


class TestRun:
    def _client(self, current):
        client = MagicMock()
        client.query.return_value.result.return_value = [{"n": current}]
        return client

    def _loads(self, client):
        return {call.args[1].rsplit(".", 1)[-1]: call for call in client.load_table_from_json.call_args_list}

    def test_replaces_both_tables(self, small_floors):
        client = self._client(current=5)
        records = _records(with_id=3, without_id=2) + [
            {"honor_qid": ACM, "wikidata_id": "Q1", "name": "Person 1", "scholar_id": _ids(1)[0], "died": True,
             "birth_year": 1940, "year": 1999},
            {"honor_qid": NAS, "wikidata_id": "Q1", "name": "Person 1", "scholar_id": "ZZZZZZZZZZZJ", "died": False,
             "birth_year": None, "year": None}]
        with patch.object(honors, "fetch", return_value=records):
            assert honors.run(client=client) == 4  # three IDs, and the second ID of person 1
        loads = self._loads(client)
        assert set(loads) == {"wikidata_honors", "wikidata_honor_holders"}
        for call in loads.values():
            assert call.kwargs["job_config"].write_disposition == "WRITE_TRUNCATE"

        pairs = loads["wikidata_honors"].args[0]
        assert len(pairs) == 5
        assert {"scholar_id": _ids(1)[0], "honor_qid": ACM, "honor": "ACM Fellow"}.items() <= pairs[0].items()

        holders = loads["wikidata_honor_holders"].args[0]
        by_person = {}
        for row in holders:
            by_person.setdefault((row["honor"], row["wikidata_id"]), []).append(row)
        assert len(by_person) == 6  # five people under NAS, one of them also an ACM Fellow
        # A holder without a Scholar ID is one row with no ID; a holder with two IDs is two rows.
        assert [r["scholar_id"] for r in by_person[("nas_member", "Q5")]] == [None]
        assert [r["scholar_id"] for r in by_person[("nas_member", "Q1")]] == [_ids(1)[0], "ZZZZZZZZZZZJ"]
        assert {"died": True, "birth_year": 1940, "year": 1999}.items() <= by_person[("acm_fellow", "Q1")][0].items()

    def test_first_load_when_the_tables_do_not_exist(self, small_floors):
        client = MagicMock()
        client.query.side_effect = RuntimeError("Not found: Table")
        with patch.object(honors, "fetch", return_value=_records(with_id=3, without_id=2)):
            assert honors.run(client=client) == 3
        assert client.load_table_from_json.call_count == 2

    def test_too_few_people_with_an_id_leaves_the_tables(self):
        client = self._client(current=0)
        with patch.object(honors, "fetch", return_value=_records(with_id=50)):
            with pytest.raises(WikidataError, match="Only 50 honor holders"):
                honors.run(client=client)
        client.load_table_from_json.assert_not_called()

    def test_too_few_holders_in_all_leaves_the_tables(self, monkeypatch):
        monkeypatch.setattr(honors, "MIN_PEOPLE", 3)
        client = self._client(current=0)
        with patch.object(honors, "fetch", return_value=_records(with_id=50)):
            with pytest.raises(WikidataError, match="Only 50 holders in all"):
                honors.run(client=client)
        client.load_table_from_json.assert_not_called()

    def test_shrinking_by_more_than_half_leaves_the_tables(self, small_floors):
        client = self._client(current=100)
        with patch.object(honors, "fetch", return_value=_records(with_id=10)):
            with pytest.raises(WikidataError, match="left as is"):
                honors.run(client=client)
        client.load_table_from_json.assert_not_called()

    def test_the_fallback_choice_reaches_the_fetch(self, small_floors):
        with patch.object(honors, "fetch", return_value=_records(with_id=3, without_id=2)) as fetch:
            honors.run(client=self._client(current=0), fallback=False)
        assert fetch.call_args.kwargs == {"fallback": False}


class TestSchedulerOrder:
    def test_honor_holders_come_first_in_the_wikidata_tier(self):
        sql = scheduler.candidates_query()
        tier = sql[sql.index("new_authors AS ("):sql.index("new_coauthors AS (")]
        assert "LEFT JOIN honored h USING (scholar_id)" in tier
        assert "ORDER BY honored DESC, w.enwiki_views_60d DESC NULLS LAST" in tier
        assert "SELECT DISTINCT scholar_id FROM `scholar-version2.gs_data.wikidata_honors`" in sql
        # The rank that interleaves Wikidata authors with co-authors keeps the same order.
        assert "ROW_NUMBER() OVER (ORDER BY honored DESC, enwiki_views_60d DESC NULLS LAST" in sql

    def test_an_honor_stands_in_for_a_missing_scholarly_occupation(self):
        sql = scheduler.candidates_query()
        assert "(w.is_scholarly IS TRUE OR h.scholar_id IS NOT NULL)" in sql
        # Still never the dead or politicians.
        assert "AND w.died IS NOT TRUE AND w.is_politician IS NOT TRUE" in sql

    def test_a_queued_author_whose_crawl_failed_waits_out_the_cooldown(self):
        sql = scheduler.candidates_query()
        pending = sql[sql.index("pending AS ("):sql.index("failed AS (")]
        assert "LEFT JOIN last_failure f USING (scholar_id)" in pending
        # Tried again when requested anew after the failure, or once the cooldown is over.
        assert "f.failed_at IS NULL OR f.failed_at < q.requested_at" in pending
        assert "f.failed_at < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @cooldown_days DAY)" in pending

    def test_honors_table_is_created_if_missing(self):
        sql = scheduler.honors_migration_sql()
        assert "CREATE TABLE IF NOT EXISTS `scholar-version2.gs_data.wikidata_honors`" in sql
        for column in ("scholar_id STRING NOT NULL", "honor_qid STRING NOT NULL", "fetched_at TIMESTAMP NOT NULL"):
            assert column in sql


class TestJobModes:
    def test_wikidata_mode_reloads_the_honors(self, monkeypatch):
        monkeypatch.setenv("CRAWL_MODE", "wikidata")
        with patch.object(main.wikidata, "run", return_value=1), \
             patch.object(main, "refresh_honors") as refresh, \
             patch.object(main, "refresh_honor_discovery"), \
             patch.object(main, "refresh_search_index"), \
             patch.object(main, "refresh_featured"), \
             patch.object(main, "refresh_dataset_stats"):
            main.main()
        refresh.assert_called_once()

    def test_honors_mode_reloads_only_the_honors(self, monkeypatch):
        monkeypatch.setenv("CRAWL_MODE", "honors")
        with patch.object(main.honors, "run", return_value=12000) as run, \
             patch.object(main.wikidata, "run") as wikidata_run:
            main.main()
        run.assert_called_once()
        wikidata_run.assert_not_called()

    def test_a_failed_reload_does_not_stop_the_wikidata_run(self):
        with patch.object(main.honors, "run", side_effect=WikidataError("boom")):
            assert main.refresh_honors() == 0

    def test_the_monthly_reload_asks_qlever_only(self):
        # The Wikidata Query Service needs about ten minutes, which the monthly run does not have.
        with patch.object(main.honors, "run", return_value=12000) as run:
            assert main.refresh_honors() == 12000
        assert run.call_args.kwargs == {"fallback": False}

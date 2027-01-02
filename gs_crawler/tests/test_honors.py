"""Tests for honors.py (who holds which honor, from Wikidata) and the scheduler's honors-first order."""

from unittest.mock import MagicMock, patch

import pytest

from gs_crawler import honors, main, scheduler
from gs_crawler.wikidata import QLEVER_URL, SPARQL_URL, WikidataError

NAS, ACM = "Q270794", "Q18748039"
WD = "http://www.wikidata.org/entity/"


def _resp(status=200, text=""):
    r = MagicMock()
    r.status_code = status
    r.text = text
    return r


def _ids(n, start=0):
    return [f"{i:011d}J" for i in range(start, start + n)]


def _qlever_csv(scholar_ids, qid=NAS):
    return "g,h\n" + "".join(f"{sid},{WD}{qid}\n" for sid in scholar_ids)


class TestParsePairs:
    def test_drops_bad_ids_and_unlisted_honors(self):
        text = f"g,h\nAAAAAAAAAAAJ,{WD}{NAS}\ntoo-short,{WD}{NAS}\nBBBBBBBBBBBJ,{WD}Q1\nAAAAAAAAAAAJ,{WD}{NAS}\n"
        assert honors.parse_pairs(text) == {("AAAAAAAAAAAJ", NAS)}

    def test_single_honor_result_has_only_the_id_column(self):
        assert honors.parse_pairs("g\nAAAAAAAAAAAJ\nBBBBBBBBBBBJ\n", qid=ACM) == {
            ("AAAAAAAAAAAJ", ACM), ("BBBBBBBBBBBJ", ACM)}

    def test_every_listed_honor_is_a_wikidata_item_with_a_label(self):
        assert all(qid[0] == "Q" and qid[1:].isdigit() and label for qid, label in honors.HONORS.items())


class TestFetch:
    def test_one_qlever_query_when_it_is_complete(self):
        session = MagicMock()
        session.get.return_value = _resp(text=_qlever_csv(_ids(honors.MIN_PEOPLE)))
        pairs = honors.fetch(session)
        assert len(pairs) == honors.MIN_PEOPLE
        assert session.get.call_count == 1 and session.get.call_args.args[0] == QLEVER_URL
        query = session.get.call_args.kwargs["params"]["query"]
        assert "wdt:P166" in query and "wdt:P463" in query and "wdt:P1960" in query
        assert all("wd:" + qid in query for qid in honors.HONORS)

    @pytest.mark.parametrize("qlever", [_resp(status=429), _resp(text=_qlever_csv(_ids(10)))])
    def test_falls_back_to_one_wdqs_query_per_honor_and_property(self, qlever):
        def get(url, params=None, **kwargs):
            if url == QLEVER_URL:
                return qlever
            assert url == SPARQL_URL
            return _resp(text="g\nAAAAAAAAAAAJ\n" if f"wd:{NAS} " in params["query"] else "g\n")

        session = MagicMock()
        session.get.side_effect = get
        assert honors.fetch(session) == {("AAAAAAAAAAAJ", NAS)}
        assert session.get.call_count == 1 + 2 * len(honors.HONORS)

    def test_wdqs_query_cut_short_by_the_timeout_is_not_accepted(self):
        session = MagicMock()
        session.get.return_value = _resp(text="g\nAAAAAAAAAAAJ\njava.util.concurrent.TimeoutException\n")
        with pytest.raises(WikidataError, match="kept failing"):
            honors._fetch_wdqs(session)
        assert session.get.call_count == honors.WDQS_ATTEMPTS


class TestRun:
    def _client(self, current):
        client = MagicMock()
        client.query.return_value.result.return_value = [{"n": current}]
        return client

    def test_replaces_the_table(self):
        client = self._client(current=honors.MIN_PEOPLE)
        pairs = {(sid, NAS) for sid in _ids(honors.MIN_PEOPLE)} | {(_ids(1)[0], ACM)}
        with patch.object(honors, "fetch", return_value=pairs):
            assert honors.run(client=client) == honors.MIN_PEOPLE
        rows, table = client.load_table_from_json.call_args.args
        assert table.endswith("gs_data.wikidata_honors") and len(rows) == honors.MIN_PEOPLE + 1
        assert {"scholar_id": _ids(1)[0], "honor_qid": ACM, "honor": "ACM Fellow"}.items() <= rows[0].items()
        assert client.load_table_from_json.call_args.kwargs["job_config"].write_disposition == "WRITE_TRUNCATE"

    def test_first_load_when_the_table_does_not_exist(self):
        client = MagicMock()
        client.query.side_effect = RuntimeError("Not found: Table")
        with patch.object(honors, "fetch", return_value={(sid, NAS) for sid in _ids(honors.MIN_PEOPLE)}):
            assert honors.run(client=client) == honors.MIN_PEOPLE
        client.load_table_from_json.assert_called_once()

    def test_too_few_people_leaves_the_table(self):
        client = self._client(current=0)
        with patch.object(honors, "fetch", return_value={(sid, NAS) for sid in _ids(50)}):
            with pytest.raises(WikidataError, match="Only 50"):
                honors.run(client=client)
        client.load_table_from_json.assert_not_called()

    def test_shrinking_by_more_than_half_leaves_the_table(self):
        client = self._client(current=3 * honors.MIN_PEOPLE)
        with patch.object(honors, "fetch", return_value={(sid, NAS) for sid in _ids(honors.MIN_PEOPLE)}):
            with pytest.raises(WikidataError, match="table left as is"):
                honors.run(client=client)
        client.load_table_from_json.assert_not_called()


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

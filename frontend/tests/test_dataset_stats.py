"""Tests for the Google Scholar dataset statistics dashboard on /data and /api/dataset-stats."""

from unittest import mock

import pytest

from frontend.cache import DATASET_STATS_COLLECTION, DATASET_STATS_DOC_ID
from frontend.config import Config


SAMPLE_STATS = {
    "generated_at": "2026-12-30T03:05:00+00:00",
    "overview": {
        "total_authors": 17864,
        "active_authors": 17806,
        "total_publications": 4640418,
        "total_citations": 441026747,
        "total_snapshots": 34319,
        "verified_domains": 3028,
        "searchable_authors": 307412,
    },
    "discovery": {
        "wikidata_unprofiled": 122863,
        "wikidata_eligible": 109731,
        "coauthors_unprofiled": 192163,
        "coauthors_eligible": 24353,
        "retired_profiles": 570,
    },
    "freshness": {
        "fresh_7d": 214,
        "fresh_30d": 10286,
        "fresh_90d": 17864,
        "fresh_180d": 17864,
        "fresh_365d": 17864,
        "median_age_days": 25,
        "p90_age_days": 38,
        "oldest_fetch": "2026-11-04T23:27:21+00:00",
        "newest_fetch": "2026-12-30T02:35:58+00:00",
        "buckets": [
            {"label": "0–6d", "authors": 214},
            {"label": "7–13d", "authors": 5},
            {"label": "14–29d", "authors": 10067},
            {"label": "30–59d", "authors": 7578},
            {"label": "60–89d", "authors": 0},
            {"label": "90–179d", "authors": 0},
            {"label": "180–364d", "authors": 0},
            {"label": "365d+", "authors": 0},
        ],
        "daily_crawls": [
            {"date": "2026-12-28", "new_authors": 52, "refreshed_authors": 1},
            {"date": "2026-12-29", "new_authors": 50, "refreshed_authors": 0},
        ],
    },
    "fields": [
        {
            "field_group": "Computer Science",
            "authors": 3454,
            "active_authors": 3450,
            "median_hindex": 52,
            "median_citedby": 15747,
            "median_pubs": 193,
            "median_pip": 0.5768,
        },
        {
            "field_group": "Economics & Business",
            "authors": 1654,
            "active_authors": 1643,
            "median_hindex": 30,
            "median_citedby": 8066,
            "median_pubs": 84,
            "median_pip": 0.4536,
        },
    ],
    "cohorts": [
        {"start_year": 2000, "authors": 568, "active_authors": 568},
        {"start_year": 2007, "authors": 711, "active_authors": 708},
    ],
    "quantiles": {
        "pip_score": {"p10": 0.126, "p25": 0.2649, "p50": 0.4946, "p75": 0.7322, "p90": 0.886, "p99": 0.9868},
        "pip_auc_score": {"p10": 0.0324, "p25": 0.0933, "p50": 0.2252, "p75": 0.4071, "p90": 0.586, "p99": 0.8438},
        "hindex": {"p10": 13, "p25": 22, "p50": 41, "p75": 67, "p90": 98, "p99": 183},
        "citedby": {"p10": 1103, "p25": 3076, "p50": 9453, "p75": 25574, "p90": 58482, "p99": 227799},
        "i10index": {"p10": 14, "p25": 31, "p50": 74, "p75": 158, "p90": 286, "p99": 739},
        "total_publications": {"p10": 30, "p25": 62, "p50": 147, "p75": 312, "p90": 566, "p99": 1457},
    },
    "top_domains": [
        {"domain": "stanford.edu", "authors": 808, "median_hindex": 53, "total_citations": 29382876},
        {"domain": "nyu.edu", "authors": 372, "median_hindex": 36, "total_citations": 6097351},
    ],
}


@pytest.fixture
def make_client(monkeypatch):
    patchers = []

    def make(stats, data_source="gs"):
        from frontend.app import create_app

        monkeypatch.setattr(Config, "DATA_SOURCE", data_source)
        patcher = mock.patch("frontend.routes.FirestoreCache")
        cache_cls = patcher.start()
        patchers.append(patcher)

        def cache_get(collection, doc_id):
            if (collection, doc_id) == (DATASET_STATS_COLLECTION, DATASET_STATS_DOC_ID):
                return stats
            return None

        cache_cls.return_value.get.side_effect = cache_get
        app = create_app(config={"TESTING": True, "SECRET_KEY": "test"})
        return app.test_client(), cache_cls.return_value.get

    yield make
    for p in patchers:
        p.stop()


def test_data_page_renders_gs_dashboard_above_export(make_client):
    client, _ = make_client(SAMPLE_STATS)
    response = client.get("/data")
    assert response.status_code == 200
    html = response.get_data(as_text=True)

    # Dashboard sections appear above Data Export
    assert "Google Scholar Dataset" in html
    assert "Author Freshness &amp; Crawl Activity" in html
    assert "Academic Fields &amp; Career Cohorts" in html
    assert "Metric Distributions &amp; Top Institutional Domains" in html
    assert "Data Export" in html
    assert html.index("Author Freshness") < html.index("Data Export")

    # Key live numbers and tables render server-side
    assert "17,864" in html
    assert "307,412" in html
    assert "109,731" in html
    assert "24,353" in html
    assert "Computer Science" in html
    assert "0.5768" in html
    assert "0.4946" in html
    assert "stanford.edu" in html
    assert "nyu.edu" in html
    assert "dataset_dashboard.js" in html
    assert "plotly-basic-2.35.2.min.js" in html


HONORS = {
    "generated_at": "2027-01-02T05:00:00+00:00",
    "summary": {"honors": 87, "with_official_count": 12, "living": 64609, "with_scholar_id": 21626, "crawled": 6019,
                "scholar_ids_known": 14478, "authors_with_honor": 2917,
                "wikidata_fetched_at": "2027-01-02T04:16:00+00:00"},
    "rolls": [
        {"honor": "nas_member", "name": "National Academy of Sciences (US)", "kind": "academy", "field": "All fields",
         "roster": "wikidata", "source_url": None, "on_roll": 6310, "deceased": 3841, "living": 2469,
         "with_scholar_id": 1116, "crawled": 416, "gone": 3, "waiting": 697, "no_scholar_id": 1353,
         "latest_year": 2026, "wikidata_on_roll": None, "official_count": 3262, "official_scope": "living",
         "official_as_of": "2026-04-28", "official_source": "https://www.nasonline.org/news/2026-nas-election/",
         "roster_share": 0.7569, "denominator": 3262, "denominator_source": "official", "coverage": 0.1275,
         "note": None},
        {"honor": "informs_fellow", "name": "INFORMS Fellow", "kind": "fellowship", "field": "Economics & Business",
         "roster": "society", "source_url": "https://www.informs.org/fellows", "on_roll": 469, "deceased": 71,
         "living": 398, "with_scholar_id": 263, "crawled": 180, "gone": 6, "waiting": 77, "no_scholar_id": 135,
         "latest_year": 2026, "wikidata_on_roll": None, "official_count": None, "official_scope": None,
         "official_as_of": None, "official_source": None, "roster_share": None, "denominator": 398,
         "denominator_source": "roster", "coverage": 0.4523, "note": None},
        {"honor": "new_honor", "name": "An honor with no roll yet", "kind": "prize", "field": "Engineering",
         "roster": "wikidata", "source_url": None, "on_roll": 0, "deceased": 0, "living": 0, "with_scholar_id": 0,
         "crawled": 0, "gone": 0, "waiting": 0, "no_scholar_id": 0, "latest_year": None, "wikidata_on_roll": None,
         "official_count": None, "official_scope": None, "official_as_of": None, "official_source": None,
         "roster_share": None, "denominator": 0, "denominator_source": "roster", "coverage": None, "note": None},
    ],
    "fields": [
        {"field_group": "Computer Science", "authors": 3673, "honor_holders": 914, "share": 0.2488, "field_honors": 5},
        {"field_group": "Medicine & Health", "authors": 2889, "honor_holders": 141, "share": 0.0488, "field_honors": 5},
    ],
}


def test_data_page_shows_the_honor_rolls(make_client):
    html = make_client({**SAMPLE_STATS, "honors": HONORS})[0].get("/data").get_data(as_text=True)

    assert "Honor Rolls &amp; Coverage" in html
    assert html.index("Academic Fields") < html.index("Honor Rolls") < html.index("Metric Distributions")
    # Summary: honors tracked, holders with a known Scholar ID, and how many of them are profiled (2,917 / 14,478).
    assert "14,478" in html and "2,917" in html and "20% of them" in html
    assert "read on <strong>2027-01-02</strong>" in html
    # Per field: the share of profiled authors who hold a tracked honor.
    assert "24.9%" in html and "4.9%" in html
    # Per honor: coverage against the academy's own count (416 of 3,262), linked to its source.
    assert "All 3 honor rolls" in html
    assert "National Academy of Sciences (US)" in html
    assert '<a href="https://www.nasonline.org/news/2026-nas-election/" rel="noopener noreferrer">3,262</a>' in html
    assert "living, 2026" in html
    assert 'aria-label="National Academy of Sciences (US): 13% of living holders in the dataset"' in html
    # A society roll links to the society's page and says where the roll comes from.
    assert '<a href="https://www.informs.org/fellows" rel="noopener noreferrer">INFORMS Fellow</a>' in html
    assert "Economics &amp; Business &middot; society page &middot; to 2026" in html
    assert "45%" in html
    assert "crawled ahead of other new authors" in html


def test_honor_rolls_stay_out_of_the_chart_script_and_in_the_api(make_client):
    client, _ = make_client({**SAMPLE_STATS, "honors": HONORS})
    html = client.get("/data").get_data(as_text=True)
    script = html[html.index("window.initDatasetDashboard("):]
    assert "nas_member" not in script and '"overview"' in script
    assert client.get("/api/dataset-stats").get_json()["honors"]["rolls"][0]["honor"] == "nas_member"


@pytest.mark.parametrize("honors", [None, {}, {"summary": {}, "rolls": [], "fields": []}, {"rolls": [{"name": "x"}]}])
def test_data_page_without_a_ledger_has_no_honor_section(make_client, honors):
    response = make_client({**SAMPLE_STATS, "honors": honors})[0].get("/data")
    assert response.status_code == 200
    html = response.get_data(as_text=True)
    assert "Honor Rolls" not in html and "Author Freshness" in html


def test_honor_roll_text_and_links_are_escaped(make_client):
    evil = {**HONORS, "rolls": [{**HONORS["rolls"][1], "name": "<script>alert(1)</script>",
                                 "source_url": "javascript:alert(1)", "official_count": 10,
                                 "official_scope": "living", "official_as_of": "2026",
                                 "official_source": "javascript:alert(2)"}]}
    html = make_client({**SAMPLE_STATS, "honors": evil})[0].get("/data").get_data(as_text=True)
    assert "<script>alert(1)</script>" not in html
    assert "javascript:alert" not in html


def test_data_page_degrades_gracefully_without_stats(make_client):
    client, _ = make_client(None)
    response = client.get("/data")
    assert response.status_code == 200
    html = response.get_data(as_text=True)
    assert "Data Export" in html
    assert "all_authors_stats.csv" in html
    assert "Author Freshness" not in html
    assert "dataset_dashboard.js" not in html


def test_data_page_ignores_malformed_stats_doc(make_client):
    client, _ = make_client({"unexpected": True})
    response = client.get("/data")
    assert response.status_code == 200
    html = response.get_data(as_text=True)
    assert "Data Export" in html
    assert "Author Freshness" not in html


def test_data_dashboard_is_gs_only(make_client):
    client, get = make_client(SAMPLE_STATS, data_source="s2")
    html = client.get("/data").get_data(as_text=True)
    assert "Data Export" in html
    assert "Author Freshness" not in html
    assert all(c.args[0] != DATASET_STATS_COLLECTION for c in get.call_args_list)
    assert client.get("/api/dataset-stats").status_code == 404


def test_data_page_escapes_untrusted_text(make_client):
    evil = {
        **SAMPLE_STATS,
        "top_domains": [
            {"domain": "<script>alert(1)</script>", "authors": 10, "median_hindex": 5, "total_citations": 100}
        ],
    }
    html = make_client(evil)[0].get("/data").get_data(as_text=True)
    assert "<script>alert(1)</script>" not in html


def test_api_dataset_stats_returns_sanitized_json(make_client):
    stats_with_nan = {
        **SAMPLE_STATS,
        "fields": [{**SAMPLE_STATS["fields"][0], "median_pip": float("nan")}],
    }
    client, _ = make_client(stats_with_nan)
    response = client.get("/api/dataset-stats")
    assert response.status_code == 200
    payload = response.get_json()
    assert payload["overview"]["total_authors"] == 17864
    assert payload["fields"][0]["median_pip"] is None


def test_api_dataset_stats_returns_404_when_missing(make_client):
    client, _ = make_client(None)
    response = client.get("/api/dataset-stats")
    assert response.status_code == 404

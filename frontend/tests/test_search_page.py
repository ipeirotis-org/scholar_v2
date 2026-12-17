"""The search results page (/search): a submitted name's matches, and the paid live lookup."""

from unittest import mock

import pytest

from frontend.config import Config

BROWSER = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/130.0 Safari/537.36"
HINTON = {"scholar_id": "JicYPdAAAAAJ", "name": "Geoffrey Hinton", "affiliation": "University of Toronto",
          "citedby": 1012345, "hindex": 192, "source": "index"}
UNPROFILED = {"scholar_id": "BBBBBBBBBBBJ", "name": "Geoff Hinton", "affiliation": "",
              "citedby": None, "hindex": None, "source": "wikidata"}


def _app(monkeypatch, results=(), data_source="gs", live_search=True):
    """App with a mocked cache and search service; returns (client, cache, search service)."""
    from author_search.config import Config as SearchConfig
    from frontend import visitor
    from frontend.app import create_app

    monkeypatch.setattr(Config, "DATA_SOURCE", data_source)
    monkeypatch.setattr(SearchConfig, "GS_LIVE_SEARCH", live_search)
    monkeypatch.setattr(visitor, "_salt", b"test-salt")
    with mock.patch("frontend.routes.FirestoreCache") as cache_cls, \
         mock.patch("author_search.search_service.AuthorSearchService") as search_cls:
        search_cls.return_value.search.return_value = list(results)
        app = create_app(config={"TESTING": True, "SECRET_KEY": "test"})
    return app.test_client(), cache_cls.return_value, search_cls.return_value


def test_lists_matches_as_links(monkeypatch):
    client, cache, search = _app(monkeypatch, [HINTON, UNPROFILED])
    response = client.get("/search?q=hinton", headers={"User-Agent": BROWSER})
    html = response.get_data(as_text=True)
    assert response.status_code == 200
    assert "2 authors matching “hinton”" in html
    assert 'href="/results?author_id=JicYPdAAAAAJ"' in html
    assert "1,012,345 citations" in html and "h-index 192" in html
    assert html.count("not analyzed yet") == 1
    assert 'value="hinton"' in html
    assert '<meta name="robots" content="noindex">' in html
    # A GET never asks for the paid lookup.
    search.search.assert_called_once_with("hinton", typeahead=False, scholar=False, allow_live=False)
    assert cache.log_query.call_args.args == ("search", "hinton")
    assert cache.log_query.call_args.kwargs["match"] == "exact"


def test_search_does_not_change_the_results_it_was_given(monkeypatch):
    results = [dict(HINTON)]
    client, _, _ = _app(monkeypatch, results)
    client.get("/search?q=hinton")
    assert "unanalyzed" not in results[0]


def test_approximate_matches_are_marked(monkeypatch):
    client, cache, _ = _app(monkeypatch, [dict(HINTON, fuzzy=True)])
    html = client.get("/search?q=hintnn").get_data(as_text=True)
    assert "No exact match for “hintnn”" in html
    assert "Did you mean one of these?" in html
    assert cache.log_query.call_args.kwargs["match"] == "fuzzy"


def test_full_list_asks_for_a_narrower_name(monkeypatch):
    many = [dict(HINTON, scholar_id=f"C{i:010d}J", name=f"Wei Zhang {i}") for i in range(50)]
    client, _, _ = _app(monkeypatch, many)
    html = client.get("/search?q=zhang").get_data(as_text=True)
    assert "These are the 50 most cited matches." in html


def test_offers_the_live_lookup_as_a_post(monkeypatch):
    client, _, _ = _app(monkeypatch, [HINTON])
    html = client.get("/search?q=hinton").get_data(as_text=True)
    assert '<form id="liveForm" action="/search" method="post"' in html
    assert "Search Google Scholar for “hinton”" in html
    # With matches on the page the lookup waits for a click.
    assert 'getElementById("liveForm").submit()' not in html
    assert "Paste their Google Scholar profile URL" in html


def test_unknown_name_starts_the_live_lookup(monkeypatch):
    client, _, _ = _app(monkeypatch, [])
    html = client.get("/search?q=nobody+known").get_data(as_text=True)
    assert "No authors found for “nobody known”" in html
    assert "Searching Google Scholar" in html
    assert 'getElementById("liveForm").submit()' in html


def test_live_lookup_runs_on_post(monkeypatch):
    found = {"scholar_id": "DDDDDDDDDDDJ", "name": "Nobody Known", "affiliation": "",
             "citedby": 310, "hindex": None, "source": "gs_live"}
    client, cache, search = _app(monkeypatch, [found])
    html = client.post("/search", data={"q": "nobody known"}, headers={"User-Agent": BROWSER}).get_data(as_text=True)
    search.search.assert_called_once_with("nobody known", typeahead=False, scholar=True, allow_live=True)
    assert "Includes profiles found on Google Scholar." in html
    assert "not analyzed yet" in html
    assert 'id="liveForm"' not in html
    assert cache.log_query.call_args.kwargs["match"] == "live"
    assert cache.log_query.call_args.kwargs["scholar"] is True


def test_live_lookup_that_finds_nothing(monkeypatch):
    client, _, _ = _app(monkeypatch, [])
    html = client.post("/search", data={"q": "zzz qqq"}, headers={"User-Agent": BROWSER}).get_data(as_text=True)
    assert "A lookup on Google Scholar found no profile under this name either." in html
    assert 'id="liveForm"' not in html
    assert 'getElementById("liveForm").submit()' not in html


@pytest.mark.parametrize("user_agent", ["curl/8.5.0", "Mozilla/5.0 (compatible; SemrushBot/7~bl)", ""])
def test_crawlers_get_no_paid_lookup(monkeypatch, user_agent):
    client, _, search = _app(monkeypatch, [])
    html = client.post("/search", data={"q": "someone"}, headers={"User-Agent": user_agent}).get_data(as_text=True)
    search.search.assert_called_once_with("someone", typeahead=False, scholar=True, allow_live=False)
    assert "Our database has no author under this name." in html
    assert "found no profile" not in html


def test_no_live_lookup_when_switched_off(monkeypatch):
    client, _, _ = _app(monkeypatch, [], live_search=False)
    html = client.get("/search?q=nobody+known").get_data(as_text=True)
    assert 'id="liveForm"' not in html
    assert "Searching Google Scholar" not in html
    assert "Our database has no author under this name." in html


def test_s2_mode_has_no_lookup_or_paste_hint(monkeypatch):
    client, _, _ = _app(monkeypatch, [], data_source="s2")
    html = client.get("/search?q=nobody+known").get_data(as_text=True)
    assert 'id="liveForm"' not in html
    assert "Google Scholar profile URL" not in html


def test_pasted_profile_opens_the_profile(monkeypatch):
    client, cache, _ = _app(monkeypatch, [dict(HINTON, source="gs_id")])
    response = client.get("/search?q=https://scholar.google.com/citations?user=JicYPdAAAAAJ")
    assert response.status_code == 302
    assert response.headers["Location"].endswith("/results?author_id=JicYPdAAAAAJ")
    cache.log_query.assert_not_called()


@pytest.mark.parametrize("query", ["", "?q=", "?q=x", "?q=%20%20"])
def test_short_query_goes_home(monkeypatch, query):
    client, _, search = _app(monkeypatch, [HINTON])
    response = client.get("/search" + query)
    assert response.status_code == 302
    assert response.headers["Location"].endswith("/index")
    search.search.assert_not_called()


def test_query_is_escaped(monkeypatch):
    client, _, _ = _app(monkeypatch, [])
    html = client.get('/search?q="><script>x</script>').get_data(as_text=True)
    assert "<script>x</script>" not in html

"""Featured authors: the pinned homepage list and /featured (GS mode only)."""

import re
from unittest import mock

import pytest

from frontend.cache import FEATURED_AUTHORS_COLLECTION, FEATURED_AUTHORS_DOC_ID, RECENT_AUTHORS_COLLECTION
from frontend.config import Config
from frontend.routes import HOMEPAGE_FEATURED


def _author(i, **extra):
    return {"scholar_id": f"FEAT{i:04d}AAAJ", "name": f"Featured Author {i}", "affiliation": f"Univ {i}",
            "hindex": 50 + i, "citedby": 10000 + i, "pip_score": 0.55, "pip_percentile": 0.82,
            "pip_auc_score": 0.5, "pip_auc_percentile": 0.8, **extra}


RECENT = [{"scholar_id": "RECENTAAAAAJ", "name": "Recent Author", "hindex": 20, "citedby": 999}]


def _header(html, label):
    """Whether a column header (a sort button in a <th>) carries exactly this label."""
    return re.search(r'<button type="button" class="th-sort">\s*' + re.escape(label) + r'\s*</button>', html)


def _client(monkeypatch, featured, data_source="gs"):
    """(test client, FirestoreCache.get mock) with `featured` stored as the featured list."""
    from frontend.app import create_app

    monkeypatch.setattr(Config, "DATA_SOURCE", data_source)
    patcher = mock.patch("frontend.routes.FirestoreCache")
    cache_cls = patcher.start()

    def cache_get(collection, doc_id):
        if (collection, doc_id) == (FEATURED_AUTHORS_COLLECTION, FEATURED_AUTHORS_DOC_ID):
            return featured
        if collection == RECENT_AUTHORS_COLLECTION:
            return RECENT
        return None

    cache_cls.return_value.get.side_effect = cache_get
    app = create_app(config={"TESTING": True, "SECRET_KEY": "test"})
    return app.test_client(), cache_cls.return_value.get, patcher


@pytest.fixture
def make_client(monkeypatch):
    patchers = []

    def make(featured, data_source="gs"):
        client, get, patcher = _client(monkeypatch, featured, data_source)
        patchers.append(patcher)
        return client, get

    yield make
    for p in patchers:
        p.stop()


def test_homepage_shows_top_featured_and_see_more(make_client):
    client, _ = make_client([_author(i) for i in range(1, 31)])
    html = client.get("/").get_data(as_text=True)
    assert "Featured Authors" in html
    assert f"Featured Author {HOMEPAGE_FEATURED}<" in html
    assert f"Featured Author {HOMEPAGE_FEATURED + 1}<" not in html
    assert 'href="/featured"' in html
    # Featured comes first; the recent list is still there.
    assert html.index("Featured Authors") < html.index("Recently Analyzed Authors")
    assert "Recent Author" in html


def test_homepage_without_more_featured_has_no_see_more(make_client):
    client, _ = make_client([_author(i) for i in range(1, HOMEPAGE_FEATURED + 1)])
    html = client.get("/").get_data(as_text=True)
    assert f"Featured Author {HOMEPAGE_FEATURED}<" in html
    assert "See more featured authors" not in html


def test_homepage_without_featured_list(make_client):
    client, _ = make_client(None)
    html = client.get("/").get_data(as_text=True)
    assert "Featured Authors" not in html
    assert "Recent Author" in html


def test_homepage_skips_malformed_featured_rows(make_client):
    client, _ = make_client(["junk", {"name": "No ID"}, {"scholar_id": "1688882", "name": "S2 Era"}, _author(1)])
    html = client.get("/").get_data(as_text=True)
    assert "Featured Author 1<" in html
    assert "No ID" not in html and "S2 Era" not in html


def test_rows_link_to_results(make_client):
    client, _ = make_client([_author(1)])
    html = client.get("/").get_data(as_text=True)
    assert 'data-href="/results?author_id=FEAT0001AAAJ"' in html
    assert '<a href="/results?author_id=FEAT0001AAAJ">Featured Author 1</a>' in html
    assert "js/author_rows.js" in html


def test_numbers_fit_one_line_each(make_client):
    client, _ = make_client([_author(1, pip_score=0.595, pip_percentile=0.8953, citedby=756277),
                             _author(2, pip_score=0.0, pip_percentile=0.05, citedby=120),
                             _author(3, pip_score=None)])
    html = client.get("/").get_data(as_text=True)
    # PiP with four decimals (including 0.0000) and its percentile in a column of its own, both right-aligned.
    assert '<td class="col-num" data-sort="0.5950">0.5950</td>' in html
    assert '<td class="col-num text-muted" data-sort="89.5">89.5</td>' in html  # one decimal, as on results pages
    assert '<td class="col-num" data-sort="0.0000">0.0000</td>' in html
    assert '<td class="col-num text-muted" data-sort="5.0">5.0</td>' in html
    # The cell shows thousands separators; data-sort holds the plain number the header sorts by.
    assert '<td class="col-num d-none d-sm-table-cell" data-sort="756277">756,277</td>' in html
    assert "% percentile" not in html
    # Missing scores leave a dash and an empty percentile cell.
    assert '<td class="col-num text-muted" data-sort="">—</td>' in html
    assert html.count('class="col-name cell-text"') == 4  # three featured rows, one recent


def test_legacy_featured_table_labels_column_pip_auc(make_client):
    legacy = {"scholar_id": "FEAT0001AAAJ", "name": "Legacy Author", "affiliation": "Univ",
              "hindex": 40, "citedby": 5000, "pip_auc_score": 0.4321, "pip_auc_percentile": 0.765}
    client, _ = make_client([legacy])
    html = client.get("/").get_data(as_text=True)
    assert _header(html, "PiP-AUC")
    assert '<td class="col-num" data-sort="0.4321">0.4321</td>' in html
    assert '<td class="col-num text-muted" data-sort="76.5">76.5</td>' in html


def test_mixed_table_does_not_mix_pip_auc_into_pip_column(make_client):
    legacy = {"scholar_id": "FEAT0002AAAJ", "name": "Legacy Author", "affiliation": "Univ",
              "hindex": 40, "citedby": 5000, "pip_auc_score": 0.4321, "pip_auc_percentile": 0.765}
    client, _ = make_client([_author(1, pip_score=0.5812, pip_percentile=0.861), legacy])
    html = client.get("/featured").get_data(as_text=True)
    assert _header(html, "PiP")
    assert not _header(html, "PiP-AUC")
    assert '<td class="col-num" data-sort="0.5812">0.5812</td>' in html
    assert "0.4321" not in html
    assert '<td class="col-num text-muted" data-sort="">—</td>' in html


def test_author_without_pip_score_does_not_break_the_homepage(make_client):
    # Authors without scored publications are cached with NaN score and percentile.
    client, _ = make_client([_author(1, pip_score=float("nan"), pip_percentile=float("nan")),
                             _author(2)])
    response = client.get("/")
    assert response.status_code == 200
    assert "Featured Author 2<" in response.get_data(as_text=True)


def test_featured_names_are_escaped(make_client):
    client, _ = make_client([_author(1, name="<script>x</script>")])
    html = client.get("/featured").get_data(as_text=True)
    assert "<script>x</script>" not in html


def test_featured_page_lists_all_with_rank(make_client):
    client, _ = make_client([_author(i) for i in range(1, 31)])
    response = client.get("/featured")
    html = response.get_data(as_text=True)
    assert response.status_code == 200
    assert "Featured Author 1<" in html and "Featured Author 30<" in html
    assert '<td class="col-rank text-muted" data-sort="30">30</td>' in html
    assert "deceased" in html


def test_featured_page_when_empty(make_client):
    client, _ = make_client(None)
    response = client.get("/featured")
    assert response.status_code == 200
    assert "No featured authors yet" in response.get_data(as_text=True)


def test_featured_is_gs_only(make_client):
    client, get = make_client([_author(1)], data_source="s2")
    home = client.get("/").get_data(as_text=True)
    page = client.get("/featured").get_data(as_text=True)
    assert "Featured Author 1" not in home and "Featured Author 1" not in page
    assert 'href="/featured"' not in home
    assert all(c.args[0] != FEATURED_AUTHORS_COLLECTION for c in get.call_args_list)


def test_nav_links_to_featured_in_gs_mode(make_client):
    client, _ = make_client([_author(1)])
    assert 'href="/featured">Featured</a>' in client.get("/help").get_data(as_text=True)


def _recent_client(monkeypatch, recent):
    from frontend.app import create_app

    monkeypatch.setattr(Config, "DATA_SOURCE", "gs")
    patcher = mock.patch("frontend.routes.FirestoreCache")
    cache_cls = patcher.start()
    cache_cls.return_value.get.side_effect = (
        lambda collection, doc_id: recent if collection == RECENT_AUTHORS_COLLECTION else None
    )
    app = create_app(config={"TESTING": True, "SECRET_KEY": "test"})
    return app.test_client(), patcher


def test_homepage_hides_recent_beyond_first_five(monkeypatch):
    from frontend.routes import HOMEPAGE_RECENT

    recent = [_author(i) for i in range(1, 9)]
    client, patcher = _recent_client(monkeypatch, recent)
    try:
        html = client.get("/").get_data(as_text=True)
    finally:
        patcher.stop()
    shown = f'<tr data-href="/results?author_id=FEAT{HOMEPAGE_RECENT:04d}AAAJ">'
    hidden = f'<tr data-href="/results?author_id=FEAT{HOMEPAGE_RECENT + 1:04d}AAAJ" data-extra hidden>'
    assert shown in html and hidden in html
    assert "Featured Author 8<" in html  # rendered, just hidden until expanded
    assert 'aria-controls="recentAuthorsTable" aria-expanded="false">See more recent authors</button>' in html


def test_homepage_with_few_recent_has_no_toggle(monkeypatch):
    client, patcher = _recent_client(monkeypatch, [_author(i) for i in range(1, 6)])
    try:
        html = client.get("/").get_data(as_text=True)
    finally:
        patcher.stop()
    assert "data-extra" not in html
    assert "See more recent authors" not in html


def test_career_start_column_shows_when_entries_carry_it(make_client):
    client, _ = make_client([_author(1, year_of_first_pub=1994), _author(2)])
    html = client.get("/featured").get_data(as_text=True)
    assert 'data-sort-key="start"' in html
    assert '<td class="col-num col-start" data-sort="1994">1994</td>' in html
    assert '<td class="col-num col-start" data-sort=""></td>' in html  # unknown: empty, sorts last


def test_no_career_start_column_for_entries_stored_before_it_existed(make_client):
    client, _ = make_client([_author(1), _author(2)])
    assert 'data-sort-key="start"' not in client.get("/featured").get_data(as_text=True)


def test_recent_list_leaves_out_authors_shown_under_featured(make_client, monkeypatch):
    from frontend.tests import test_featured as this
    featured = [_author(i) for i in range(1, 31)]
    # The same people, stored in the recent list at another time with other scores.
    monkeypatch.setattr(this, "RECENT", [
        {**_author(2), "pip_score": 0.9038, "pip_percentile": 0.923},    # shown under Featured
        {**_author(25), "pip_score": 0.1111, "pip_percentile": 0.111},   # only on /featured
        {"scholar_id": "RECENTAAAAAJ", "name": "Recent Author", "hindex": 20, "citedby": 999},
    ])
    client, _ = make_client(featured)
    html = client.get("/").get_data(as_text=True)
    recent = html[html.index('id="recentAuthorsTable"'):]
    assert "Featured Author 2<" not in recent           # listed once, under Featured
    assert "0.9038" not in html                          # and never with a second score
    assert "Featured Author 25<" in recent and "Recent Author<" in recent
    assert "0.1111" not in recent and "0.5500" in recent  # the featured list's numbers win


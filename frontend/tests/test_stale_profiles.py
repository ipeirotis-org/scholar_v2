"""A stored profile is shown at once while a new copy is built; pages wait only when nothing is stored.

The crawler marks a profile stale by deleting its freshness entry (gs_crawler/cache_invalidate.py):
after a new crawl, and for every profile after the daily percentile rebuild. Until 2026-12-17 the
stored statistics were deleted too, so the first visitor of each profile each day got the
"Author Data Processing" page.
"""

import datetime
from unittest import mock

import pytest

from frontend.config import Config
from frontend.formatting import build_standing, citation_text

AUTHOR = "PA9La6oAAAAJ"
STATS = {
    "scholar_id": AUTHOR, "name": "Stored Author", "affiliation": "Univ", "hindex": 60, "citedby": 32000,
    "hindex_percentile": 0.75, "citedby_percentile": 0.86, "year_of_first_pub": 2000,
    "pip_score": 0.7287, "pip_score_percentile": 0.746, "pip_auc_score": 0.3, "pip_auc_score_percentile": 0.6,
    "total_publications": 204, "total_publications_with_citations": 179,
}
PUBS = [{"author_pub_id": f"{AUTHOR}:abc", "title": "A paper", "pub_year": 2010, "num_citations": 100,
         "num_citations_percentile": 0.9, "num_papers_percentile": 0.5, "publication_rank": 1}]
CACHED_AT = datetime.datetime(2026, 12, 16, 6, 0, tzinfo=datetime.timezone.utc)


@pytest.fixture
def site(monkeypatch):
    """(client, enqueue mock, docs): a GS-mode app over `docs`, a dict of (collection, id) -> data."""
    from frontend.app import create_app

    monkeypatch.setattr(Config, "DATA_SOURCE", "gs")
    docs = {}
    with mock.patch("frontend.routes.FirestoreCache") as cache_cls, \
         mock.patch("frontend.routes.enqueue_cache_populate", return_value=True) as enqueue:
        cache = cache_cls.return_value
        cache.get.side_effect = lambda collection, doc_id: docs.get((collection, doc_id))
        cache.get_timestamp.side_effect = (
            lambda collection, doc_id: CACHED_AT if (collection, doc_id) in docs else None)
        app = create_app(config={"TESTING": True, "SECRET_KEY": "test"})
        yield app.test_client(), enqueue, docs


def _store(docs, fresh):
    docs[("v3_author_stats", AUTHOR)] = STATS
    docs[("v3_author_pub_stats", AUTHOR)] = PUBS
    if fresh:
        docs[("v3_author_freshness", AUTHOR)] = {"exists": True, "last_updated": None}


def test_stale_profile_is_shown_at_once_and_refreshed_in_background(site):
    client, enqueue, docs = site
    _store(docs, fresh=False)
    response = client.get(f"/results?author_id={AUTHOR}")
    html = response.get_data(as_text=True)
    assert response.status_code == 200
    assert "<title>Stored Author -- PiP Score</title>" in html      # the profile, not a waiting page
    assert "ranks" in html and "74.6th percentile" in html
    assert 'id="refreshNote"' in html and "Showing statistics from 2026-12-16" in html
    enqueue.assert_called_once_with("populate_author_profile", {"scholar_id": AUTHOR})


def test_stale_profile_is_refreshed_once_not_on_every_view(site):
    client, enqueue, docs = site
    _store(docs, fresh=False)
    for _ in range(5):
        assert client.get(f"/results?author_id={AUTHOR}").status_code == 200
    assert enqueue.call_count == 1  # cooldown: crawlers reloading a stale page do not fill the queue


def test_fresh_profile_has_no_note_and_enqueues_nothing(site):
    client, enqueue, docs = site
    _store(docs, fresh=True)
    html = client.get(f"/results?author_id={AUTHOR}").get_data(as_text=True)
    assert "<title>Stored Author -- PiP Score</title>" in html
    assert 'id="refreshNote"' not in html
    enqueue.assert_not_called()


def test_unknown_profile_waits_and_is_not_indexed(site):
    client, enqueue, docs = site
    html = client.get(f"/results?author_id={AUTHOR}").get_data(as_text=True)
    assert "Preparing this profile" in html
    assert '<meta name="robots" content="noindex">' in html
    assert "/api/author/" in html and "/status" in html  # polls the read-only status, no reload loop
    enqueue.assert_called_once_with("populate_author_profile", {"scholar_id": AUTHOR})


def test_waiting_page_does_not_poll_when_the_task_could_not_be_queued(site):
    client, enqueue, docs = site
    enqueue.return_value = False
    html = client.get(f"/results?author_id={AUTHOR}").get_data(as_text=True)
    assert "could not be started" in html and "Try again" in html
    assert "/status" not in html


def test_results_page_is_indexable(site):
    client, _, docs = site
    _store(docs, fresh=True)
    assert "noindex" not in client.get(f"/results?author_id={AUTHOR}").get_data(as_text=True)


@pytest.mark.parametrize("stored, fresh, expected", [
    (False, False, "loading"),
    (True, False, "refreshing"),
    (True, True, "ready"),
])
def test_status_endpoint(site, stored, fresh, expected):
    client, enqueue, docs = site
    if stored:
        _store(docs, fresh=fresh)
    response = client.get(f"/api/author/{AUTHOR}/status")
    assert response.json["status"] == expected
    assert ("cached_at" in response.json) == stored
    assert response.headers["Cache-Control"] == "no-store"
    enqueue.assert_not_called()  # polling must never add tasks


def test_status_endpoint_reports_retired_and_missing(site):
    client, _, docs = site
    docs[("v3_author_freshness", AUTHOR)] = {"exists": False, "retired": True}
    assert client.get(f"/api/author/{AUTHOR}/status").json["status"] == "retired"
    docs[("v3_author_freshness", AUTHOR)] = {"exists": False}
    assert client.get(f"/api/author/{AUTHOR}/status").json["status"] == "not_found"
    assert client.get("/api/author/2942126/status").status_code == 404  # S2 ID in GS mode


@pytest.mark.parametrize("fresh,enqueued", [(False, 1), (True, 0)])
def test_field_page_refreshes_a_stale_profile(site, fresh, enqueued):
    """A bookmarked field page must not stay on old numbers: it asks for a new copy too."""
    client, enqueue, docs = site
    _store(docs, fresh=fresh)
    docs[("v3_author_stats", AUTHOR)] = {
        **STATS, "field_group": "Computer Science",
        "field_percentiles": [{"field_group": "Computer Science", "percentile": 0.7, "peer_count": 900,
                               "cohort_start": 1998, "cohort_end": 2002}]}
    response = client.get(f"/field?author_id={AUTHOR}")
    assert response.status_code == 200 and "Computer Science" in response.get_data(as_text=True)
    assert enqueue.call_count == enqueued


@pytest.mark.parametrize("fresh,enqueued", [(False, 1), (True, 0)])
def test_download_refreshes_a_stale_profile(site, fresh, enqueued):
    client, enqueue, docs = site
    _store(docs, fresh=fresh)
    response = client.get(f"/download/{AUTHOR}")
    assert response.status_code == 200 and response.mimetype == "text/csv"
    assert enqueue.call_count == enqueued


def test_data_api_serves_the_stored_copy_while_refreshing(site):
    client, enqueue, docs = site
    _store(docs, fresh=False)
    response = client.get(f"/api/author/{AUTHOR}/data")
    assert response.status_code == 200
    assert response.json["author"]["name"] == "Stored Author" and response.json["refreshing"] is True
    enqueue.assert_called_once()


def test_publications_table_serves_the_stored_copy(site):
    client, enqueue, docs = site
    _store(docs, fresh=False)
    response = client.get(f"/publications/{AUTHOR}")
    assert response.status_code == 200 and b"A paper" in response.data
    enqueue.assert_called_once()


def test_rebuild_is_a_button_and_takes_few_ids(site):
    client, enqueue, docs = site
    _store(docs, fresh=True)
    html = client.get(f"/results?author_id={AUTHOR}").get_data(as_text=True)
    assert '<button type="button" class="btn btn-link btn-inline" id="rebuildStatsButton"' in html
    assert "javascript:void" not in html
    many = ",".join(f"AAAAAAAAA{i:02d}J" for i in range(11))
    assert client.post("/api/rebuild_statistics", data={"scholar_ids": many}).status_code == 400
    enqueue.assert_not_called()
    assert client.post("/api/rebuild_statistics", data={"scholar_ids": AUTHOR}).status_code == 200
    assert client.post("/api/rebuild_statistics", data={"scholar_ids": AUTHOR}).json["skipped_rate_limited"] == 1
    assert enqueue.call_count == 1


def test_health_dashboard_is_not_in_the_navigation(site):
    client, _, _ = site
    html = client.get("/").get_data(as_text=True)
    assert "health-dashboard" not in html
    assert "/admin/health" not in html
    redir = client.get("/health-dashboard")
    assert redir.status_code == 301
    assert redir.headers["Location"].endswith("/admin/health")
    assert client.get("/admin/health").status_code == 200


def test_results_page_offers_link_and_citation(site):
    client, _, docs = site
    _store(docs, fresh=True)
    html = client.get(f"/results?author_id={AUTHOR}").get_data(as_text=True)
    assert 'id="copyLinkButton"' in html and 'id="copyCitationButton"' in html
    assert "Stored Author: PiP 0.7287, at the 74.6th percentile of tracked active authors" in html
    assert "statistics of 2026-12-16" in html


def test_citation_text():
    standing = build_standing(STATS, "gs")
    assert citation_text(standing, CACHED_AT) == (
        "Stored Author: PiP 0.7287, at the 74.6th percentile of tracked active authors whose career "
        "started in 2000. PiP Score (pip-score.org), statistics of 2026-12-16.")
    assert citation_text(standing).endswith("started in 2000. PiP Score (pip-score.org).")
    assert citation_text(build_standing({"name": "No Score"}, "gs")) is None


def test_data_page_documents_the_export(site):
    client, _, _ = site
    html = client.get("/data").get_data(as_text=True)
    assert "all_authors_stats.csv" in html and "year_of_first_pub" in html
    assert "<code>pip_score</code>" in html and "<code>pip_score_percentile</code>" in html
    assert "5y_percentile" not in html and "rewritten every Monday" in html
    assert "arXiv:2103.16025" in html and "10.5281/zenodo.23987119" in html and "@misc{" in html


def test_export_details_come_from_the_file():
    from unittest import mock

    from frontend.routes import read_export_info

    body = b"scholar_id,name,pip_score\nA,\"Last, First\",0.5\nB,Other,\n"
    response = mock.MagicMock()
    response.__enter__.return_value = response
    response.iter_content.return_value = [body[:7], body[7:30], body[30:]]  # header split over chunks
    response.headers = {"Last-Modified": "Thu, 17 Dec 2026 07:14:54 GMT"}
    with mock.patch("requests.get", return_value=response) as get:
        info = read_export_info("https://example.org/file.csv")
    get.assert_called_once_with("https://example.org/file.csv", stream=True, timeout=30)
    assert info == {"rows": 2, "columns": 3, "size_mb": 0.0, "updated": "2026-12-17"}


def test_standing_explanation_is_collapsed_by_default(site):
    client, _, docs = site
    docs[("v3_author_stats", AUTHOR)] = {**STATS, "pip_standing": [0.5] * 40}
    docs[("v3_author_pub_stats", AUTHOR)] = PUBS
    docs[("v3_author_freshness", AUTHOR)] = {"exists": True}
    html = client.get(f"/results?author_id={AUTHOR}").get_data(as_text=True)
    assert '<details class="explore-details" id="tauControls">' in html  # no `open` attribute
    assert 'id="exploreFormal"' in html and 'id="tauSlider"' in html
    assert "findingDetailId: 'exploreFormal'" in html


def test_refresh_works_on_freshly_booted_vm(site, monkeypatch):
    """time.monotonic() < 300 on a newly booted VM must not skip an author's first rebuild."""
    import frontend.routes as routes_mod

    client, enqueue, docs = site
    _store(docs, fresh=False)
    monkeypatch.setattr(routes_mod.time, "monotonic", lambda: 10.0)
    response = client.get(f"/results?author_id={AUTHOR}")
    assert response.status_code == 200
    enqueue.assert_called_once_with("populate_author_profile", {"scholar_id": AUTHOR})


def test_standing_api_returns_ready_loading_and_errors(site):
    client, enqueue, docs = site
    other = "OTHER123456J"
    docs[("v3_author_freshness", other)] = {"exists": True, "last_updated": CACHED_AT}
    docs[("v3_author_stats", other)] = {
        **STATS,
        "scholar_id": other,
        "name": "Comparison Scholar",
        "pip_score": 0.6123,
        "pip_standing": [0.6] * 40,
    }

    resp = client.get(f"/api/author/{other}/standing")
    assert resp.status_code == 200
    body = resp.get_json()
    assert body["status"] == "ready"
    assert body["name"] == "Comparison Scholar"
    assert len(body["standing_curve"]) == 40
    assert body["profile_url"].endswith(f"/results?author_id={other}")

    # Uncached scholar enqueues background population for browsers and returns 202
    browser = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) Chrome/130.0"}
    missing = "NEWNEW12345J"
    resp2 = client.get(f"/api/author/{missing}/standing", headers=browser)
    assert resp2.status_code == 202
    assert resp2.get_json()["status"] == "loading"
    assert enqueue.call_count == 1

    # Bots hitting the comparison API must not trigger background crawls/enqueues
    bot_missing = "BOTBOT12345J"
    resp_bot = client.get(f"/api/author/{bot_missing}/standing", headers={"User-Agent": "curl/8.5.0"})
    assert resp_bot.status_code == 202
    assert enqueue.call_count == 1

    # Stale cached profile without a curve (freshness invalidated) enqueues refresh -> 202
    stale_nocurve = "STALE123456J"
    docs[("v3_author_stats", stale_nocurve)] = {
        **STATS,
        "scholar_id": stale_nocurve,
        "name": "Stale No Curve",
        "pip_score": None,
        "pip_standing": None,
    }
    resp_stale = client.get(f"/api/author/{stale_nocurve}/standing", headers=browser)
    assert resp_stale.status_code == 202
    assert resp_stale.get_json()["status"] == "loading"
    assert enqueue.call_count == 2

    # Fresh cached profile that genuinely has no standing curve -> 200 unavailable
    fresh_nocurve = "FRESH123456J"
    docs[("v3_author_freshness", fresh_nocurve)] = {"exists": True, "last_updated": CACHED_AT}
    docs[("v3_author_stats", fresh_nocurve)] = {
        **STATS,
        "scholar_id": fresh_nocurve,
        "name": "Fresh No Curve",
        "pip_score": None,
        "pip_standing": None,
    }
    resp_unavail = client.get(f"/api/author/{fresh_nocurve}/standing", headers=browser)
    assert resp_unavail.status_code == 200
    assert resp_unavail.get_json()["status"] == "unavailable"
    assert enqueue.call_count == 2

    # Retired scholar returns 404
    gone = "GONE1234567J"
    docs[("v3_author_freshness", gone)] = {"exists": False, "retired": True}
    resp3 = client.get(f"/api/author/{gone}/standing")
    assert resp3.status_code == 404
    assert resp3.get_json()["status"] == "retired"

    # Invalid and legacy S2 IDs rejected
    assert client.get("/api/author/bad!id/standing").status_code == 400
    assert client.get("/api/author/123456/standing").status_code == 410


def test_results_page_renders_compare_bar_and_preloads_compare_param(site):
    client, _, docs = site
    docs[("v3_author_stats", AUTHOR)] = {**STATS, "pip_standing": [0.5] * 40}
    docs[("v3_author_pub_stats", AUTHOR)] = PUBS
    docs[("v3_author_freshness", AUTHOR)] = {"exists": True}
    other = "OTHER123456J"
    docs[("v3_author_freshness", other)] = {"exists": True, "last_updated": CACHED_AT}
    docs[("v3_author_stats", other)] = {
        **STATS,
        "scholar_id": other,
        "name": "Second Scholar",
        "pip_score": 0.6400,
        "pip_standing": [0.64] * 40,
    }

    html = client.get(f"/results?author_id={AUTHOR}&compare={other}").get_data(as_text=True)
    assert 'id="compareBar"' in html and 'id="compareInput"' in html
    assert "Second Scholar" in html
    assert "&typeahead=true" in html and "&typeahead=1" not in html
    assert 'get("compare")' in html


def test_admin_health_renders_ops_metrics_and_admin_nav(site):
    from author_search.config import Config as SearchConfig
    from frontend.cache import FEATURED_AUTHORS_COLLECTION, FEATURED_AUTHORS_DOC_ID
    from shared.constants import DATASET_STATS_COLLECTION, DATASET_STATS_DOC_ID

    client, _, docs = site
    docs[(FEATURED_AUTHORS_COLLECTION, FEATURED_AUTHORS_DOC_ID)] = [{"scholar_id": AUTHOR}]
    docs[(DATASET_STATS_COLLECTION, DATASET_STATS_DOC_ID)] = {"overview": {"total_authors": 1000}}
    docs[(SearchConfig.INDEX_COLLECTION, "meta")] = {
        "version": int(CACHED_AT.timestamp() * 1000),
        "parts": 11,
        "format": "gzip-json",
    }

    fake_queues = {
        "cache-priority": {
            "state": "RUNNING",
            "task_count": 100,
            "task_count_more": True,
            "rate_limits": {"max_dispatches_per_second": 5.0, "max_concurrent_dispatches": 10},
        }
    }
    with mock.patch("frontend.routes.get_queues_status", return_value=fake_queues):
        html = client.get("/admin/health").get_data(as_text=True)

    assert "Cloud Tasks Queues" in html
    assert "Pipeline &amp; Cache Status" in html
    assert "2026-12-16 06:00 UTC" in html
    assert "cache-priority" in html
    assert "100+" in html
    assert "Recently Analyzed Authors" not in html
    assert "No queue data available." not in html
    assert '<meta name="robots" content="noindex">' in html

    # All three /admin/* ops pages share the admin navigation bar and noindex tag.
    for path in ("/admin/health", "/admin/failures", "/admin/query-log"):
        page = client.get(path).get_data(as_text=True)
        assert '<meta name="robots" content="noindex">' in page
        assert 'href="/admin/health"' in page
        assert 'href="/admin/failures"' in page
        assert 'href="/admin/query-log"' in page
        assert 'href="/data"' in page


def test_contact_email_is_consistent_across_footer_and_help(site):
    client, _, _ = site
    for path in ("/", "/help"):
        html = client.get(path).get_data(as_text=True)
        assert "mailto:panos@nyu.edu" in html
        assert "stern.nyu.edu" not in html


def test_compare_picker_dropdown_and_enter_key_in_node(site):
    """Execute the rendered /results comparison picker JS in Node to verify typing, dropdown display, and Enter."""
    import re
    import shutil
    import subprocess

    if shutil.which("node") is None:
        pytest.skip("node not installed")

    client, _, docs = site
    docs[("v3_author_stats", AUTHOR)] = {**STATS, "pip_standing": [0.5] * 40}
    docs[("v3_author_pub_stats", AUTHOR)] = PUBS
    docs[("v3_author_freshness", AUTHOR)] = {"exists": True}

    html = client.get(f"/results?author_id={AUTHOR}").get_data(as_text=True)
    # Extract the inline script block that initializes PaperExplorer and the compare picker.
    scripts = re.findall(r"<script\b[^>]*>([\s\S]*?)</script>", html)
    compare_script = next((s for s in scripts if "compareInput" in s), None)
    assert compare_script is not None

    harness = r"""
const assert = require('assert');
const vm = require('vm');

function makeNode(tag, id) {
    const attrs = {};
    const classes = new Set();
    const listeners = {};
    const node = {
        tagName: (tag || 'div').toUpperCase(),
        id: id || '',
        value: '',
        style: { display: 'none' },
        children: [],
        _text: '',
        get className() { return Array.from(classes).join(' '); },
        set className(v) {
            classes.clear();
            String(v || '').split(/\s+/).filter(Boolean).forEach(c => classes.add(c));
        },
        classList: {
            add(c) { classes.add(c); },
            remove(c) { classes.delete(c); },
            toggle(c, on) { if (on) classes.add(c); else classes.delete(c); return Boolean(on); },
            contains(c) { return classes.has(c); }
        },
        get textContent() {
            if (!node.children.length) return node._text;
            return node._text + node.children.map(c => c.textContent).join('');
        },
        set textContent(v) { node.children = []; node._text = v == null ? '' : String(v); },
        appendChild(c) { node.children.push(c); return c; },
        setAttribute(k, v) { attrs[k] = String(v); },
        getAttribute(k) { return attrs[k] || null; },
        addEventListener(ev, fn) { (listeners[ev] = listeners[ev] || []).push(fn); },
        trigger(ev, payload) { (listeners[ev] || []).forEach(fn => fn(payload || { preventDefault() {} })); },
        contains(other) { return other === node || node.children.some(c => c.contains(other)); },
        querySelectorAll(sel) {
            const out = [];
            function walk(n) {
                for (const c of n.children) {
                    if (sel === '.author-option:not(.search-status)' &&
                        c.classList.contains('author-option') && !c.classList.contains('search-status')) {
                        out.push(c);
                    }
                    walk(c);
                }
            }
            walk(node);
            return out;
        }
    };
    return node;
}

const byId = {
    compareInput: makeNode('input', 'compareInput'),
    compareDropdown: makeNode('div', 'compareDropdown'),
    compareStatus: makeNode('span', 'compareStatus'),
    copyLinkButton: makeNode('button', 'copyLinkButton'),
    copyCitationButton: makeNode('button', 'copyCitationButton'),
    rebuildStatsButton: makeNode('button', 'rebuildStatsButton'),
};
const comparisons = [];
const fetchUrls = [];
const timers = [];

const doc = {
    getElementById(id) { return byId[id] || null; },
    createElement(tag) { return makeNode(tag); },
    addEventListener() {},
};

const win = {
    location: { origin: 'https://www.pip-score.org', href: 'https://www.pip-score.org/results?author_id=PA9La6oAAAAJ', search: '?author_id=PA9La6oAAAAJ' },
    history: { replaceState(_s, _t, url) { win.location.href = url; win.location.search = new URL(url).search; } },
    URL,
    URLSearchParams,
    navigator: {},
    setTimeout(fn, ms) { timers.push({ fn, ms }); return timers.length; },
    clearTimeout() {},
    $: () => ({ ready() {}, tooltip() {} }),
    initPaperExplorer(_data, opts) {
        return {
            setComparison(d) { comparisons.push(d); if (opts.onComparisonChange) opts.onComparisonChange(d); },
            clearComparison() { comparisons.push(null); }
        };
    },
    fetch(url) {
        fetchUrls.push(url);
        if (url.includes('/get_similar_authors')) {
            if (url.includes('Broken')) {
                return Promise.resolve({ ok: false, status: 500, json: () => Promise.resolve({}) });
            }
            if (url.includes('Nobody')) {
                return Promise.resolve({ ok: true, status: 200, json: () => Promise.resolve([]) });
            }
            if (url.includes('LeCun')) {
                return Promise.resolve({
                    ok: true,
                    status: 200,
                    json: () => Promise.resolve([
                        { scholar_id: 'WLN3QrAAAAAJ', name: 'Yann LeCun', affiliation: 'NYU', citedby: 400000 }
                    ])
                });
            }
            return Promise.resolve({
                ok: true,
                status: 200,
                json: () => Promise.resolve([
                    { scholar_id: 'PA9La6oAAAAJ', name: 'Self Should Be Filtered' },
                    { scholar_id: 'JicYPdAAAAAJ', name: 'Geoffrey Hinton', affiliation: 'U of Toronto', citedby: 900000 }
                ])
            });
        }
        if (url.includes('/api/author/JicYPdAAAAAJ/standing')) {
            return Promise.resolve({
                ok: true,
                status: 200,
                json: () => Promise.resolve({
                    status: 'ready', author_id: 'JicYPdAAAAAJ', name: 'Geoffrey Hinton',
                    pip_score: 0.99, standing_curve: Array(40).fill(0.99), profile_url: '/results?author_id=JicYPdAAAAAJ'
                })
            });
        }
        if (url.includes('/api/author/WLN3QrAAAAAJ/standing')) {
            return Promise.resolve({
                ok: true,
                status: 200,
                json: () => Promise.resolve({
                    status: 'ready', author_id: 'WLN3QrAAAAAJ', name: 'Yann LeCun',
                    pip_score: 0.98, standing_curve: Array(40).fill(0.98), profile_url: '/results?author_id=WLN3QrAAAAAJ'
                })
            });
        }
        return Promise.resolve({ ok: false, status: 404, json: () => Promise.resolve({ status: 'not_found' }) });
    }
};
win.window = win;
win.document = doc;
vm.runInNewContext(process.argv[1], win);

async function run() {
    // 1. Typing shows the dropdown via style.display = "block" with .author-option items
    byId.compareInput.value = 'Hinton';
    byId.compareInput.trigger('input');
    assert(timers.length > 0, 'debounce timer should be scheduled');
    timers.pop().fn();
    await new Promise(r => setImmediate(r));
    assert.strictEqual(byId.compareDropdown.style.display, 'block');
    assert.strictEqual(byId.compareDropdown.children.length, 1);
    assert(byId.compareDropdown.children[0].classList.contains('author-option'));
    assert(byId.compareDropdown.textContent.includes('Geoffrey Hinton'));

    // 2. Pressing Enter without ArrowDown picks the top match and loads standing curve
    byId.compareInput.trigger('keydown', { key: 'Enter', preventDefault() {} });
    await new Promise(r => setImmediate(r));
    await new Promise(r => setImmediate(r));
    assert.strictEqual(comparisons.length, 1);
    assert.strictEqual(comparisons[0].name, 'Geoffrey Hinton');
    assert.strictEqual(byId.compareDropdown.style.display, 'none');
    assert(win.location.search.includes('compare=JicYPdAAAAAJ'));

    // 3. Editing text while stale dropdown matches exist and pressing Enter searches the new text
    byId.compareInput.value = 'Hinton';
    byId.compareInput.trigger('input');
    timers.pop().fn();
    await new Promise(r => setImmediate(r));
    assert.strictEqual(byId.compareDropdown.style.display, 'block');
    byId.compareInput.value = 'LeCun';
    byId.compareInput.trigger('input');
    byId.compareInput.trigger('keydown', { key: 'Enter', preventDefault() {} });
    await new Promise(r => setImmediate(r));
    await new Promise(r => setImmediate(r));
    await new Promise(r => setImmediate(r));
    assert.strictEqual(comparisons.length, 2);
    assert.strictEqual(comparisons[1].name, 'Yann LeCun');
    assert(win.location.search.includes('compare=WLN3QrAAAAAJ'));

    // 4. Unknown name shows explicit feedback
    byId.compareInput.value = 'Nobody Known';
    byId.compareInput.trigger('keydown', { key: 'Enter', preventDefault() {} });
    await new Promise(r => setImmediate(r));
    await new Promise(r => setImmediate(r));
    assert(byId.compareStatus.textContent.includes('No matching scholar found'));

    // 5. Server HTTP error surfaces a search error instead of "No matching scholar found"
    byId.compareInput.value = 'Broken Query';
    byId.compareInput.trigger('keydown', { key: 'Enter', preventDefault() {} });
    await new Promise(r => setImmediate(r));
    await new Promise(r => setImmediate(r));
    assert(byId.compareStatus.textContent.includes('Could not search right now'));
}

run().catch(err => { console.error(err); process.exit(1); });
"""
    proc = subprocess.run(
        ["node", "-e", harness, compare_script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr or proc.stdout


def test_field_page_renders_field_pip_and_standing_curve_in_node(site):
    """Verify /field displays Field PiP + standing curve, falls back cleanly, and runs field_standing.js."""
    import os
    import shutil
    import subprocess

    client, _, docs = site
    field_curve = [round(0.92 - j * 0.002, 4) for j in range(40)]
    overall_curve = [round(0.76 - j * 0.002, 4) for j in range(40)]

    # 1. With dual-axis field-normalized PiP score & standing curve
    docs[("v3_author_stats", AUTHOR)] = {
        **STATS,
        "pip_standing": overall_curve,
        "field_group": "Economics & Business",
        "field_source": "interests",
        "field_percentiles": [{
            "field_group": "Economics & Business",
            "cohort_start": 1998,
            "cohort_end": 2002,
            "peer_count": 260,
            "percentile": 0.903,
            "field_pip_score": 0.8835,
            "field_pip_standing": field_curve,
            "hindex_percentile": 0.91,
        }],
    }
    docs[("v3_author_freshness", AUTHOR)] = {"exists": True}

    html = client.get(f"/field?author_id={AUTHOR}").get_data(as_text=True)
    assert "Field PiP 0.8835" in html
    assert "Field-normalized standing curve (Economics &amp; Business)" in html
    assert 'id="fieldStandingChart"' in html
    assert "field_standing.js" in html

    # 2. Legacy cache entry without field_pip_score / field_pip_standing falls back gracefully
    docs[("v3_author_stats", AUTHOR)] = {
        **STATS,
        "field_group": "Economics & Business",
        "field_source": "interests",
        "field_percentiles": [{
            "field_group": "Economics & Business",
            "cohort_start": 1998,
            "cohort_end": 2002,
            "peer_count": 260,
            "percentile": 0.88,
        }],
    }
    legacy_html = client.get(f"/field?author_id={AUTHOR}").get_data(as_text=True)
    assert "Field PiP" not in legacy_html
    assert "PiP 0.7287" in legacy_html
    assert 'id="fieldStandingChart"' not in legacy_html

    # 3. Execute field_standing.js in Node
    if shutil.which("node") is None:
        pytest.skip("node not installed")

    js_path = os.path.join(
        os.path.dirname(__file__), "..", "static", "js", "field_standing.js"
    )
    js_src = open(js_path).read()

    harness = r"""
const assert = require('assert');
const vm = require('vm');

function makeNode(id, attrs) {
    const classes = new Set();
    const listeners = {};
    const attrMap = Object.assign({}, attrs || {});
    return {
        id, value: '0.5', textContent: '', clientWidth: 760,
        classList: {
            toggle(c, on) { if (on) classes.add(c); else classes.delete(c); },
            contains(c) { return classes.has(c); }
        },
        setAttribute(k, v) { attrMap[k] = String(v); },
        getAttribute(k) { return attrMap[k] || null; },
        addEventListener(ev, fn) { (listeners[ev] = listeners[ev] || []).push(fn); },
        trigger(ev) { (listeners[ev] || []).forEach(fn => fn()); }
    };
}

const byId = {
    fieldStandingChart: makeNode('fieldStandingChart'),
    fieldTauSlider: makeNode('fieldTauSlider'),
    fieldTauReadout: makeNode('fieldTauReadout'),
    fieldTauScoreReadout: makeNode('fieldTauScoreReadout'),
};
const presets = [
    makeNode('p0', { 'data-field-tau-preset': '0' }),
    makeNode('p50', { 'data-field-tau-preset': '0.5' }),
    makeNode('p75', { 'data-field-tau-preset': '0.75' }),
];
const calls = [];
const win = {
    innerWidth: 760,
    Plotly: { react(el, traces, layout) { calls.push({ el, traces, layout }); } },
};
const doc = {
    getElementById(id) { return byId[id] || null; },
    querySelectorAll(sel) { return sel === '[data-field-tau-preset]' ? presets : []; },
};
win.window = win;
win.document = doc;
vm.runInNewContext(process.argv[1], win);

const fieldCurve = Array.from({ length: 40 }, (_, j) => Number((0.92 - j * 0.002).toFixed(4)));
const overallCurve = Array.from({ length: 40 }, (_, j) => Number((0.76 - j * 0.002).toFixed(4)));

const ctl = win.initFieldStanding({
    chartId: 'fieldStandingChart',
    fieldCurve,
    overallCurve,
    fieldName: 'Economics & <Business>',
    tauSliderId: 'fieldTauSlider',
    tauReadoutId: 'fieldTauReadout',
    tauScoreReadoutId: 'fieldTauScoreReadout',
});
assert(ctl, 'initFieldStanding should return controller');
assert.strictEqual(calls.length, 1);
// Left uncounted + right counted + dashed overall = 3 traces at tau = 0.5
assert.strictEqual(calls[0].traces.length, 3);
assert.strictEqual(calls[0].traces[2].line.dash, 'dash');
assert(!calls[0].traces[1].hovertemplate.includes('<Business>'), 'fieldName must be HTML-escaped');
assert(byId.fieldTauScoreReadout.textContent.includes('Field PiP(0.500)'));
assert(byId.fieldTauScoreReadout.textContent.includes('All-field PiP(0.500)'));

// Clicking preset 0.75 updates readout & active preset class
presets[2].trigger('click');
assert.strictEqual(byId.fieldTauReadout.textContent, '0.750');
assert(presets[2].classList.contains('is-active'));
assert(!presets[1].classList.contains('is-active'));

// Mobile width uses narrow left margin so y-axis title is never clipped
byId.fieldStandingChart.clientWidth = 340;
ctl.render();
const lastLayout = calls[calls.length - 1].layout;
assert.strictEqual(lastLayout.margin.l, 60);
assert.strictEqual(lastLayout.yaxis.automargin, false);
"""
    proc = subprocess.run(
        ["node", "-e", harness, js_src],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr or proc.stdout


def test_results_and_field_render_confidence_badge_and_methodology_panel(site):
    """Both /results and /field render the confidence badge and collapsible methodology/caveats panel."""
    client, _, docs = site
    docs[("v3_author_stats", AUTHOR)] = {
        **STATS,
        "email_domain": "nyu.edu",
        "last_updated": CACHED_AT.isoformat(),
        "field_group": "Economics & Business",
        "field_source": "interests",
        "field_percentiles": [{
            "field_group": "Economics & Business",
            "cohort_start": 1998,
            "cohort_end": 2002,
            "peer_count": 260,
            "percentile": 0.903,
            "field_pip_score": 0.8835,
            "field_pip_standing": [0.88] * 40,
        }],
    }
    docs[("v3_author_pub_stats", AUTHOR)] = PUBS
    docs[("v3_author_freshness", AUTHOR)] = {"exists": True}

    results_html = client.get(f"/results?author_id={AUTHOR}").get_data(as_text=True)
    assert 'id="confidenceDetails"' in results_html
    assert "confidence-badge" in results_html
    assert "How this score is computed &amp; data caveats" in results_html
    assert "How PiP is computed" in results_html
    assert "Profile data quality" in results_html
    assert "nyu.edu" in results_html
    assert 'id="printSummaryButton"' in results_html
    assert "print-summary-banner" in results_html
    assert "print-summary-footer" in results_html

    field_html = client.get(f"/field?author_id={AUTHOR}").get_data(as_text=True)
    assert 'id="confidenceDetails"' in field_html
    assert "confidence-badge" in field_html
    assert "How this score is computed &amp; data caveats" in field_html
    assert "in Economics &amp; Business" in field_html
    assert 'id="printSummaryButton"' in field_html
    assert "print-summary-banner" in field_html
    assert "print-summary-footer" in field_html

    # Venue-inferred field source displays cleanly on /field
    docs[("v3_author_stats", AUTHOR)]["field_source"] = "venues"
    venue_field_html = client.get(f"/field?author_id={AUTHOR}").get_data(as_text=True)
    assert "their publication venues" in venue_field_html
    assert "inferred from publication venues" in venue_field_html

    # Legacy pre-PiP cache entry displaying PiP-AUC explains PiP-AUC rather than 40-threshold PiP.
    legacy_stats = {k: v for k, v in STATS.items() if k not in ("pip_score", "pip_score_percentile")}
    docs[("v3_author_stats", AUTHOR)] = legacy_stats
    auc_html = client.get(f"/results?author_id={AUTHOR}").get_data(as_text=True)
    assert "How PiP-AUC is computed" in auc_html
    assert "40-threshold peer standing" not in auc_html





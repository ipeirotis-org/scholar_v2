"""Tests for modern web platform security, caching, accessibility, and UI shell."""

import datetime
import json
import os
import re
import shutil
import subprocess
from unittest import mock

import pytest


def _extract_csp_nonce(response):
    """Extract the script-src nonce token from the enforced Content-Security-Policy header."""
    header = response.headers.get("Content-Security-Policy", "")
    match = re.search(r"'nonce-([^']+)'", header)
    assert match, f"Missing nonce in Content-Security-Policy header: {header!r}"
    return match.group(1)


class TestSecurityHeadersAndCsp:
    def test_modern_security_headers_present(self, client):
        response = client.get("/")
        assert response.status_code == 200

        csp = response.headers.get("Content-Security-Policy", "")
        nonce = _extract_csp_nonce(response)
        assert f"script-src 'nonce-{nonce}' 'strict-dynamic' 'report-sample'" in csp
        assert "object-src 'none'" in csp
        assert "base-uri 'none'" in csp
        assert "frame-ancestors 'none'" in csp
        assert "form-action 'self'" in csp

        csp_ro = response.headers.get("Content-Security-Policy-Report-Only", "")
        assert "require-trusted-types-for 'script'" in csp_ro

        assert response.headers.get("Cross-Origin-Opener-Policy") == "same-origin-allow-popups"
        assert response.headers.get("Cross-Origin-Resource-Policy") == "same-origin"

        vary_tokens = {v.strip() for v in response.headers.get("Vary", "").split(",") if v.strip()}
        assert {"Sec-Fetch-Dest", "Sec-Fetch-Mode", "Sec-Fetch-Site"} <= vary_tokens

    def test_csp_nonce_is_unique_per_request_and_matches_scripts(self, client):
        r1 = client.get("/")
        r2 = client.get("/")
        nonce1 = _extract_csp_nonce(r1)
        nonce2 = _extract_csp_nonce(r2)
        assert len(nonce1) >= 16
        assert nonce1 != nonce2

        html1 = r1.get_data(as_text=True)
        assert f'nonce="{nonce1}"' in html1
        assert f'nonce="{nonce2}"' not in html1

    @pytest.mark.parametrize("path", ["/", "/data", "/help"])
    def test_every_rendered_script_tag_carries_enforced_csp_nonce(self, client, path):
        response = client.get(path)
        assert response.status_code == 200
        nonce = _extract_csp_nonce(response)
        html = response.get_data(as_text=True)
        script_tags = re.findall(r"<script\b[^>]*>", html, flags=re.IGNORECASE)
        assert script_tags, f"Expected at least one <script> tag on {path}"
        for tag in script_tags:
            assert f'nonce="{nonce}"' in tag, f"Script tag missing enforced CSP nonce on {path}: {tag}"

    def test_csp_nonce_applied_to_ga_scripts(self, monkeypatch):
        from frontend.app import create_app
        from frontend.config import Config

        monkeypatch.setattr(Config, "GA_TRACKING_ID", "G-TEST12345")
        app = create_app(config={"TESTING": True, "SECRET_KEY": "test"})
        response = app.test_client().get("/")
        nonce = _extract_csp_nonce(response)
        html = response.get_data(as_text=True)

        assert (
            f'<script async src="https://www.googletagmanager.com/gtag/js?id=G-TEST12345" '
            f'nonce="{nonce}"></script>'
        ) in html
        assert f'<script nonce="{nonce}">' in html

    def test_404_page_has_matching_nonce(self, client):
        response = client.get("/does-not-exist-modern-web")
        assert response.status_code == 404
        nonce = _extract_csp_nonce(response)
        html = response.get_data(as_text=True)
        assert f'nonce="{nonce}"' in html


class TestImmutableStaticCaching:
    def test_versioned_static_asset_gets_immutable_cache_control(self, client):
        response = client.get("/static/js/ui_shell.js?v=deadbeef")
        assert response.status_code == 200
        assert response.headers.get("Cache-Control") == "public, max-age=31536000, immutable"

    def test_unversioned_static_asset_is_not_immutable(self, client):
        response = client.get("/static/js/ui_shell.js")
        assert response.status_code == 200
        assert "immutable" not in response.headers.get("Cache-Control", "")

    def test_missing_versioned_static_asset_is_not_cached_immutable(self, client):
        response = client.get("/static/js/does_not_exist.js?v=deadbeef")
        assert response.status_code == 404
        assert "immutable" not in response.headers.get("Cache-Control", "")


class TestBaseShellModernization:
    def test_legacy_cdn_assets_removed_and_ui_shell_loaded(self, client):
        response = client.get("/")
        html = response.get_data(as_text=True)
        nonce = _extract_csp_nonce(response)

        # All Bootstrap CSS/JS/icon and jQuery/Popper CDN assets are retired
        assert "bootstrap-icons" not in html
        assert "jquery" not in html.lower()
        assert "popper.js" not in html.lower()
        assert "bootstrap.min.js" not in html
        assert "bootstrap@4.3.1" not in html
        assert "cdn.jsdelivr.net/npm/bootstrap" not in html
        assert "bootstrap.min.css" not in html

        # color-scheme meta is declared in <head> before stylesheets to prevent FOUC
        head_match = re.search(r"<head>(.*?)</head>", html, flags=re.DOTALL | re.IGNORECASE)
        assert head_match, "Missing <head> block"
        head_html = head_match.group(1)
        color_scheme_meta = '<meta name="color-scheme" content="light dark">'
        assert color_scheme_meta in head_html
        stylesheet_pos = head_html.find('<link rel="stylesheet"')
        assert stylesheet_pos != -1
        assert head_html.index(color_scheme_meta) < stylesheet_pos

        # Preconnect + upgraded Google Fonts (real Montserrat italics, no unused weight 300 or Frank 400)
        assert '<link rel="preconnect" href="https://fonts.googleapis.com">' in html
        assert '<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>' in html
        assert (
            "https://fonts.googleapis.com/css2?"
            "family=Frank+Ruhl+Libre:wght@700&"
            "family=Montserrat:ital,wght@0,400..700;1,400..600&display=swap"
        ) in html
        assert "Frank+Ruhl+Libre:wght@400" not in html
        assert "wght@300" not in html

        # Deferred vanilla UI shell with version param and enforced CSP nonce
        assert re.search(
            rf'<script src="/static/js/ui_shell\.js\?v=[0-9a-f]{{8}}" nonce="{re.escape(nonce)}" defer></script>',
            html,
        )

    def test_dark_mode_css_tokens_present(self, client):
        response = client.get("/static/style.css")
        assert response.status_code == 200
        css = response.get_data(as_text=True)
        assert "color-scheme: light dark" in css
        assert "light-dark(" in css

    def test_skip_link_and_semantic_landmarks(self, client):
        html = client.get("/").get_data(as_text=True)

        assert '<a href="#main-content" class="skip-link visually-hidden">Skip to main content</a>' in html
        assert '<main id="main-content" tabindex="-1">' in html
        assert '<nav class="navbar navbar-expand-lg navbar-dark" aria-label="Primary">' in html
        assert 'data-nav-toggle="navbarNav"' in html

        # Legacy layout wrappers and redundant ARIA landmark roles removed
        assert 'class="wrapper"' not in html
        assert 'class="push"' not in html
        assert 'role="navigation"' not in html
        assert 'role="main"' not in html
        assert 'role="contentinfo"' not in html
        assert 'data-toggle="collapse"' not in html

    def test_flashed_alert_uses_data_alert_dismiss(self, app):
        with app.test_client() as c:
            with c.session_transaction() as sess:
                sess["_flashes"] = [("message", "Test alert message")]
            html = c.get("/").get_data(as_text=True)
        assert "Test alert message" in html
        assert "data-alert-dismiss" in html
        assert 'data-dismiss="alert"' not in html

    @pytest.mark.parametrize("path,expected_href,label", [
        ("/", "/index", "Home"),
        ("/index", "/index", "Home"),
        ("/data", "/data", "Data"),
        ("/help", "/help", "Help"),
    ])
    def test_primary_nav_aria_current_page(self, client, path, expected_href, label):
        html = client.get(path).get_data(as_text=True)
        assert f'<a class="nav-link" href="{expected_href}" aria-current="page">{label}</a>' in html
        assert html.count('aria-current="page"') == 1

    def test_featured_nav_aria_current_in_gs_mode(self, monkeypatch):
        from frontend.app import create_app
        from frontend.config import Config

        monkeypatch.setattr(Config, "DATA_SOURCE", "gs")
        with mock.patch("frontend.routes.FirestoreCache") as cache_cls:
            cache_cls.return_value.get.return_value = []
            app = create_app(config={"TESTING": True, "SECRET_KEY": "test"})
            html = app.test_client().get("/featured").get_data(as_text=True)
        assert '<a class="nav-link" href="/featured" aria-current="page">Featured</a>' in html

    @pytest.mark.parametrize("path,label", [
        ("/admin/health", "System Health"),
        ("/admin/failures", "Task Failures"),
        ("/admin/query-log", "Query Log"),
    ])
    def test_admin_nav_aria_current_page(self, path, label):
        from frontend.app import create_app

        with mock.patch("frontend.routes.FirestoreCache") as cache_cls, \
             mock.patch("frontend.routes.get_queues_status", return_value={}):
            cache_instance = cache_cls.return_value
            cache_instance.get.return_value = None
            cache_instance.get_timestamp.return_value = None
            col = cache_instance.db.collection.return_value
            col.order_by.return_value.limit.return_value.stream.return_value = []

            app = create_app(config={"TESTING": True, "SECRET_KEY": "test"})
            html = app.test_client().get(path).get_data(as_text=True)
        assert '<nav aria-label="Admin navigation">' in html
        assert f'href="{path}" aria-current="page">{label}</a>' in html


class TestNativeMetricToggletips:
    def _render_results_and_field(self):
        from frontend.app import create_app
        from frontend.config import Config

        stats = {
            "scholar_id": "uXulDDsAAAAJ",
            "name": "Test Scholar",
            "hindex": 25,
            "hindex_percentile": 0.72,
            "citedby": 3200,
            "citedby_percentile": 0.81,
            "total_publications_with_citations": 50,
            "total_publications_with_citations_percentile": 0.65,
            "i10index": 35,
            "i10index_percentile": 0.70,
            "pip_score": 0.8,
            "pip_score_percentile": 0.88,
            "pip_auc_score": 0.76,
            "pip_auc_score_percentile": 0.85,
            "year_of_first_pub": 2005,
            "field_group": "Computer Science",
            "field_source": "interests",
            "field_percentiles": [
                {
                    "field_group": "Computer Science",
                    "cohort_start": 2003,
                    "cohort_end": 2007,
                    "peer_count": 200,
                    "percentile": 0.82,
                    "hindex_percentile": 0.70,
                    "citedby_percentile": 0.78,
                    "i10index_percentile": 0.68,
                    "total_publications_with_citations_percentile": 0.64,
                },
            ],
        }
        with mock.patch("frontend.routes.FirestoreCache") as cache_cls, \
             mock.patch("frontend.routes.enqueue_cache_populate"), \
             mock.patch.object(Config, "DATA_SOURCE", "gs"):
            cache_instance = cache_cls.return_value

            def cache_get(collection, doc_id):
                if collection == "v3_author_freshness":
                    return {"exists": True, "last_updated": datetime.datetime(2025, 1, 1)}
                if collection == "v3_author_stats":
                    return stats
                return None

            cache_instance.get.side_effect = cache_get
            cache_instance.get_timestamp.return_value = datetime.datetime(2025, 1, 1)
            app = create_app(config={"TESTING": True, "SECRET_KEY": "test"})
            client = app.test_client()
            results_html = client.get("/results?author_id=uXulDDsAAAAJ").get_data(as_text=True)
            field_html = client.get("/field?author_id=uXulDDsAAAAJ").get_data(as_text=True)
        return results_html, field_html

    def test_metric_scale_renders_native_toggletip_buttons_and_popovers(self):
        results_html, field_html = self._render_results_and_field()
        for html in (results_html, field_html):
            assert '<span class="metrics-explanation"' not in html
            assert (
                '<button type="button" class="metrics-explanation" '
                'interestfor="metric-tip-1" popovertarget="metric-tip-1" '
                'popovertargetaction="show" aria-expanded="false">'
            ) in html
            assert '<div id="metric-tip-1" class="metric-tooltip" popover="hint" role="tooltip">' in html


class TestUiShellJs:
    UI_SHELL_PATH = os.path.join(
        os.path.dirname(__file__), "..", "static", "js", "ui_shell.js"
    )

    def test_ui_shell_js_has_no_jquery_or_innerhtml(self):
        with open(self.UI_SHELL_PATH, encoding="utf-8") as fh:
            src = fh.read()
        assert "innerHTML" not in src
        assert "jQuery" not in src
        assert "$(" not in src

    @pytest.mark.skipif(shutil.which("node") is None, reason="node not installed")
    def test_ui_shell_js_syntax_and_dom_behaviors(self):
        check = subprocess.run(
            ["node", "--check", self.UI_SHELL_PATH],
            capture_output=True,
            text=True,
            check=False,
        )
        assert check.returncode == 0, check.stderr

        # Exercise navbar toggle, Escape close, alert dismiss, and fallback toggletip in Node.
        harness = r"""
const fs = require('fs');
const src = fs.readFileSync(process.argv[1], 'utf8');

class FakeClassList {
  constructor(initial = []) { this._set = new Set(initial); }
  add(c) { this._set.add(c); }
  remove(c) { this._set.delete(c); }
  contains(c) { return this._set.has(c); }
  toggle(c) { if (this._set.has(c)) { this._set.delete(c); return false; } this._set.add(c); return true; }
}

class FakeNode {}
class FakeElement extends FakeNode {
  constructor(tag, attrs = {}, classes = []) {
    super();
    this.tagName = tag.toUpperCase();
    this.attrs = { ...attrs };
    this.id = attrs.id || '';
    this.classList = new FakeClassList(classes);
    this.hidden = false;
    this.listeners = {};
    this.parent = null;
    this.children = [];
    this.removed = false;
    this.focused = false;
  }
  append(child) { child.parent = this; this.children.push(child); return child; }
  getAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null; }
  setAttribute(k, v) { this.attrs[k] = String(v); if (k === 'id') this.id = String(v); }
  hasAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attrs, k); }
  addEventListener(type, fn) { (this.listeners[type] ||= []).push(fn); }
  dispatch(type, extra = {}) {
    const evt = { type, target: this, stopPropagation() {}, ...extra };
    (this.listeners[type] || []).forEach(fn => fn(evt));
    return evt;
  }
  contains(node) {
    if (node === this) return true;
    return this.children.some(c => c.contains(node));
  }
  closest(sel) {
    let cur = this;
    while (cur) {
      if (sel === '[data-alert-dismiss]' && cur.hasAttribute('data-alert-dismiss')) return cur;
      if (sel === '.alert' && cur.classList.contains('alert')) return cur;
      cur = cur.parent;
    }
    return null;
  }
  matches() { return false; }
  remove() { this.removed = true; }
  focus() { this.focused = true; document.activeElement = this; }
}

const navBtn = new FakeElement('button', { 'data-nav-toggle': 'navbarNav', 'aria-expanded': 'false' });
const navTarget = new FakeElement('div', { id: 'navbarNav' }, ['collapse']);
const alertBox = new FakeElement('div', {}, ['alert']);
const alertClose = alertBox.append(new FakeElement('button', { 'data-alert-dismiss': '' }));
const tipBtn = new FakeElement('button', {
  interestfor: 'metric-tip-1',
  popovertarget: 'metric-tip-1',
  popovertargetaction: 'show',
  'aria-expanded': 'false',
});
const tipEl = new FakeElement('div', { id: 'metric-tip-1', popover: 'hint', role: 'tooltip' }, ['metric-tooltip']);
const outsideEl = new FakeElement('div');
const allEls = [navBtn, navTarget, alertBox, alertClose, tipBtn, tipEl, outsideEl];

const docListeners = {};
global.Node = FakeNode;
global.Element = FakeElement;
global.HTMLElement = FakeElement;
global.HTMLButtonElement = FakeElement;
global.window = { setTimeout: () => 1, clearTimeout: () => {} };
global.document = {
  readyState: 'interactive',
  activeElement: null,
  getElementById: (id) => allEls.find(e => e.id === id) || null,
  querySelectorAll: (sel) => {
    if (sel === '[data-nav-toggle]') return [navBtn];
    if (sel === '[interestfor], [popovertarget]') return [tipBtn];
    if (sel.includes('metric-tip-1')) return [tipBtn];
    return [];
  },
  querySelector: (sel) => (sel.includes('metric-tip-1') ? tipBtn : null),
  addEventListener: (type, fn) => { (docListeners[type] ||= []).push(fn); },
  dispatch: (type, evt) => { (docListeners[type] || []).forEach(fn => fn(evt)); },
};

eval(src);

// 1. Navbar toggle + Escape close
navBtn.dispatch('click');
const navOpen = navTarget.classList.contains('show') && navBtn.getAttribute('aria-expanded') === 'true';
document.dispatch('keydown', { key: 'Escape' });
const navClosed = !navTarget.classList.contains('show') && navBtn.getAttribute('aria-expanded') === 'false';

// 2. Alert dismiss
document.dispatch('click', { target: alertClose });
const alertRemoved = alertBox.removed;

// 3. Fallback metric toggletip (no native popover): hidden initially, opens on click, closes on outside click & Escape
const tipInitHidden = tipEl.hidden === true && !tipEl.classList.contains('is-open');
tipBtn.dispatch('click');
const tipOpened = tipEl.hidden === false && tipEl.classList.contains('is-open') && tipBtn.getAttribute('aria-expanded') === 'true';
document.dispatch('click', { target: outsideEl });
const tipClosedOutside = tipEl.hidden === true && !tipEl.classList.contains('is-open') && tipBtn.getAttribute('aria-expanded') === 'false';
tipBtn.dispatch('click');
document.dispatch('keydown', { key: 'Escape' });
const tipClosedEsc = tipEl.hidden === true && !tipEl.classList.contains('is-open');

console.log(JSON.stringify({
  navOpen, navClosed, alertRemoved, tipInitHidden, tipOpened, tipClosedOutside, tipClosedEsc
}));
"""
        run = subprocess.run(
            ["node", "-e", harness, self.UI_SHELL_PATH],
            capture_output=True,
            text=True,
            check=False,
        )
        assert run.returncode == 0, run.stderr
        result = json.loads(run.stdout.strip())
        assert all(result.values()), f"Unexpected UI shell test results: {result}"

    @pytest.mark.skipif(shutil.which("node") is None, reason="node not installed")
    def test_ui_shell_js_native_popover_downgrade_and_sync(self):
        harness = r"""
const fs = require('fs');
const src = fs.readFileSync(process.argv[1], 'utf8');

class FakeNode {}
class FakeElement extends FakeNode {
  constructor(tag, attrs = {}) {
    super();
    this.tagName = tag.toUpperCase();
    this.attrs = { ...attrs };
    this.id = attrs.id || '';
    this.listeners = {};
    this._open = false;
    this.showCalls = 0;
  }
  get popover() {
    // Simulate a browser with native auto/manual popover but no popover="hint" support.
    const val = this.attrs.popover;
    if (val === 'auto' || val === 'manual') return val;
    return val ? 'manual' : null;
  }
  set popover(v) { this.attrs.popover = String(v); }
  getAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null; }
  setAttribute(k, v) { this.attrs[k] = String(v); if (k === 'id') this.id = String(v); }
  hasAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attrs, k); }
  addEventListener(type, fn) { (this.listeners[type] ||= []).push(fn); }
  dispatch(type, extra = {}) {
    const evt = { type, target: this, ...extra };
    (this.listeners[type] || []).forEach(fn => fn(evt));
  }
  matches(sel) { return sel === ':popover-open' && this._open; }
  showPopover() {
    this.showCalls += 1;
    document.dispatch('beforetoggle', { target: this, newState: 'open' });
    this._open = true;
    document.dispatch('toggle', { target: this, newState: 'open' });
  }
  hidePopover() {
    this._open = false;
    document.dispatch('toggle', { target: this, newState: 'closed' });
  }
}

const tipBtn = new FakeElement('button', {
  interestfor: 'metric-tip-1',
  popovertarget: 'metric-tip-1',
  popovertargetaction: 'show',
  'aria-expanded': 'false',
});
const tipEl = new FakeElement('div', { id: 'metric-tip-1', popover: 'hint', role: 'tooltip' });
const docListeners = {};

global.Node = FakeNode;
global.Element = FakeElement;
global.HTMLElement = FakeElement;
global.HTMLButtonElement = FakeElement;
global.window = { setTimeout: () => 1, clearTimeout: () => {} };
global.document = {
  readyState: 'interactive',
  activeElement: null,
  createElement: (tag) => new FakeElement(tag),
  getElementById: (id) => (id === 'metric-tip-1' ? tipEl : null),
  querySelectorAll: (sel) => {
    if (sel === '[data-nav-toggle]') return [];
    if (sel === '[interestfor], [popovertarget]') return [tipBtn];
    if (sel.includes('metric-tip-1')) return [tipBtn];
    return [];
  },
  querySelector: (sel) => (sel.includes('metric-tip-1') ? tipBtn : null),
  addEventListener: (type, fn, capture) => { (docListeners[type] ||= []).push({ fn, capture }); },
  dispatch: (type, evt) => { (docListeners[type] || []).forEach(({ fn }) => fn(evt)); },
};

eval(src);

// Hover preview triggers showPopover -> beforetoggle downgrades hint to auto -> toggle sets aria-expanded="true"
tipBtn.dispatch('pointerenter', { pointerType: 'mouse' });
const downgradedToAuto = tipEl.getAttribute('popover') === 'auto';
const expandedOnOpen = tipBtn.getAttribute('aria-expanded') === 'true';
const captureRegistered = (docListeners.toggle || []).every(l => l.capture === true)
  && (docListeners.beforetoggle || []).every(l => l.capture === true);

tipEl.hidePopover();
const collapsedOnClose = tipBtn.getAttribute('aria-expanded') === 'false';

console.log(JSON.stringify({
  downgradedToAuto, expandedOnOpen, captureRegistered, collapsedOnClose
}));
"""
        run = subprocess.run(
            ["node", "-e", harness, self.UI_SHELL_PATH],
            capture_output=True,
            text=True,
            check=False,
        )
        assert run.returncode == 0, run.stderr
        result = json.loads(run.stdout.strip())
        assert all(result.values()), f"Unexpected native popover test results: {result}"

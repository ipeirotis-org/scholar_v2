/**
 * PiP Score — paper explorer for the author results page.
 *
 * One chart with up to three views that share a selection (opens on "standing" when available):
 *   - "standing": the 40-class peer standing curve g(theta) across citation-percentile
 *     thresholds theta, shaded above cutoff tau (default 0.50) whose average height is
 *     the PiP score, with an interactive tau cutoff control.
 *   - "year": each work at (publication year, citation percentile for that year),
 *     with reference lines at the 90th, 75th and 50th percentiles. The axis
 *     starts at the author's career-start year (opts.startYear); works dated
 *     earlier (in GS, stray misdated items or namesakes' papers) are left off
 *     this view only, and the finding text says how many.
 *   - "pip":  the legacy PiP-AUC curve (works in percentile order against the author's
 *     cited-publication count percentile), with the PiP-AUC area shaded.
 * Hover previews a work; click/tap pins it in the side panel. Clicking a spot
 * where several works overlap lists them. A sortable list below the chart is
 * the keyboard- and screen-reader-friendly way to reach every work.
 *
 * Titles and venues are untrusted text: DOM insertion uses textContent only,
 * and hover labels are HTML-escaped (Plotly renders a subset of HTML).
 */
((window, document) => {
    'use strict';

    // Dots are shaded by tier: one violet getting lighter as the tier widens
    // (OKLab L 0.37 / 0.55 / 0.71), then a light neutral gray below the 50th percentile.
    const DEFAULT_COLOR = {
        accent: '#57068c',      // works at the 90th percentile or above for their year; standing/PiP curves
        top25: '#8a55b8',       // 75th-89th percentile
        top50: '#b48fd4',       // 50th-74th percentile
        lowCounted: '#9b86b3',  // counted works below 50th percentile when tau < 0.5
        muted: '#bdb8c4',       // below the 50th percentile / uncounted works
        uncountedLine: '#9e97a8',
        uncountedFill: 'rgba(189, 184, 196, 0.14)',
        selected: '#007a6d',    // selection ring
        ink: '#333333',
        inkMuted: '#6c6675',
        reference: '#330662',
        grid: '#ececec',
        line: '#d6d0de',
        areaFill: 'rgba(87, 6, 140, 0.12)',
        compare: '#c85a17',
        compareUncounted: '#dba580',
        surface: '#ffffff',
        hoverBg: '#ffffff',
        hoverBorder: '#d6d0de',
        annotBg: 'rgba(255, 255, 255, 0.85)'
    };

    function isDarkScheme() {
        try {
            return Boolean(
                window.matchMedia &&
                window.matchMedia('(prefers-color-scheme: dark)').matches
            );
        } catch (_) {
            return false;
        }
    }

    function splitLightDark(expr) {
        if (!expr || !/^light-dark\(/i.test(expr) || expr.charAt(expr.length - 1) !== ')') {
            return null;
        }
        const inner = expr.slice(expr.indexOf('(') + 1, -1);
        let depth = 0;
        for (let i = 0; i < inner.length; i++) {
            const ch = inner.charAt(i);
            if (ch === '(') depth += 1;
            else if (ch === ')') depth -= 1;
            else if (ch === ',' && depth === 0) {
                return [inner.slice(0, i).trim(), inner.slice(i + 1).trim()];
            }
        }
        return null;
    }

    function getRootStyle() {
        try {
            if (typeof window.getComputedStyle === 'function' && document && document.documentElement) {
                return window.getComputedStyle(document.documentElement);
            }
        } catch (_) {
            // Fall back to static light-mode constants when computed styles are unavailable.
        }
        return null;
    }

    function resolveCssToken(rootStyle, propName, fallback, dark) {
        if (!rootStyle || typeof rootStyle.getPropertyValue !== 'function') {
            return fallback;
        }
        let val = String(rootStyle.getPropertyValue(propName) || '').trim();
        for (let step = 0; step < 4 && val; step++) {
            const varMatch = val.match(/^var\(\s*(--[^,\s)]+)\s*(?:,\s*(.+))?\)$/);
            if (varMatch) {
                const next = String(rootStyle.getPropertyValue(varMatch[1]) || '').trim();
                val = next || (varMatch[2] ? varMatch[2].trim() : '');
                continue;
            }
            const pair = splitLightDark(val);
            if (pair) {
                val = dark ? pair[1] : pair[0];
                continue;
            }
            break;
        }
        if (!val || /^light-dark\(/i.test(val) || /^var\(/i.test(val)) {
            return fallback;
        }
        return val;
    }

    function readChartTheme() {
        const rootStyle = getRootStyle();
        const dark = isDarkScheme();
        return {
            accent: resolveCssToken(rootStyle, '--chart-accent', DEFAULT_COLOR.accent, dark),
            top25: resolveCssToken(rootStyle, '--chart-top25', DEFAULT_COLOR.top25, dark),
            top50: resolveCssToken(rootStyle, '--chart-top50', DEFAULT_COLOR.top50, dark),
            lowCounted: resolveCssToken(rootStyle, '--chart-low-counted', DEFAULT_COLOR.lowCounted, dark),
            muted: resolveCssToken(rootStyle, '--chart-muted', DEFAULT_COLOR.muted, dark),
            uncountedLine: resolveCssToken(rootStyle, '--chart-uncounted-line', DEFAULT_COLOR.uncountedLine, dark),
            uncountedFill: resolveCssToken(rootStyle, '--chart-uncounted-fill', DEFAULT_COLOR.uncountedFill, dark),
            selected: resolveCssToken(rootStyle, '--chart-selected', DEFAULT_COLOR.selected, dark),
            ink: resolveCssToken(rootStyle, '--chart-ink', DEFAULT_COLOR.ink, dark),
            inkMuted: resolveCssToken(rootStyle, '--chart-ink-muted', DEFAULT_COLOR.inkMuted, dark),
            reference: resolveCssToken(rootStyle, '--chart-reference', DEFAULT_COLOR.reference, dark),
            grid: resolveCssToken(rootStyle, '--chart-grid', DEFAULT_COLOR.grid, dark),
            line: resolveCssToken(rootStyle, '--chart-line', DEFAULT_COLOR.line, dark),
            areaFill: resolveCssToken(rootStyle, '--chart-area-fill', DEFAULT_COLOR.areaFill, dark),
            compare: resolveCssToken(rootStyle, '--chart-compare', DEFAULT_COLOR.compare, dark),
            compareUncounted: resolveCssToken(rootStyle, '--chart-compare-uncounted', DEFAULT_COLOR.compareUncounted, dark),
            surface: resolveCssToken(rootStyle, '--chart-surface', DEFAULT_COLOR.surface, dark),
            hoverBg: resolveCssToken(rootStyle, '--chart-hover-bg', DEFAULT_COLOR.hoverBg, dark),
            hoverBorder: resolveCssToken(rootStyle, '--chart-hover-border', DEFAULT_COLOR.hoverBorder, dark),
            annotBg: resolveCssToken(rootStyle, '--chart-annot-bg', DEFAULT_COLOR.annotBg, dark)
        };
    }

    // Highest first. A work belongs to the first tier whose min it reaches;
    // counts on the reference lines are cumulative (the 75th-percentile line counts
    // works at the 90th and above too).
    const TIERS = [
        { min: 90, label: '90.0th percentile and up', colorKey: 'accent', barClass: 'is-top10' },
        { min: 75, label: '75.0th\u201389.9th percentile', colorKey: 'top25', barClass: 'is-top25' },
        { min: 50, label: '50.0th\u201374.9th percentile', colorKey: 'top50', barClass: 'is-top50' }
    ];
    const LIST_PREVIEW = 12;
    const OVERLAP_PX = 7;

    // ------------------------------------------------------------------
    // Formatting (kept in step with frontend/formatting.py)
    // ------------------------------------------------------------------

    function fmtInt(n) {
        return Math.round(Number(n) || 0).toLocaleString('en-US');
    }

    function trim1(v) {
        const t = Number(v).toFixed(1);
        return t.slice(-2) === '.0' ? t.slice(0, -2) : t;
    }

    function fmtTau(tau) {
        return (Math.round(tau * 40) / 40).toFixed(3);
    }

    // Percentile with one decimal (0-100 in), clamped to 0.1..99.9, as in
    // formatting.percentile_value: 89.94 -> 89.9, 100 -> 99.9.
    function percentileValue(v) {
        return Math.min(99.9, Math.max(0.1, Math.round(Number(v) * 10) / 10));
    }

    // '77.1st', '86.0th': always one decimal, as formatting.ordinal_percentile.
    function ordinal(v) {
        const t = percentileValue(v).toFixed(1);
        return t + ({ '1': 'st', '2': 'nd', '3': 'rd' }[t.charAt(t.length - 1)] || 'th');
    }

    function standingForYear(pct, year) {
        return `${ordinal(pct)} percentile among cited works published in ${year}`;
    }

    function plural(n, one, many) {
        return `${fmtInt(n)} ${n === 1 ? one : many}`;
    }

    function shortTitle(title, max) {
        title = title || 'Untitled';
        if (title.length <= max) return title;
        const cut = title.slice(0, max);
        const space = cut.lastIndexOf(' ');
        return `${space > max * 0.6 ? cut.slice(0, space) : cut}…`;
    }

    function escapeHtml(s) {
        return String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
    }

    function scrollBehavior() {
        return window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches
            ? 'auto'
            : 'smooth';
    }

    function clearChildren(node) {
        if (typeof node.replaceChildren === 'function') {
            node.replaceChildren();
        } else {
            node.textContent = '';
        }
    }

    function el(tag, className, text) {
        const node = document.createElement(tag);
        if (className) node.className = className;
        if (text !== undefined && text !== null) node.textContent = text;
        return node;
    }

    // Index into TIERS for a percentile, or -1 for the bottom half.
    function tierIndex(pct) {
        for (let i = 0; i < TIERS.length; i++) {
            if (pct >= TIERS[i].min) return i;
        }
        return -1;
    }

    function countAtLeast(papers, min) {
        return papers.filter((p) => p.pct >= min).length;
    }

    // Focus the element in container whose attr equals value, else the fallback
    // selector's match, else the container itself (which has tabindex=-1).
    function focusWithin(container, attr, value, fallbackSelector) {
        let target = null;
        if (value) {
            const nodes = container.querySelectorAll(`[${attr}]`);
            for (let i = 0; i < nodes.length && !target; i++) {
                if (nodes[i].getAttribute(attr) === value) target = nodes[i];
            }
        }
        if (!target && fallbackSelector) target = container.querySelector(fallbackSelector);
        (target || container).focus({ preventScroll: true });
    }

    // ------------------------------------------------------------------
    // Explorer
    // ------------------------------------------------------------------

    function PaperExplorer(rawPapers, opts) {
        this.opts = opts;
        this.chart = document.getElementById(opts.chartId);
        this.panel = document.getElementById(opts.panelId);
        this.list = document.getElementById(opts.listId);
        this.listMore = document.getElementById(opts.listMoreId);
        this.listNote = document.getElementById(opts.listNoteId);
        this.finding = document.getElementById(opts.findingId);
        // Optional: where the standing view's formal description goes (a closed <details> on the
        // results page). Without it, that text follows the finding.
        this.findingDetail = opts.findingDetailId ? document.getElementById(opts.findingDetailId) : null;
        this.tauControls = opts.tauControlsId ? document.getElementById(opts.tauControlsId) : null;
        this.tauSlider = document.getElementById('tauSlider');
        this.tauReadout = document.getElementById('tauReadout');
        this.tauScoreReadout = document.getElementById('tauScoreReadout');
        this.compareBar = opts.compareBarId ? document.getElementById(opts.compareBarId) : null;
        this.compareActive = opts.compareActiveId ? document.getElementById(opts.compareActiveId) : null;

        this.standingCurve = (Array.isArray(opts.standingCurve) && opts.standingCurve.length === 40)
            ? opts.standingCurve.map((v) => Math.max(0, Math.min(1, Number(v) || 0)))
            : null;
        this.hasStanding = Boolean(this.standingCurve);
        this.comparison = null;
        if (opts.initialComparison) {
            this._applyComparisonData(opts.initialComparison);
        }

        const papers = rawPapers.map((p, i) => {
            const pct = Number(p.num_citations_percentile) || 0;
            const pipClass = (p.pip_class !== undefined && p.pip_class !== null)
                ? Math.min(39, Math.max(0, Number(p.pip_class) | 0))
                : Math.min(39, Math.max(0, Math.floor(pct / 2.5)));
            return {
                id: p.author_pub_id || `pub-${i}`,
                pubId: p.author_pub_id || null,
                title: p.title || 'Untitled',
                venue: p.venue || '',
                year: p.pub_year,
                citations: Number(p.num_citations) || 0,
                pct,
                pipClass,
                x: Number(p.num_papers_percentile) || 0,
                sourceRank: Number(p.publication_rank) || (i + 1)
            };
        });
        // Percentile order (the order of the PiP-AUC curve); rank = position in it.
        papers.sort((a, b) => a.sourceRank - b.sourceRank);
        papers.forEach((p, i) => { p.rank = i + 1; });

        this.papers = papers;
        this.byId = {};
        for (const p of papers) this.byId[p.id] = p;

        // Count of author's cited works in class >= j, for j = 0..39.
        this.countsByClass = [];
        for (let j = 0; j < 40; j++) {
            let c = 0;
            for (let m = 0; m < papers.length; m++) {
                if (papers[m].pipClass >= j) c++;
            }
            this.countsByClass.push(c);
        }

        // Career start (stats.year_of_first_pub). It only ever cuts the by-year
        // view; ignored when missing or when no work would be left to plot.
        const start = (opts.startYear === null || opts.startYear === undefined) ? NaN : Number(opts.startYear);
        const onAxis = Number.isFinite(start) ? papers.filter((p) => p.year >= start) : [];
        this.startYear = onAxis.length ? start : null;
        this.yearPapers = onAxis.length ? onAxis : papers;
        this.earlierCount = papers.length - this.yearPapers.length;

        // Opens on the standing curve when available (else the legacy PiP-AUC curve).
        this.state = {
            view: this.hasStanding ? 'standing' : 'pip',
            tau: 0.5,
            selectedId: null,
            group: null,
            sort: 'percentile',
            expanded: false
        };
        this.narrow = this._isNarrow();
        this.touch = window.matchMedia && window.matchMedia('(pointer: coarse)').matches;
    }

    PaperExplorer.prototype.init = function () {
        this.panel.setAttribute('tabindex', '-1');
        this._bindControls();
        this._syncTauUi();
        this._renderFinding();
        this.renderChart();
        this.renderPanel();
        this.renderList();

        this.chart.on('plotly_click', (ev) => { this._onChartClick(ev); });

        const onResize = () => {
            const narrow = this._isNarrow();
            if (narrow !== this.narrow) {
                this.narrow = narrow;
                this._renderFinding();
                this.renderChart();
            }
        };

        if (typeof ResizeObserver === 'function' && this.chart) {
            this._resizeObserver = new ResizeObserver(onResize);
            this._resizeObserver.observe(this.chart);
        } else {
            let resizeTimer = null;
            window.addEventListener('resize', () => {
                clearTimeout(resizeTimer);
                resizeTimer = setTimeout(onResize, 150);
            });
        }

        if (window.matchMedia) {
            const colorSchemeQuery = window.matchMedia('(prefers-color-scheme: dark)');
            if (colorSchemeQuery) {
                const onColorSchemeChange = () => { this.renderChart(); };
                if (typeof colorSchemeQuery.addEventListener === 'function') {
                    colorSchemeQuery.addEventListener('change', onColorSchemeChange);
                } else if (typeof colorSchemeQuery.addListener === 'function') {
                    colorSchemeQuery.addListener(onColorSchemeChange);
                }
            }
        }
    };

    PaperExplorer.prototype._isNarrow = function () {
        return (this.chart && this.chart.clientWidth || window.innerWidth) < 560;
    };

    PaperExplorer.prototype._tauClass = function () {
        return Math.min(38, Math.max(0, Math.round(this.state.tau * 40)));
    };

    PaperExplorer.prototype._pipAtTau = function (k) {
        if (!this.hasStanding) return null;
        if (k === 20 && this.opts.pipScore !== null && this.opts.pipScore !== undefined &&
            Number.isFinite(Number(this.opts.pipScore))) {
            return Number(this.opts.pipScore);
        }
        let sum = 0;
        for (let j = k; j < 40; j++) sum += this.standingCurve[j];
        return sum / (40 - k);
    };

    PaperExplorer.prototype._aucScoreValue = function () {
        if (this.opts.pipAucScore !== null && this.opts.pipAucScore !== undefined &&
            Number.isFinite(Number(this.opts.pipAucScore))) {
            return Number(this.opts.pipAucScore);
        }
        if (!this.hasStanding && this.opts.pipScore !== null && this.opts.pipScore !== undefined &&
            Number.isFinite(Number(this.opts.pipScore))) {
            return Number(this.opts.pipScore);
        }
        return null;
    };

    PaperExplorer.prototype._ensureTauReadoutDom = function () {
        if (!this.tauScoreReadout || this._tauScoreNodes) return;
        clearChildren(this.tauScoreReadout);

        const totalStr = fmtInt(this.papers.length);
        const countSizer = totalStr.replace(/\d/g, '8');
        const worksNoun = this.papers.length === 1 ? 'work' : 'works';

        const swatch = el('span', 'tau-mean-swatch');
        swatch.setAttribute('aria-hidden', 'true');
        this.tauScoreReadout.appendChild(swatch);
        this.tauScoreReadout.appendChild(document.createTextNode('Mean: '));

        const scoreSlot = el('strong', 'tau-slot tau-num-score');
        scoreSlot.setAttribute('data-sizer', '0.8888');
        const scoreVal = el('span', 'tau-slot-val');
        scoreSlot.appendChild(scoreVal);
        this.tauScoreReadout.appendChild(scoreSlot);

        this.tauScoreReadout.appendChild(el('span', 'tau-sep', ' · '));

        const countedWrap = el('span', 'tau-counted');
        const countSlot = el('span', 'tau-slot tau-slot-right tau-num-count');
        countSlot.setAttribute('data-sizer', countSizer);
        const countVal = el('span', 'tau-slot-val');
        countSlot.appendChild(countVal);
        countedWrap.appendChild(countSlot);
        countedWrap.appendChild(document.createTextNode(` / ${totalStr} ${worksNoun}`));
        this.tauScoreReadout.appendChild(countedWrap);

        this._tauScoreNodes = { scoreVal, countVal };
    };

    PaperExplorer.prototype._applyComparisonData = function (comp) {
        const raw = comp && (comp.standingCurve || comp.standing_curve);
        if (!Array.isArray(raw) || raw.length !== 40) {
            this.comparison = null;
            return false;
        }
        const score = comp.pipScore !== undefined ? comp.pipScore : comp.pip_score;
        const startYear = comp.startYear !== undefined ? comp.startYear : comp.year_of_first_pub;
        this.comparison = {
            authorId: comp.authorId || comp.author_id || '',
            name: comp.name || 'Comparison scholar',
            startYear: (startYear !== null && startYear !== undefined && Number.isFinite(Number(startYear)))
                ? Number(startYear) : null,
            pipScore: (score !== null && score !== undefined && Number.isFinite(Number(score)))
                ? Number(score) : null,
            pipPercentileText: comp.pipPercentileText || comp.pip_percentile_text || '',
            profileUrl: comp.profileUrl || comp.profile_url || '',
            standingCurve: raw.map((v) => Math.max(0, Math.min(1, Number(v) || 0)))
        };
        return true;
    };

    PaperExplorer.prototype._comparisonPipAtTau = function (k) {
        if (!this.comparison) return null;
        if (k === 20 && this.comparison.pipScore !== null) {
            return this.comparison.pipScore;
        }
        let sum = 0;
        for (let j = k; j < 40; j++) sum += this.comparison.standingCurve[j];
        return sum / (40 - k);
    };

    PaperExplorer.prototype._syncCompareUi = function () {
        if (this.compareBar) {
            this.compareBar.hidden = (this.state.view !== 'standing' || !this.hasStanding);
        }
        if (!this.compareActive) return;
        clearChildren(this.compareActive);
        if (!this.comparison || !this.hasStanding) {
            this.compareActive.hidden = true;
            return;
        }
        const k = this._tauClass();
        const primaryPip = this._pipAtTau(k);
        const compPip = this._comparisonPipAtTau(k);
        const tauLabel = k === 20 ? 'PiP' : `Mean (τ=${fmtTau(k / 40)})`;

        // Primary author legend item
        const primaryItem = el('span', 'compare-legend-item');
        const primarySwatch = el('span', 'compare-swatch compare-swatch-primary');
        primarySwatch.setAttribute('aria-hidden', 'true');
        primaryItem.appendChild(primarySwatch);
        primaryItem.appendChild(el('strong', null, this.opts.authorName || 'This scholar'));
        if (primaryPip !== null) {
            primaryItem.appendChild(document.createTextNode(` · ${tauLabel} ${primaryPip.toFixed(4)}`));
        }
        this.compareActive.appendChild(primaryItem);

        // Comparison author legend item
        const compItem = el('span', 'compare-legend-item');
        const compSwatch = el('span', 'compare-swatch compare-swatch-other');
        compSwatch.setAttribute('aria-hidden', 'true');
        compItem.appendChild(compSwatch);
        const safeUrl = (typeof this.comparison.profileUrl === 'string' &&
            this.comparison.profileUrl.charAt(0) === '/' &&
            this.comparison.profileUrl.charAt(1) !== '/')
            ? this.comparison.profileUrl : '';
        if (safeUrl) {
            const link = el('a', 'compare-legend-link', this.comparison.name);
            link.href = safeUrl;
            compItem.appendChild(link);
        } else {
            compItem.appendChild(el('strong', null, this.comparison.name));
        }
        const metaParts = [];
        if (this.comparison.startYear) metaParts.push(`started ${this.comparison.startYear}`);
        if (compPip !== null) metaParts.push(`${tauLabel} ${compPip.toFixed(4)}`);
        if (metaParts.length) {
            compItem.appendChild(document.createTextNode(` · ${metaParts.join(' · ')}`));
        }
        this.compareActive.appendChild(compItem);

        const clearBtn = el('button', 'btn btn-link btn-sm compare-clear', '× Clear');
        clearBtn.type = 'button';
        clearBtn.id = 'compareClear';
        clearBtn.setAttribute('aria-label', `Clear comparison with ${this.comparison.name}`);
        clearBtn.addEventListener('click', () => {
            this.clearComparison();
            if (typeof this.opts.onComparisonChange === 'function') {
                this.opts.onComparisonChange(null);
            }
        });
        this.compareActive.appendChild(clearBtn);
        this.compareActive.hidden = false;
    };

    PaperExplorer.prototype.setComparison = function (comp) {
        if (!this.hasStanding || !this._applyComparisonData(comp)) return false;
        this._syncCompareUi();
        if (this.state.view === 'standing') {
            this.renderChart();
        }
        return true;
    };

    PaperExplorer.prototype.clearComparison = function () {
        this.comparison = null;
        this._syncCompareUi();
        if (this.state.view === 'standing') {
            this.renderChart();
        }
    };

    PaperExplorer.prototype._syncTauUi = function () {
        if (this.tauControls) {
            this.tauControls.hidden = (this.state.view !== 'standing');
        }
        this._syncCompareUi();
        if (!this.tauControls || !this.hasStanding) return;
        const k = this._tauClass();
        const tau = k / 40;
        const pipTau = this._pipAtTau(k);

        if (this.tauSlider) this.tauSlider.value = String(tau);
        if (this.tauReadout) this.tauReadout.textContent = fmtTau(tau);
        const chips = this.tauControls.querySelectorAll('[data-tau-preset]');
        chips.forEach((chip) => {
            const presetK = Math.round(Number(chip.getAttribute('data-tau-preset')) * 40);
            const active = presetK === k;
            chip.classList.toggle('is-active', active);
            chip.setAttribute('aria-pressed', active ? 'true' : 'false');
        });
        if (this.tauScoreReadout && pipTau !== null) {
            this._ensureTauReadoutDom();
            this._tauScoreNodes.scoreVal.textContent = pipTau.toFixed(4);
            this._tauScoreNodes.countVal.textContent = fmtInt(this.countsByClass[k]);
        }
    };

    PaperExplorer.prototype.setTau = function (rawTau) {
        if (!this.hasStanding) return;
        const k = Math.min(38, Math.max(0, Math.round(Number(rawTau) * 40)));
        const prevK = this._tauClass();
        this.state.tau = k / 40;
        this._syncTauUi();
        if (k === prevK) return;
        this.renderChart();
        if (this.state.selectedId && this.byId[this.state.selectedId] && this._panelCutoffVal) {
            const sel = this.byId[this.state.selectedId];
            const nextTxt = sel.pipClass >= k ? 'Counted' : 'Not counted';
            if (this._panelCutoffVal.textContent !== nextTxt) {
                this._panelCutoffVal.textContent = nextTxt;
            }
        }
    };

    PaperExplorer.prototype._bindControls = function () {
        const viewButtons = document.querySelectorAll('[data-explorer-view]');
        viewButtons.forEach((btn) => {
            btn.addEventListener('click', (e) => {
                e.preventDefault();
                this.setView(btn.getAttribute('data-explorer-view'));
                if (btn.hasAttribute('data-explorer-scroll')) {
                    // "How the score is computed": show the formal description too.
                    if (this.tauControls && this.tauControls.tagName === 'DETAILS') this.tauControls.open = true;
                    document.getElementById(this.opts.sectionId).scrollIntoView({ behavior: scrollBehavior(), block: 'start' });
                }
            });
        });
        if (this.tauSlider) {
            this.tauSlider.addEventListener('input', () => {
                this.setTau(this.tauSlider.value);
            });
        }
        if (this.tauControls) {
            const chips = this.tauControls.querySelectorAll('[data-tau-preset]');
            chips.forEach((chip) => {
                chip.addEventListener('click', () => {
                    this.setTau(chip.getAttribute('data-tau-preset'));
                });
            });
        }
        const sortButtons = document.querySelectorAll('[data-explorer-sort]');
        sortButtons.forEach((btn) => {
            btn.addEventListener('click', () => {
                this.state.sort = btn.getAttribute('data-explorer-sort');
                sortButtons.forEach((b) => {
                    const on = b === btn;
                    b.classList.toggle('active', on);
                    b.setAttribute('aria-pressed', on ? 'true' : 'false');
                });
                this.renderList();
            });
        });
        if (this.listMore) {
            this.listMore.addEventListener('click', () => {
                this.state.expanded = !this.state.expanded;
                this.renderList();
            });
        }
    };

    PaperExplorer.prototype.setView = function (view) {
        if (view === 'standing' && !this.hasStanding) view = 'pip';
        if (view !== 'standing' && view !== 'year' && view !== 'pip') return;
        this.state.view = view;
        const buttons = document.querySelectorAll('.view-toggle [data-explorer-view]');
        buttons.forEach((b) => {
            const on = b.getAttribute('data-explorer-view') === view;
            b.classList.toggle('active', on);
            b.setAttribute('aria-pressed', on ? 'true' : 'false');
        });
        this._syncTauUi();
        this._renderFinding();
        this.renderChart();
        this.renderPanel();
    };

    PaperExplorer.prototype.select = function (id, keepGroup) {
        this.state.selectedId = id;
        if (!keepGroup) this.state.group = null;
        this.renderChart();
        this.renderPanel();
        this.renderList();
    };

    PaperExplorer.prototype.clearSelection = function () {
        this.state.selectedId = null;
        this.state.group = null;
        this.renderChart();
        this.renderPanel();
        this.renderList();
    };

    // ------------------------------------------------------------------
    // Chart
    // ------------------------------------------------------------------

    PaperExplorer.prototype._coords = function (p) {
        if (this.state.view === 'year') return { x: p.year, y: p.pct };
        if (this.state.view === 'standing' && this.hasStanding) {
            const b = p.pipClass;
            const x = Math.min(2.5 * (b + 1) - 0.05, Math.max(2.5 * b + 0.05, p.pct));
            return { x, y: 100 * this.standingCurve[b] };
        }
        return { x: p.x, y: p.pct };
    };

    // Before the career start: kept everywhere except the by-year view.
    PaperExplorer.prototype._isEarlier = function (p) {
        return this.startYear !== null && p.year < this.startYear;
    };

    PaperExplorer.prototype._onChart = function (p) {
        return this.state.view !== 'year' || !this._isEarlier(p);
    };

    PaperExplorer.prototype._hoverText = function (p) {
        let lines = `<b>${escapeHtml(shortTitle(p.title, 60))}</b><br>${p.year} · ${plural(p.citations, 'citation', 'citations')}`;
        if (this.state.view === 'standing' && this.hasStanding) {
            const b = p.pipClass;
            lines += `<br>${ordinal(p.pct)} pct for its year · peer standing ${trim1(100 * this.standingCurve[b])}%`;
        } else if (this.state.view === 'pip') {
            lines += ` · #${p.rank}`;
        }
        return lines;
    };

    PaperExplorer.prototype._themeColors = function () {
        return this._theme || readChartTheme();
    };

    PaperExplorer.prototype._dotTrace = function (papers, color, name) {
        const theme = this._themeColors();
        return {
            type: 'scatter',
            mode: 'markers',
            name,
            x: papers.map((p) => this._coords(p).x),
            y: papers.map((p) => this._coords(p).y),
            customdata: papers.map((p) => p.id),
            hovertext: papers.map((p) => this._hoverText(p)),
            hovertemplate: '%{hovertext}<extra></extra>',
            cliponaxis: false,
            marker: {
                size: this.state.view === 'year' ? 10 : 8,
                color,
                line: { color: theme.surface, width: 1.5 }
            },
            showlegend: false
        };
    };

    // One dot trace per tier, bottom half first so higher tiers draw on top.
    PaperExplorer.prototype._tierTraces = function (papers) {
        const theme = this._themeColors();
        const groups = TIERS.map(() => []);
        const rest = [];
        papers.forEach((p) => {
            const t = tierIndex(p.pct);
            (t < 0 ? rest : groups[t]).push(p);
        });
        const traces = [this._dotTrace(rest, theme.muted, 'Below the 50.0th percentile for its year')];
        for (let i = TIERS.length - 1; i >= 0; i--) {
            traces.push(this._dotTrace(groups[i], theme[TIERS[i].colorKey], `${TIERS[i].label} for its year`));
        }
        return traces;
    };

    PaperExplorer.prototype._ringTrace = function () {
        const theme = this._themeColors();
        const ids = this.state.selectedId ? [this.state.selectedId] : (this.state.group || []);
        const pts = ids.map((id) => this.byId[id])
            .filter((p) => p && this._onChart(p));
        return {
            type: 'scatter',
            mode: 'markers',
            x: pts.map((p) => this._coords(p).x),
            y: pts.map((p) => this._coords(p).y),
            hoverinfo: 'skip',
            cliponaxis: false,
            marker: {
                size: 22,
                symbol: 'circle-open',
                color: theme.selected,
                line: { color: theme.selected, width: 2.5 }
            },
            showlegend: false
        };
    };

    PaperExplorer.prototype._baseLayout = function () {
        const theme = this._themeColors();
        return {
            font: { family: 'Montserrat, sans-serif', size: this.narrow ? 11 : 12, color: theme.ink },
            paper_bgcolor: 'rgba(0,0,0,0)',
            plot_bgcolor: 'rgba(0,0,0,0)',
            margin: { t: this.touch ? 16 : 34, r: this.narrow ? 12 : 24, b: 56, l: this.narrow ? 56 : 64 },
            hovermode: 'closest',
            hoverdistance: 24,
            hoverlabel: {
                bgcolor: theme.hoverBg,
                bordercolor: theme.hoverBorder,
                font: { family: 'Montserrat, sans-serif', size: 12, color: theme.ink },
                align: 'left'
            },
            dragmode: this.touch ? false : 'zoom',
            showlegend: false,
            shapes: [],
            annotations: []
        };
    };

    PaperExplorer.prototype._yAxis = function () {
        const theme = this._themeColors();
        return {
            title: { text: this.narrow ? 'Percentile for its year' : 'Citation percentile among works from the same year', standoff: 8 },
            range: [0, 100],
            tickvals: [0, 25, 50, 75, 90, 100],
            gridcolor: theme.grid,
            gridwidth: 1,
            zeroline: false,
            linecolor: theme.line,
            fixedrange: this.touch
        };
    };

    PaperExplorer.prototype._yearFigure = function () {
        const theme = this._themeColors();
        const papers = this.papers;
        // Axis from the first work on or after the career start.
        const years = this.yearPapers.map((p) => p.year);
        const minYear = Math.min(...years);
        const maxYear = Math.max(...years);

        const layout = this._baseLayout();
        layout.xaxis = {
            title: { text: 'Publication year', standoff: 8 },
            range: [minYear - 0.8, maxYear + 0.8],
            tickformat: 'd',
            gridcolor: theme.grid,
            gridwidth: 1,
            zeroline: false,
            linecolor: theme.line,
            fixedrange: this.touch
        };
        layout.yaxis = this._yAxis();
        // One dashed line per tier, fainter as the tier widens; counts are cumulative.
        TIERS.forEach((tier, i) => {
            layout.shapes.push({
                type: 'line', xref: 'paper', x0: 0, x1: 1, yref: 'y', y0: tier.min, y1: tier.min,
                line: { color: theme.reference, width: 1, dash: 'dash' },
                opacity: [1, 0.6, 0.4][i], layer: 'below'
            });
            layout.annotations.push({
                xref: 'paper', x: 0, xanchor: 'left', yref: 'y', y: tier.min, yanchor: 'bottom',
                yshift: 1, showarrow: false,
                text: `${ordinal(tier.min)} percentile${i === 0 ? ' for its year' : ''}: ${countAtLeast(papers, tier.min)} of ${papers.length}`,
                font: { size: 11, color: theme.inkMuted },
                bgcolor: theme.annotBg, borderpad: 1
            });
        });

        return {
            data: [...this._tierTraces(this.yearPapers), this._ringTrace()],
            layout
        };
    };

    PaperExplorer.prototype._standingDotTraces = function (papers, k) {
        const theme = this._themeColors();
        const uncounted = [];
        const lowCounted = [];
        const groups = TIERS.map(() => []);
        papers.forEach((p) => {
            if (p.pipClass < k) {
                uncounted.push(p);
                return;
            }
            const t = tierIndex(p.pct);
            (t < 0 ? lowCounted : groups[t]).push(p);
        });
        const uncountedTrace = this._dotTrace(uncounted, theme.muted, 'Below cutoff τ');
        uncountedTrace.marker.opacity = 0.6;
        const traces = [
            uncountedTrace,
            this._dotTrace(lowCounted, theme.lowCounted, 'Counted (<50th percentile)')
        ];
        for (let i = TIERS.length - 1; i >= 0; i--) {
            traces.push(this._dotTrace(groups[i], theme[TIERS[i].colorKey], `${TIERS[i].label} for its year`));
        }
        return traces;
    };

    // Standing curve g(theta) across the 40 citation-percentile classes (Figure 2 of the QSS paper).
    PaperExplorer.prototype._standingFigure = function () {
        const theme = this._themeColors();
        const g = this.standingCurve;
        const k = this._tauClass();
        const tauPct = k * 2.5;
        const pipTau = this._pipAtTau(k);
        const avgHeight = pipTau !== null ? 100 * pipTau : 0;
        const narrow = this.narrow;

        const layout = this._baseLayout();
        // Extra left margin so the rotated y-axis title is never clipped at 375 px (narrow)
        // or with the two-line desktop title, while keeping automargin=false to avoid slider jitter.
        layout.margin.l = narrow ? 60 : 76;
        layout.uirevision = 'standing';
        layout.xaxis = {
            title: {
                text: narrow ? 'Paper percentile threshold θ'
                             : 'Paper citation percentile threshold θ (among works from the same year)',
                standoff: 8
            },
            range: [0, 100],
            autorange: false,
            automargin: false,
            tickvals: [0, 25, 50, 75, 90, 100],
            gridcolor: theme.grid,
            gridwidth: 1,
            zeroline: false,
            linecolor: theme.line,
            fixedrange: this.touch
        };
        layout.yaxis = {
            title: {
                text: narrow ? 'Peer standing g(θ)'
                             : 'Standing among cohort peers g(θ)<br>(% with fewer works ≥ θ, ties half)',
                standoff: narrow ? 6 : 8
            },
            range: [0, 100],
            autorange: false,
            automargin: false,
            tickvals: [0, 25, 50, 75, 90, 100],
            gridcolor: theme.grid,
            gridwidth: 1,
            zeroline: false,
            linecolor: theme.line,
            fixedrange: this.touch
        };

        // Fixed shape slots: muted curtain [0, tauPct], vertical cutoff line, and horizontal mean line.
        layout.shapes.push({
            type: 'rect', xref: 'x', x0: 0, x1: tauPct, yref: 'y', y0: 0, y1: 100,
            fillcolor: theme.uncountedFill, line: { width: 0 }, layer: 'below'
        });
        layout.shapes.push({
            type: 'line', xref: 'x', x0: tauPct, x1: tauPct, yref: 'y', y0: 0, y1: 100,
            line: { color: theme.reference, width: k > 0 ? 1.25 : 0, dash: 'dot' }
        });
        if (pipTau !== null) {
            layout.shapes.push({
                type: 'line', xref: 'x', x0: tauPct, x1: 100, yref: 'y', y0: avgHeight, y1: avgHeight,
                line: { color: theme.reference, width: 1.6, dash: 'dash' }
            });
        }

        // Fixed curve trace slots: uncounted [0..tauPct] + counted [tauPct..100].
        const ux = [];
        const uy = [];
        if (k > 0) {
            for (let j = 0; j < k; j++) {
                ux.push(j * 2.5);
                uy.push(100 * g[j]);
            }
            ux.push(tauPct);
            uy.push(100 * g[k - 1]);
        }
        const cx = [];
        const cy = [];
        for (let m = k; m < 40; m++) {
            cx.push(m * 2.5);
            cy.push(100 * g[m]);
        }
        cx.push(100);
        cy.push(100 * g[39]);

        const traces = [
            {
                type: 'scatter', mode: 'lines', x: ux, y: uy,
                line: { color: theme.uncountedLine, width: 1.75, shape: 'hv' },
                hoverinfo: 'skip', showlegend: false
            },
            {
                type: 'scatter', mode: 'lines', x: cx, y: cy,
                fill: 'tozeroy', fillcolor: theme.areaFill,
                line: { color: theme.accent, width: 2.2, shape: 'hv' },
                hoverinfo: 'skip', showlegend: false
            }
        ];

        // Optional second scholar's standing curve overlay.
        if (this.comparison) {
            const cg = this.comparison.standingCurve;
            const compPipTau = this._comparisonPipAtTau(k);
            const compNameEsc = escapeHtml(this.comparison.name);
            if (compPipTau !== null) {
                layout.shapes.push({
                    type: 'line', xref: 'x', x0: tauPct, x1: 100,
                    yref: 'y', y0: 100 * compPipTau, y1: 100 * compPipTau,
                    line: { color: theme.compare, width: 1.4, dash: 'dash' }
                });
            }
            const cux = [];
            const cuy = [];
            if (k > 0) {
                for (let cj = 0; cj < k; cj++) {
                    cux.push(cj * 2.5);
                    cuy.push(100 * cg[cj]);
                }
                cux.push(tauPct);
                cuy.push(100 * cg[k - 1]);
            }
            const ccx = [];
            const ccy = [];
            const cHover = [];
            for (let cm = k; cm < 40; cm++) {
                const th = cm * 2.5;
                const val = 100 * cg[cm];
                ccx.push(th);
                ccy.push(val);
                cHover.push(`<b>${compNameEsc}</b><br>Threshold θ = ${trim1(th)}% · peer standing ${trim1(val)}%`);
            }
            ccx.push(100);
            ccy.push(100 * cg[39]);
            cHover.push(`<b>${compNameEsc}</b><br>Threshold θ = 100% · peer standing ${trim1(100 * cg[39])}%`);

            traces.push(
                {
                    type: 'scatter', mode: 'lines', x: cux, y: cuy,
                    line: { color: theme.compareUncounted, width: 1.6, dash: 'dot', shape: 'hv' },
                    hoverinfo: 'skip', showlegend: false
                },
                {
                    type: 'scatter', mode: 'lines', x: ccx, y: ccy,
                    line: { color: theme.compare, width: 2.3, shape: 'hv' },
                    hovertext: cHover,
                    hovertemplate: '%{hovertext}<extra></extra>',
                    showlegend: false
                }
            );
        }

        return {
            data: [...traces, ...this._standingDotTraces(this.papers, k), this._ringTrace()],
            layout
        };
    };

    // The legacy PiP-AUC curve as stats_author_pip_scores_current integrates it (step form):
    // works in percentile order, work k held at its percentile from the previous work's x to its own,
    // starting at (0, first work's percentile). Drawn with line shape 'vh'.
    PaperExplorer.prototype._curve = function () {
        const xs = [0];
        const ys = [this.papers.length ? this.papers[0].pct : 0];
        this.papers.forEach((p) => { xs.push(p.x); ys.push(p.pct); });
        return { x: xs, y: ys };
    };

    // Height of the step curve at x: the first work whose x is at or past it.
    PaperExplorer.prototype._curveYAt = function (curve, x) {
        for (let i = 1; i < curve.x.length; i++) {
            if (curve.x[i] >= x) return curve.y[i];
        }
        return curve.y[curve.y.length - 1];
    };

    // The first work at or past the cohort median (x = 50), if the curve gets there.
    PaperExplorer.prototype._medianWork = function () {
        for (let i = 0; i < this.papers.length; i++) {
            if (this.papers[i].x >= 50) return this.papers[i];
        }
        return null;
    };

    PaperExplorer.prototype._pipFigure = function () {
        const theme = this._themeColors();
        const papers = this.papers;
        const curve = this._curve();
        const last = papers[papers.length - 1];
        const xEnd = last ? last.x : 0;
        const narrow = this.narrow;
        const aucScore = this._aucScoreValue();

        const layout = this._baseLayout();
        layout.xaxis = {
            title: {
                text: narrow ? 'Cited-publication percentile'
                             : 'Cited-publication count, percentile among peers who started the same year',
                standoff: 8
            },
            range: [0, 100],
            tickvals: [0, 25, 50, 75, 100],
            gridcolor: theme.grid,
            gridwidth: 1,
            zeroline: false,
            linecolor: theme.line,
            fixedrange: this.touch
        };
        layout.yaxis = this._yAxis();

        const area = {
            type: 'scatter', mode: 'lines', x: curve.x, y: curve.y,
            fill: 'tozeroy', fillcolor: theme.areaFill,
            line: { color: theme.accent, width: 2, shape: 'vh' },
            hoverinfo: 'skip', showlegend: false
        };

        // Where the curve ends: the author's own cited-publication percentile.
        if (last) {
            layout.shapes.push({
                type: 'line', xref: 'x', x0: xEnd, x1: xEnd, yref: 'y', y0: 0, y1: last.pct,
                line: { color: theme.reference, width: 1, dash: 'dot' }
            });
            layout.annotations.push(narrow ? {
                xref: 'x', x: xEnd, yref: 'paper', y: 0, yanchor: 'bottom', xanchor: 'left', xshift: 3,
                showarrow: false, text: trim1(xEnd),
                font: { size: 10, color: theme.inkMuted }
            } : {
                xref: 'x', x: xEnd, yref: 'y', y: last.pct,
                showarrow: true, arrowhead: 0, arrowwidth: 1, arrowcolor: theme.inkMuted,
                ax: xEnd > 72 ? -48 : 44, ay: -44,
                xanchor: xEnd > 72 ? 'right' : 'left', align: 'left',
                text: `Ends at ${trim1(xEnd)}<br>${plural(papers.length, 'cited publication', 'cited publications')}`,
                font: { size: 11, color: theme.ink },
                bgcolor: theme.annotBg
            });
        }

        // Halfway across: the median peer's count, and this author's work at that rank.
        const median = this._medianWork();
        if (median && xEnd >= 50) {
            const about = Math.abs(median.x - 50) < 0.5 ? '' : 'about ';
            layout.shapes.push({
                type: 'line', xref: 'x', x0: 50, x1: 50, yref: 'y', y0: 0, y1: median.pct,
                line: { color: theme.reference, width: 1, dash: 'dot' }
            });
            // On narrow screens the finding text above the chart carries this example.
            if (!narrow) layout.annotations.push({
                xref: 'x', x: median.x, yref: 'y', y: median.pct,
                showarrow: true, arrowhead: 0, arrowwidth: 1, arrowcolor: theme.inkMuted,
                ax: 36, ay: -86, xanchor: 'left', align: 'left',
                text: `Median peer: ${about}${median.rank} cited publications<br>Work #${median.rank} here: ${ordinal(median.pct)} percentile for its year`,
                font: { size: 11, color: theme.ink },
                bgcolor: theme.annotBg
            });
        }

        // Label the shaded area: inside it when there is room, else just right of the end line.
        if (aucScore !== null && last) {
            const scoreText = aucScore.toFixed(4);
            const label = (narrow ? 'Area = ' : 'Shaded area = PiP-AUC ') + scoreText;
            if (xEnd >= 45) {
                const midY = this._curveYAt(curve, xEnd / 2);
                layout.annotations.push({
                    xref: 'x', x: xEnd * (narrow ? 0.32 : 0.5), yref: 'y',
                    y: narrow ? 10 : Math.max(6, midY * 0.4), showarrow: false, text: label,
                    font: { size: narrow ? 11 : 12, color: theme.reference }
                });
            } else {
                layout.annotations.push({
                    xref: 'x', x: xEnd, xanchor: 'left', xshift: narrow ? 28 : 8, yref: 'y', y: 6,
                    showarrow: false, text: `\u2190 ${label}`,
                    font: { size: narrow ? 11 : 12, color: theme.reference }
                });
            }
        }

        return {
            data: [area, ...this._tierTraces(papers), this._ringTrace()],
            layout
        };
    };

    PaperExplorer.prototype.renderChart = function () {
        this._theme = readChartTheme();
        let fig;
        let ariaLabel;
        if (this.state.view === 'standing' && this.hasStanding) {
            fig = this._standingFigure();
            ariaLabel = 'Standing curve: peer standing across paper citation-percentile thresholds, shaded above cutoff tau';
        } else if (this.state.view === 'year') {
            fig = this._yearFigure();
            ariaLabel = 'Scatter plot of each work by publication year and citation percentile for that year';
        } else {
            fig = this._pipFigure();
            ariaLabel = 'PiP-AUC curve: works in percentile order against cited-publication count percentile, with the area shaded';
        }
        const config = {
            responsive: true,
            displaylogo: false,
            displayModeBar: this.touch ? false : 'hover',
            modeBarButtonsToRemove: ['lasso2d', 'select2d', 'autoScale2d', 'toggleSpikelines',
                                     'hoverClosestCartesian', 'hoverCompareCartesian']
        };
        Plotly.react(this.chart, fig.data, fig.layout, config);
        this.chart.setAttribute('aria-label', ariaLabel);
    };

    PaperExplorer.prototype._renderFinding = function () {
        if (!this.finding) return;
        const papers = this.papers;
        const n = papers.length;
        clearChildren(this.finding);
        if (this.state.view === 'standing' && this.hasStanding) {
            const stdScore = this._pipAtTau(20);
            const counted50 = this.countsByClass[20];
            if (stdScore !== null) {
                this.finding.appendChild(el('strong', null,
                    `Official PiP (at τ = 0.50) is ${stdScore.toFixed(4)}.`));
                // The score in words: it is the curve's mean height over the top half of the thresholds.
                const careerYear = Number(this.opts.startYear);
                const peers = Number.isFinite(careerYear) && careerYear > 0
                    ? `active peers who started publishing in ${careerYear}`
                    : 'active peers with the same career start';
                this.finding.appendChild(document.createTextNode(
                    ` It is the average height of the curve from the 50th percentile up: there, ${this.opts.authorName || 'this author'} has more works above each threshold than ${trim1(100 * stdScore)}% of ${peers}, on average. `));
            }
            this.finding.appendChild(document.createTextNode(
                `${fmtInt(counted50)} of ${fmtInt(n)} cited works reach the 50th percentile for their year and count toward the score.`));
            const formal =
                'At each threshold θ, the curve shows the share of career-stage peers with fewer works' +
                ' at or above θ, counting a peer with the same number as half;' +
                ' between works it rises as peers drop out, and at each work’s threshold it steps down.' +
                ' The dashed line marks the curve’s mean height above the selected cutoff τ;' +
                ' at τ = 0.50 that mean is the official PiP.';
            if (this.findingDetail) {
                this.findingDetail.textContent = formal;
            } else {
                this.finding.appendChild(document.createTextNode(` ${formal}`));
            }
        } else if (this.state.view === 'year') {
            const lead = el('strong', null, `${countAtLeast(papers, TIERS[0].min)} of ${n} scored works reached the ${ordinal(TIERS[0].min)} percentile for their publication year.`);
            this.finding.appendChild(lead);
            this.finding.appendChild(document.createTextNode(
                ` ${countAtLeast(papers, TIERS[1].min)} reached the ${ordinal(TIERS[1].min)} and ${countAtLeast(papers, TIERS[2].min)} the ${ordinal(TIERS[2].min)}. Each dot is one work, placed by when it appeared and by how its citations compare with other cited works from that year; darker dots rank higher.`));
            if (this.earlierCount) {
                this.finding.appendChild(document.createTextNode(
                    ` The chart starts at ${this.startYear}, the career start used for the comparison; ${plural(this.earlierCount, 'work', 'works')} dated earlier ${this.earlierCount === 1 ? 'is' : 'are'} left off this view but ${this.earlierCount === 1 ? 'stays' : 'stay'} in the list below.`));
            }
        } else {
            const last = papers[n - 1];
            const score = this._aucScoreValue();
            if (score !== null) {
                this.finding.appendChild(el('strong', null, `The shaded area is the PiP-AUC score, ${Number(score).toFixed(4)}.`));
                this.finding.appendChild(document.createTextNode(' '));
            }
            let text = 'Works run left to right from highest to lowest percentile for their year.';
            if (last) {
                text += ` The curve stops at ${trim1(last.x)}, where ${plural(n, 'cited publication places ', 'cited publications place ')}${this.opts.authorName} among peers.`;
            }
            const median = this._medianWork();
            if (this.narrow && median && last && last.x >= 50) {
                text += ` Halfway across, the median peer has ${Math.abs(median.x - 50) < 0.5 ? '' : 'about '}${plural(median.rank, 'cited publication', 'cited publications')}; work #${median.rank} here sits at the ${ordinal(median.pct)} percentile for its year.`;
            }
            this.finding.appendChild(document.createTextNode(text));
        }
    };

    PaperExplorer.prototype._overlapping = function (id) {
        const target = this.byId[id];
        if (!target) return [id];
        const full = this.chart._fullLayout;
        const c0 = this._coords(target);
        const drawn = this.papers.filter((p) => this._onChart(p));
        try {
            const xa = full.xaxis;
            const ya = full.yaxis;
            const px = xa.l2p(c0.x);
            const py = ya.l2p(c0.y);
            return drawn.filter((p) => {
                const c = this._coords(p);
                const dx = xa.l2p(c.x) - px;
                const dy = ya.l2p(c.y) - py;
                return dx * dx + dy * dy <= OVERLAP_PX * OVERLAP_PX;
            }).map((p) => p.id);
        } catch (e) {
            return drawn.filter((p) => {
                const c = this._coords(p);
                return c.x === c0.x && c.y === c0.y;
            }).map((p) => p.id);
        }
    };

    PaperExplorer.prototype._onChartClick = function (ev) {
        const pt = ev && ev.points && ev.points[0];
        if (!pt || pt.customdata === undefined) return;
        const ids = this._overlapping(pt.customdata);
        if (ids.length > 1) {
            this.state.group = ids;
            this.state.selectedId = null;
            this.renderChart();
            this.renderPanel();
            this.renderList();
        } else {
            this.select(pt.customdata);
        }
        if (this.panel.scrollIntoView) this.panel.scrollIntoView({ block: 'nearest', behavior: scrollBehavior() });
    };

    // ------------------------------------------------------------------
    // Side panel
    // ------------------------------------------------------------------

    // Re-rendering replaces the panel's buttons. When focus was inside the panel,
    // move it to the matching control in the new content (same data-focus-key),
    // else to the work's title, else to the panel, so keyboard users keep their place.
    PaperExplorer.prototype.renderPanel = function () {
        const active = document.activeElement;
        const hadFocus = active && active !== this.panel && this.panel.contains(active);
        const key = this._focusKeyOverride || (hadFocus ? active.getAttribute('data-focus-key') : null);
        this._focusKeyOverride = null;

        this._panelCutoffVal = null;
        clearChildren(this.panel);
        if (this.state.selectedId && this.byId[this.state.selectedId]) {
            this._panelPaper(this.byId[this.state.selectedId]);
        } else if (this.state.group && this.state.group.length) {
            this._panelGroup(this.state.group);
        } else {
            this._panelEmpty();
        }
        if (hadFocus) focusWithin(this.panel, 'data-focus-key', key, '[data-focus-fallback]');
    };

    PaperExplorer.prototype._panelHeader = function (label) {
        const head = el('div', 'paper-panel-head');
        head.appendChild(el('span', 'paper-panel-eyebrow', label));
        const close = el('button', 'paper-panel-close', '×');
        close.type = 'button';
        close.setAttribute('aria-label', 'Clear selection');
        close.setAttribute('data-focus-key', 'close');
        close.addEventListener('click', () => { this.clearSelection(); });
        head.appendChild(close);
        this.panel.appendChild(head);
    };

    PaperExplorer.prototype._panelEmpty = function () {
        this.panel.appendChild(el('span', 'paper-panel-eyebrow', 'Explore the works'));
        this.panel.appendChild(el('p', 'paper-panel-hint', (this.touch
            ? 'Tap a dot to open a work here, or pick one from the list below. '
            : 'Hover a dot for a preview. Click to keep a work open here, or pick one from the list below. ') +
            'It stays selected when you switch views.'));
        if (!this.papers.length) return;

        const bestPct = this.papers[0];
        const mostCited = this.papers.reduce((a, b) => (b.citations > a.citations ? b : a));
        const picks = el('div', 'paper-panel-picks');
        const add = (label, p) => {
            const btn = el('button', 'paper-pick');
            btn.type = 'button';
            btn.appendChild(el('span', 'paper-pick-label', label));
            btn.appendChild(el('span', 'paper-pick-title', shortTitle(p.title, 80)));
            btn.appendChild(el('span', 'paper-pick-meta',
                `${p.year} · ${plural(p.citations, 'citation', 'citations')} · ${ordinal(p.pct)} percentile`));
            btn.setAttribute('data-focus-key', `pick-${p.id}`);
            btn.addEventListener('click', () => { this.select(p.id); });
            picks.appendChild(btn);
        };
        add('Highest for its year', bestPct);
        if (mostCited.id !== bestPct.id) add('Most cited', mostCited);
        this.panel.appendChild(picks);
    };

    PaperExplorer.prototype._panelPaper = function (p) {
        this._panelHeader('Selected work');

        if (this.state.group && this.state.group.length > 1) {
            const back = el('button', 'paper-panel-back', `← ${this.state.group.length} works at this spot`);
            back.type = 'button';
            back.setAttribute('data-focus-key', 'back');
            back.addEventListener('click', () => {
                // Land back on the work that was open.
                this._focusKeyOverride = `pick-${this.state.selectedId}`;
                this.state.selectedId = null;
                this.renderChart();
                this.renderPanel();
                this.renderList();
            });
            this.panel.appendChild(back);
        }

        const title = el('h4', 'paper-panel-title', p.title);
        title.setAttribute('tabindex', '-1');
        title.setAttribute('data-focus-fallback', '');
        this.panel.appendChild(title);
        if (p.venue) this.panel.appendChild(el('p', 'paper-panel-venue', p.venue));

        const stat = el('p', 'paper-panel-stat');
        stat.appendChild(el('strong', null, plural(p.citations, 'citation', 'citations')));
        stat.appendChild(document.createTextNode(` · ${standingForYear(p.pct, p.year)}.`));
        this.panel.appendChild(stat);

        const dl = el('dl', 'paper-panel-facts');
        const fact = (k, v) => {
            dl.appendChild(el('dt', null, k));
            dl.appendChild(el('dd', null, v));
        };
        fact('Percentile for its year', ordinal(p.pct));
        fact('Rank among scored works', `#${p.rank} of ${this.papers.length}`);
        if (this.hasStanding) {
            const b = p.pipClass;
            const k = this._tauClass();
            const nAt = this.countsByClass[b];
            fact('Standing at its threshold',
                `${plural(nAt, 'work', 'works')} ≥ ${trim1(b * 2.5)}th pct · ahead of ${trim1(100 * this.standingCurve[b])}% of peers (ties count half)`);
            dl.appendChild(el('dt', null, 'Current cutoff'));
            const cutoffDd = el('dd');
            const cutoffSlot = el('span', 'tau-slot');
            cutoffSlot.setAttribute('data-sizer', 'Not counted');
            const cutoffVal = el('span', 'tau-slot-val', b >= k ? 'Counted' : 'Not counted');
            cutoffSlot.appendChild(cutoffVal);
            cutoffDd.appendChild(cutoffSlot);
            dl.appendChild(cutoffDd);
            this._panelCutoffVal = cutoffVal;
        }
        if (this.state.view === 'pip' || !this.hasStanding) {
            fact('Place on PiP-AUC curve', `x = ${trim1(p.x)}, y = ${trim1(p.pct)}`);
        }
        this.panel.appendChild(dl);

        const earlier = this._isEarlier(p);
        if (earlier && this.state.view === 'year') {
            this.panel.appendChild(el('p', 'paper-panel-hint',
                `Dated before ${this.startYear}, the career start used for the comparison, so it is not plotted by year.`));
        }

        const actions = el('div', 'paper-panel-actions');
        let nextView = this.hasStanding
            ? (this.state.view === 'standing' ? 'year' : 'standing')
            : (this.state.view === 'year' ? 'pip' : 'year');
        if (earlier && nextView === 'year') {
            nextView = 'pip';
        }
        if (nextView !== this.state.view) {
            const swapLabel = nextView === 'standing'
                ? 'Show it on the standing curve'
                : (nextView === 'year' ? 'Show it by publication year' : 'Show it on the PiP-AUC curve');
            const swap = el('button', 'btn btn-sm btn-outline-violet', swapLabel);
            swap.type = 'button';
            swap.setAttribute('data-focus-key', 'swap');
            swap.addEventListener('click', () => { this.setView(nextView); });
            actions.appendChild(swap);
        }

        const link = this._paperLink(p);
        if (link) actions.appendChild(link);
        this.panel.appendChild(actions);
    };

    PaperExplorer.prototype._paperLink = function (p) {
        if (!p.pubId) return null;
        const a = el('a', 'paper-panel-link');
        if (this.opts.dataSource === 'gs') {
            if (!p.pubId.includes(':')) return null;
            a.href = `https://scholar.google.com/citations?view_op=view_citation&hl=en&citation_for_view=${encodeURIComponent(p.pubId)}`;
            a.target = '_blank';
            a.rel = 'noopener';
            a.textContent = 'Authors and full record on Google Scholar ↗';
        } else {
            a.href = `/publication/${encodeURIComponent(this.opts.authorId)}/${encodeURIComponent(p.pubId)}`;
            a.textContent = 'Citation history';
        }
        return a;
    };

    PaperExplorer.prototype._panelGroup = function (ids) {
        const papers = ids.map((id) => this.byId[id]).filter(Boolean);
        this._panelHeader(`${papers.length} works at this spot`);
        const first = papers[0];
        let where;
        if (this.state.view === 'year') {
            where = `${first.year}, near the ${ordinal(first.pct)} percentile`;
        } else if (this.state.view === 'standing' && this.hasStanding) {
            where = `near θ = ${trim1(first.pct)}, peer standing ${trim1(100 * this.standingCurve[first.pipClass])}%`;
        } else {
            where = `near x = ${trim1(first.x)}, ${ordinal(first.pct)} percentile`;
        }
        this.panel.appendChild(el('p', 'paper-panel-hint', `These works overlap ${where}. Pick one:`));
        const ul = el('ul', 'paper-panel-group');
        papers.forEach((p) => {
            const li = el('li');
            const btn = el('button', 'paper-pick');
            btn.type = 'button';
            btn.appendChild(el('span', 'paper-pick-title', shortTitle(p.title, 90)));
            btn.appendChild(el('span', 'paper-pick-meta',
                `${p.year} · ${plural(p.citations, 'citation', 'citations')} · ${ordinal(p.pct)}`));
            btn.setAttribute('data-focus-key', `pick-${p.id}`);
            btn.addEventListener('click', () => { this.select(p.id, true); });
            li.appendChild(btn);
            ul.appendChild(li);
        });
        this.panel.appendChild(ul);
    };

    // ------------------------------------------------------------------
    // Sortable list
    // ------------------------------------------------------------------

    PaperExplorer.prototype._sorted = function () {
        const sort = this.state.sort;
        return this.papers.toSorted((a, b) => {
            if (sort === 'citations') return (b.citations - a.citations) || (a.rank - b.rank);
            if (sort === 'year') return (b.year - a.year) || (a.rank - b.rank);
            return a.rank - b.rank;
        });
    };

    PaperExplorer.prototype._renderListNote = function () {
        if (!this.listNote) return;
        this.listNote.hidden = true;
        clearChildren(this.listNote);
        if (this.state.sort !== 'citations' || this.papers.length < 2) return;
        const best = this.papers[0];
        const most = this.papers.reduce((a, b) => (b.citations > a.citations ? b : a));
        if (most.id === best.id || best.citations >= most.citations || best.pct <= most.pct) return;
        this.listNote.appendChild(el('strong', null, 'Why percentiles: '));
        this.listNote.appendChild(document.createTextNode(
            `“${shortTitle(best.title, 60)}” (${best.year}) has fewer citations than “${shortTitle(most.title, 60)}” (${most.year}), ${fmtInt(best.citations)} vs ${fmtInt(most.citations)}, yet ranks higher for its year (${ordinal(best.pct)} vs ${ordinal(most.pct)} percentile). Older work has had longer to collect citations, so each work is compared only with works published the same year.`));
        this.listNote.hidden = false;
    };

    PaperExplorer.prototype.renderList = function () {
        if (!this.list) return;
        const sorted = this._sorted();
        const shown = this.state.expanded ? sorted : sorted.slice(0, LIST_PREVIEW);
        const highlight = {};
        if (this.state.selectedId) highlight[this.state.selectedId] = true;
        (this.state.group || []).forEach((id) => { highlight[id] = true; });

        const active = document.activeElement;
        const focusId = active && this.list.contains(active) ? active.getAttribute('data-paper-id') : null;

        clearChildren(this.list);
        shown.forEach((p) => {
            const li = el('li');
            const btn = el('button', `paper-row${highlight[p.id] ? ' is-selected' : ''}`);
            btn.type = 'button';
            btn.setAttribute('aria-pressed', p.id === this.state.selectedId ? 'true' : 'false');
            btn.setAttribute('data-paper-id', p.id);

            const pct = el('span', 'paper-row-pct');
            pct.appendChild(el('span', 'paper-row-pct-value', percentileValue(p.pct).toFixed(1)));
            const bar = el('span', 'paper-row-bar');
            const tier = tierIndex(p.pct);
            const fill = el('span', `paper-row-bar-fill${tier >= 0 ? ` ${TIERS[tier].barClass}` : ''}`);
            fill.style.width = `${Math.max(0, Math.min(100, p.pct))}%`;
            bar.appendChild(fill);
            pct.appendChild(bar);

            const main = el('span', 'paper-row-main');
            main.appendChild(el('span', 'paper-row-title', p.title));
            main.appendChild(el('span', 'paper-row-meta', `${p.venue ? `${p.venue} · ` : ''}${p.year}`));

            const cites = el('span', 'paper-row-cites');
            cites.appendChild(el('span', 'paper-row-cites-value', fmtInt(p.citations)));
            cites.appendChild(el('span', 'paper-row-cites-label', p.citations === 1 ? 'citation' : 'citations'));

            btn.appendChild(pct);
            btn.appendChild(main);
            btn.appendChild(cites);
            btn.addEventListener('click', () => {
                this.select(p.id);
                if (this.panel.scrollIntoView) this.panel.scrollIntoView({ block: 'nearest', behavior: scrollBehavior() });
            });
            li.appendChild(btn);
            this.list.appendChild(li);
        });

        if (this.listMore) {
            const hidden = sorted.length - LIST_PREVIEW;
            this.listMore.hidden = hidden <= 0;
            this.listMore.textContent = this.state.expanded
                ? `Show the first ${LIST_PREVIEW}`
                : `Show all ${fmtInt(sorted.length)} works`;
        }
        this._renderListNote();
        if (focusId) focusWithin(this.list, 'data-paper-id', focusId, null);
    };

    window.initPaperExplorer = (papers, opts) => {
        if (!papers || !papers.length || typeof Plotly === 'undefined') return null;
        const explorer = new PaperExplorer(papers, opts);
        if (!explorer.chart || !explorer.panel) return null;
        explorer.init();
        return explorer;
    };
})(window, document);

/**
 * PiP Score — Google Scholar Dataset Dashboard charts (/data)
 *
 * Renders interactive Plotly.js charts from the server-provided `dataset_stats`
 * JSON payload (cached in Firestore by gs_crawler/dataset_stats.py).
 */

((global) => {
    'use strict';

    const DEFAULT_COLORS = {
        violet: '#57068c',
        violetMid: '#7b5aa6',
        violetLight: '#ab82c5',
        violetSoft: '#d8c5e5',
        teal: '#009b8a',
        tealDeep: '#007a6d',
        coral: '#d9534f',
        grid: '#ece8f0',
        ink: '#333333',
        muted: '#5f6770',
        hoverBg: '#ffffff',
        hoverBorder: '#d8cce2'
    };

    const BASE_CONFIG = {
        responsive: true,
        displayModeBar: false,
        displaylogo: false
    };

    let activeStats = null;
    let themeListenerBound = false;

    function isDarkScheme() {
        try {
            return Boolean(
                global.matchMedia &&
                global.matchMedia('(prefers-color-scheme: dark)').matches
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
            const doc = global.document || (typeof document !== 'undefined' ? document : null);
            if (typeof global.getComputedStyle === 'function' && doc && doc.documentElement) {
                return global.getComputedStyle(doc.documentElement);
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
            violet: resolveCssToken(rootStyle, '--chart-accent', DEFAULT_COLORS.violet, dark),
            violetMid: resolveCssToken(rootStyle, '--chart-violet-mid', DEFAULT_COLORS.violetMid, dark),
            violetSoft: resolveCssToken(rootStyle, '--chart-violet-soft', DEFAULT_COLORS.violetSoft, dark),
            teal: resolveCssToken(rootStyle, '--chart-teal', DEFAULT_COLORS.teal, dark),
            coral: resolveCssToken(rootStyle, '--chart-coral', DEFAULT_COLORS.coral, dark),
            grid: resolveCssToken(rootStyle, '--chart-grid', DEFAULT_COLORS.grid, dark),
            ink: resolveCssToken(rootStyle, '--chart-ink', DEFAULT_COLORS.ink, dark),
            muted: resolveCssToken(rootStyle, '--chart-ink-muted', DEFAULT_COLORS.muted, dark),
            hoverBg: resolveCssToken(rootStyle, '--chart-hover-bg', DEFAULT_COLORS.hoverBg, dark),
            hoverBorder: resolveCssToken(rootStyle, '--chart-hover-border', DEFAULT_COLORS.hoverBorder, dark)
        };
    }

    function buildBaseLayout(colors) {
        return {
            font: { family: 'Montserrat, Verdana, Arial, sans-serif', size: 12, color: colors.ink },
            paper_bgcolor: 'rgba(0,0,0,0)',
            plot_bgcolor: 'rgba(0,0,0,0)',
            hoverlabel: {
                bgcolor: colors.hoverBg,
                bordercolor: colors.hoverBorder,
                font: { family: 'Montserrat, Verdana, Arial, sans-serif', size: 12, color: colors.ink }
            }
        };
    }

    function plotChart(el, traces, layout) {
        const plotly = global.Plotly || (typeof Plotly !== 'undefined' ? Plotly : null);
        if (!plotly) return;
        if (typeof plotly.react === 'function') {
            plotly.react(el, traces, layout, BASE_CONFIG);
        } else if (typeof plotly.newPlot === 'function') {
            plotly.newPlot(el, traces, layout, BASE_CONFIG);
        }
    }

    function fmtInt(n) {
        return typeof n === 'number' && Number.isFinite(n) ? Math.round(n).toLocaleString('en-US') : '—';
    }

    function renderAgeBuckets(elId, freshness, totalAuthors, colors, baseLayout) {
        const el = document.getElementById(elId);
        if (!el || !freshness || !Array.isArray(freshness.buckets) || !freshness.buckets.length) {
            return;
        }
        const labels = freshness.buckets.map((b) => b.label);
        const counts = freshness.buckets.map((b) => b.authors || 0);
        const total = totalAuthors || counts.reduce((a, b) => a + b, 0) || 1;
        const pcts = counts.map((c) => `${(100 * c / total).toFixed(1)}%`);
        const barColors = labels.map((lbl) => {
            if (lbl === '365d+') return colors.coral;
            if (lbl === '90–179d' || lbl === '180–364d') return colors.violetMid;
            return colors.teal;
        });

        const trace = {
            x: labels,
            y: counts,
            type: 'bar',
            marker: { color: barColors, line: { width: 0 } },
            customdata: pcts,
            hovertemplate: '<b>%{x}</b><br>%{y:,} authors (%{customdata})<extra></extra>'
        };

        const layout = {
            ...baseLayout,
            margin: { t: 16, r: 16, b: 48, l: 56 },
            height: 290,
            xaxis: {
                title: { text: 'Days since last Google Scholar fetch', standoff: 10, font: { size: 11, color: colors.muted } },
                tickfont: { size: 11, color: colors.ink },
                fixedrange: true
            },
            yaxis: {
                title: { text: 'Authors', font: { size: 11, color: colors.muted } },
                tickfont: { color: colors.ink },
                gridcolor: colors.grid,
                zeroline: false,
                rangemode: 'tozero',
                fixedrange: true
            },
            bargap: 0.25
        };

        plotChart(el, [trace], layout);
    }

    function renderDailyCrawls(elId, freshness, colors, baseLayout) {
        const el = document.getElementById(elId);
        if (!el || !freshness || !Array.isArray(freshness.daily_crawls) || !freshness.daily_crawls.length) {
            return;
        }
        const dates = freshness.daily_crawls.map((d) => d.date);
        const refreshed = freshness.daily_crawls.map((d) => d.refreshed_authors || 0);
        const added = freshness.daily_crawls.map((d) => d.new_authors || 0);

        const traceRefreshed = {
            x: dates,
            y: refreshed,
            type: 'bar',
            name: 'Refreshed',
            marker: { color: colors.violet },
            hovertemplate: '%{x}<br>Refreshed: <b>%{y:,}</b><extra></extra>'
        };
        const traceNew = {
            x: dates,
            y: added,
            type: 'bar',
            name: 'New authors',
            marker: { color: colors.teal },
            hovertemplate: '%{x}<br>New authors: <b>%{y:,}</b><extra></extra>'
        };

        const layout = {
            ...baseLayout,
            barmode: 'stack',
            margin: { t: 16, r: 16, b: 48, l: 56 },
            height: 290,
            legend: {
                orientation: 'h',
                x: 0,
                y: 1.12,
                font: { size: 11, color: colors.ink }
            },
            xaxis: {
                type: 'date',
                tickfont: { size: 11, color: colors.ink },
                fixedrange: true
            },
            yaxis: {
                title: { text: 'Profiles / day', font: { size: 11, color: colors.muted } },
                tickfont: { color: colors.ink },
                gridcolor: colors.grid,
                zeroline: false,
                rangemode: 'tozero',
                fixedrange: true
            }
        };

        plotChart(el, [traceRefreshed, traceNew], layout);
    }

    function renderCohorts(elId, cohorts, colors, baseLayout) {
        const el = document.getElementById(elId);
        if (!el || !Array.isArray(cohorts) || !cohorts.length) {
            return;
        }
        const years = cohorts.map((c) => c.start_year);
        const active = cohorts.map((c) => c.active_authors || 0);
        const other = cohorts.map((c) => Math.max(0, (c.authors || 0) - (c.active_authors || 0)));

        const traceActive = {
            x: years,
            y: active,
            type: 'bar',
            name: 'Active authors',
            marker: { color: colors.violet },
            hovertemplate: 'Cohort %{x}<br>Active authors: <b>%{y:,}</b><extra></extra>'
        };
        const traces = [traceActive];
        if (other.some((v) => v > 0)) {
            traces.push({
                x: years,
                y: other,
                type: 'bar',
                name: 'Other profiled',
                marker: { color: colors.violetSoft },
                hovertemplate: 'Cohort %{x}<br>Other profiled: <b>%{y:,}</b><extra></extra>'
            });
        }

        const minYear = Math.min(...years);
        const maxYear = Math.max(...years);

        const layout = {
            ...baseLayout,
            barmode: 'stack',
            margin: { t: 16, r: 16, b: 46, l: 60 },
            height: 270,
            legend: {
                orientation: 'h',
                x: 0,
                y: 1.13,
                font: { size: 11, color: colors.ink }
            },
            xaxis: {
                title: { text: 'Career-start year (year of first publication)', standoff: 10, font: { size: 11, color: colors.muted } },
                range: [minYear - 1.5, maxYear + 1],
                dtick: 5,
                tickfont: { size: 11, color: colors.ink },
                fixedrange: true
            },
            yaxis: {
                title: { text: 'Authors', font: { size: 11, color: colors.muted } },
                tickfont: { color: colors.ink },
                gridcolor: colors.grid,
                zeroline: false,
                rangemode: 'tozero',
                fixedrange: true
            },
            bargap: 0.15
        };

        plotChart(el, traces, layout);
    }

    function renderTopDomains(elId, domains, colors, baseLayout) {
        const el = document.getElementById(elId);
        if (!el || !Array.isArray(domains) || !domains.length) {
            return;
        }
        const ordered = domains.toReversed();
        const names = ordered.map((d) => d.domain);
        const counts = ordered.map((d) => d.authors || 0);
        const hover = ordered.map((d) => (
            `<b>${d.domain}</b><br>` +
            `${fmtInt(d.authors)} authors<br>` +
            `Median h-index: ${fmtInt(d.median_hindex)}<br>` +
            `Total citations: ${fmtInt(d.total_citations)}`
        ));

        const trace = {
            y: names,
            x: counts,
            type: 'bar',
            orientation: 'h',
            marker: { color: colors.teal },
            hovertext: hover,
            hoverinfo: 'text'
        };

        const layout = {
            ...baseLayout,
            margin: { t: 8, r: 24, b: 40, l: 132 },
            height: Math.max(280, ordered.length * 24 + 48),
            xaxis: {
                title: { text: 'Profiled authors', standoff: 8, font: { size: 11, color: colors.muted } },
                tickfont: { color: colors.ink },
                gridcolor: colors.grid,
                zeroline: false,
                rangemode: 'tozero',
                fixedrange: true
            },
            yaxis: {
                tickfont: { size: 11, color: colors.ink },
                automargin: true,
                fixedrange: true
            },
            bargap: 0.25
        };

        plotChart(el, [trace], layout);
    }

    function renderDashboard(stats) {
        const plotly = global.Plotly || (typeof Plotly !== 'undefined' ? Plotly : null);
        if (!stats || !plotly) {
            return;
        }
        const colors = readChartTheme();
        const baseLayout = buildBaseLayout(colors);
        const total = stats.overview ? stats.overview.total_authors : 0;
        renderAgeBuckets('freshnessAgeChart', stats.freshness, total, colors, baseLayout);
        renderDailyCrawls('dailyCrawlsChart', stats.freshness, colors, baseLayout);
        renderCohorts('cohortsChart', stats.cohorts, colors, baseLayout);
        renderTopDomains('domainsChart', stats.top_domains, colors, baseLayout);
    }

    function bindThemeListener() {
        if (themeListenerBound || !global.matchMedia) return;
        const mql = global.matchMedia('(prefers-color-scheme: dark)');
        if (!mql) return;
        const onSchemeChange = () => {
            if (activeStats) {
                renderDashboard(activeStats);
            }
        };
        if (typeof mql.addEventListener === 'function') {
            themeListenerBound = true;
            mql.addEventListener('change', onSchemeChange);
        } else if (typeof mql.addListener === 'function') {
            themeListenerBound = true;
            mql.addListener(onSchemeChange);
        }
    }

    global.initDatasetDashboard = (stats) => {
        const plotly = global.Plotly || (typeof Plotly !== 'undefined' ? Plotly : null);
        if (!stats || !plotly) {
            return;
        }
        activeStats = stats;
        renderDashboard(activeStats);
        bindThemeListener();
    };
})(typeof window !== 'undefined' ? window : globalThis);

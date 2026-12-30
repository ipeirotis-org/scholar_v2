/**
 * PiP Score — Google Scholar Dataset Dashboard charts (/data)
 *
 * Renders interactive Plotly.js charts from the server-provided `dataset_stats`
 * JSON payload (cached in Firestore by gs_crawler/dataset_stats.py).
 */

(function () {
    'use strict';

    var COLORS = {
        violet: '#57068c',
        violetMid: '#7b5aa6',
        violetLight: '#ab82c5',
        violetSoft: '#d8c5e5',
        teal: '#009b8a',
        tealDeep: '#007a6d',
        coral: '#d9534f',
        grid: '#ece8f0',
        ink: '#333333',
        muted: '#5f6770'
    };

    var BASE_LAYOUT = {
        font: { family: 'Montserrat, Verdana, Arial, sans-serif', size: 12, color: COLORS.ink },
        paper_bgcolor: 'rgba(0,0,0,0)',
        plot_bgcolor: 'rgba(0,0,0,0)',
        hoverlabel: {
            bgcolor: '#ffffff',
            bordercolor: '#d8cce2',
            font: { family: 'Montserrat, Verdana, Arial, sans-serif', size: 12, color: COLORS.ink }
        }
    };

    var BASE_CONFIG = {
        responsive: true,
        displayModeBar: false,
        displaylogo: false
    };

    function fmtInt(n) {
        return typeof n === 'number' && isFinite(n) ? Math.round(n).toLocaleString('en-US') : '—';
    }

    function renderAgeBuckets(elId, freshness, totalAuthors) {
        var el = document.getElementById(elId);
        if (!el || !freshness || !Array.isArray(freshness.buckets) || !freshness.buckets.length) {
            return;
        }
        var labels = freshness.buckets.map(function (b) { return b.label; });
        var counts = freshness.buckets.map(function (b) { return b.authors || 0; });
        var total = totalAuthors || counts.reduce(function (a, b) { return a + b; }, 0) || 1;
        var pcts = counts.map(function (c) { return (100 * c / total).toFixed(1) + '%'; });
        var barColors = labels.map(function (lbl) {
            if (lbl === '365d+') return COLORS.coral;
            if (lbl === '90–179d' || lbl === '180–364d') return COLORS.violetMid;
            return COLORS.teal;
        });

        var trace = {
            x: labels,
            y: counts,
            type: 'bar',
            marker: { color: barColors, line: { width: 0 } },
            customdata: pcts,
            hovertemplate: '<b>%{x}</b><br>%{y:,} authors (%{customdata})<extra></extra>'
        };

        var layout = Object.assign({}, BASE_LAYOUT, {
            margin: { t: 16, r: 16, b: 48, l: 56 },
            height: 290,
            xaxis: {
                title: { text: 'Days since last Google Scholar fetch', standoff: 10, font: { size: 11, color: COLORS.muted } },
                tickfont: { size: 11 },
                fixedrange: true
            },
            yaxis: {
                title: { text: 'Authors', font: { size: 11, color: COLORS.muted } },
                gridcolor: COLORS.grid,
                zeroline: false,
                rangemode: 'tozero',
                fixedrange: true
            },
            bargap: 0.25
        });

        Plotly.newPlot(el, [trace], layout, BASE_CONFIG);
    }

    function renderDailyCrawls(elId, freshness) {
        var el = document.getElementById(elId);
        if (!el || !freshness || !Array.isArray(freshness.daily_crawls) || !freshness.daily_crawls.length) {
            return;
        }
        var dates = freshness.daily_crawls.map(function (d) { return d.date; });
        var refreshed = freshness.daily_crawls.map(function (d) { return d.refreshed_authors || 0; });
        var added = freshness.daily_crawls.map(function (d) { return d.new_authors || 0; });

        var traceRefreshed = {
            x: dates,
            y: refreshed,
            type: 'bar',
            name: 'Refreshed',
            marker: { color: COLORS.violet },
            hovertemplate: '%{x}<br>Refreshed: <b>%{y:,}</b><extra></extra>'
        };
        var traceNew = {
            x: dates,
            y: added,
            type: 'bar',
            name: 'New authors',
            marker: { color: COLORS.teal },
            hovertemplate: '%{x}<br>New authors: <b>%{y:,}</b><extra></extra>'
        };

        var layout = Object.assign({}, BASE_LAYOUT, {
            barmode: 'stack',
            margin: { t: 16, r: 16, b: 48, l: 56 },
            height: 290,
            legend: {
                orientation: 'h',
                x: 0,
                y: 1.12,
                font: { size: 11 }
            },
            xaxis: {
                type: 'date',
                tickfont: { size: 11 },
                fixedrange: true
            },
            yaxis: {
                title: { text: 'Profiles / day', font: { size: 11, color: COLORS.muted } },
                gridcolor: COLORS.grid,
                zeroline: false,
                rangemode: 'tozero',
                fixedrange: true
            }
        });

        Plotly.newPlot(el, [traceRefreshed, traceNew], layout, BASE_CONFIG);
    }

    function renderCohorts(elId, cohorts) {
        var el = document.getElementById(elId);
        if (!el || !Array.isArray(cohorts) || !cohorts.length) {
            return;
        }
        var years = cohorts.map(function (c) { return c.start_year; });
        var active = cohorts.map(function (c) { return c.active_authors || 0; });
        var other = cohorts.map(function (c) {
            return Math.max(0, (c.authors || 0) - (c.active_authors || 0));
        });

        var traceActive = {
            x: years,
            y: active,
            type: 'bar',
            name: 'Active authors',
            marker: { color: COLORS.violet },
            hovertemplate: 'Cohort %{x}<br>Active authors: <b>%{y:,}</b><extra></extra>'
        };
        var traces = [traceActive];
        if (other.some(function (v) { return v > 0; })) {
            traces.push({
                x: years,
                y: other,
                type: 'bar',
                name: 'Other profiled',
                marker: { color: COLORS.violetSoft },
                hovertemplate: 'Cohort %{x}<br>Other profiled: <b>%{y:,}</b><extra></extra>'
            });
        }

        var minYear = Math.min.apply(null, years);
        var maxYear = Math.max.apply(null, years);

        var layout = Object.assign({}, BASE_LAYOUT, {
            barmode: 'stack',
            margin: { t: 16, r: 16, b: 46, l: 60 },
            height: 270,
            legend: {
                orientation: 'h',
                x: 0,
                y: 1.13,
                font: { size: 11 }
            },
            xaxis: {
                title: { text: 'Career-start year (year of first publication)', standoff: 10, font: { size: 11, color: COLORS.muted } },
                range: [minYear - 1.5, maxYear + 1],
                dtick: 5,
                tickfont: { size: 11 },
                fixedrange: true
            },
            yaxis: {
                title: { text: 'Authors', font: { size: 11, color: COLORS.muted } },
                gridcolor: COLORS.grid,
                zeroline: false,
                rangemode: 'tozero',
                fixedrange: true
            },
            bargap: 0.15
        });

        Plotly.newPlot(el, traces, layout, BASE_CONFIG);
    }

    function renderTopDomains(elId, domains) {
        var el = document.getElementById(elId);
        if (!el || !Array.isArray(domains) || !domains.length) {
            return;
        }
        var ordered = domains.slice().reverse();
        var names = ordered.map(function (d) { return d.domain; });
        var counts = ordered.map(function (d) { return d.authors || 0; });
        var hover = ordered.map(function (d) {
            return '<b>' + d.domain + '</b><br>' +
                fmtInt(d.authors) + ' authors<br>' +
                'Median h-index: ' + fmtInt(d.median_hindex) + '<br>' +
                'Total citations: ' + fmtInt(d.total_citations);
        });

        var trace = {
            y: names,
            x: counts,
            type: 'bar',
            orientation: 'h',
            marker: { color: COLORS.teal },
            hovertext: hover,
            hoverinfo: 'text'
        };

        var layout = Object.assign({}, BASE_LAYOUT, {
            margin: { t: 8, r: 24, b: 40, l: 132 },
            height: Math.max(280, ordered.length * 24 + 48),
            xaxis: {
                title: { text: 'Profiled authors', standoff: 8, font: { size: 11, color: COLORS.muted } },
                gridcolor: COLORS.grid,
                zeroline: false,
                rangemode: 'tozero',
                fixedrange: true
            },
            yaxis: {
                tickfont: { size: 11 },
                automargin: true,
                fixedrange: true
            },
            bargap: 0.25
        });

        Plotly.newPlot(el, [trace], layout, BASE_CONFIG);
    }

    window.initDatasetDashboard = function (stats) {
        if (!stats || typeof Plotly === 'undefined') {
            return;
        }
        var total = stats.overview ? stats.overview.total_authors : 0;
        renderAgeBuckets('freshnessAgeChart', stats.freshness, total);
        renderDailyCrawls('dailyCrawlsChart', stats.freshness);
        renderCohorts('cohortsChart', stats.cohorts);
        renderTopDomains('domainsChart', stats.top_domains);
    };
})();

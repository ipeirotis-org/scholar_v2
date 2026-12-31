/**
 * PiP Score — Client-side chart rendering with Plotly.js
 *
 * All chart functions accept a DOM element ID and data array,
 * and render interactive Plotly charts.
 */

((global) => {
    'use strict';

    // NYU brand and chart color fallbacks (light mode defaults when CSS custom properties are unavailable)
    const DEFAULT_COLORS = {
        violet: '#57068c',
        violetLight: '#ab82c5',
        teal: '#009b8a',
        tealDeep: '#007a6d',
        blue: 'rgb(31, 119, 180)',
        red: 'rgb(214, 39, 40)',
        orange: 'rgb(255, 127, 14)',
        grid: '#e0e0e0',
        ink: '#333333',
        inkMuted: '#6c6675',
        hoverBg: '#ffffff',
        hoverBorder: '#d8cce2'
    };

    const PLOT_CONFIG = {
        responsive: true,
        displayModeBar: true,
        modeBarButtonsToRemove: ['lasso2d', 'select2d'],
        displaylogo: false
    };

    const renderedCharts = new Map();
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
            blue: resolveCssToken(rootStyle, '--chart-blue', DEFAULT_COLORS.blue, dark),
            red: resolveCssToken(rootStyle, '--chart-red', DEFAULT_COLORS.red, dark),
            orange: resolveCssToken(rootStyle, '--chart-orange', DEFAULT_COLORS.orange, dark),
            grid: resolveCssToken(rootStyle, '--chart-grid', DEFAULT_COLORS.grid, dark),
            ink: resolveCssToken(rootStyle, '--chart-ink', DEFAULT_COLORS.ink, dark),
            inkMuted: resolveCssToken(rootStyle, '--chart-ink-muted', DEFAULT_COLORS.inkMuted, dark),
            hoverBg: resolveCssToken(rootStyle, '--chart-hover-bg', DEFAULT_COLORS.hoverBg, dark),
            hoverBorder: resolveCssToken(rootStyle, '--chart-hover-border', DEFAULT_COLORS.hoverBorder, dark)
        };
    }

    function buildLayoutDefaults(colors) {
        return {
            font: { family: 'Montserrat, sans-serif', size: 13, color: colors.ink },
            paper_bgcolor: 'rgba(0,0,0,0)',
            plot_bgcolor: 'rgba(0,0,0,0)',
            margin: { t: 50, r: 30, b: 60, l: 60 },
            hoverlabel: {
                bgcolor: colors.hoverBg,
                bordercolor: colors.hoverBorder,
                font: { family: 'Montserrat, sans-serif', size: 12, color: colors.ink }
            }
        };
    }

    function plotChart(elementId, traces, layout) {
        const plotly = global.Plotly || (typeof Plotly !== 'undefined' ? Plotly : null);
        if (!plotly) return;
        if (typeof plotly.react === 'function') {
            plotly.react(elementId, traces, layout, PLOT_CONFIG);
        } else if (typeof plotly.newPlot === 'function') {
            plotly.newPlot(elementId, traces, layout, PLOT_CONFIG);
        }
    }

    function bindThemeListener() {
        if (themeListenerBound || !global.matchMedia) return;
        const mql = global.matchMedia('(prefers-color-scheme: dark)');
        if (!mql) return;
        const rerenderAll = () => {
            const doc = global.document || (typeof document !== 'undefined' ? document : null);
            renderedCharts.forEach((entry) => {
                if (doc && typeof entry.elementId === 'string' && typeof doc.getElementById === 'function' &&
                    !doc.getElementById(entry.elementId)) {
                    return;
                }
                if (entry.type === 'temporal') {
                    drawTemporalPlot(entry.elementId, entry.data, entry.metricKey, entry.percentileKey, entry.title, entry.yLabel);
                } else if (entry.type === 'citation') {
                    drawCitationPlot(entry.elementId, entry.data);
                }
            });
        };
        if (typeof mql.addEventListener === 'function') {
            themeListenerBound = true;
            mql.addEventListener('change', rerenderAll);
        } else if (typeof mql.addListener === 'function') {
            themeListenerBound = true;
            mql.addListener(rerenderAll);
        }
    }

    function drawTemporalPlot(elementId, data, metricKey, percentileKey, title, yLabel) {
        const colors = readChartTheme();
        const years = data.map((d) => d.state_year);
        const values = data.map((d) => d[metricKey]);
        const percentiles = data.map((d) => d[percentileKey]);

        const traceValue = {
            x: years,
            y: values,
            type: 'scatter',
            mode: 'lines+markers',
            name: yLabel,
            marker: { color: colors.blue, size: 6 },
            line: { color: colors.blue, width: 2 },
            hovertemplate: `%{x}: %{y:,.0f}<extra>${yLabel}</extra>`
        };

        const tracePercentile = {
            x: years,
            y: percentiles,
            type: 'scatter',
            mode: 'lines+markers',
            name: 'Percentile',
            yaxis: 'y2',
            marker: { color: colors.red, size: 6, symbol: 'x' },
            line: { color: colors.red, width: 2, dash: 'dash' },
            hovertemplate: '%{x}: %{y:.1f}%<extra>Percentile</extra>'
        };

        const layout = {
            ...buildLayoutDefaults(colors),
            title: { text: title, font: { size: 16, color: colors.ink } },
            xaxis: {
                title: { text: 'Year', font: { color: colors.inkMuted } },
                tickfont: { color: colors.ink },
                gridcolor: colors.grid,
                gridwidth: 1,
                zeroline: false,
                dtick: Math.max(1, Math.round(years.length / 10))
            },
            yaxis: {
                title: { text: yLabel, font: { color: colors.blue } },
                tickfont: { color: colors.blue },
                gridcolor: colors.grid,
                gridwidth: 1,
                zeroline: false,
                rangemode: 'tozero'
            },
            yaxis2: {
                title: { text: 'Percentile', font: { color: colors.red } },
                tickfont: { color: colors.red },
                overlaying: 'y',
                side: 'right',
                range: [0, 100],
                zeroline: false
            },
            legend: {
                orientation: 'h',
                yanchor: 'top',
                y: -0.2,
                xanchor: 'center',
                x: 0.5,
                font: { color: colors.ink }
            },
            margin: { t: 50, r: 60, b: 80, l: 70 }
        };

        plotChart(elementId, [traceValue, tracePercentile], layout);
    }

    /**
     * Temporal metric plot: dual-axis with metric value (left) and percentile (right).
     */
    function renderTemporalPlot(elementId, data, metricKey, percentileKey, title, yLabel) {
        if (!data || data.length === 0) return;

        const values = data.map((d) => d[metricKey]);

        // Check that we have valid data
        const hasValues = values.some((v) => v !== null && v !== undefined);
        if (!hasValues) return;

        renderedCharts.set(elementId, {
            type: 'temporal',
            elementId,
            data,
            metricKey,
            percentileKey,
            title,
            yLabel
        });
        bindThemeListener();
        drawTemporalPlot(elementId, data, metricKey, percentileKey, title, yLabel);
    }

    function drawCitationPlot(elementId, data) {
        const colors = readChartTheme();
        const years = data.map((d) => d.citation_year);
        const yearlyCitations = data.map((d) => d.yearly_citations);
        const percYearly = data.map((d) => (d.perc_yearly_citations || 0) * 100);
        const percCumulative = data.map((d) => (d.perc_cumulative_citations || 0) * 100);

        const traceBars = {
            x: years,
            y: yearlyCitations,
            type: 'bar',
            name: 'Yearly Citations',
            marker: { color: colors.blue, opacity: 0.7 },
            hovertemplate: '%{x}: %{y} citations<extra>Yearly</extra>'
        };

        const tracePercYearly = {
            x: years,
            y: percYearly,
            type: 'scatter',
            mode: 'lines+markers',
            name: 'Yearly Citations Percentile',
            yaxis: 'y2',
            marker: { color: colors.orange, size: 6 },
            line: { color: colors.orange, width: 2 },
            hovertemplate: '%{x}: %{y:.1f}%<extra>Yearly %ile</extra>'
        };

        const tracePercCumul = {
            x: years,
            y: percCumulative,
            type: 'scatter',
            mode: 'lines+markers',
            name: 'Cumulative Citations Percentile',
            yaxis: 'y2',
            marker: { color: colors.red, size: 6 },
            line: { color: colors.red, width: 2 },
            hovertemplate: '%{x}: %{y:.1f}%<extra>Cumulative %ile</extra>'
        };

        const layout = {
            ...buildLayoutDefaults(colors),
            title: { text: 'Citations Over Time', font: { size: 16, color: colors.ink } },
            xaxis: {
                title: { text: 'Citation Year', font: { color: colors.inkMuted } },
                tickfont: { color: colors.ink },
                gridcolor: colors.grid,
                gridwidth: 1
            },
            yaxis: {
                title: { text: 'Yearly Citations', font: { color: colors.blue } },
                tickfont: { color: colors.blue },
                gridcolor: colors.grid,
                gridwidth: 1,
                rangemode: 'tozero'
            },
            yaxis2: {
                title: { text: '% Citations', font: { color: colors.red } },
                tickfont: { color: colors.red },
                overlaying: 'y',
                side: 'right',
                range: [0, 100],
                zeroline: false
            },
            legend: {
                orientation: 'h',
                yanchor: 'top',
                y: -0.2,
                xanchor: 'center',
                x: 0.5,
                font: { color: colors.ink }
            },
            barmode: 'group',
            margin: { t: 50, r: 60, b: 80, l: 70 }
        };

        plotChart(elementId, [traceBars, tracePercYearly, tracePercCumul], layout);
    }

    /**
     * Publication citation plot: yearly citations (bar) + percentile lines.
     */
    function renderCitationPlot(elementId, data) {
        if (!data || data.length === 0) return;

        renderedCharts.set(elementId, {
            type: 'citation',
            elementId,
            data
        });
        bindThemeListener();
        drawCitationPlot(elementId, data);
    }

    global.renderTemporalPlot = renderTemporalPlot;
    global.renderCitationPlot = renderCitationPlot;
})(typeof window !== 'undefined' ? window : globalThis);

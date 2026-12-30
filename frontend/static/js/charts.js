/**
 * PiP Score — Client-side chart rendering with Plotly.js
 *
 * All chart functions accept a DOM element ID and data array,
 * and render interactive Plotly charts.
 */

((global) => {
    'use strict';

    // NYU brand colors
    const COLORS = {
        violet: '#57068c',
        violetLight: '#ab82c5',
        teal: '#009b8a',
        tealDeep: '#007a6d',
        blue: 'rgb(31, 119, 180)',
        red: 'rgb(214, 39, 40)',
        orange: 'rgb(255, 127, 14)',
        gray: '#e0e0e0'
    };

    const PLOT_LAYOUT_DEFAULTS = {
        font: { family: 'Montserrat, sans-serif', size: 13 },
        paper_bgcolor: 'rgba(0,0,0,0)',
        plot_bgcolor: 'rgba(0,0,0,0)',
        margin: { t: 50, r: 30, b: 60, l: 60 },
        hoverlabel: { font: { family: 'Montserrat, sans-serif', size: 12 } }
    };

    const PLOT_CONFIG = {
        responsive: true,
        displayModeBar: true,
        modeBarButtonsToRemove: ['lasso2d', 'select2d'],
        displaylogo: false
    };


    /**
     * Temporal metric plot: dual-axis with metric value (left) and percentile (right).
     */
    function renderTemporalPlot(elementId, data, metricKey, percentileKey, title, yLabel) {
        if (!data || data.length === 0) return;

        const years = data.map((d) => d.state_year);
        const values = data.map((d) => d[metricKey]);
        const percentiles = data.map((d) => d[percentileKey]);

        // Check that we have valid data
        const hasValues = values.some((v) => v !== null && v !== undefined);
        if (!hasValues) return;

        const traceValue = {
            x: years,
            y: values,
            type: 'scatter',
            mode: 'lines+markers',
            name: yLabel,
            marker: { color: COLORS.blue, size: 6 },
            line: { color: COLORS.blue, width: 2 },
            hovertemplate: `%{x}: %{y:,.0f}<extra>${yLabel}</extra>`
        };

        const tracePercentile = {
            x: years,
            y: percentiles,
            type: 'scatter',
            mode: 'lines+markers',
            name: 'Percentile',
            yaxis: 'y2',
            marker: { color: COLORS.red, size: 6, symbol: 'x' },
            line: { color: COLORS.red, width: 2, dash: 'dash' },
            hovertemplate: '%{x}: %{y:.1f}%<extra>Percentile</extra>'
        };

        const layout = {
            ...PLOT_LAYOUT_DEFAULTS,
            title: { text: title, font: { size: 16 } },
            xaxis: {
                title: 'Year',
                gridcolor: COLORS.gray,
                gridwidth: 1,
                zeroline: false,
                dtick: Math.max(1, Math.round(years.length / 10))
            },
            yaxis: {
                title: { text: yLabel, font: { color: COLORS.blue } },
                tickfont: { color: COLORS.blue },
                gridcolor: COLORS.gray,
                gridwidth: 1,
                zeroline: false,
                rangemode: 'tozero'
            },
            yaxis2: {
                title: { text: 'Percentile', font: { color: COLORS.red } },
                tickfont: { color: COLORS.red },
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
                x: 0.5
            },
            margin: { t: 50, r: 60, b: 80, l: 70 }
        };

        Plotly.newPlot(elementId, [traceValue, tracePercentile], layout, PLOT_CONFIG);
    }


    /**
     * Publication citation plot: yearly citations (bar) + percentile lines.
     */
    function renderCitationPlot(elementId, data) {
        if (!data || data.length === 0) return;

        const years = data.map((d) => d.citation_year);
        const yearlyCitations = data.map((d) => d.yearly_citations);
        const percYearly = data.map((d) => (d.perc_yearly_citations || 0) * 100);
        const percCumulative = data.map((d) => (d.perc_cumulative_citations || 0) * 100);

        const traceBars = {
            x: years,
            y: yearlyCitations,
            type: 'bar',
            name: 'Yearly Citations',
            marker: { color: COLORS.blue, opacity: 0.7 },
            hovertemplate: '%{x}: %{y} citations<extra>Yearly</extra>'
        };

        const tracePercYearly = {
            x: years,
            y: percYearly,
            type: 'scatter',
            mode: 'lines+markers',
            name: 'Yearly Citations Percentile',
            yaxis: 'y2',
            marker: { color: COLORS.orange, size: 6 },
            line: { color: COLORS.orange, width: 2 },
            hovertemplate: '%{x}: %{y:.1f}%<extra>Yearly %ile</extra>'
        };

        const tracePercCumul = {
            x: years,
            y: percCumulative,
            type: 'scatter',
            mode: 'lines+markers',
            name: 'Cumulative Citations Percentile',
            yaxis: 'y2',
            marker: { color: COLORS.red, size: 6 },
            line: { color: COLORS.red, width: 2 },
            hovertemplate: '%{x}: %{y:.1f}%<extra>Cumulative %ile</extra>'
        };

        const layout = {
            ...PLOT_LAYOUT_DEFAULTS,
            title: { text: 'Citations Over Time', font: { size: 16 } },
            xaxis: {
                title: 'Citation Year',
                gridcolor: COLORS.gray,
                gridwidth: 1
            },
            yaxis: {
                title: { text: 'Yearly Citations', font: { color: COLORS.blue } },
                tickfont: { color: COLORS.blue },
                gridcolor: COLORS.gray,
                gridwidth: 1,
                rangemode: 'tozero'
            },
            yaxis2: {
                title: { text: '% Citations', font: { color: COLORS.red } },
                tickfont: { color: COLORS.red },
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
                x: 0.5
            },
            barmode: 'group',
            margin: { t: 50, r: 60, b: 80, l: 70 }
        };

        Plotly.newPlot(elementId, [traceBars, tracePercYearly, tracePercCumul], layout, PLOT_CONFIG);
    }

    global.renderTemporalPlot = renderTemporalPlot;
    global.renderCitationPlot = renderCitationPlot;
})(typeof window !== 'undefined' ? window : globalThis);

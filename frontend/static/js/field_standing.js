/**
 * PiP Score — dual-axis field-normalized standing curve on /field.
 *
 * Renders the 40-class field-normalized standing curve g^(F)(theta) across
 * within-field citation-percentile thresholds theta = 0, 0.025, ..., 0.975,
 * shaded above cutoff tau (default 0.50), alongside the author's dashed
 * all-field standing curve when available so readers can see how field
 * normalization shifts the standing curve.
 */
((window, document) => {
    'use strict';

    const DEFAULT_COLOR = {
        accent: '#57068c',
        areaFill: 'rgba(87, 6, 140, 0.12)',
        uncountedLine: '#9e97a8',
        uncountedFill: 'rgba(189, 184, 196, 0.14)',
        overall: '#6c6675',
        ink: '#333333',
        inkMuted: '#6c6675',
        grid: '#ececec',
        line: '#d7d3de',
        surface: '#ffffff',
        hoverBg: '#ffffff',
        hoverBorder: '#d8cce2'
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
            areaFill: resolveCssToken(rootStyle, '--chart-area-fill', DEFAULT_COLOR.areaFill, dark),
            uncountedLine: resolveCssToken(rootStyle, '--chart-uncounted-line', DEFAULT_COLOR.uncountedLine, dark),
            uncountedFill: resolveCssToken(rootStyle, '--chart-uncounted-fill', DEFAULT_COLOR.uncountedFill, dark),
            overall: resolveCssToken(rootStyle, '--chart-ink-muted', DEFAULT_COLOR.overall, dark),
            ink: resolveCssToken(rootStyle, '--chart-ink', DEFAULT_COLOR.ink, dark),
            inkMuted: resolveCssToken(rootStyle, '--chart-ink-muted', DEFAULT_COLOR.inkMuted, dark),
            grid: resolveCssToken(rootStyle, '--chart-grid', DEFAULT_COLOR.grid, dark),
            line: resolveCssToken(rootStyle, '--chart-line', DEFAULT_COLOR.line, dark),
            surface: resolveCssToken(rootStyle, '--chart-surface', DEFAULT_COLOR.surface, dark),
            hoverBg: resolveCssToken(rootStyle, '--chart-hover-bg', DEFAULT_COLOR.hoverBg, dark),
            hoverBorder: resolveCssToken(rootStyle, '--chart-hover-border', DEFAULT_COLOR.hoverBorder, dark)
        };
    }

    function fmtTau(tau) {
        return (Math.round(tau * 40) / 40).toFixed(3);
    }

    function escapeHtml(s) {
        return String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
    }

    function clampCurve(raw) {
        if (!Array.isArray(raw) || raw.length !== 40) { return null; }
        return raw.map((v) => Math.max(0, Math.min(1, Number(v) || 0)));
    }

    function scoreAtTau(curve, jStart) {
        if (!curve) { return null; }
        let sum = 0;
        let count = 0;
        for (let j = jStart; j < 40; j++) {
            sum += curve[j];
            count += 1;
        }
        return count > 0 ? sum / count : 0;
    }

    function buildStepPoints(curve, startIdx, endIdx) {
        const xs = [];
        const ys = [];
        for (let j = startIdx; j < endIdx; j++) {
            const x0 = j / 40;
            const x1 = (j + 1) / 40;
            xs.push(x0, x1);
            ys.push(curve[j], curve[j]);
        }
        return { x: xs, y: ys };
    }

    function initFieldStanding(opts) {
        const chartEl = document.getElementById(opts.chartId);
        const fieldCurve = clampCurve(opts.fieldCurve);
        if (!chartEl || !fieldCurve || !window.Plotly) { return null; }

        const overallCurve = clampCurve(opts.overallCurve);
        const fieldName = opts.fieldName || 'this field';
        const slider = opts.tauSliderId ? document.getElementById(opts.tauSliderId) : null;
        const tauReadout = opts.tauReadoutId ? document.getElementById(opts.tauReadoutId) : null;
        const scoreReadout = opts.tauScoreReadoutId ? document.getElementById(opts.tauScoreReadoutId) : null;
        const presetButtons = document.querySelectorAll('[data-field-tau-preset]');

        const state = { tau: 0.5 };

        function updateReadout(jStart, tau) {
            const fieldScore = scoreAtTau(fieldCurve, jStart);
            const overallScore = scoreAtTau(overallCurve, jStart);
            if (tauReadout) {
                tauReadout.textContent = fmtTau(tau);
            }
            if (scoreReadout) {
                const parts = [`Field PiP(${fmtTau(tau)}) = ${fieldScore.toFixed(4)}`];
                if (overallScore !== null) {
                    parts.push(`All-field PiP(${fmtTau(tau)}) = ${overallScore.toFixed(4)}`);
                }
                scoreReadout.textContent = parts.join(' · ');
            }
            presetButtons.forEach((btn) => {
                const v = Number.parseFloat(btn.getAttribute('data-field-tau-preset'));
                const active = Math.abs(v - tau) < 1e-6;
                btn.classList.toggle('is-active', active);
                btn.setAttribute('aria-pressed', active ? 'true' : 'false');
            });
        }

        function render() {
            const color = readChartTheme();
            const jStart = Math.min(39, Math.max(0, Math.round(state.tau * 40)));
            const tau = jStart / 40;
            updateReadout(jStart, tau);

            const traces = [];
            const safeField = escapeHtml(fieldName);

            if (jStart > 0) {
                const left = buildStepPoints(fieldCurve, 0, jStart);
                traces.push({
                    x: left.x,
                    y: left.y,
                    type: 'scatter',
                    mode: 'lines',
                    name: 'Below cutoff (\u03c4)',
                    showlegend: false,
                    fill: 'tozeroy',
                    fillcolor: color.uncountedFill,
                    line: { color: color.uncountedLine, width: 2 },
                    hovertemplate: `Within ${safeField}<br>Threshold \u03b8 = %{x:.3f}<br>Peer standing = %{y:.3f}<extra></extra>`
                });
            }

            const right = buildStepPoints(fieldCurve, jStart, 40);
            traces.push({
                x: right.x,
                y: right.y,
                type: 'scatter',
                mode: 'lines',
                name: `Within ${fieldName}`,
                fill: 'tozeroy',
                fillcolor: color.areaFill,
                line: { color: color.accent, width: 2.6 },
                hovertemplate: `Within ${safeField}<br>Threshold \u03b8 = %{x:.3f}<br>Peer standing = %{y:.3f}<extra></extra>`
            });

            if (overallCurve) {
                const allPts = buildStepPoints(overallCurve, 0, 40);
                traces.push({
                    x: allPts.x,
                    y: allPts.y,
                    type: 'scatter',
                    mode: 'lines',
                    name: 'Across all fields',
                    line: { color: color.overall, width: 2, dash: 'dash' },
                    hovertemplate: 'Across all fields<br>Threshold \u03b8 = %{x:.3f}<br>Peer standing = %{y:.3f}<extra></extra>'
                });
            }

            const narrow = (chartEl.clientWidth || window.innerWidth || 800) < 520;
            const layout = {
                margin: narrow
                    ? { t: 28, r: 14, b: 56, l: 60 }
                    : { t: 28, r: 22, b: 56, l: 76 },
                height: narrow ? 300 : 340,
                paper_bgcolor: 'rgba(0,0,0,0)',
                plot_bgcolor: 'rgba(0,0,0,0)',
                font: { family: 'Montserrat, sans-serif', size: 12, color: color.ink },
                hovermode: 'x unified',
                hoverlabel: {
                    bgcolor: color.hoverBg,
                    bordercolor: color.hoverBorder,
                    font: { family: 'Montserrat, sans-serif', size: 12, color: color.ink }
                },
                showlegend: Boolean(overallCurve),
                legend: {
                    orientation: 'h',
                    x: 0,
                    y: 1.12,
                    font: { size: 11, color: color.inkMuted }
                },
                xaxis: {
                    title: { text: 'Within-field citation percentile threshold (\u03b8)', standoff: 10 },
                    range: [0, 1],
                    dtick: 0.25,
                    gridcolor: color.grid,
                    zeroline: false,
                    automargin: false
                },
                yaxis: {
                    title: {
                        text: narrow ? 'Peer standing' : 'Share of field peers<br>ranked below',
                        standoff: narrow ? 6 : 8
                    },
                    range: [0, 1.02],
                    dtick: 0.25,
                    gridcolor: color.grid,
                    zeroline: false,
                    automargin: false
                },
                shapes: [
                    {
                        type: 'line',
                        x0: tau,
                        x1: tau,
                        y0: 0,
                        y1: 1,
                        line: { color: color.accent, width: 1.4, dash: 'dot' }
                    },
                    {
                        type: 'line',
                        x0: 0,
                        x1: 1,
                        y0: 0.5,
                        y1: 0.5,
                        line: { color: color.line, width: 1, dash: 'dot' }
                    }
                ]
            };

            window.Plotly.react(chartEl, traces, layout, {
                displayModeBar: false,
                responsive: true
            });
        }

        function setTau(nextTau) {
            const clamped = Math.min(0.95, Math.max(0, Number(nextTau) || 0));
            state.tau = Math.round(clamped * 40) / 40;
            if (slider) { slider.value = String(state.tau); }
            render();
        }

        if (slider) {
            slider.addEventListener('input', () => {
                setTau(Number.parseFloat(slider.value));
            });
        }
        presetButtons.forEach((btn) => {
            btn.addEventListener('click', () => {
                setTau(Number.parseFloat(btn.getAttribute('data-field-tau-preset')));
            });
        });

        if (window.matchMedia) {
            const mql = window.matchMedia('(prefers-color-scheme: dark)');
            if (mql && typeof mql.addEventListener === 'function') {
                mql.addEventListener('change', render);
            } else if (mql && typeof mql.addListener === 'function') {
                mql.addListener(render);
            }
        }

        render();
        return { setTau, render, scoreAtTau: (t) => scoreAtTau(fieldCurve, Math.round(t * 40)) };
    }

    window.initFieldStanding = initFieldStanding;
})(window, document);

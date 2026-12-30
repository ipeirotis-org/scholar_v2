/**
 * PiP Score — dual-axis field-normalized standing curve on /field.
 *
 * Renders the 40-class field-normalized standing curve g^(F)(theta) across
 * within-field citation-percentile thresholds theta = 0, 0.025, ..., 0.975,
 * shaded above cutoff tau (default 0.50), alongside the author's dashed
 * all-field standing curve when available so readers can see how field
 * normalization shifts the standing curve.
 */
(function (window, document) {
    'use strict';

    var COLOR = {
        accent: '#57068c',
        areaFill: 'rgba(87, 6, 140, 0.12)',
        uncountedLine: '#9e97a8',
        uncountedFill: 'rgba(189, 184, 196, 0.14)',
        overall: '#6c6675',
        ink: '#333333',
        inkMuted: '#6c6675',
        grid: '#ececec',
        surface: '#ffffff'
    };

    function fmtTau(tau) {
        return (Math.round(tau * 40) / 40).toFixed(3);
    }

    function escapeHtml(s) {
        return String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
    }

    function clampCurve(raw) {
        if (!Array.isArray(raw) || raw.length !== 40) { return null; }
        return raw.map(function (v) { return Math.max(0, Math.min(1, Number(v) || 0)); });
    }

    function scoreAtTau(curve, jStart) {
        if (!curve) { return null; }
        var sum = 0;
        var count = 0;
        for (var j = jStart; j < 40; j++) {
            sum += curve[j];
            count += 1;
        }
        return count > 0 ? sum / count : 0;
    }

    function buildStepPoints(curve, startIdx, endIdx) {
        var xs = [];
        var ys = [];
        for (var j = startIdx; j < endIdx; j++) {
            var x0 = j / 40;
            var x1 = (j + 1) / 40;
            xs.push(x0, x1);
            ys.push(curve[j], curve[j]);
        }
        return { x: xs, y: ys };
    }

    function initFieldStanding(opts) {
        var chartEl = document.getElementById(opts.chartId);
        var fieldCurve = clampCurve(opts.fieldCurve);
        if (!chartEl || !fieldCurve || !window.Plotly) { return null; }

        var overallCurve = clampCurve(opts.overallCurve);
        var fieldName = opts.fieldName || 'this field';
        var slider = opts.tauSliderId ? document.getElementById(opts.tauSliderId) : null;
        var tauReadout = opts.tauReadoutId ? document.getElementById(opts.tauReadoutId) : null;
        var scoreReadout = opts.tauScoreReadoutId ? document.getElementById(opts.tauScoreReadoutId) : null;
        var presetButtons = document.querySelectorAll('[data-field-tau-preset]');

        var state = { tau: 0.5 };

        function updateReadout(jStart, tau) {
            var fieldScore = scoreAtTau(fieldCurve, jStart);
            var overallScore = scoreAtTau(overallCurve, jStart);
            if (tauReadout) {
                tauReadout.textContent = fmtTau(tau);
            }
            if (scoreReadout) {
                var parts = ['Field PiP(' + fmtTau(tau) + ') = ' + fieldScore.toFixed(4)];
                if (overallScore !== null) {
                    parts.push('All-field PiP(' + fmtTau(tau) + ') = ' + overallScore.toFixed(4));
                }
                scoreReadout.textContent = parts.join(' · ');
            }
            Array.prototype.forEach.call(presetButtons, function (btn) {
                var v = parseFloat(btn.getAttribute('data-field-tau-preset'));
                var active = Math.abs(v - tau) < 1e-6;
                btn.classList.toggle('is-active', active);
                btn.setAttribute('aria-pressed', active ? 'true' : 'false');
            });
        }

        function render() {
            var jStart = Math.min(39, Math.max(0, Math.round(state.tau * 40)));
            var tau = jStart / 40;
            updateReadout(jStart, tau);

            var traces = [];
            var safeField = escapeHtml(fieldName);

            if (jStart > 0) {
                var left = buildStepPoints(fieldCurve, 0, jStart);
                traces.push({
                    x: left.x,
                    y: left.y,
                    type: 'scatter',
                    mode: 'lines',
                    name: 'Below cutoff (\u03c4)',
                    showlegend: false,
                    fill: 'tozeroy',
                    fillcolor: COLOR.uncountedFill,
                    line: { color: COLOR.uncountedLine, width: 2 },
                    hovertemplate: 'Within ' + safeField + '<br>Threshold \u03b8 = %{x:.3f}<br>Peer standing = %{y:.3f}<extra></extra>'
                });
            }

            var right = buildStepPoints(fieldCurve, jStart, 40);
            traces.push({
                x: right.x,
                y: right.y,
                type: 'scatter',
                mode: 'lines',
                name: 'Within ' + fieldName,
                fill: 'tozeroy',
                fillcolor: COLOR.areaFill,
                line: { color: COLOR.accent, width: 2.6 },
                hovertemplate: 'Within ' + safeField + '<br>Threshold \u03b8 = %{x:.3f}<br>Peer standing = %{y:.3f}<extra></extra>'
            });

            if (overallCurve) {
                var allPts = buildStepPoints(overallCurve, 0, 40);
                traces.push({
                    x: allPts.x,
                    y: allPts.y,
                    type: 'scatter',
                    mode: 'lines',
                    name: 'Across all fields',
                    line: { color: COLOR.overall, width: 2, dash: 'dash' },
                    hovertemplate: 'Across all fields<br>Threshold \u03b8 = %{x:.3f}<br>Peer standing = %{y:.3f}<extra></extra>'
                });
            }

            var narrow = (chartEl.clientWidth || window.innerWidth || 800) < 520;
            var layout = {
                margin: narrow
                    ? { t: 28, r: 14, b: 56, l: 60 }
                    : { t: 28, r: 22, b: 56, l: 76 },
                height: narrow ? 300 : 340,
                paper_bgcolor: COLOR.surface,
                plot_bgcolor: COLOR.surface,
                font: { family: 'Montserrat, sans-serif', size: 12, color: COLOR.ink },
                hovermode: 'x unified',
                showlegend: Boolean(overallCurve),
                legend: {
                    orientation: 'h',
                    x: 0,
                    y: 1.12,
                    font: { size: 11, color: COLOR.inkMuted }
                },
                xaxis: {
                    title: { text: 'Within-field citation percentile threshold (\u03b8)', standoff: 10 },
                    range: [0, 1],
                    dtick: 0.25,
                    gridcolor: COLOR.grid,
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
                    gridcolor: COLOR.grid,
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
                        line: { color: COLOR.accent, width: 1.4, dash: 'dot' }
                    },
                    {
                        type: 'line',
                        x0: 0,
                        x1: 1,
                        y0: 0.5,
                        y1: 0.5,
                        line: { color: '#d7d3de', width: 1, dash: 'dot' }
                    }
                ]
            };

            window.Plotly.react(chartEl, traces, layout, {
                displayModeBar: false,
                responsive: true
            });
        }

        function setTau(nextTau) {
            var clamped = Math.min(0.95, Math.max(0, Number(nextTau) || 0));
            state.tau = Math.round(clamped * 40) / 40;
            if (slider) { slider.value = String(state.tau); }
            render();
        }

        if (slider) {
            slider.addEventListener('input', function () {
                setTau(parseFloat(slider.value));
            });
        }
        Array.prototype.forEach.call(presetButtons, function (btn) {
            btn.addEventListener('click', function () {
                setTau(parseFloat(btn.getAttribute('data-field-tau-preset')));
            });
        });

        render();
        return { setTau: setTau, render: render, scoreAtTau: function (t) { return scoreAtTau(fieldCurve, Math.round(t * 40)); } };
    }

    window.initFieldStanding = initFieldStanding;
})(window, document);

// Author tables (templates/_author_table.html): the whole row links to the
// results page, with a loading overlay while the next page is fetched.
// Text cut off with an ellipsis is marked (full text as a tooltip), and a
// click on it expands that row in place instead of navigating.
// Column headers sort the rows.
// showLoadingOverlay is also used by the homepage search.
(() => {
    'use strict';

    function showLoadingOverlay() {
        if (document.getElementById('loadingOverlay')) return;
        const overlay = document.createElement('div');
        overlay.id = 'loadingOverlay';
        overlay.className = 'loading-overlay';

        const spinner = document.createElement('progress');
        spinner.className = 'loading-spinner';
        spinner.setAttribute('aria-label', 'Loading');

        const text = document.createElement('p');
        text.className = 'loading-overlay-text';
        text.textContent = 'Loading author statistics...';

        overlay.append(spinner, text);
        document.body.append(overlay);
    }
    window.showLoadingOverlay = showLoadingOverlay;

    function reorderRows(tbody, rows) {
        const move = Object.hasOwn(Element.prototype, 'moveBefore')
            ? (row) => tbody.moveBefore(row, null)
            : (row) => tbody.append(row);
        for (const row of rows) move(row);
    }

    function markTruncated() {
        document.querySelectorAll('.author-table td.cell-text').forEach((cell) => {
            if (cell.closest('tr').classList.contains('is-expanded')) return;
            const cut = cell.scrollWidth > cell.clientWidth + 1;
            cell.classList.toggle('is-truncated', cut);
            if (cut) cell.title = cell.textContent.trim();
            else cell.removeAttribute('title');
        });
    }

    function initAuthorTables() {
        document.querySelectorAll('.author-table tbody tr[data-href]').forEach((row) => {
            row.addEventListener('click', (e) => {
                const link = e.target.closest('a');
                const cell = e.target.closest('td');
                // A click on cut-off text (not on the name link) expands or collapses the row.
                if (!link && cell && cell.classList.contains('cell-text') &&
                    (cell.classList.contains('is-truncated') || row.classList.contains('is-expanded'))) {
                    row.classList.toggle('is-expanded');
                    if (!row.classList.contains('is-expanded')) markTruncated();
                    return;
                }
                // Modified clicks on the name link open a new tab; leave those alone.
                if (link && (e.ctrlKey || e.metaKey || e.shiftKey || e.button !== 0)) return;
                showLoadingOverlay();
                if (!link) window.location.href = row.dataset.href;
            });
        });

        // "See more" buttons show the rows a table hides at first, and hide them again.
        document.querySelectorAll('.author-table-toggle').forEach((button) => {
            const table = document.getElementById(button.getAttribute('aria-controls'));
            if (!table) return;
            const moreLabel = button.textContent;
            button.addEventListener('click', () => {
                const expand = button.getAttribute('aria-expanded') !== 'true';
                table.querySelectorAll('tr[data-extra]').forEach((row) => { row.hidden = !expand; });
                button.setAttribute('aria-expanded', String(expand));
                button.textContent = expand ? 'Show fewer' : moreLabel;
                markTruncated();
            });
        });

        // Column headers sort the rows. Cells carry the value in data-sort; rows without one go
        // last in either direction. A number column starts with the largest first, except the
        // rank and career-start columns (data-sort-kind="num-asc"), which start with the smallest.
        // A table that shows only its first rows (data-initial) keeps showing that many after a
        // sort, unless "See more" has expanded it.
        const tables = document.querySelectorAll('.author-table');
        tables.forEach((table) => {
            const headers = table.querySelectorAll('th[data-sort-key]');
            const tbody = table.querySelector('tbody');
            if (!tbody) return;

            function cellValue(row, index, numeric) {
                const cell = row.children[index];
                const raw = cell ? cell.getAttribute('data-sort') : '';
                if (raw === null || raw === '') return null;
                if (!numeric) return raw;
                const n = Number.parseFloat(raw);
                return Number.isNaN(n) ? null : n;
            }

            headers.forEach((th) => {
                const button = th.querySelector('.th-sort');
                if (!button) return;
                button.addEventListener('click', () => {
                    const kind = th.getAttribute('data-sort-kind');
                    const numeric = kind !== 'text';
                    const current = th.getAttribute('aria-sort');
                    const first = kind === 'num' ? 'descending' : 'ascending';
                    const next = current === 'none' ? first
                        : (current === 'ascending' ? 'descending' : 'ascending');
                    const sign = next === 'ascending' ? 1 : -1;
                    const index = Array.from(th.parentNode.children).indexOf(th);
                    const rows = Array.from(tbody.rows);
                    const order = rows.map((row, i) => ({ row, i, v: cellValue(row, index, numeric) }));
                    order.sort((a, b) => {
                        if (a.v === null || b.v === null) {
                            if (a.v === b.v) return a.i - b.i;
                            return a.v === null ? 1 : -1;
                        }
                        if (a.v < b.v) return -sign;
                        if (a.v > b.v) return sign;
                        return a.i - b.i;
                    });
                    reorderRows(tbody, order.map((item) => item.row));

                    headers.forEach((other) => { other.setAttribute('aria-sort', 'none'); });
                    th.setAttribute('aria-sort', next);

                    const initial = Number.parseInt(table.getAttribute('data-initial'), 10);
                    if (initial) {
                        const toggle = document.querySelector(`.author-table-toggle[aria-controls="${table.id}"]`);
                        const expanded = toggle && toggle.getAttribute('aria-expanded') === 'true';
                        order.forEach((item, position) => {
                            const extra = position >= initial;
                            if (extra) item.row.setAttribute('data-extra', '');
                            else item.row.removeAttribute('data-extra');
                            item.row.hidden = extra && !expanded;
                        });
                    }

                    const statusEl = table.id ? document.getElementById(`${table.id}SortStatus`) : null;
                    if (statusEl) {
                        const fullLabelEl = button.querySelector('.d-md-inline');
                        const label = (fullLabelEl ? fullLabelEl.textContent : button.textContent).trim();
                        const noun = order.length === 1 ? 'author' : 'authors';
                        statusEl.textContent = `Sorted by ${label}, ${next}, ${order.length} ${noun}`;
                    }

                    markTruncated();
                });
            });
        });

        if (typeof ResizeObserver === 'function' && tables.length) {
            const observer = new ResizeObserver(markTruncated);
            tables.forEach((table) => observer.observe(table));
        } else {
            let resizeTimer = null;
            window.addEventListener('resize', () => {
                clearTimeout(resizeTimer);
                resizeTimer = setTimeout(markTruncated, 150);
            });
        }
        markTruncated();
    }

    if (document.readyState === 'loading') {
        document.addEventListener('DOMContentLoaded', initAuthorTables);
    } else {
        initAuthorTables();
    }

    // Remove the overlay when returning via the browser's back/forward buttons.
    window.addEventListener('pageshow', () => {
        const overlay = document.getElementById('loadingOverlay');
        if (overlay) overlay.remove();
    });
})();

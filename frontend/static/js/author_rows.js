// Author tables (templates/_author_table.html): the whole row links to the
// results page, with a loading overlay while the next page is fetched.
// Text cut off with an ellipsis is marked (full text as a tooltip), and a
// click on it expands that row in place instead of navigating.
// Column headers sort the rows.
// showLoadingOverlay is also used by the homepage search.
(function() {
    function showLoadingOverlay() {
        if (document.getElementById('loadingOverlay')) return;
        var overlay = document.createElement('div');
        overlay.id = 'loadingOverlay';
        overlay.style.cssText = 'position:fixed;top:0;left:0;width:100%;height:100%;background:rgba(255,255,255,0.9);z-index:9999;display:flex;align-items:center;justify-content:center;flex-direction:column;';
        overlay.innerHTML = '<div class="spinner-border text-primary" role="status" style="width:3rem;height:3rem;"><span class="sr-only">Loading...</span></div><p class="mt-3" style="font-size:1.1rem;color:#333;">Loading author statistics...</p>';
        document.body.appendChild(overlay);
    }
    window.showLoadingOverlay = showLoadingOverlay;

    function markTruncated() {
        document.querySelectorAll('.author-table td.cell-text').forEach(function(cell) {
            if (cell.closest('tr').classList.contains('is-expanded')) return;
            var cut = cell.scrollWidth > cell.clientWidth + 1;
            cell.classList.toggle('is-truncated', cut);
            if (cut) cell.title = cell.textContent.trim();
            else cell.removeAttribute('title');
        });
    }

    document.querySelectorAll('.author-table tbody tr[data-href]').forEach(function(row) {
        row.addEventListener('click', function(e) {
            var link = e.target.closest('a');
            var cell = e.target.closest('td');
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
    document.querySelectorAll('.author-table-toggle').forEach(function(button) {
        var table = document.getElementById(button.getAttribute('aria-controls'));
        if (!table) return;
        var moreLabel = button.textContent;
        button.addEventListener('click', function() {
            var expand = button.getAttribute('aria-expanded') !== 'true';
            table.querySelectorAll('tr[data-extra]').forEach(function(row) { row.hidden = !expand; });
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
    document.querySelectorAll('.author-table').forEach(function(table) {
        var headers = table.querySelectorAll('th[data-sort-key]');
        var tbody = table.querySelector('tbody');
        if (!tbody) return;

        function cellValue(row, index, numeric) {
            var cell = row.children[index];
            var raw = cell ? cell.getAttribute('data-sort') : '';
            if (raw === null || raw === '') return null;
            if (!numeric) return raw;
            var n = parseFloat(raw);
            return isNaN(n) ? null : n;
        }

        headers.forEach(function(th) {
            var button = th.querySelector('.th-sort');
            if (!button) return;
            button.addEventListener('click', function() {
                var kind = th.getAttribute('data-sort-kind');
                var numeric = kind !== 'text';
                var current = th.getAttribute('aria-sort');
                var first = kind === 'num' ? 'descending' : 'ascending';
                var next = current === 'none' ? first
                    : (current === 'ascending' ? 'descending' : 'ascending');
                var sign = next === 'ascending' ? 1 : -1;
                var index = Array.prototype.indexOf.call(th.parentNode.children, th);
                var rows = Array.prototype.slice.call(tbody.rows);
                var order = rows.map(function(row, i) {
                    return { row: row, i: i, v: cellValue(row, index, numeric) };
                });
                order.sort(function(a, b) {
                    if (a.v === null || b.v === null) {
                        if (a.v === b.v) return a.i - b.i;
                        return a.v === null ? 1 : -1;
                    }
                    if (a.v < b.v) return -sign;
                    if (a.v > b.v) return sign;
                    return a.i - b.i;
                });
                order.forEach(function(item) { tbody.appendChild(item.row); });

                headers.forEach(function(other) { other.setAttribute('aria-sort', 'none'); });
                th.setAttribute('aria-sort', next);

                var initial = parseInt(table.getAttribute('data-initial'), 10);
                if (initial) {
                    var toggle = document.querySelector('.author-table-toggle[aria-controls="' + table.id + '"]');
                    var expanded = toggle && toggle.getAttribute('aria-expanded') === 'true';
                    order.forEach(function(item, position) {
                        var extra = position >= initial;
                        if (extra) item.row.setAttribute('data-extra', '');
                        else item.row.removeAttribute('data-extra');
                        item.row.hidden = extra && !expanded;
                    });
                }
                markTruncated();
            });
        });
    });

    var resizeTimer = null;
    window.addEventListener('resize', function() {
        clearTimeout(resizeTimer);
        resizeTimer = setTimeout(markTruncated, 150);
    });
    markTruncated();

    // Remove the overlay when returning via the browser's back/forward buttons.
    window.addEventListener('pageshow', function() {
        var overlay = document.getElementById('loadingOverlay');
        if (overlay) overlay.remove();
    });
})();

(() => {
    'use strict';

    const sortStates = new WeakMap();

    function reorderRows(container, rows) {
        const move = Object.hasOwn(Element.prototype, 'moveBefore')
            ? (row) => container.moveBefore(row, null)
            : (row) => container.append(row);
        for (const row of rows) move(row);
    }

    function sortTableElement(table, columnIndex, isNumeric, activeTh) {
        const tbody = table.querySelector('tbody');
        const container = tbody || table;
        const rows = tbody
            ? Array.from(tbody.rows)
            : Array.from(table.getElementsByTagName('tr')).slice(1);

        let tableState = sortStates.get(table);
        if (!tableState) {
            tableState = {};
            sortStates.set(table, tableState);
        }

        const currentDir = activeTh
            ? activeTh.getAttribute('aria-sort')
            : tableState[columnIndex];
        const nextDir = currentDir === 'ascending' ? 'descending' : 'ascending';
        tableState[columnIndex] = nextDir;

        rows.sort((rowA, rowB) => {
            const cellA = rowA.cells ? rowA.cells[columnIndex] : rowA.getElementsByTagName('td')[columnIndex];
            const cellB = rowB.cells ? rowB.cells[columnIndex] : rowB.getElementsByTagName('td')[columnIndex];
            const textA = cellA ? cellA.textContent : '';
            const textB = cellB ? cellB.textContent : '';

            if (isNumeric) {
                const numA = Number.parseFloat(textA.replace(/,/g, ''));
                const numB = Number.parseFloat(textB.replace(/,/g, ''));
                const nanA = Number.isNaN(numA);
                const nanB = Number.isNaN(numB);
                if (nanA && nanB) return 0;
                if (nanA) return 1;
                if (nanB) return -1;
                if (numA === numB) return 0;
                return nextDir === 'ascending' ? numA - numB : numB - numA;
            }

            const strA = textA.trim().toLowerCase();
            const strB = textB.trim().toLowerCase();
            const cmp = strA.localeCompare(strB);
            return nextDir === 'ascending' ? cmp : -cmp;
        });

        reorderRows(container, rows);

        const headers = table.querySelectorAll('th[data-sort-col]');
        if (headers.length) {
            headers.forEach((other) => {
                other.setAttribute('aria-sort', other === activeTh ? nextDir : 'none');
            });
        } else if (activeTh) {
            activeTh.setAttribute('aria-sort', nextDir);
        }

        const statusId = table.dataset.sortStatus;
        const statusEl = statusId ? document.getElementById(statusId) : null;
        if (statusEl) {
            const label = activeTh ? activeTh.textContent.trim() : `column ${columnIndex + 1}`;
            const noun = rows.length === 1 ? 'item' : 'items';
            statusEl.textContent = `Sorted by ${label}, ${nextDir}, ${rows.length} ${noun}`;
        }
    }

    function initSortableTables() {
        document.querySelectorAll('table').forEach((table) => {
            const buttons = table.querySelectorAll('th[data-sort-col] .th-sort');
            if (!buttons.length) return;
            buttons.forEach((button) => {
                const th = button.closest('th[data-sort-col]');
                if (!th) return;
                button.addEventListener('click', () => {
                    const colIndex = Number.parseInt(th.dataset.sortCol, 10);
                    if (Number.isNaN(colIndex)) return;
                    const isNumeric = th.dataset.sortType === 'num';
                    sortTableElement(table, colIndex, isNumeric, th);
                });
            });
        });
    }

    if (document.readyState === 'loading') {
        document.addEventListener('DOMContentLoaded', initSortableTables);
    } else {
        initSortableTables();
    }

    window.sortTable = (columnIndex, tableId, isNumeric) => {
        const table = document.getElementById(tableId);
        if (!table) return;
        const th = table.querySelector(`th[data-sort-col="${columnIndex}"]`)
            || table.querySelectorAll('thead th')[columnIndex]
            || null;
        sortTableElement(table, columnIndex, Boolean(isNumeric), th);
    };
})();

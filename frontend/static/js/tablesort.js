var sortStates = {};
function sortTable(columnIndex, tableId, isNumeric) {
    var table = document.getElementById(tableId);
    var rowsArray = Array.from(table.getElementsByTagName("TR")).slice(1);

    if (!sortStates[tableId]) {
        sortStates[tableId] = {};
    }
    if (sortStates[tableId][columnIndex] === "asc") {
        sortStates[tableId][columnIndex] = "desc";
    } else {
        sortStates[tableId][columnIndex] = "asc";
    }

    rowsArray.sort(function(rowA, rowB) {
        var cellA = rowA.getElementsByTagName("TD")[columnIndex];
        var cellB = rowB.getElementsByTagName("TD")[columnIndex];

        if (isNumeric) {
            var numA = parseFloat(cellA.textContent.replace(/,/g, ""));
            var numB = parseFloat(cellB.textContent.replace(/,/g, ""));
            var nanA = isNaN(numA);
            var nanB = isNaN(numB);
            if (nanA && nanB) return 0;
            if (nanA) return 1;
            if (nanB) return -1;
            if (numA === numB) return 0;
            return sortStates[tableId][columnIndex] === "asc" ? numA - numB : numB - numA;
        }
        var strA = cellA.textContent.trim().toLowerCase();
        var strB = cellB.textContent.trim().toLowerCase();
        var cmp = strA.localeCompare(strB);
        return sortStates[tableId][columnIndex] === "asc" ? cmp : -cmp;
    });

    var tbody = table.querySelector("tbody") || table;
    rowsArray.forEach(function(row) {
        tbody.appendChild(row);
    });
}

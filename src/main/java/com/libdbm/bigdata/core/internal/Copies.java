package com.libdbm.bigdata.core.internal;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.Table;

/**
 * Rows kept apart from the table they came from. A slice is a view that holds its parent's buffers,
 * so a reader that keeps a few rows of a large table it read, as a LIMIT does, copies them.
 */
public final class Copies {

    private Copies() {
    }

    /**
     * The first {@code rows} rows of {@code table}, each column in buffers of its own.
     *
     * @param table the table
     * @param rows  the rows to keep, at most {@code table.size()}
     * @return a table of those rows, holding nothing of {@code table}'s buffers
     */
    public static Table first(final Table table, final int rows) {
        final var columns = table.slice(0, rows).columns().stream().map(Column::copy).toList();
        return Table.of(table.name(), columns, table.schema(), table.metadata()).value();
    }
}

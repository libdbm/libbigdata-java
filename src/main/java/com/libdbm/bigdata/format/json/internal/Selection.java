package com.libdbm.bigdata.format.json.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;

/**
 * The selection of a JSON table read whole: the rows a filter matches, then the first {@code limit}, then the
 * projection's columns. One kernel for every read of JSON held whole: a string
 * or stream ({@code JSONReader.read}) and a file read when called (the DataFrame's eager read).
 */
public final class Selection {

    private Selection() {
    }

    /**
     * {@code table} with {@code scan}'s selection: the rows its filter matches, then its first {@code limit} rows,
     * then its projection's columns in that order.
     *
     * @param table the table read
     * @param scan  the filter, limit and projection
     * @return the selected table, or INVALID for a filtered or projected column the table does not have
     */
    public static Result<Table, ErrorDetails> select(final Table table, final ScanOptions scan) {
        if (scan.filter() == null && scan.projection() == null && scan.limit() == null) {
            return Result.ok(table);
        }
        final var checked = check(table.schema(), scan);
        if (!checked.ok()) {
            return checked.cast();
        }
        final var kept = scan.filter() == null ? table : table.where(scan.filter()::matches);
        final var first = scan.limit() != null && kept.size() > scan.limit() ? kept.slice(0, scan.limit()) : kept;
        return scan.projection() == null ? Result.ok(first) : first.select(scan.projection());
    }

    /**
     * Whether {@code schema} has the columns {@code scan} filters on and projects, with the messages the CSV reader
     * gives.
     *
     * @param schema the table's schema
     * @param scan   the filter and projection
     * @return Ok, or INVALID naming a filtered or projected column the schema lacks
     */
    public static Result<Void, ErrorDetails> check(final Schema schema, final ScanOptions scan) {
        final var names = schema.names();
        if (scan.filter() != null) {
            for (final var column : scan.filter().columns()) {
                if (!names.contains(column)) {
                    return Result.fail(Kind.INVALID, "JSON filter references unknown column \"" + column
                            + "\" (the file has: " + String.join(", ", names) + ")");
                }
            }
        }
        if (scan.projection() != null) {
            final var missing = scan.projection().stream().filter(name -> !names.contains(name)).toList();
            if (!missing.isEmpty()) {
                return Result.fail(Kind.INVALID, "Unknown column(s) in selection: " + String.join(", ", missing));
            }
        }
        return Result.ok(null);
    }
}

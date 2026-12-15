package com.libdbm.bigdata.scan;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;

import java.util.List;
import java.util.Map;
import java.util.OptionalLong;

/**
 * The row-level writes of one table format at one location. Each operation commits once and returns the committed
 * version, or empty when nothing changed, or an Err with the format writer's kind.
 *
 * <p>A batch given to a {@link Where} is a {@link Table} that carries the table's full schema, partition columns
 * included, and only live rows. A {@code Where} is called once for each batch of live rows.
 *
 * <p>A {@link Where}, {@link Setter} or {@link Pair} that throws fails the operation with an Err of kind INVALID
 * (UNSUPPORTED for an {@link UnsupportedOperationException}) carrying the exception's message, the exception as its
 * cause, and commits nothing.
 */
public interface Mutations {

    /**
     * The format's name, as messages name it.
     *
     * @return the name, such as {@code Delta}
     */
    String format();

    /**
     * Whether the format has a table at this location.
     *
     * @return true when it does, or an Err of kind MISSING when the location is not one this format recognizes
     */
    Result<Boolean, ErrorDetails> exists();

    /**
     * The schema of the table's current version.
     *
     * @return the schema, or an Err of kind MISSING when there is no table
     */
    Result<Schema, ErrorDetails> schema();

    /**
     * Appends {@code rows}, which carry the table's own schema.
     *
     * @param rows the rows to append
     * @return the committed version, empty when nothing changed, or the failure
     */
    Result<OptionalLong, ErrorDetails> insert(Table rows);

    /**
     * Appends {@code rows}, as {@link #insert(Table)} does, saying whether the append is blind: false when the rows
     * came from a query that read this table, which a format whose commits record blind appends records as a read of
     * the whole table. The default ignores it.
     *
     * @param rows  the rows to append
     * @param blind whether the rows were made without reading this table
     * @return the committed version, empty when nothing changed, or the failure
     */
    default Result<OptionalLong, ErrorDetails> insert(final Table rows, final boolean blind) {
        return insert(rows);
    }

    /**
     * Removes every row {@code where} matches.
     *
     * @param where the rows to remove
     * @param reads what {@code where} reads, so files can be skipped; null to read every file
     * @return the committed version, empty when nothing changed, or the failure
     */
    Result<OptionalLong, ErrorDetails> delete(Where where, Reads reads);

    /**
     * Sets each column of {@code set} to its setter's values in every row {@code where} matches. A setter sees only
     * the matched rows, as they were before the update.
     *
     * @param where the rows to change
     * @param set   the new values of each changed column
     * @param reads what {@code where} reads, so files can be skipped; null to read every file
     * @return the committed version, empty when nothing changed, or the failure
     */
    Result<OptionalLong, ErrorDetails> update(Where where, Map<String, Setter> set, Reads reads);

    /**
     * Merges {@code source} on the equi-key columns {@code on}, which name columns of both: a matched target row takes
     * {@code update}'s values or, when {@code delete}, is removed; an unmatched source row is inserted when
     * {@code insert}, its columns by name. The same as {@link #merge(Table, List, Map, boolean, boolean, Pair,
     * Inserting)} with no condition and no {@code Inserting}.
     *
     * @param source the rows to merge
     * @param on     the key columns
     * @param update the new values of each changed column for a matched row; null for none
     * @param delete whether a matched row is removed
     * @param insert whether an unmatched source row is inserted
     * @return the committed version, empty when nothing changed, or the failure: an Err of kind INVALID when a target
     * row matches two source rows and a matched action is given
     */
    default Result<OptionalLong, ErrorDetails> merge(final Table source, final List<String> on,
            final Map<String, Pair> update, final boolean delete, final boolean insert) {
        return merge(source, on, update, delete, insert, null, null);
    }

    /**
     * Merges {@code source} on the equi-key columns {@code on}, which name columns of both: a matched target row for
     * which {@code condition} (over it and its source row) is TRUE, every one without it, takes {@code update}'s
     * values or, when {@code delete}, is removed; an unmatched source row is inserted when {@code insert}, as
     * {@code inserting} makes it a row of the target (its columns by name without). A matched row the condition does
     * not hold for is left as it is, and its source row is not inserted.
     *
     * @param source    the rows to merge
     * @param on        the key columns
     * @param update    the new values of each changed column for a matched row; null for none
     * @param delete    whether a matched row is removed
     * @param insert    whether an unmatched source row is inserted
     * @param condition which matched rows take the matched action, a TRUE value per pair; null for every one
     * @param inserting the rows unmatched source rows are inserted as; null for their columns by name
     * @return the committed version, empty when nothing changed, or the failure: an Err of kind INVALID when a target
     * row matches two source rows and a matched action is given
     */
    Result<OptionalLong, ErrorDetails> merge(Table source, List<String> on, Map<String, Pair> update, boolean delete,
            boolean insert, Pair condition, Inserting inserting);

    /**
     * Which rows of a batch an operation applies to: TRUE matches, while FALSE and NULL do not.
     */
    @FunctionalInterface
    interface Where {

        /**
         * The rows that match.
         *
         * @param rows a batch of live rows
         * @return one value per row, or the failure to evaluate the predicate
         */
        Result<BoolColumn, ErrorDetails> apply(Table rows);
    }

    /**
     * A column's new values for the matched rows, in row order, as the column holds them (a decimal unscaled at its
     * field's scale).
     */
    @FunctionalInterface
    interface Setter {

        /**
         * The new values.
         *
         * @param rows the matched rows, as they were before the update
         * @return one value per row, or the failure to evaluate the expression
         */
        Result<Column, ErrorDetails> apply(Table rows);
    }

    /**
     * A column's new values for matched pairs: row i of the target and row i of the source are one match.
     */
    @FunctionalInterface
    interface Pair {

        /**
         * The new values.
         *
         * @param target the matched target rows
         * @param source the source rows they matched, in the same order
         * @return one value per pair, or the failure to evaluate the expression
         */
        Result<Column, ErrorDetails> apply(Table target, Table source);
    }

    /**
     * The rows of the target's schema that unmatched MERGE source rows are inserted as.
     */
    @FunctionalInterface
    interface Inserting {

        /**
         * The rows to insert.
         *
         * @param rows   the unmatched source rows
         * @param schema the target's schema
         * @return a row of {@code schema} per source row, in order, or the failure to evaluate the values
         */
        Result<Table, ErrorDetails> apply(Table rows, Schema schema);
    }
}

package com.libdbm.bigdata.scan.internal;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.ColumnBounds;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Key;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.core.internal.Stats;
import com.libdbm.bigdata.scan.Mutations;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.IntStream;

/**
 * The row helpers the Delta and Iceberg writers and a registered table share for DELETE, UPDATE and MERGE.
 */
public final class Rows {

    private static final Logger LOGGER = LoggerFactory.getLogger(Rows.class);

    private Rows() {
    }

    /**
     * What {@code callback}, a call of a caller's {@link Mutations.Where}, {@link Mutations.Setter} or
     * {@link Mutations.Pair}, gives, or what it throws as an Err: a {@link Malformed}'s own details, or else of kind
     * INVALID (UNSUPPORTED for an
     * {@link UnsupportedOperationException}) with the exception's message and the exception as its cause, logged
     * with its stack trace, as an unexpected error in a statement is reported.
     *
     * @param <T>      the value type
     * @param callback the call
     * @return the call's result, or the failure it threw
     */
    public static <T> Result<T, ErrorDetails> guard(final Supplier<Result<T, ErrorDetails>> callback) {
        try {
            return callback.get();
        } catch (final Malformed error) {
            // A failure the library's own code throws rather than returns: an answer, not an unexpected error.
            return Result.err(error.details());
        } catch (final RuntimeException error) {
            LOGGER.warn("Unexpected failure: {}", error.getMessage(), error);
            return Result.err(ErrorDetails.of(error, Kind.INVALID));
        }
    }

    private static Field field(final Table rows, final String name) {
        return rows.schema().field(name).orElseThrow(() -> new IllegalArgumentException("No column " + name));
    }

    private static Column column(final Table rows, final String name) {
        final var found = rows.column(name);
        if (!found.ok()) {
            throw new IllegalArgumentException(found.error().message());
        }
        return found.value().orElseThrow(() -> new IllegalArgumentException("No column " + name));
    }

    /**
     * The values of column {@code name} of {@code rows} at their logical types: a decimal is a {@link Decimal} at its
     * field's scale, where the column holds it unscaled. A setter that copies values between columns builds its column
     * from these with {@link Columns#of}, which rescales a decimal to the column it fills. Throws
     * {@link IllegalArgumentException} when {@code rows} has no such column.
     *
     * @param rows the rows
     * @param name the column
     * @return one value per row, nulls included
     */
    public static List<Object> values(final Table rows, final String name) {
        final var field = field(rows, name);
        final var column = column(rows, name);
        final var scale = field.scale() == null ? 0 : field.scale();
        final var values = new ArrayList<Object>(rows.size());
        for (var i = 0; i < rows.size(); i++) {
            final var value = column.value(i);
            values.add(field.type() == DataType.DECIMAL && value instanceof BigInteger unscaled
                    ? new Decimal(unscaled, scale) : value);
        }
        return values;
    }

    /**
     * {@code rows} with the rows {@code picks} taking the values {@code set} gives them. Each setter sees only those
     * rows, as they were. A setter that gives a different number of values than there are picks is
     * {@link Kind#INVALID}; a setter that throws is an Err, as
     * {@link #guard} gives it.
     *
     * @param rows  the rows
     * @param picks the indices of the rows to change, in order
     * @param set   the new values of each changed column
     * @return the rows as a table, or a setter's failure, INVALID for a setter giving the wrong number of values, or
     * the failure to build a column of the new values
     */
    public static Result<Table, ErrorDetails> assign(final Table rows, final int[] picks,
            final Map<String, Mutations.Setter> set) {
        final var columns = new ArrayList<>(rows.columns());
        if (picks.length > 0) {
            final var chosen = picks.length == rows.size() ? rows : pick(rows, picks);
            for (final var entry : set.entrySet()) {
                final var name = entry.getKey();
                final var index = rows.schema().fields().indexOf(field(rows, name));
                final var given = guard(() -> entry.getValue().apply(chosen));
                if (!(given instanceof Ok<Column, ErrorDetails>(var values))) {
                    return given.cast();
                }
                if (values.size() != picks.length) {
                    return Result.fail(Kind.INVALID, "The setter of " + name + " gave " + values.size()
                            + " values for " + picks.length + " rows");
                }
                final var original = rows.column(index);
                final var merged = new ArrayList<Object>(rows.size());
                for (var i = 0; i < rows.size(); i++) {
                    merged.add(original.value(i));
                }
                for (var k = 0; k < picks.length; k++) {
                    merged.set(picks[k], values.value(k));
                }
                final var built = Columns.of(rows.schema().fields().get(index), merged);
                if (!(built instanceof Ok<Column, ErrorDetails>(var column))) {
                    return built.cast();
                }
                columns.set(index, column);
            }
        }
        return Table.of("rows", columns, rows.schema());
    }

    /**
     * The rows {@code picks} of {@code rows}, in that order.
     *
     * @param rows  the rows
     * @param picks the indices of the rows to keep
     * @return the picked rows
     */
    public static Table pick(final Table rows, final int[] picks) {
        return rows.filter(picks);
    }

    /**
     * {@code rows} without the rows {@code picks}.
     *
     * @param rows  the rows
     * @param picks the indices of the rows to remove
     * @return the rows kept, in order
     */
    public static Table drop(final Table rows, final int[] picks) {
        final var dropped = new HashSet<Integer>();
        for (final var pick : picks) {
            dropped.add(pick);
        }
        return rows.filter(IntStream.range(0, rows.size()).filter(j -> !dropped.contains(j)).toArray());
    }

    /**
     * The range of {@code rows} (the source) over each key column of {@code on} whose type file statistics are
     * judged in and which matches the target's ({@code schema}), as a filter {@code min <= key <= max}. Strings are
     * ordered by code point, the order statistics are written in; numbers by {@link Stats#compare}. Nulls and NaN are
     * skipped, and decimals left out.
     *
     * @param rows   the source rows
     * @param on     the key columns
     * @param schema the target table's schema
     * @return the filter, or empty when no key column gives one
     */
    public static Optional<RowFilter> range(final Table rows, final List<String> on, final Schema schema) {
        final var parts = new ArrayList<RowFilter>();
        for (final var name : on) {
            final var given = field(rows, name).type();
            final var target = schema.field(name).orElseThrow(() -> new IllegalArgumentException("No column " + name))
                    .type();
            final var text = given == DataType.STRING && target == DataType.STRING;
            final var numbers = given.numeric() && target.numeric() && given != DataType.DECIMAL
                    && target != DataType.DECIMAL;
            if (!(text || numbers) || !ColumnBounds.judged(target)) {
                continue;
            }
            Object low = null;
            Object high = null;
            final var column = column(rows, name);
            for (var i = 0; i < rows.size(); i++) {
                final var value = column.value(i);
                if (value == null || (value instanceof Double number && number.isNaN())
                        || (value instanceof Float number && number.isNaN())) {
                    continue;
                }
                if (low == null || order(text, value, low) < 0) {
                    low = value;
                }
                if (high == null || order(text, value, high) > 0) {
                    high = value;
                }
            }
            if (low == null) {
                continue;
            }
            parts.add(RowFilter.compare(name, FilterOp.GE, low));
            parts.add(RowFilter.compare(name, FilterOp.LE, high));
        }
        return parts.isEmpty() ? Optional.empty() : Optional.of(RowFilter.and(parts));
    }

    private static int order(final boolean text, final Object a, final Object b) {
        return text ? Stats.compare((String) a, (String) b) : Stats.compare((Number) a, (Number) b);
    }

    /**
     * The key of each row of {@code rows} over the columns {@code on}, by value (a decimal at any scale).
     *
     * @param rows the rows
     * @param on   the key columns
     * @return one key per row, null where a part is null
     */
    public static List<Key> keys(final Table rows, final List<String> on) {
        final var columns = on.stream().map(name -> column(rows, name)).toList();
        final var scales = on.stream().map(name -> field(rows, name))
                .map(field -> field.type() == DataType.DECIMAL ? (field.scale() == null ? 0 : field.scale()) : null)
                .toList();
        final var keys = new ArrayList<Key>(rows.size());
        for (var i = 0; i < rows.size(); i++) {
            final var parts = new ArrayList<Object>(columns.size());
            for (var k = 0; k < columns.size(); k++) {
                final var value = columns.get(k).value(i);
                if (value == null) {
                    parts.clear();
                    break;
                }
                parts.add(Key.canonical(value, scales.get(k)));
            }
            keys.add(parts.isEmpty() ? null : new Key(parts));
        }
        return keys;
    }

    /**
     * {@code rows} (source rows) as rows of {@code schema}, the target's: a column the source lacks is null, and a
     * value takes the target column's type and scale. A column MERGE moved aside for a key (its name begins with NUL)
     * is skipped.
     *
     * @param rows   the source rows
     * @param schema the target table's schema
     * @return the rows as a table of {@code schema}, or an Err of kind INVALID for a source column the target lacks,
     * or for a value that does not fit its target column
     */
    public static Result<Table, ErrorDetails> conform(final Table rows, final Schema schema) {
        for (final var field : rows.schema().fields()) {
            // A NUL-named column is one MERGE moved aside for a key; it is no column to insert.
            if (field.name().startsWith("\u0000")) {
                continue;
            }
            if (schema.field(field.name()).isEmpty()) {
                return Result.fail(Kind.INVALID,
                        "MERGE inserts column \"" + field.name() + "\", which the target lacks");
            }
        }
        final var columns = new ArrayList<Column>(schema.fields().size());
        for (final var field : schema.fields()) {
            final List<Object> values = rows.schema().field(field.name()).isPresent() ? values(rows, field.name())
                    : Arrays.asList(new Object[rows.size()]);
            final var built = Columns.of(field, values);
            if (!(built instanceof Ok<Column, ErrorDetails>(var column))) {
                return built.cast();
            }
            columns.add(column);
        }
        return Table.of("rows", columns, schema);
    }

    /**
     * {@code where} over {@code rows}, which must answer each row.
     *
     * @param where the predicate
     * @param rows  the rows
     * @return one answer per row
     * @throws Malformed the predicate's own failure, or what it throws as {@link #guard} gives it
     * @throws Malformed INVALID for a different number of answers than rows
     */
    public static BoolColumn matches(final Mutations.Where where, final Table rows) {
        final var matched = Malformed.unwrap(guard(() -> where.apply(rows)));
        if (matched.size() != rows.size()) {
            throw new Malformed(new ErrorDetails(Kind.INVALID, "A Where gave " + matched.size() + " answers for "
                    + rows.size() + " rows"));
        }
        return matched;
    }

    /**
     * Refuses an UPDATE assigning to one of {@code columns} that {@code schema} lacks. A typo would otherwise be
     * dropped when the rows are rebuilt against the schema, committing a version that changed nothing.
     *
     * @param columns the assigned columns
     * @param schema  the table's schema
     * @param table   the table, for the message
     * @throws Malformed INVALID "Update assigns to "&lt;column&gt;", which is not a column of &lt;table&gt;
     *                   (&lt;columns&gt;)"
     */
    public static void assignable(final Set<String> columns, final Schema schema, final String table) {
        final var names = schema.names();
        for (final var column : columns) {
            if (!names.contains(column)) {
                throw new Malformed(new ErrorDetails(Kind.INVALID, "Update assigns to \"" + column + "\", which is "
                        + "not a column of " + table + " (" + String.join(", ", names) + ")"));
            }
        }
    }

    /**
     * Refuses {@code table} when it holds a null where one of {@code fields} is not nullable, at any depth: a
     * field, a struct's child, a list's element or a map's value.
     *
     * @param format the format's name, which starts the message
     * @param root   the table, for the message
     * @param fields the committed fields
     * @param table  the rows being written
     * @param word   what the message calls a non-nullable column
     * @throws Malformed INVALID "&lt;format&gt; NOT NULL constraint violated on &lt;root&gt;: N row(s) hold a null in
     *                   &lt;word&gt; column "&lt;path&gt;": no data was committed"
     */
    public static void nulls(final String format, final String root, final List<Field> fields, final Table table,
            final String word) {
        for (final var field : fields) {
            final var column = Malformed.unwrap(table.column(field.name()));
            if (column.isEmpty() || field.nullable() && field.children().isEmpty()
                    || field.children().isEmpty() && !column.get().nulls()) {
                continue;
            }
            final var holes = new LinkedHashMap<String, Long>();
            for (final var value : column.get().values()) {
                final var hole = hole(field, value, field.name());
                if (hole != null) {
                    holes.merge(hole, 1L, Long::sum);
                }
            }
            if (!holes.isEmpty()) {
                final var first = holes.entrySet().iterator().next();
                throw new Malformed(new ErrorDetails(Kind.INVALID, format + " NOT NULL constraint violated on " + root
                        + ": " + first.getValue() + " row(s) hold a null in " + word + " column \"" + first.getKey()
                        + "\": no data was committed"));
            }
        }
    }

    /**
     * The dotted path of the first place in {@code value} (a value of {@code field}, named by {@code path}) holding a
     * null where {@code field} or a field nested in it is not nullable, or null when there is none.
     */
    private static String hole(final Field field, final Object value, final String path) {
        if (value == null) {
            return field.nullable() ? null : path;
        }
        final var found = new ArrayList<String>();
        switch (field.type()) {
            case STRUCT -> {
                if (value instanceof Map<?, ?> map) {
                    for (final var child : field.children()) {
                        found.add(hole(child, map.get(child.name()), path + "." + child.name()));
                    }
                }
            }
            case LIST -> {
                if (value instanceof List<?> list) {
                    for (final var item : list) {
                        found.add(hole(field.children().getFirst(), item, path + ".element"));
                    }
                }
            }
            case MAP -> {
                if (value instanceof Map<?, ?> map) {
                    for (final var item : map.values()) {
                        found.add(hole(field.children().getFirst().children().get(1), item, path + ".value"));
                    }
                }
            }
            default -> {
            }
        }
        return found.stream().filter(item -> item != null).findFirst().orElse(null);
    }
}

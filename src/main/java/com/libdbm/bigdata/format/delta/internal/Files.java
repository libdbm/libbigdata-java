package com.libdbm.bigdata.format.delta.internal;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.ColumnBounds;
import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.core.internal.Partitions;
import com.libdbm.bigdata.format.delta.DeltaLog.Add;
import com.libdbm.bigdata.format.parquet.internal.reader.Reader;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.util.JSON;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The per-file pieces of a Delta read: partition columns, file skipping, path resolution and deletion vectors, and
 * the renaming of a column-mapped table's files. Failures throw
 * a {@link Malformed}.
 */
public final class Files {

    /**
     * The doubles a decimal bound that a writer rounded through a double is widened by: delta-rs 1.6.0 writes
     * 123456789012345.67 as {@code 123456789012345.69}, about one spacing off (it rounds the unscaled value to a
     * double, then divides), and a writer that rounds two or three times is at most two spacings off.
     */
    private static final int SPACINGS = 8;

    private Files() {
    }

    /**
     * The data file an {@code add} {@code path} names (URL-decoded, relative to {@code root} or absolute), confined
     * to {@code root} unless {@code external}.
     *
     * @param storage  the table's storage
     * @param root     the table's root
     * @param path     the logged path
     * @param external whether a path outside {@code root} may be read
     * @return the file
     * @throws Malformed DENIED for a path outside the root, CORRUPT for a malformed path
     */
    public static Location resolve(final Storage storage, final Location root, final String path,
            final boolean external) {
        final var location = Malformed.unwrap(root.resolve(path, true));
        return Malformed.unwrap(Storage.confined(storage, root, location.orElse(null), path, external));
    }

    /**
     * {@code tables} (data files' rows) concatenated as one table of {@code schema}, as {@link Columns#unify} builds
     * it, a column a file lacks NULL. A file whose columns do not match the schema (a type the log does not declare)
     * is CORRUPT naming the column.
     *
     * @param name   the table's name
     * @param tables the rows
     * @param schema the table schema
     * @return the table
     * @throws Malformed CORRUPT "Column &lt;c&gt; has type &lt;t&gt; but schema field declares &lt;u&gt;" and the
     *                   like
     */
    public static Table unify(final String name, final List<Table> tables, final Schema schema) {
        return switch (Columns.unify(name, tables, schema)) {
            case Ok<Table, ErrorDetails>(var table) -> table;
            case Err<Table, ErrorDetails>(var error) -> throw Malformed.corrupt(error.message());
        };
    }

    /**
     * The rows {@code add}'s data file holds: its stats' {@code numRecords}, or its Parquet footer's row count when
     * the stats leave it out, which a deletion vector's cardinality is checked against.
     *
     * @param storage  the table's storage
     * @param root     the table's root
     * @param add      the file
     * @param external whether a path outside {@code root} may be read
     * @return the rows
     * @throws Malformed for a footer that cannot be read
     */
    public static long records(final Storage storage, final Location root, final Add add, final boolean external) {
        final var recorded = recorded(add);
        if (recorded != null) {
            return recorded;
        }
        return Malformed.unwrap(Reader.footer(storage, resolve(storage, root, add.path(), external))).rows();
    }

    /**
     * The rows {@code add}'s stats record ({@code numRecords}), or null when they leave it out.
     *
     * @param add the file
     * @return the rows, or null
     */
    public static Long recorded(final Add add) {
        final var stats = stats(add.stats());
        return stats != null && stats.get("numRecords") instanceof Long count ? count : null;
    }

    /**
     * {@code text} percent-encoded as JavaScript's {@code encodeURIComponent} does, for a segment of a logged
     * {@code add} path: every UTF-8 byte but the letters, digits and {@code -_.!~*'()} becomes {@code %XX}
     * (uppercase hex), so {@code region=50%25} is logged as {@code region%3D50%2525}.
     *
     * @param text the segment as it is named on storage
     * @return the encoded segment
     */
    public static String encode(final String text) {
        final var out = new StringBuilder(text.length());
        for (final var unit : text.getBytes(StandardCharsets.UTF_8)) {
            final var code = unit & 0xff;
            if ((code >= 'a' && code <= 'z') || (code >= 'A' && code <= 'Z') || (code >= '0' && code <= '9')
                    || "-_.!~*'()".indexOf(code) >= 0) {
                out.append((char) code);
            } else {
                out.append('%').append(HexFormat.of().withUpperCase().toHexDigits(unit));
            }
        }
        return out.toString();
    }

    /**
     * {@code table} (one data file's rows) with each partition column of {@code schema} it lacks, the constant
     * {@code values} (the file's {@code partitionValues}) holds for it.
     *
     * @param table  the file's rows
     * @param values the file's partition values
     * @param schema the table schema
     * @return the table with its partition columns
     * @throws Malformed CORRUPT for a value that does not decode as its column's type
     */
    public static Table withPartitions(final Table table, final Map<String, String> values, final Schema schema) {
        return withPartitions(table, values, schema, Set.of());
    }

    /**
     * {@code table} with its partition columns, as {@link #withPartitions(Table, Map, Schema)}, each column of
     * {@code ntz} (a {@code timestamp_ntz} column) taking its value's wall-clock time at UTC, as a plain
     * {@code timestamp} value is also read.
     *
     * @param table  the file's rows
     * @param values the file's partition values
     * @param schema the table schema
     * @param ntz    the {@code timestamp_ntz} columns
     * @return the table with its partition columns
     * @throws Malformed CORRUPT for a value that does not decode as its column's type
     */
    public static Table withPartitions(final Table table, final Map<String, String> values, final Schema schema,
            final Set<String> ntz) {
        if (values.isEmpty()) {
            return table;
        }
        final var fields = schema.fields().stream().filter(field -> values.containsKey(field.name())).toList();
        return Malformed.unwrap(Partitions.constants(table, fields, field -> {
            final var text = values.get(field.name());
            return ntz.contains(field.name()) && !Partitions.isNullValue(text)
                    ? Conversions.parse(text).orElseThrow(() -> Malformed.corrupt("Partition value \"" + text
                            + "\" of column \"" + field.name() + "\" is not a timestamp_ntz"))
                    : Malformed.unwrap(Partitions.decode(text, field.type(), field.scale() == null ? 0
                            : field.scale(), field.name()));
        }));
    }

    /**
     * {@code table} (a data file of a column-mapped table, its columns named as {@code physical} names them) with
     * each column of {@code physical} renamed to its field of {@code logical}, the field at the same position, and the
     * values of a struct, at any depth, keyed by their logical names. A column of neither is kept as it is.
     *
     * @param table    the file's rows
     * @param logical  the schema as the log names it
     * @param physical the same schema as the data files name it ({@link Schemas#physical})
     * @return the table, its columns named as the log names them
     */
    public static Table logical(final Table table, final Schema logical, final Schema physical) {
        final var columns = new ArrayList<Column>(table.width());
        final var fields = new ArrayList<Field>(table.width());
        for (var i = 0; i < table.width(); i++) {
            final var column = table.column(i);
            final var index = physical.names().indexOf(column.name());
            if (index < 0) {
                columns.add(column);
                fields.add(table.schema().get(i));
                continue;
            }
            final var from = physical.get(index);
            final var to = logical.get(index);
            if (same(from.children(), to.children())) {
                columns.add(column.withName(to.name()));
            } else {
                final var values = new ArrayList<Object>(column.size());
                for (var row = 0; row < column.size(); row++) {
                    values.add(value(column.value(row), from, to));
                }
                columns.add(Malformed.unwrap(Columns.of(to, values)));
            }
            fields.add(table.schema().get(i).withName(to.name()).withChildren(to.children()));
        }
        return Malformed.unwrap(Table.of(table.name(), columns, new Schema(fields, table.schema().metadata()),
                table.metadata()));
    }

    /**
     * {@code table} (rows named as {@code logical}, the log, names them) as a column-mapped table's data files are
     * written: each column renamed to its field of {@code written}, the values of a struct keyed by their physical
     * names, and each field given its field id ({@link Schemas#written}).
     *
     * @param table   the rows
     * @param logical the log's schema
     * @param written the same schema as the data files are written ({@link Schemas#written})
     * @return the rows as the data files name them
     */
    public static Table written(final Table table, final Schema logical, final Schema written) {
        final var renamed = logical(table, written, logical);
        final var fields = renamed.schema().fields().stream().map(field -> written.field(field.name()).map(
                to -> field.withId(to.id())).orElse(field)).toList();
        return Malformed.unwrap(Table.of(renamed.name(), renamed.columns(), new Schema(fields, renamed.schema()
                .metadata()), renamed.metadata()));
    }

    /**
     * {@code values} (a file's partition values, keyed as {@code physical} names the columns) keyed by the columns'
     * logical names, as {@code logical} names them; a key of no column is dropped. With {@code physical} null (a table
     * that does not map its columns by name), {@code values} itself.
     *
     * @param values   the partition values
     * @param logical  the log's schema
     * @param physical the same schema as the data files name it, or null
     * @return the values by logical name
     */
    public static Map<String, String> partitions(final Map<String, String> values, final Schema logical,
            final Schema physical) {
        if (physical == null) {
            return values;
        }
        final var named = new HashMap<String, String>();
        for (var i = 0; i < logical.size(); i++) {
            final var key = physical.get(i).name();
            if (values.containsKey(key)) {
                named.put(logical.get(i).name(), values.get(key));
            }
        }
        return named;
    }

    /**
     * {@code names}, columns of {@code logical}, as {@code written} names them; a name of neither is kept.
     *
     * @param names   the columns
     * @param logical the log's schema
     * @param written the same schema as the data files are written
     * @return the names as the data files have them
     */
    public static List<String> written(final List<String> names, final Schema logical, final Schema written) {
        return names.stream().map(name -> {
            final var index = logical.names().indexOf(name);
            return index < 0 ? name : written.get(index).name();
        }).toList();
    }

    /**
     * Whether two lists of fields have the same names at every depth (Field's equality compares no children).
     */
    private static boolean same(final List<Field> first, final List<Field> second) {
        for (var i = 0; i < first.size(); i++) {
            if (!first.get(i).name().equals(second.get(i).name())
                    || !same(first.get(i).children(), second.get(i).children())) {
                return false;
            }
        }
        return true;
    }

    /**
     * {@code value} of {@code from} (physical) with its struct keys renamed as {@code to} (logical) names them.
     */
    private static Object value(final Object value, final Field from, final Field to) {
        return switch (value) {
            case null -> null;
            case Map<?, ?> map when from.type() == DataType.STRUCT -> {
                final var out = new LinkedHashMap<String, Object>();
                for (var i = 0; i < from.children().size(); i++) {
                    out.put(to.children().get(i).name(), value(map.get(from.children().get(i).name()),
                            from.children().get(i), to.children().get(i)));
                }
                yield out;
            }
            case List<?> list when from.type() == DataType.LIST -> {
                final var out = new ArrayList<Object>(list.size());
                for (final var item : list) {
                    out.add(value(item, from.children().getFirst(), to.children().getFirst()));
                }
                yield out;
            }
            case Map<?, ?> map when from.type() == DataType.MAP -> {
                final var pair = from.children().getFirst().children();
                final var target = to.children().getFirst().children();
                final var out = new LinkedHashMap<Object, Object>();
                map.forEach((key, item) -> out.put(value(key, pair.getFirst(), target.getFirst()),
                        value(item, pair.get(1), target.get(1))));
                yield out;
            }
            default -> value;
        };
    }

    /**
     * Whether {@code add} might hold a row matching {@code filter}, judged from its partition values and its
     * {@code stats} ({@code numRecords}, {@code minValues}, {@code maxValues}, {@code nullCount}). The
     * columns {@link ColumnBounds#judged} names are judged (numeric, decimal, string, boolean,
     * date and timestamp), each statistic read by {@link ColumnBounds#typed} from the form the log writes it in: a
     * timestamp maximum written to the millisecond widened to the end of it, as Delta truncates its statistics, and a
     * decimal read exactly, then widened where another writer may have rounded it through a double ({@link #decimal}).
     * Missing or unreadable stats keep the file.
     *
     * @param add    the file
     * @param filter the filter
     * @param schema the table schema
     * @return false only when the file cannot hold a matching row
     */
    public static boolean mayMatch(final Add add, final RowFilter filter, final Schema schema) {
        return mayMatch(add, filter, schema, schema, Map.of());
    }

    /**
     * Whether {@code add} might hold a row matching {@code filter}, as {@link #mayMatch(Add, RowFilter, Schema)}
     * judges it, its partition values and stats keyed by the names {@code physical} (the schema as the data files
     * name it: {@code schema} itself unless the table maps its columns by name) gives each column, and the columns of
     * {@code known} judged by the bounds it gives them: the columns a data file lacks, all NULL.
     *
     * @param add      the file
     * @param filter   the filter
     * @param schema   the table schema, as the log names its columns
     * @param physical the same schema, as the data files name its columns
     * @param known    bounds that override the file's own, by logical column name
     * @return false only when the file cannot hold a matching row
     * @throws Malformed CORRUPT for a partition value that does not decode
     */
    public static boolean mayMatch(final Add add, final RowFilter filter, final Schema schema, final Schema physical,
            final Map<String, ColumnBounds> known) {
        final var stats = stats(add.stats());
        final var rows = stats != null && stats.get("numRecords") instanceof Long count ? count : null;
        final var bounds = new HashMap<String, ColumnBounds>();
        for (final var name : filter.columns()) {
            if (known.containsKey(name)) {
                bounds.put(name, known.get(name));
                continue;
            }
            final var index = schema.names().indexOf(name);
            if (index < 0 || !ColumnBounds.judged(schema.get(index).type())) {
                continue;
            }
            final var type = schema.get(index).type();
            final var scale = schema.get(index).scale() == null ? 0 : schema.get(index).scale();
            final var key = physical.get(index).name();
            if (add.partitions().containsKey(key)) {
                final var value = Malformed.unwrap(Partitions.decode(add.partitions().get(key), type, scale, name));
                final var typed = ColumnBounds.typed(value, type, scale, false);
                bounds.put(name, ColumnBounds.exact(typed == null ? value : typed, rows));
                continue;
            }
            if (stats == null || rows == null) {
                continue;
            }
            final var nulls = member(stats, "nullCount", key) instanceof Long count ? count : null;
            final var low = member(stats, "minValues", key);
            final var high = member(stats, "maxValues", key);
            final var decimal = type == DataType.DECIMAL;
            bounds.put(name, new ColumnBounds(decimal ? decimal(low, scale, false) : ColumnBounds.typed(low, type),
                    decimal ? decimal(high, scale, true) : ColumnBounds.typed(high, type, 0, true), nulls, null, rows,
                    true));
        }
        return filter.keep(bounds);
    }

    /**
     * The decoded {@code stats} JSON, or null when absent or unreadable. A decimal bound a double would round is read
     * as the exact {@code Decimal} its digits give.
     */
    private static Map<?, ?> stats(final String text) {
        if (text == null) {
            return null;
        }
        return JSON.parse(text, true, true) instanceof Ok<Object, ErrorDetails>(var value)
                && value instanceof Map<?, ?> map ? map : null;
    }

    /**
     * The minimum, or with {@code upper} the maximum, that {@code value}, a JSON statistic of a decimal column of
     * {@code scale}, bounds the file's values by. delta-spark writes the exact decimal; delta-rs 1.6.0 writes the
     * shortest form of a double near it ({@code 1.2345678901234568e+16} for 12345678901234566.90,
     * {@code 12345678901234568} for 12345678901234567). So a bound that is the form of a double, where that double's
     * neighbours lie within one unit of {@code scale}, may be another value's rounding, and a bound with digits past
     * {@code scale} is no value of the column: either is widened by {@link #SPACINGS} doubles, so no file holding a
     * matching row is skipped. Any other bound is exact: a string, the short decimals both writers write alike
     * ({@code 12.30}, {@code 12.3}), and a decimal no double gives ({@code 12345678901234566.90}). Null, so unknown,
     * when a widened bound is past the doubles.
     */
    private static Object decimal(final Object value, final int scale, final boolean upper) {
        final var exact = ColumnBounds.typed(value, DataType.DECIMAL);
        if (!(exact instanceof Decimal number) || value instanceof String) {
            return exact;
        }
        final var nearest = number.toDouble();
        if (!Double.isFinite(nearest)) {
            return null;
        }
        final var fits = number.normalized().scale() <= scale;
        if (fits && !Decimal.of(nearest).equals(number)) {
            return number;
        }
        final var low = step(nearest, -SPACINGS);
        final var high = step(nearest, SPACINGS);
        if (!Double.isFinite(low) || !Double.isFinite(high)) {
            return null;
        }
        if (fits && (high - low) * Math.pow(10, scale) < 1) {
            return number;
        }
        return Decimal.of(upper ? high : low);
    }

    /**
     * The double {@code steps} doubles above {@code value}, or below it when {@code steps} is negative.
     */
    private static double step(final double value, final int steps) {
        var result = value;
        for (var i = 0; i < Math.abs(steps) && Double.isFinite(result); i++) {
            result = steps > 0 ? Math.nextUp(result) : Math.nextDown(result);
        }
        return result;
    }

    /**
     * {@code stats[group][key]}, or null.
     */
    private static Object member(final Map<?, ?> stats, final String group, final String key) {
        return stats.get(group) instanceof Map<?, ?> values ? values.get(key) : null;
    }

    /**
     * {@code filter} when it can prune files of a table of {@code schema} (the log's), or null: a stored {@code TIME}
     * column's bounds are its stored form, which a filter on {@code TIME} values cannot be judged against, so such a
     * filter prunes nothing.
     *
     * @param filter the filter, or null
     * @param schema the log's schema
     * @return the filter, or null
     */
    public static RowFilter prunable(final RowFilter filter, final Schema schema) {
        return filter != null && schema.fields().stream().anyMatch(field -> Times.stored(field)
                && filter.columns().contains(field.name())) ? null : filter;
    }

    /**
     * {@code filter} with each column renamed as {@code names} maps it (a column it lacks kept): a filter on a
     * column-mapped table's logical names, as its data files name the columns.
     *
     * @param filter the filter
     * @param names  the new name of each column
     * @return the renamed filter
     */
    public static RowFilter rename(final RowFilter filter, final Map<String, String> names) {
        return switch (filter) {
            case RowFilter.Compare(var column, var operation, var value) -> RowFilter.compare(
                    names.getOrDefault(column, column), operation, value);
            case RowFilter.Nulls(var column, var present) -> RowFilter.nulls(names.getOrDefault(column, column),
                    present);
            case RowFilter.And(var parts) -> RowFilter.and(parts.stream().map(part -> rename(part, names)).toList());
            case RowFilter.Or(var parts) -> RowFilter.or(parts.stream().map(part -> rename(part, names)).toList());
        };
    }
}

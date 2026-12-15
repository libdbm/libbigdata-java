package com.libdbm.bigdata.core.internal;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Interval;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.BiFunction;
import java.util.function.Function;

/**
 * Building blocks shared by the table and the format readers, so they cannot drift: building a typed column from
 * boxed values, validating columns against a schema, and reconciling a schema after a width promotion.
 */
public final class Columns {

    /**
     * The widest integer each float type represents exactly: every magnitude at or below it round-trips, so the
     * exactness check runs only past it. float32 holds integers exactly only to 2^24.
     */
    private static final long EXACT32 = 1L << 24;
    private static final long EXACT64 = 1L << 53;
    /**
     * The largest unscaled value a primitive decimal column holds: 18 digits.
     */
    private static final BigInteger EIGHTEEN = BigInteger.valueOf(999_999_999_999_999_999L);

    private Columns() {
    }

    /**
     * {@code value} as a double for a {@code target} float column named {@code name}, refusing an integer that would
     * not round-trip at the target's precision. A float to float narrowing is
     * conventionally lossy and is not checked.
     *
     * @param name   the column's name, for the message
     * @param value  the value
     * @param target FLOAT32 or FLOAT64
     * @return the double, or {@link Kind#INVALID} for an integer the float would round
     */
    public static Result<Double, ErrorDetails> exact(final String name, final Number value, final DataType target) {
        final var single = target == DataType.FLOAT32;
        if (value instanceof Long || value instanceof Integer || value instanceof Short || value instanceof Byte) {
            final var integer = value.longValue();
            final var limit = single ? EXACT32 : EXACT64;
            final double narrowed = single ? (float) integer : (double) integer;
            if (Math.abs(integer) > limit && new BigDecimal(narrowed).compareTo(new BigDecimal(integer)) != 0) {
                return Result.fail(Kind.INVALID, "Column \"" + name + "\": " + integer
                        + " cannot be represented exactly as " + target + " (it would become "
                        + new BigDecimal(narrowed).toPlainString()
                        + "). CAST the operands explicitly to choose how to handle the loss.");
            }
            return Result.ok(narrowed);
        }
        return Result.ok(value.doubleValue());
    }

    /**
     * Whether {@code value} is a Java integral box: the form an integer value may arrive in.
     */
    static boolean integral(final Object value) {
        return value instanceof Long || value instanceof Integer || value instanceof Short || value instanceof Byte
                || value instanceof BigInteger;
    }

    /**
     * A typed column for {@code field} from boxed {@code data}. Integer fields get the buffer of their width and
     * float fields theirs, with integer source values coerced to double (an integer the float cannot hold exactly
     * is {@link Kind#INVALID}, as {@link Column#cast} refuses it); a decimal field scales raw numbers and
     * {@link Decimal} values to its scale, passing already-unscaled {@link BigInteger} values through; a string field
     * stringifies non-string values; a boolean field is a {@link BoolColumn}; a date, timestamp, time or decimal field
     * is a {@link #primitive} column when it may be one; anything else is boxed.
     * {@link Kind#INVALID} for a value the column cannot hold.
     */
    public static Result<Column, ErrorDetails> of(final Field field, final List<?> data) {
        final var type = field.type();
        final var name = field.name();
        if (type.integer()) {
            final var longs = new ArrayList<Long>(data.size());
            for (final var value : data) {
                if (value != null && !integral(value)) {
                    return mismatch(field, value);
                }
                longs.add(value == null ? null : ((Number) value).longValue());
            }
            return IntegerColumn.of(name, type, longs, field.nullable()).map(Column.class::cast);
        }
        if (type.floating()) {
            // Source values are often integer literals (JSON 10, then 10.5): coerce them.
            final var doubles = new ArrayList<Double>(data.size());
            for (final var value : data) {
                if (value instanceof Decimal decimal) {
                    // An exact JSON decimal under a float field inferred past DECIMAL(38): its nearest double.
                    doubles.add(decimal.toDouble());
                    continue;
                }
                if (value != null && !(value instanceof Number)) {
                    return mismatch(field, value);
                }
                if (value == null) {
                    doubles.add(null);
                    continue;
                }
                final var exact = exact(name, (Number) value, type);
                if (!(exact instanceof Ok<Double, ErrorDetails>(var number))) {
                    return exact.cast();
                }
                doubles.add(number);
            }
            return FloatColumn.of(name, type, doubles, field.nullable()).map(Column.class::cast);
        }
        // A decimal inside a nested value is held unscaled, as a decimal column holds it.
        if (type.nested() && decimal(field)) {
            final Result<List<Object>, ErrorDetails> held = Malformed.capture(() -> data.stream().map(value -> walk(
                    value, field, (part, inner) -> Malformed.unwrap(unscaled(inner, part, scale(inner))))).toList());
            return held.then(values -> boxed(name, type, values, field.nullable(), field.precision()));
        }
        if (type == DataType.DECIMAL && data.stream().anyMatch(v -> v instanceof Number && !(v instanceof BigInteger)
                || v instanceof Decimal)) {
            final var scale = field.scale() == null ? 0 : field.scale();
            final var out = new ArrayList<Object>(data.size());
            for (final var value : data) {
                final var unscaled = unscaled(field, value, scale);
                if (!(unscaled instanceof Ok<BigInteger, ErrorDetails>(var number))) {
                    return unscaled.cast();
                }
                out.add(number);
            }
            return boxed(name, DataType.DECIMAL, out, field.nullable(), field.precision());
        }
        if (type == DataType.STRING) {
            final var strings = new ArrayList<String>(data.size());
            for (final var value : data) {
                strings.add(value == null ? null : value.toString());
            }
            return StringColumn.of(name, strings, field.nullable()).map(Column.class::cast);
        }
        if (type == DataType.BOOLEAN && data.stream().allMatch(v -> v == null || v instanceof Boolean)) {
            final var booleans = new ArrayList<Boolean>(data.size());
            for (final var value : data) {
                booleans.add((Boolean) value);
            }
            return BoolColumn.of(name, booleans, field.nullable()).map(Column.class::cast);
        }
        return boxed(name, type, data, field.nullable(), field.precision());
    }

    /**
     * {@code values} named {@code name} of {@code type} as a column of one {@code long} a value when the type is a
     * date, timestamp, time or decimal and every value has the integer that gives it back, a decimal at most 18
     * digits ({@code precision}, or each value when it is null); else empty, for a boxed column.
     *
     * @param name      the column's name
     * @param type      the column's type
     * @param values    the boxed values, null for a null
     * @param nullable  whether the column may hold nulls
     * @param precision a decimal's precision, or null when unknown
     * @return the column, or empty when it stays boxed
     */
    public static Optional<Column> primitive(final String name, final DataType type, final List<?> values,
            final boolean nullable, final Integer precision) {
        if (type == DataType.DECIMAL) {
            if (precision != null && precision > 18) {
                return Optional.empty();
            }
            if (precision == null && !values.stream().allMatch(v -> v == null
                    || v instanceof BigInteger unscaled && unscaled.abs().compareTo(EIGHTEEN) <= 0)) {
                return Optional.empty();
            }
        }
        return Internals.access().encode(name, type, values, nullable);
    }

    /**
     * {@code values} as a {@link #primitive} column when it may be one, else boxed.
     */
    private static Result<Column, ErrorDetails> boxed(final String name, final DataType type, final List<?> values,
            final boolean nullable, final Integer precision) {
        final var primitive = primitive(name, type, values, nullable, precision);
        if (primitive.isPresent()) {
            return Result.ok(primitive.get());
        }
        return ListColumn.of(name, type, values, nullable).map(Column.class::cast);
    }

    /**
     * {@code value} as an unscaled decimal at {@code scale}: an unscaled {@link BigInteger} passes through, a {@link
     * Decimal} or {@link BigDecimal} is rescaled, a raw number is scaled. Padding with zeros is exact; dropping digits
     * is not, so a value needing more scale than the field declares is {@link Kind#INVALID} rather than rounded.
     */
    private static Result<BigInteger, ErrorDetails> unscaled(final Field field, final Object value, final int scale) {
        return switch (value) {
            case null -> Result.ok(null);
            case BigInteger integer -> Result.ok(integer);
            case Decimal decimal -> rescale(decimal, scale, field.name());
            // Exactly, as a Decimal: a BigDecimal is a Number, and its longValue() would drop the fraction. A negative
            // scale (1E+3) is brought to 0, which loses nothing.
            case BigDecimal number -> {
                final var exact = number.scale() < 0 ? number.setScale(0) : number;
                yield rescale(new Decimal(exact.unscaledValue(), exact.scale()), scale, field.name());
            }
            case Double number when !Double.isFinite(number) -> mismatch(field, value);
            case Float number when !Float.isFinite(number) -> mismatch(field, value);
            case Number number -> {
                final var parts = number instanceof Double || number instanceof Float
                        ? Conversions.parts(number.doubleValue())
                        : Conversions.parts(number.longValue());
                yield rescale(new Decimal(parts.unscaled(), parts.scale()), scale, field.name());
            }
            default -> mismatch(field, value);
        };
    }

    private static Result<BigInteger, ErrorDetails> rescale(final Decimal value, final int scale, final String name) {
        final var shift = scale - value.scale();
        if (shift >= 0) {
            return Result.ok(value.unscaled().multiply(BigInteger.TEN.pow(shift)));
        }
        final var normalized = value.normalized();
        final var shrink = scale - normalized.scale();
        if (shrink >= 0) {
            return Result.ok(normalized.unscaled().multiply(BigInteger.TEN.pow(shrink)));
        }
        return Result.fail(Kind.INVALID, "Column \"" + name + "\" has scale " + scale + " but the value " + value
                + " needs " + normalized.scale() + " (storing it would drop digits)");
    }

    private static <T> Result<T, ErrorDetails> mismatch(final Field field, final Object value) {
        return Result.fail(Kind.INVALID, "Column \"" + field.name() + "\" is " + field.type() + " but the value "
                + value + " is a " + value.getClass().getSimpleName());
    }

    /**
     * A column named {@code name} of {@code type} from boxed {@code values}, nullable when one is null: a numeric,
     * string or boolean column gets its typed buffers when every value matches, a date, timestamp, time or decimal
     * column its {@link #primitive} form when it may have one, otherwise a boxed column. For format
     * readers that build columns without a schema. {@link Kind#INVALID} for an integer outside the range of its width.
     */
    public static Result<Column, ErrorDetails> values(final String name, final DataType type, final List<?> values) {
        // A stream, not contains(null): an immutable JDK list throws on a null query.
        final var nullable = values.stream().anyMatch(Objects::isNull);
        final var field = Field.of(name, type, nullable);
        final var typed = switch (type) {
            case INT8, INT16, INT32, INT64 -> values.stream().allMatch(v -> v == null || integral(v));
            case FLOAT32, FLOAT64 -> values.stream().allMatch(v -> v == null || v instanceof Double);
            case BOOLEAN -> values.stream().allMatch(v -> v == null || v instanceof Boolean);
            case STRING -> values.stream().allMatch(v -> v == null || v instanceof String);
            default -> false;
        };
        return typed ? of(field, values) : boxed(name, type, values, nullable, null);
    }

    /**
     * One typed column per field of {@code schema} from row maps. When {@code strict} (explicit-schema
     * construction), a row key that is not a field, or a value whose type contradicts its field, is
     * {@link Kind#INVALID} rather than silently dropped or stringified.
     */
    public static Result<List<Column>, ErrorDetails> rows(final List<? extends Map<String, ?>> rows,
            final Schema schema, final boolean strict) {
        final var data = new LinkedHashMap<String, List<Object>>();
        for (final var field : schema.fields()) {
            data.put(field.name(), new ArrayList<>(rows.size()));
        }
        final var names = new HashSet<>(schema.names());
        for (final var row : rows) {
            if (strict) {
                for (final var key : row.keySet()) {
                    if (!names.contains(key)) {
                        return Result.fail(Kind.INVALID, "Row has field \"" + key + "\" not in the schema ("
                                + String.join(", ", schema.names()) + "); explicit-schema construction is strict");
                    }
                }
            }
            for (final var field : schema.fields()) {
                final var value = row.get(field.name());
                if (strict) {
                    final var checked = check(field, value);
                    if (!checked.ok()) {
                        return checked.cast();
                    }
                }
                data.get(field.name()).add(value);
            }
        }
        return of(schema, data, rows.size(), false);
    }

    /**
     * One typed column per field of {@code schema} from its list of values in {@code data}, as {@link #rows} builds
     * them from the row maps those lists make; a field {@code data} lacks is null in every row. When {@code strict},
     * a value whose type contradicts its field is {@link Kind#INVALID}, the first in row order.
     *
     * @param schema the fields of the columns
     * @param data   each field's values by its name, in row order
     * @param rows   the number of rows, the length of every list
     * @param strict true to reject a contradicting value, false to coerce it
     * @return the columns, or an Err of kind INVALID when a value does not fit its field
     */
    public static Result<List<Column>, ErrorDetails> of(final Schema schema, final Map<String, ? extends List<?>> data,
            final int rows, final boolean strict) {
        if (strict) {
            for (var row = 0; row < rows; row++) {
                for (final var field : schema.fields()) {
                    final var values = data.get(field.name());
                    final var checked = check(field, values == null ? null : values.get(row));
                    if (!checked.ok()) {
                        return checked.cast();
                    }
                }
            }
        }
        final var out = new ArrayList<Column>(schema.size());
        for (final var field : schema.fields()) {
            final List<?> values = data.get(field.name());
            final var column = of(field, values == null ? Collections.nCopies(rows, null) : values);
            if (!(column instanceof Ok<Column, ErrorDetails>(var value))) {
                return column.cast();
            }
            out.add(value);
        }
        return Result.ok(List.copyOf(out));
    }

    /**
     * {@code rows} as one list of values a key, in the order the keys are first seen, null where a row lacks the key.
     *
     * @param rows one map per row, key to value
     * @return each key's values in row order, every list as long as {@code rows}
     */
    public static Map<String, List<Object>> lists(final List<? extends Map<String, ?>> rows) {
        final var out = new LinkedHashMap<String, List<Object>>();
        for (var row = 0; row < rows.size(); row++) {
            for (final var entry : rows.get(row).entrySet()) {
                final var values = out.computeIfAbsent(entry.getKey(), key -> new ArrayList<>());
                while (values.size() < row) {
                    values.add(null);
                }
                values.add(entry.getValue());
            }
        }
        for (final var values : out.values()) {
            while (values.size() < rows.size()) {
                values.add(null);
            }
        }
        return out;
    }

    /**
     * {@link Kind#INVALID} for a value whose type contradicts {@code field}. Only for the strict path: an inferred
     * schema is derived from the values, so they always fit.
     */
    private static Result<Void, ErrorDetails> check(final Field field, final Object value) {
        if (value == null) {
            return Result.ok(null);
        }
        return fits(field.type(), value) ? Result.ok(null) : mismatch(field, value);
    }

    /**
     * Whether {@code value}, not null, is a value of {@code type}: a number of an integer type is integral, a
     * decimal or float is any number, a LIST a list, and a STRUCT or MAP a map. A NULL type takes no value.
     *
     * @param type  the type
     * @param value the value, not null
     * @return whether it fits
     */
    public static boolean fits(final DataType type, final Object value) {
        return switch (type) {
            case DECIMAL -> value instanceof Number || value instanceof Decimal;
            case FLOAT32, FLOAT64 -> value instanceof Number;
            case INT8, INT16, INT32, INT64 -> integral(value);
            case NULL -> false;
            case STRING -> value instanceof String;
            case BOOLEAN -> value instanceof Boolean;
            case BINARY -> value instanceof byte[];
            // An epoch count is not a date: which unit would it be?
            case DATE, TIMESTAMP -> value instanceof Instant;
            case TIME -> value instanceof Duration;
            case INTERVAL -> value instanceof Interval;
            case UUID -> value instanceof UUID;
            case LIST -> value instanceof List;
            case MAP, STRUCT -> value instanceof Map;
        };
    }

    /**
     * An empty boxed column per field of {@code schema}.
     */
    public static List<Column> empty(final Schema schema) {
        return schema.fields().stream()
                .map(field -> (Column) ListColumn.of(field.name(), field.type(), List.of(), field.nullable()).value())
                .toList();
    }

    /**
     * The {@code names} columns, in that order, found with {@code lookup}; {@link Kind#INVALID} for a missing one.
     */
    public static Result<List<Column>, ErrorDetails> select(final List<String> names,
            final Function<String, Optional<Column>> lookup) {
        final var out = new ArrayList<Column>(names.size());
        for (final var name : names) {
            final var found = lookup.apply(name);
            if (found.isEmpty()) {
                return Result.fail(Kind.INVALID, "Column not found: " + name);
            }
            out.add(found.get());
        }
        return Result.ok(List.copyOf(out));
    }

    /**
     * Check that {@code columns} match {@code schema} in count, name, equal length and exact type, the one exception
     * being a column of nulls, which fits any field (but a concrete column under a null field does not); a
     * non-nullable field must not carry nulls, nor a non-nullable child of a struct, list or map field.
     * {@link Kind#INVALID} on any violation.
     */
    public static Result<Void, ErrorDetails> validate(final List<Column> columns, final Schema schema) {
        if (columns.size() != schema.size()) {
            return Result.fail(Kind.INVALID, "Column count (" + columns.size()
                    + ") does not match schema field count (" + schema.size() + ")");
        }
        if (columns.isEmpty()) {
            return Result.ok(null);
        }
        final var expected = columns.getFirst().size();
        for (var i = 0; i < columns.size(); i++) {
            final var column = columns.get(i);
            final var field = schema.get(i);
            if (column.size() != expected) {
                return Result.fail(Kind.INVALID, "Column " + column.name() + " has length " + column.size()
                        + ", expected " + expected);
            }
            if (!column.name().equals(field.name())) {
                return Result.fail(Kind.INVALID, "Column name " + column.name() + " does not match schema field "
                        + field.name());
            }
            if (column.type() != field.type() && column.type() != DataType.NULL) {
                return Result.fail(Kind.INVALID, "Column " + column.name() + " has type " + column.type()
                        + " but schema field declares " + field.type());
            }
            final var path = !field.nullable() && column.nulls() ? field.name() : nested(column, field);
            if (path != null) {
                return Result.fail(Kind.INVALID, "Column " + column.name() + " contains nulls but schema field "
                        + path + " is declared non-nullable");
            }
        }
        return Result.ok(null);
    }

    /**
     * The path ({@code s.a}, {@code l.element}) of the first non-nullable child of the nested {@code field} that a
     * value of {@code column} holds a null under, or null for none or a field that is not nested. Children are
     * checked at every depth.
     */
    private static String nested(final Column column, final Field field) {
        if (!field.type().nested() || field.children().isEmpty() || column.type() == DataType.NULL) {
            return null;
        }
        for (var i = 0; i < column.size(); i++) {
            final var found = misfit(column.value(i), field, field.name());
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    /**
     * The path of the first non-nullable child of {@code field} that {@code value} holds a null under, or null.
     */
    private static String misfit(final Object value, final Field field, final String path) {
        return switch (value) {
            case Map<?, ?> map when field.type() == DataType.STRUCT -> {
                for (final var child : field.children()) {
                    final var found = check(map.get(child.name()), child, path);
                    if (found != null) {
                        yield found;
                    }
                }
                yield null;
            }
            case List<?> list when field.type() == DataType.LIST && !field.children().isEmpty() -> {
                for (final var item : list) {
                    final var found = check(item, field.children().getFirst(), path);
                    if (found != null) {
                        yield found;
                    }
                }
                yield null;
            }
            case Map<?, ?> map when field.type() == DataType.MAP && !field.children().isEmpty() -> {
                // The one child is the entry struct of a key and a value.
                final var entry = field.children().getFirst();
                if (entry.children().size() != 2) {
                    yield null;
                }
                final var inner = path + "." + entry.name();
                for (final var pair : map.entrySet()) {
                    final var key = check(pair.getKey(), entry.children().getFirst(), inner);
                    final var found = key != null ? key : check(pair.getValue(), entry.children().get(1), inner);
                    if (found != null) {
                        yield found;
                    }
                }
                yield null;
            }
            case null, default -> null;
        };
    }

    /**
     * {@code value} under the {@code child} field of the one at {@code path}: as {@link #misfit}.
     */
    private static String check(final Object value, final Field child, final String path) {
        final var named = path + "." + child.name();
        if (value == null) {
            return child.nullable() ? null : named;
        }
        return child.type().nested() ? misfit(value, child, named) : null;
    }

    /**
     * {@code tables} concatenated into one named {@code name} conformed to {@code schema}, null-filling a column a
     * table lacks: files written before a column was added do not have it, so a lakehouse read pads rather than
     * fails. A column is aligned to its field first: an integer column
     * narrower than its integer field is widened, and a decimal column at a narrower scale than its field's (as its
     * table's schema says) is rescaled, so files written at other widths or scales read as one column. The table of
     * one batch conformed is the one-table case.
     */
    public static Result<Table, ErrorDetails> unify(final String name, final List<Table> tables, final Schema schema) {
        return join(name, new ArrayList<>(tables), schema);
    }

    /**
     * {@code tables} joined as {@link #unify} joins them, releasing each table's columns as their field is joined:
     * {@code tables}, which the caller gives up, is emptied first and each table's column dropped once its field's
     * joined column is built, so the join holds about one copy of the rows and one joined column, where
     * {@link #unify}'s caller, keeping its list, holds every table to the end. A caller that keeps no other
     * reference to the tables gets the release.
     *
     * @param name   the joined table's name
     * @param tables the tables, in order; emptied
     * @param schema the schema to conform them to
     * @return the joined table, or the failure to align or join a column
     */
    public static Result<Table, ErrorDetails> join(final String name, final List<Table> tables, final Schema schema) {
        final var count = tables.size();
        final var fields = schema.fields();
        final var parts = new Column[count][fields.size()];
        final var owns = new Field[count][fields.size()];
        final var sizes = new int[count];
        for (var i = 0; i < count; i++) {
            final var table = tables.get(i);
            sizes[i] = table.size();
            for (var f = 0; f < fields.size(); f++) {
                final var field = fields.get(f);
                final var found = table.column(field.name());
                if (!found.ok()) {
                    return found.cast();
                }
                parts[i][f] = found.value().orElse(null);
                owns[i][f] = parts[i][f] == null ? null : table.schema().field(field.name()).orElseThrow();
            }
        }
        tables.clear();
        final var columns = new ArrayList<Column>(fields.size());
        for (var f = 0; f < fields.size(); f++) {
            final var field = fields.get(f);
            final var pieces = new ArrayList<Column>(count);
            for (var i = 0; i < count; i++) {
                final var piece = parts[i][f] != null ? aligned(parts[i][f], owns[i][f], field)
                        : values(field.name(), field.type(), Collections.nCopies(sizes[i], null));
                parts[i][f] = null;
                if (!(piece instanceof Ok<Column, ErrorDetails>(var column))) {
                    return piece.cast();
                }
                pieces.add(column);
            }
            final var joined = Column.concat(pieces);
            pieces.clear();
            if (!(joined instanceof Ok<Column, ErrorDetails>(var column))) {
                return joined.cast();
            }
            columns.add(column);
        }
        return Table.of(name, columns, schema);
    }

    /**
     * {@code column}, whose field in its table is {@code own}, aligned to {@code field}: as {@link #unify}.
     */
    private static Result<Column, ErrorDetails> aligned(final Column column, final Field own, final Field field) {
        if (field.type().integer() && column.type().integer() && column.type().size() < field.type().size()) {
            return column.cast(field.type());
        }
        if (field.type() == DataType.DECIMAL && column.type() == DataType.DECIMAL) {
            final var from = own.scale() == null ? 0 : own.scale();
            final var to = field.scale() == null ? 0 : field.scale();
            return Result.ok(from < to ? column.rescale(from, to) : column);
        }
        return Result.ok(column);
    }

    /**
     * The decimal that holds every value of decimals {@code a} and {@code b}. The wider
     * scale, and the precision of the wider integer part at that scale, at most 38; a side's unknown precision leaves
     * the precision unknown, and an unknown scale both. Past 38 digits the scale is kept.
     *
     * @param a a decimal field
     * @param b another decimal field
     * @return {@code a} with the union's precision and scale
     */
    public static Field decimal(final Field a, final Field b) {
        if (a.scale() == null || b.scale() == null) {
            return a.withDecimal(null, null);
        }
        final var scale = Math.max(a.scale(), b.scale());
        if (a.precision() == null || b.precision() == null) {
            return a.withDecimal(null, scale);
        }
        final var whole = Math.max(a.precision() - a.scale(), b.precision() - b.scale());
        return a.withDecimal(Math.min(whole + scale, 38), scale);
    }

    /**
     * Row {@code index} of {@code columns} as a map keyed by {@code keys}, {@code schema}'s field names with each
     * repeat numbered ({@link Schema#numbered}), in field order. A decimal column is stored
     * unscaled with its scale on the field, so its value becomes a {@link Decimal}, which round-trips through
     * building a table from rows.
     */
    public static Map<String, Object> row(final List<String> keys, final Schema schema, final List<Column> columns,
            final int index) {
        final var out = new LinkedHashMap<String, Object>();
        for (var i = 0; i < columns.size(); i++) {
            final var field = schema.get(i);
            final var value = columns.get(i).value(index);
            out.put(keys.get(i), scaled(value, field));
        }
        return out;
    }

    /**
     * {@code value} of {@code field} as a user is given it: a decimal, also one inside a nested value, as a
     * {@link Decimal} at its field's scale.
     *
     * @param value the column value, or null
     * @param field its field
     * @return the value
     */
    public static Object scaled(final Object value, final Field field) {
        if (field.type() != DataType.DECIMAL && !(field.type().nested() && decimal(field))) {
            return value;
        }
        return walk(value, field, (part, inner) -> part instanceof BigInteger unscaled ? new Decimal(unscaled,
                scale(inner)) : part);
    }

    private static int scale(final Field field) {
        return field.scale() == null ? 0 : field.scale();
    }

    // Whether `field` is a decimal or holds one.
    private static boolean decimal(final Field field) {
        return field.type() == DataType.DECIMAL || field.children().stream().anyMatch(Columns::decimal);
    }

    // `value` of `field`, each decimal in it put through `leaf` with the decimal's field; nested values are copied.
    private static Object walk(final Object value, final Field field, final BiFunction<Object, Field, Object> leaf) {
        if (value == null) {
            return null;
        }
        return switch (field.type()) {
            case DECIMAL -> leaf.apply(value, field);
            case LIST -> {
                if (!(value instanceof List<?> list) || field.children().size() != 1) {
                    yield value;
                }
                final var element = field.children().getFirst();
                final var out = new ArrayList<Object>(list.size());
                for (final var item : list) {
                    out.add(walk(item, element, leaf));
                }
                yield out;
            }
            case STRUCT -> {
                if (!(value instanceof Map<?, ?> members)) {
                    yield value;
                }
                final var out = new LinkedHashMap<Object, Object>();
                for (final var entry : members.entrySet()) {
                    final var child = field.children().stream().filter(each -> each.name().equals(entry.getKey()))
                            .findFirst();
                    out.put(entry.getKey(), child.isEmpty() ? entry.getValue() : walk(entry.getValue(), child.get(),
                            leaf));
                }
                yield out;
            }
            case MAP -> {
                if (!(value instanceof Map<?, ?> entries) || field.children().size() != 1
                        || field.children().getFirst().children().size() != 2) {
                    yield value;
                }
                final var key = field.children().getFirst().children().getFirst();
                final var item = field.children().getFirst().children().get(1);
                final var out = new LinkedHashMap<Object, Object>();
                for (final var entry : entries.entrySet()) {
                    out.put(walk(entry.getKey(), key, leaf), walk(entry.getValue(), item, leaf));
                }
                yield out;
            }
            default -> value;
        };
    }

    /**
     * {@code row} written as a map: {@code {a: 1, b: x}}.
     */
    public static String format(final Map<String, Object> row) {
        final var out = new StringBuilder("{");
        var first = true;
        for (final var entry : row.entrySet()) {
            if (!first) {
                out.append(", ");
            }
            first = false;
            out.append(entry.getKey()).append(": ").append(entry.getValue());
        }
        return out.append('}').toString();
    }

    /**
     * {@code base} with each field's type reconciled to the type of the matching {@code combined} column, so a width
     * promotion during a concat or append is reflected and field and column types agree.
     */
    public static Schema promoted(final Schema base, final List<Column> combined) {
        final var fields = new ArrayList<Field>(combined.size());
        for (var i = 0; i < combined.size(); i++) {
            final var field = base.get(i);
            final var type = combined.get(i).type();
            fields.add(field.type() == type ? field : field.withType(type));
        }
        return new Schema(fields, base.metadata());
    }
}

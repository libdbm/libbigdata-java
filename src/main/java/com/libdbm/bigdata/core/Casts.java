package com.libdbm.bigdata.core;

import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Limits;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * The implementations behind {@link Column#cast}, {@link Column#rescale} and {@link Column#concat}.
 */
final class Casts {

    private Casts() {
    }

    static Result<Column, ErrorDetails> cast(final Column column, final DataType target) {
        if (column.type() == target) {
            return Result.ok(column);
        }
        // A column of NULL literals (SELECT NULL in a UNION branch) takes any type: every value is null.
        if (column.type() == DataType.NULL) {
            return Result.ok(empty(column.name(), target, column.size()));
        }
        // Only the widening promotions DataType.common produces: a float to an integer would
        // truncate, a narrower integer would overflow, and a decimal to a float needs the scale on its field.
        final var source = column.type();
        final var values = column.values();
        if (source.integer() && target.floating()) {
            final var doubles = new ArrayList<Double>(values.size());
            for (final var value : values) {
                if (value == null) {
                    doubles.add(null);
                    continue;
                }
                final var exact = Columns.exact(column.name(), (Long) value, target);
                if (!(exact instanceof Ok<Double, ErrorDetails>(var number))) {
                    return exact.cast();
                }
                doubles.add(number);
            }
            return FloatColumn.of(column.name(), target, doubles, column.nullable()).map(Column.class::cast);
        }
        if (source.integer() && target == DataType.DECIMAL) {
            final var decimals = new ArrayList<Object>(values.size());
            for (final var value : values) {
                decimals.add(value == null ? null : BigInteger.valueOf((Long) value));
            }
            return Columns.primitive(column.name(), DataType.DECIMAL, decimals, column.nullable(), null)
                    .map(Result::<Column, ErrorDetails>ok)
                    .orElseGet(() -> ListColumn.of(column.name(), DataType.DECIMAL, decimals, column.nullable())
                            .map(Column.class::cast));
        }
        if (source.integer() && target.integer() && rank(target) > rank(source)) {
            final var longs = values.stream().map(Long.class::cast).toList();
            return IntegerColumn.of(column.name(), target, longs, column.nullable()).map(Column.class::cast);
        }
        if (source == DataType.FLOAT32 && target == DataType.FLOAT64) {
            final var doubles = values.stream().map(Double.class::cast).toList();
            return FloatColumn.of(column.name(), target, doubles, column.nullable()).map(Column.class::cast);
        }
        return Result.fail(Kind.INVALID, "Cannot cast column \"" + column.name() + "\" from " + source + " to "
                + target + ": castTo widens only");
    }

    /**
     * {@code size} nulls named {@code name}, typed {@code target}.
     */
    private static Column empty(final String name, final DataType target, final int size) {
        final List<Object> nulls = Collections.nCopies(size, null);
        return switch (target) {
            case INT8, INT16, INT32, INT64 -> IntegerColumn.adopt(name, target, IntegerColumn.buffer(target, size),
                    all(size));
            case FLOAT32, FLOAT64 -> FloatColumn.adopt(name, target, FloatColumn.buffer(target, size), all(size));
            case STRING -> StringColumn.adopt(name, new int[size + 1], new byte[0], all(size));
            case BOOLEAN -> BoolColumn.adopt(name, size, Bitmap.allocate(size), all(size));
            case DATE, TIMESTAMP, TIME, DECIMAL -> PrimitiveColumn.adopt(name, target, new long[size], all(size));
            default -> ListColumn.of(name, target, nulls).value();
        };
    }

    /**
     * A bitmap of {@code size} set bits.
     */
    private static byte[] all(final int size) {
        final var bits = Bitmap.allocate(size);
        for (var i = 0; i < size; i++) {
            Bitmap.set(bits, i);
        }
        return bits;
    }

    static Column rescale(final Column column, final int from, final int to) {
        if (column.type() != DataType.DECIMAL) {
            throw new IllegalArgumentException("rescale on a non-decimal column \"" + column.name() + "\"");
        }
        if (to < from) {
            throw new IllegalArgumentException(
                    "rescale cannot narrow scale " + from + " to " + to + " on \"" + column.name() + "\"");
        }
        if (to == from) {
            return column;
        }
        final var factor = BigInteger.TEN.pow(to - from);
        final var out = new ArrayList<Object>(column.size());
        for (final var value : column.values()) {
            out.add(value == null ? null : ((BigInteger) value).multiply(factor));
        }
        return ListColumn.of(column.name(), DataType.DECIMAL, out, column.nullable()).value();
    }

    private static int rank(final DataType type) {
        return switch (type) {
            case INT8 -> 0;
            case INT16 -> 1;
            case INT32 -> 2;
            default -> 3;
        };
    }

    static Result<Column, ErrorDetails> concat(final List<Column> pieces) {
        if (pieces.isEmpty()) {
            throw new IllegalArgumentException("concat needs at least one piece");
        }
        final var name = pieces.getFirst().name();
        for (final var piece : pieces) {
            if (!piece.name().equals(name)) {
                return Result.fail(Kind.INVALID,
                        "concat: column name mismatch (\"" + piece.name() + "\" vs \"" + name + "\")");
            }
        }
        // A column is held in arrays: past an array's length its rows, or a fixed-width column's bytes, do not fit.
        var rows = 0L;
        var bytes = 0L;
        for (final var piece : pieces) {
            rows += piece.size();
            if (piece instanceof FixedColumn fixed) {
                bytes += (long) fixed.size() * fixed.width();
            }
        }
        if (rows > Limits.ARRAY || bytes > Limits.ARRAY) {
            return Result.fail(Kind.INVALID, "Column \"" + name + "\" would hold " + rows + " rows of " + bytes
                    + " fixed-width bytes, past the " + Limits.ARRAY + " an array holds");
        }
        // The result type is the first concrete piece's; a piece of nulls widens to it.
        var type = DataType.NULL;
        for (final var piece : pieces) {
            if (piece.type() != DataType.NULL) {
                type = piece.type();
                break;
            }
        }
        final var nullable = pieces.stream().anyMatch(Column::nulls);
        // Promote to the widest piece's actual width, so an all-int8 concat stays int8 while a mixed set widens
        // only as far as needed; mixed integer and float families fall through to the boxed path.
        DataType widest = null;
        if (pieces.stream().allMatch(piece -> piece.type().integer())) {
            widest = pieces.stream().map(Column::type).reduce((a, b) -> rank(a) >= rank(b) ? a : b).orElseThrow();
        } else if (pieces.stream().allMatch(piece -> piece.type().floating())) {
            widest = pieces.stream().anyMatch(piece -> piece.type() == DataType.FLOAT64) ? DataType.FLOAT64
                    : DataType.FLOAT32;
        }
        if (widest != null && pieces.stream().allMatch(p -> p instanceof IntegerColumn || p instanceof FloatColumn)) {
            return Result.ok(numeric(name, widest, pieces, nullable));
        }
        if (pieces.stream().allMatch(piece -> piece instanceof StringColumn)) {
            return StringColumn.concat(name, pieces.stream().map(StringColumn.class::cast).toList());
        }
        if (pieces.stream().allMatch(piece -> piece instanceof BoolColumn)) {
            return Result.ok(BoolColumn.concat(name, pieces.stream().map(BoolColumn.class::cast).toList()));
        }
        if (pieces.stream().allMatch(piece -> piece instanceof FixedColumn fixed
                && fixed.width() == ((FixedColumn) pieces.getFirst()).width()
                && fixed.type() == pieces.getFirst().type())) {
            return Result.ok(FixedColumn.concat(name, pieces.stream().map(FixedColumn.class::cast).toList()));
        }
        final var primitives = primitives(name, pieces);
        if (primitives != null) {
            return Result.ok(PrimitiveColumn.concat(name, primitives));
        }
        final var all = new ArrayList<Object>();
        for (final var piece : pieces) {
            all.addAll(piece.values());
        }
        // One numeric family with a boxed piece among them: box the values under the widest type.
        if (widest != null) {
            return ListColumn.of(name, widest, all, nullable).map(Column.class::cast);
        }
        // Otherwise every piece must be the same concrete type, or nulls: one label over incompatible types would
        // misreport the data.
        for (final var piece : pieces) {
            if (piece.type() != DataType.NULL && piece.type() != type) {
                return Result.fail(Kind.INVALID, "concat: incompatible column types (" + piece.type() + " vs " + type
                        + ") for \"" + name + "\"");
            }
        }
        return ListColumn.of(name, type, all, nullable).map(Column.class::cast);
    }

    /**
     * {@code pieces} as primitive columns of one type when one is and every other is too or holds no value (no row,
     * the NULL type, or only nulls), which becomes a primitive column of nulls, so a piece of nulls takes its model's
     * form; else null.
     */
    private static List<PrimitiveColumn> primitives(final String name, final List<Column> pieces) {
        final var model = pieces.stream().filter(PrimitiveColumn.class::isInstance).findFirst();
        if (model.isEmpty()) {
            return null;
        }
        final var type = model.get().type();
        final var out = new ArrayList<PrimitiveColumn>(pieces.size());
        for (final var piece : pieces) {
            if (piece instanceof PrimitiveColumn primitive && piece.type() == type) {
                out.add(primitive);
            } else if (piece.size() == 0 || piece.type() == DataType.NULL
                    || piece.nulls() && piece.values().stream().allMatch(Objects::isNull)) {
                out.add(PrimitiveColumn.adopt(name, type, new long[piece.size()], all(piece.size())));
            } else {
                return null;
            }
        }
        return out;
    }

    /**
     * Typed pieces of one numeric family copied into a buffer of {@code widest}, null bitmaps realigned.
     */
    private static Column numeric(final String name, final DataType widest, final List<Column> pieces,
            final boolean nullable) {
        var total = 0;
        for (final var piece : pieces) {
            total += piece.size();
        }
        final var floating = widest.floating();
        final var out = floating ? FloatColumn.buffer(widest, total) : IntegerColumn.buffer(widest, total);
        final var bits = nullable ? Bitmap.allocate(total) : null;
        var offset = 0;
        for (final var piece : pieces) {
            final byte[] source;
            final int from;
            if (piece instanceof IntegerColumn integers) {
                IntegerColumn.copy(integers.data(), integers.start(), out, offset, piece.size());
                source = integers.bitmap();
                from = integers.start();
            } else {
                final var floats = (FloatColumn) piece;
                FloatColumn.copy(floats.data(), floats.start(), out, offset, piece.size());
                source = floats.bitmap();
                from = floats.start();
            }
            if (bits != null && source != null) {
                Bitmap.copy(source, from, bits, offset, piece.size());
            }
            offset += piece.size();
        }
        return floating ? FloatColumn.adopt(name, widest, out, bits) : IntegerColumn.adopt(name, widest, out, bits);
    }
}

package com.libdbm.bigdata.core;

import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * A date, timestamp, time or decimal column held as one {@code long} a value, with a packed null bitmap (a set bit
 * means null) when the column is nullable: a date as its days since 1970-01-01, a timestamp as its microseconds since
 * the epoch, a time as its microseconds since midnight, and a decimal of at most 18 digits as its unscaled value (its
 * scale stays on the field). A value read from it is the {@link Instant}, {@link Duration} or {@link BigInteger} a
 * {@link ListColumn} of the type holds, and {@link #toLong} reads the {@code long} itself. It is public so a switch
 * over {@link Column} can name every class and need no {@code default}; only the library builds one, and reads its
 * integers in bulk through {@code core.internal.Access}.
 */
public final class PrimitiveColumn implements Column {

    /**
     * The types a primitive column holds.
     */
    static final Set<DataType> KINDS = Set.of(DataType.DATE, DataType.TIMESTAMP, DataType.TIME, DataType.DECIMAL);

    /**
     * 10 to the powers 0 to 22, each an exact double.
     */
    private static final double[] POWERS = {1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12,
            1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22};
    /**
     * Seconds a day.
     */
    private static final long DAY = 86_400L;

    /**
     * Microseconds a second.
     */
    private static final long MICROS = 1_000_000L;

    /**
     * The seconds whose microseconds, with any fraction, fit a {@code long}.
     */
    private static final long LOW = Long.MIN_VALUE / MICROS + 1;
    private static final long HIGH = Long.MAX_VALUE / MICROS - 1;

    private final String name;
    private final DataType type;
    private final long[] data;
    private final byte[] bitmap;
    // The first row's index in data and bitmap, and the rows: a slice is a view of its parent's buffers.
    private final int start;
    private final int size;
    private final boolean nulls;

    private PrimitiveColumn(final String name, final DataType type, final long[] data, final byte[] bitmap) {
        this(name, type, data, bitmap, 0, data.length);
    }

    private PrimitiveColumn(final String name, final DataType type, final long[] data, final byte[] bitmap,
            final int start, final int size) {
        this.name = name;
        this.type = type;
        this.data = data;
        this.bitmap = bitmap;
        this.start = start;
        this.size = size;
        this.nulls = bitmap != null && Bitmap.any(bitmap, start, size);
    }

    /**
     * A column over {@code data} and an optional null bitmap without copying them: the caller hands them over and
     * must not change them. Throws {@link IllegalArgumentException} for a type that is not one of {@link #KINDS} or
     * a bitmap that does not cover every row.
     */
    static PrimitiveColumn adopt(final String name, final DataType type, final long[] data, final byte[] bitmap) {
        if (!KINDS.contains(type)) {
            throw new IllegalArgumentException("PrimitiveColumn cannot hold " + type);
        }
        if (bitmap != null && bitmap.length != Bitmap.bytes(data.length)) {
            throw new IllegalArgumentException("Null bitmap length " + bitmap.length + " != expected "
                    + Bitmap.bytes(data.length) + " for " + data.length + " rows");
        }
        return new PrimitiveColumn(name, type, data, bitmap);
    }

    /**
     * A primitive column of {@code type} from boxed {@code values}, or null when one has no integer that gives it
     * back: a date that is not a UTC midnight, an instant or a duration finer than a microsecond or past a
     * {@code long} of them, an unscaled value past 64 bits, a value of another class, or a null when the column is
     * not nullable.
     */
    static PrimitiveColumn encode(final String name, final DataType type, final List<?> values,
            final boolean nullable) {
        if (!KINDS.contains(type)) {
            return null;
        }
        final var count = values.size();
        final var data = new long[count];
        final var bitmap = nullable ? Bitmap.allocate(count) : null;
        for (var i = 0; i < count; i++) {
            final var value = values.get(i);
            if (value == null) {
                if (bitmap == null) {
                    return null;
                }
                Bitmap.set(bitmap, i);
                continue;
            }
            final var integer = integer(type, value);
            if (integer == null) {
                return null;
            }
            data[i] = integer;
        }
        return new PrimitiveColumn(name, type, data, bitmap);
    }

    /**
     * The integer of {@code value} of {@code type}, or null when none gives it back.
     */
    private static Long integer(final DataType type, final Object value) {
        return switch (value) {
            case Instant at when type == DataType.DATE -> at.getNano() == 0
                    && Math.floorMod(at.getEpochSecond(), DAY) == 0
                            ? Math.floorDiv(at.getEpochSecond(), DAY) : null;
            case Instant at when type == DataType.TIMESTAMP -> micros(at.getEpochSecond(), at.getNano());
            case Duration at when type == DataType.TIME -> micros(at.getSeconds(), at.getNano());
            case BigInteger unscaled when type == DataType.DECIMAL -> unscaled.bitLength() < 64 ? unscaled.longValue()
                    : null;
            default -> null;
        };
    }

    /**
     * {@code seconds} and {@code nanos} as microseconds, or null when finer than one or past a {@code long}.
     */
    private static Long micros(final long seconds, final int nanos) {
        if (nanos % 1000 != 0 || seconds < LOW || seconds > HIGH) {
            return null;
        }
        return seconds * MICROS + nanos / 1000;
    }

    /**
     * {@code pieces}, all of one type, joined into one column named {@code name}, nullable when any piece is.
     */
    static PrimitiveColumn concat(final String name, final List<PrimitiveColumn> pieces) {
        var count = 0;
        for (final var piece : pieces) {
            count += piece.size;
        }
        final var out = new long[count];
        final var bits = pieces.stream().anyMatch(PrimitiveColumn::nullable) ? Bitmap.allocate(count) : null;
        var at = 0;
        for (final var piece : pieces) {
            System.arraycopy(piece.data, piece.start, out, at, piece.size);
            if (bits != null && piece.bitmap != null) {
                Bitmap.copy(piece.bitmap, piece.start, bits, at, piece.size);
            }
            at += piece.size;
        }
        return new PrimitiveColumn(name, pieces.getFirst().type, out, bits);
    }

    /**
     * The value at {@code index} as the column holds it: a date's days since 1970-01-01, a timestamp's microseconds
     * since the epoch, a time's microseconds since midnight, or a decimal's unscaled value (its scale is the field's).
     * A null row's value is not defined (a decoder may leave any value there); check {@link #isNull} first.
     *
     * @param index the row, from 0 to {@code size() - 1}
     * @return the value, not defined for a null row
     */
    public long toLong(final int index) {
        Objects.checkIndex(index, size);
        return data[start + index];
    }

    /**
     * The value of the integer {@code value} of this column's type.
     */
    private Object box(final long value) {
        return switch (type) {
            case DATE -> Instant.ofEpochSecond(value * DAY);
            case TIMESTAMP -> Instant.ofEpochSecond(Math.floorDiv(value, MICROS), Math.floorMod(value, MICROS) * 1000);
            case TIME -> Duration.of(value, ChronoUnit.MICROS);
            default -> BigInteger.valueOf(value);
        };
    }

    /**
     * The integers, for {@link Installer}.
     */
    long[] data() {
        return data;
    }

    /**
     * The null bitmap, or null, for {@link Installer}.
     */
    byte[] bitmap() {
        return bitmap;
    }

    /**
     * The first row's index in {@link #data} and {@link #bitmap}, for {@link Installer}.
     */
    int start() {
        return start;
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public DataType type() {
        return type;
    }

    @Override
    public boolean nullable() {
        return bitmap != null;
    }

    @Override
    public int size() {
        return size;
    }

    @Override
    public boolean nulls() {
        return nulls;
    }

    @Override
    public boolean isNull(final int index) {
        Objects.checkIndex(index, size);
        return bitmap != null && Bitmap.get(bitmap, start + index);
    }

    @Override
    public Object value(final int index) {
        return isNull(index) ? null : box(data[start + index]);
    }

    @Override
    public List<Object> values() {
        final var out = new Object[size];
        for (var i = 0; i < size; i++) {
            if (bitmap == null || !Bitmap.get(bitmap, start + i)) {
                out[i] = box(data[start + i]);
            }
        }
        return Collections.unmodifiableList(Arrays.asList(out));
    }

    @Override
    public PrimitiveColumn slice(final int from, final int end) {
        Objects.checkFromToIndex(from, end, size);
        return new PrimitiveColumn(name, type, data, bitmap, start + from, end - from);
    }

    @Override
    public PrimitiveColumn slice(final int from) {
        return slice(from, size);
    }

    @Override
    public PrimitiveColumn filter(final int[] indices) {
        for (final var index : indices) {
            Objects.checkIndex(index, size);
        }
        return gather(indices);
    }

    /**
     * Rows {@code indices} in order; a negative index gives a null row. Nullable when this column is or an index is
     * negative.
     */
    PrimitiveColumn gather(final int[] indices) {
        final var count = indices.length;
        final var out = new long[count];
        var bits = bitmap == null ? null : Bitmap.allocate(count);
        for (var i = 0; i < count; i++) {
            final var row = indices[i];
            if (row < 0 || bitmap != null && Bitmap.get(bitmap, start + Objects.checkIndex(row, size))) {
                if (bits == null) {
                    bits = Bitmap.allocate(count);
                }
                Bitmap.set(bits, i);
            } else {
                out[i] = data[start + Objects.checkIndex(row, size)];
            }
        }
        return new PrimitiveColumn(name, type, out, bits);
    }

    @Override
    public PrimitiveColumn withName(final String value) {
        return new PrimitiveColumn(value, type, data, bitmap, start, size);
    }

    /**
     * Eight bytes a value and the null bitmap.
     */
    @Override
    public long memory() {
        return size * 8L + (bitmap == null ? 0 : Bitmap.bytes(size));
    }

    /**
     * Empty, as for the boxed column of the type: a decimal's scale lives on the field (see {@link #stats(int)}).
     */
    @Override
    public Optional<ColumnStats> stats() {
        return Optional.empty();
    }

    /**
     * Statistics for a decimal column whose unscaled values sit at {@code scale}, as {@link ListColumn#stats(int)}
     * gives them; empty for another type or when every value is null.
     */
    Optional<ColumnStats> stats(final int scale) {
        if (type != DataType.DECIMAL) {
            return Optional.empty();
        }
        final var summary = new Summary();
        // Up to 2^53 and a scale of 22 the value and the power of ten are exact doubles, so their quotient is the
        // decimal's nearest double, the bits its text parses to.
        final var exact = scale >= 0 && scale <= 22;
        final var power = exact ? POWERS[scale] : 0;
        for (var i = 0; i < size; i++) {
            if (bitmap == null || !Bitmap.get(bitmap, start + i)) {
                final var value = data[start + i];
                summary.add(exact && Math.abs(value) <= 1L << 53 ? value / power
                        : Double.parseDouble(Conversions.format(BigInteger.valueOf(value), scale)));
            }
        }
        return summary.stats(size);
    }

    @Override
    public String toString() {
        return "PrimitiveColumn(" + name + ": " + type + ", " + size + " rows)";
    }
}

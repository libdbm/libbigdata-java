package com.libdbm.bigdata.core;

import com.libdbm.bigdata.core.internal.Internals;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * A column of int8, int16, int32 or int64 values, held in a {@code byte[]}, {@code short[]}, {@code int[]} or
 * {@code long[]} by width, with a packed null bitmap (a set bit means null) when the column is nullable.
 */
public final class IntegerColumn implements Column {

    static {
        Internals.install(new Installer());
    }

    private final String name;
    private final DataType type;
    private final Object data;
    private final byte[] bitmap;
    // The first row's index in data and bitmap: a slice is a view of its parent's buffers.
    private final int start;
    private final int size;
    private final boolean nulls;

    private IntegerColumn(final String name, final DataType type, final Object data, final byte[] bitmap,
            final int start, final int size) {
        this.name = name;
        this.type = type;
        this.data = data;
        this.bitmap = bitmap;
        this.start = start;
        this.size = size;
        // A nullable column carries a bitmap even with no null in it, so report whether one is present.
        this.nulls = bitmap != null && Bitmap.any(bitmap, start, size);
    }

    /**
     * As {@link #of(String, DataType, List, boolean)}, nullable.
     *
     * @param name   the column's name, matching its schema field
     * @param type   one of {@link DataType#INT8} to {@link DataType#INT64}
     * @param values the values, null for a null row
     * @return the nullable column, or an Err of kind INVALID for a value outside the range of {@code type}
     */
    public static Result<IntegerColumn, ErrorDetails> of(final String name, final DataType type,
            final List<Long> values) {
        return of(name, type, values, true);
    }

    /**
     * A column of {@code type} copied from {@code values}, which may hold nulls when {@code nullable}.
     * {@link Kind#INVALID} for a value outside the range of {@code type} (a narrow buffer would silently wrap it) or
     * a null in a non-nullable column. Throws {@link IllegalArgumentException} when {@code type} is not an integer
     * type.
     *
     * @param name     the column's name, matching its schema field
     * @param type     one of {@link DataType#INT8} to {@link DataType#INT64}
     * @param values   the values to copy, null for a null row
     * @param nullable whether the column may hold nulls
     * @return the column, or an Err of kind INVALID for a value out of range or a null when {@code nullable} is false
     */
    public static Result<IntegerColumn, ErrorDetails> of(final String name, final DataType type,
            final List<Long> values, final boolean nullable) {
        if (!type.integer()) {
            throw new IllegalArgumentException("Not an integer type: " + type);
        }
        final var count = values.size();
        final var data = allocate(type, count);
        final var bitmap = nullable ? Bitmap.allocate(count) : null;
        final var low = type == DataType.INT64 ? Long.MIN_VALUE : -(1L << (type.size() * 8 - 1));
        final var high = type == DataType.INT64 ? Long.MAX_VALUE : (1L << (type.size() * 8 - 1)) - 1;
        for (var i = 0; i < count; i++) {
            final var value = values.get(i);
            if (value != null) {
                if (value < low || value > high) {
                    return Result.fail(Kind.INVALID, "Column \"" + name + "\": value " + value + " at index " + i
                            + " is outside the [" + low + ", " + high + "] range of its integer type");
                }
                store(data, i, value);
            } else if (bitmap != null) {
                Bitmap.set(bitmap, i);
            } else {
                return Result.fail(Kind.INVALID,
                        "Column \"" + name + "\" is non-nullable but the value at index " + i + " is null");
            }
        }
        return Result.ok(new IntegerColumn(name, type, data, bitmap, 0, count));
    }

    /**
     * A column over {@code data} without copying it: the caller hands over the buffer and must not change it. The
     * buffer must match the width of {@code type} ({@code byte[]} for int8 up to {@code long[]} for int64) and the
     * bitmap, when present, must cover every row; otherwise this throws {@link IllegalArgumentException}.
     */
    static IntegerColumn adopt(final String name, final DataType type, final Object data, final byte[] bitmap) {
        final var count = switch (data) {
            case byte[] array when type == DataType.INT8 -> array.length;
            case short[] array when type == DataType.INT16 -> array.length;
            case int[] array when type == DataType.INT32 -> array.length;
            case long[] array when type == DataType.INT64 -> array.length;
            default -> throw new IllegalArgumentException(
                    "Buffer " + data.getClass().getSimpleName() + " does not match data type " + type);
        };
        if (bitmap != null && bitmap.length != Bitmap.bytes(count)) {
            throw new IllegalArgumentException("Null bitmap length " + bitmap.length + " != expected "
                    + Bitmap.bytes(count) + " for " + count + " rows");
        }
        return new IntegerColumn(name, type, data, bitmap, 0, count);
    }

    private static Object allocate(final DataType type, final int count) {
        return switch (type) {
            case INT8 -> new byte[count];
            case INT16 -> new short[count];
            case INT32 -> new int[count];
            case INT64 -> new long[count];
            default -> throw new IllegalArgumentException("Not an integer type: " + type);
        };
    }

    private static void store(final Object data, final int index, final long value) {
        switch (data) {
            case byte[] array -> array[index] = (byte) value;
            case short[] array -> array[index] = (short) value;
            case int[] array -> array[index] = (int) value;
            case long[] array -> array[index] = value;
            default -> throw new IllegalStateException("Not an integer buffer: " + data.getClass());
        }
    }

    private static long load(final Object data, final int index) {
        return switch (data) {
            case byte[] array -> array[index];
            case short[] array -> array[index];
            case int[] array -> array[index];
            case long[] array -> array[index];
            default -> throw new IllegalStateException("Not an integer buffer: " + data.getClass());
        };
    }

    /**
     * Allocate a buffer of {@code count} values of {@code type}.
     */
    static Object buffer(final DataType type, final int count) {
        return allocate(type, count);
    }

    /**
     * Copy every value of {@code source} into {@code target} from {@code at}, widening to its width.
     */
    static void copy(final Object source, final int from, final Object target, final int at, final int count) {
        if (source.getClass() == target.getClass()) {
            System.arraycopy(source, from, target, at, count);
            return;
        }
        for (var i = 0; i < count; i++) {
            store(target, at + i, load(source, from + i));
        }
    }

    /**
     * The value at {@code index}, unboxed. A null row reads as 0; check {@link #isNull} first.
     *
     * @param index the row, from 0 to {@code size() - 1}
     * @return the value, sign-extended to 64 bits, or 0 for a null row
     */
    public long toLong(final int index) {
        Objects.checkIndex(index, size);
        return load(data, start + index);
    }

    /**
     * The backing primitive array, for {@link Installer}.
     */
    Object data() {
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
        return isNull(index) ? null : load(data, start + index);
    }

    @Override
    public List<Object> values() {
        final var out = new Object[size];
        for (var i = 0; i < size; i++) {
            if (bitmap == null || !Bitmap.get(bitmap, start + i)) {
                out[i] = load(data, start + i);
            }
        }
        return Collections.unmodifiableList(Arrays.asList(out));
    }

    @Override
    public IntegerColumn slice(final int from, final int end) {
        Objects.checkFromToIndex(from, end, size);
        return new IntegerColumn(name, type, data, bitmap, start + from, end - from);
    }

    @Override
    public IntegerColumn slice(final int start) {
        return slice(start, size);
    }

    @Override
    public IntegerColumn filter(final int[] indices) {
        final var count = indices.length;
        final var out = allocate(type, count);
        final var bits = bitmap == null ? null : Bitmap.allocate(count);
        for (var i = 0; i < count; i++) {
            final var row = start + Objects.checkIndex(indices[i], size);
            if (bitmap != null && Bitmap.get(bitmap, row)) {
                Bitmap.set(bits, i);
            } else {
                store(out, i, load(data, row));
            }
        }
        return new IntegerColumn(name, type, out, bits, 0, count);
    }

    @Override
    public IntegerColumn withName(final String value) {
        return new IntegerColumn(value, type, data, bitmap, start, size);
    }

    @Override
    public long memory() {
        return (long) size * type.size() + (bitmap == null ? 0 : Bitmap.bytes(size));
    }

    @Override
    public Optional<ColumnStats> stats() {
        final var summary = new Summary();
        for (var i = 0; i < size; i++) {
            if (bitmap == null || !Bitmap.get(bitmap, start + i)) {
                summary.add(load(data, start + i));
            }
        }
        return summary.stats(size);
    }

    @Override
    public String toString() {
        return "IntegerColumn(" + name + ": " + type + ", " + size + " rows)";
    }
}

package com.libdbm.bigdata.core;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * A column of float32 or float64 values, held in a {@code float[]} or {@code double[]} by width, with a packed null
 * bitmap (a set bit means null) when the column is nullable. A float32 column rounds each value to single precision.
 */
public final class FloatColumn implements Column {

    private final String name;
    private final DataType type;
    private final Object data;
    private final byte[] bitmap;
    // The first row's index in data and bitmap: a slice is a view of its parent's buffers.
    private final int start;
    private final int size;
    private final boolean nulls;

    private FloatColumn(final String name, final DataType type, final Object data, final byte[] bitmap,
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
     * As {@link #of(String, DataType, List, boolean)}, nullable.
     *
     * @param name   the column's name, matching its schema field
     * @param type   {@link DataType#FLOAT32} or {@link DataType#FLOAT64}
     * @param values the values, null for a null row
     * @return the nullable column, always Ok
     */
    public static Result<FloatColumn, ErrorDetails> of(final String name, final DataType type,
            final List<Double> values) {
        return of(name, type, values, true);
    }

    /**
     * A column of {@code type} copied from {@code values}, which may hold nulls when {@code nullable}.
     * {@link Kind#INVALID} for a null in a non-nullable column. Throws {@link IllegalArgumentException} when
     * {@code type} is not a float type.
     *
     * @param name     the column's name, matching its schema field
     * @param type     {@link DataType#FLOAT32} or {@link DataType#FLOAT64}
     * @param values   the values to copy, null for a null row
     * @param nullable whether the column may hold nulls
     * @return the column, or an Err of kind INVALID for a null when {@code nullable} is false
     */
    public static Result<FloatColumn, ErrorDetails> of(final String name, final DataType type,
            final List<Double> values, final boolean nullable) {
        if (!type.floating()) {
            throw new IllegalArgumentException("Not a float type: " + type);
        }
        final var count = values.size();
        final var data = allocate(type, count);
        final var bitmap = nullable ? Bitmap.allocate(count) : null;
        for (var i = 0; i < count; i++) {
            final var value = values.get(i);
            if (value != null) {
                store(data, i, value);
            } else if (bitmap != null) {
                Bitmap.set(bitmap, i);
            } else {
                return Result.fail(Kind.INVALID,
                        "Column \"" + name + "\" is non-nullable but the value at index " + i + " is null");
            }
        }
        return Result.ok(new FloatColumn(name, type, data, bitmap, 0, count));
    }

    /**
     * A column over {@code data} without copying it: the caller hands over the buffer and must not change it. The
     * buffer must match the width of {@code type} ({@code float[]} for float32, {@code double[]} for float64) and
     * the bitmap, when present, must cover every row; otherwise this throws {@link IllegalArgumentException}.
     */
    static FloatColumn adopt(final String name, final DataType type, final Object data, final byte[] bitmap) {
        final var count = switch (data) {
            case float[] array when type == DataType.FLOAT32 -> array.length;
            case double[] array when type == DataType.FLOAT64 -> array.length;
            default -> throw new IllegalArgumentException(
                    "Buffer " + data.getClass().getSimpleName() + " does not match data type " + type);
        };
        if (bitmap != null && bitmap.length != Bitmap.bytes(count)) {
            throw new IllegalArgumentException("Null bitmap length " + bitmap.length + " != expected "
                    + Bitmap.bytes(count) + " for " + count + " rows");
        }
        return new FloatColumn(name, type, data, bitmap, 0, count);
    }

    private static Object allocate(final DataType type, final int count) {
        return type == DataType.FLOAT32 ? new float[count] : new double[count];
    }

    private static void store(final Object data, final int index, final double value) {
        switch (data) {
            case float[] array -> array[index] = (float) value;
            case double[] array -> array[index] = value;
            default -> throw new IllegalStateException("Not a float buffer: " + data.getClass());
        }
    }

    private static double load(final Object data, final int index) {
        return switch (data) {
            case float[] array -> array[index];
            case double[] array -> array[index];
            default -> throw new IllegalStateException("Not a float buffer: " + data.getClass());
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
     * @return the value, widened for float32, or 0 for a null row
     */
    public double toDouble(final int index) {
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
    public FloatColumn slice(final int from, final int end) {
        Objects.checkFromToIndex(from, end, size);
        return new FloatColumn(name, type, data, bitmap, start + from, end - from);
    }

    @Override
    public FloatColumn slice(final int start) {
        return slice(start, size);
    }

    @Override
    public FloatColumn filter(final int[] indices) {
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
        return new FloatColumn(name, type, out, bits, 0, count);
    }

    @Override
    public FloatColumn withName(final String value) {
        return new FloatColumn(value, type, data, bitmap, start, size);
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
        return "FloatColumn(" + name + ": " + type + ", " + size + " rows)";
    }
}

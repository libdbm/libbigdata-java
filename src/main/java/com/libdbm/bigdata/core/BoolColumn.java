package com.libdbm.bigdata.core;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.IntUnaryOperator;

/**
 * Booleans packed one bit a value (a set bit means true), with a packed null bitmap (a set bit means null) present
 * only when the column is nullable: two bits a value at most.
 */
public final class BoolColumn implements Column {

    private final String name;
    private final int size;
    private final byte[] bits;
    private final byte[] bitmap;
    private final boolean nullable;
    // The first row's bit in bits and bitmap: a slice is a view of its parent's bits.
    private final int start;
    private final boolean nulls;

    private BoolColumn(final String name, final int size, final byte[] bits, final byte[] bitmap,
            final boolean nullable) {
        this(name, size, bits, bitmap, nullable, 0);
    }

    private BoolColumn(final String name, final int size, final byte[] bits, final byte[] bitmap,
            final boolean nullable, final int start) {
        this.name = name;
        this.size = size;
        this.bits = bits;
        this.bitmap = bitmap;
        this.nullable = nullable;
        this.start = start;
        this.nulls = bitmap != null && Bitmap.any(bitmap, start, size);
    }

    /**
     * As {@link #of(String, List, boolean)}, nullable.
     *
     * @param name   the column's name, matching its schema field
     * @param values the values, null for a null row
     * @return the nullable column, always Ok
     */
    public static Result<BoolColumn, ErrorDetails> of(final String name, final List<Boolean> values) {
        return of(name, values, true);
    }

    /**
     * A column packing {@code values}, or {@link Kind#INVALID} for a null in a non-nullable column.
     *
     * @param name     the column's name, matching its schema field
     * @param values   the values to pack, null for a null row
     * @param nullable whether the column may hold nulls
     * @return the column, or an Err of kind INVALID for a null when {@code nullable} is false
     */
    public static Result<BoolColumn, ErrorDetails> of(final String name, final List<Boolean> values,
            final boolean nullable) {
        final var count = values.size();
        final var bits = Bitmap.allocate(count);
        final var bitmap = nullable ? Bitmap.allocate(count) : null;
        for (var i = 0; i < count; i++) {
            final var value = values.get(i);
            if (value == null) {
                if (bitmap == null) {
                    return Result.fail(Kind.INVALID,
                            "Column \"" + name + "\" is non-nullable but the value at index " + i + " is null");
                }
                Bitmap.set(bitmap, i);
            } else if (value) {
                Bitmap.set(bits, i);
            }
        }
        return Result.ok(new BoolColumn(name, count, bits, bitmap, nullable));
    }

    /**
     * A column over existing bitmaps of {@code size} values without copying; a {@code bitmap}, when given, makes the
     * column nullable. Throws {@link IllegalArgumentException} for bitmaps that do not hold {@code size} values.
     */
    static BoolColumn adopt(final String name, final int size, final byte[] bits, final byte[] bitmap) {
        if (size < 0 || bits.length != Bitmap.bytes(size) || (bitmap != null && bitmap.length != Bitmap.bytes(size))) {
            throw new IllegalArgumentException("Bitmaps of " + bits.length + " and "
                    + (bitmap == null ? null : bitmap.length) + " bytes do not hold " + size + " values");
        }
        return new BoolColumn(name, size, bits, bitmap, bitmap != null);
    }

    /**
     * {@code pieces} joined into one column named {@code name}.
     */
    static BoolColumn concat(final String name, final List<BoolColumn> pieces) {
        var count = 0;
        for (final var piece : pieces) {
            count = Math.addExact(count, piece.size);
        }
        final var flag = pieces.stream().anyMatch(BoolColumn::nullable);
        final var out = Bitmap.allocate(count);
        final var nils = flag ? Bitmap.allocate(count) : null;
        var row = 0;
        for (final var piece : pieces) {
            // A null row's value bit is meaningless, so the bits copy as they are.
            Bitmap.copy(piece.bits, piece.start, out, row, piece.size);
            if (nils != null && piece.bitmap != null) {
                Bitmap.copy(piece.bitmap, piece.start, nils, row, piece.size);
            }
            row += piece.size;
        }
        return new BoolColumn(name, count, out, nils, flag);
    }

    private boolean absent(final int index) {
        return bitmap != null && Bitmap.get(bitmap, start + index);
    }

    /**
     * The value at {@code index}, unboxed. A null row reads as false; check {@link #isNull} first.
     *
     * @param index the row, from 0 to {@code size() - 1}
     * @return the value, or false for a null row
     */
    public boolean toBoolean(final int index) {
        Objects.checkIndex(index, size);
        return Bitmap.get(bits, start + index);
    }

    /**
     * Rows {@code indices} in order; a negative index gives a null row.
     *
     * @param indices row positions below {@code size()}, in output order, or negative for a null row
     * @return a column of {@code indices.length} rows, nullable when this column is or any index is negative
     */
    public BoolColumn gather(final int[] indices) {
        var padded = false;
        for (final var index : indices) {
            if (index >= size) {
                throw new IndexOutOfBoundsException("Index " + index + " out of range [0, " + size + ")");
            }
            if (index < 0) {
                padded = true;
            }
        }
        return pick(indices.length, i -> indices[i], nullable || padded);
    }

    /**
     * {@code count} rows, row {@code i} taken from row {@code source(i)} (null when negative).
     */
    private BoolColumn pick(final int count, final IntUnaryOperator source, final boolean flag) {
        final var out = Bitmap.allocate(count);
        final var nils = flag ? Bitmap.allocate(count) : null;
        for (var i = 0; i < count; i++) {
            final var row = source.applyAsInt(i);
            if (row < 0 || absent(row)) {
                Bitmap.set(nils, i);
            } else if (Bitmap.get(bits, start + row)) {
                Bitmap.set(out, i);
            }
        }
        return new BoolColumn(name, count, out, nils, flag);
    }

    /**
     * The value bits, for {@link Installer}; a null row's bit is meaningless.
     */
    byte[] bits() {
        return bits;
    }

    /**
     * The null bitmap, or null, for {@link Installer}.
     */
    byte[] bitmap() {
        return bitmap;
    }

    /**
     * The first row's bit in {@link #bits} and {@link #bitmap}, for {@link Installer}.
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
        return DataType.BOOLEAN;
    }

    @Override
    public boolean nullable() {
        return nullable;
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
        return absent(index);
    }

    @Override
    public Object value(final int index) {
        return isNull(index) ? null : Bitmap.get(bits, start + index);
    }

    @Override
    public List<Object> values() {
        final var out = new Object[size];
        for (var i = 0; i < size; i++) {
            out[i] = absent(i) ? null : Bitmap.get(bits, start + i);
        }
        return Collections.unmodifiableList(Arrays.asList(out));
    }

    @Override
    public BoolColumn slice(final int from, final int end) {
        Objects.checkFromToIndex(from, end, size);
        return new BoolColumn(name, end - from, bits, bitmap, nullable, start + from);
    }

    @Override
    public BoolColumn slice(final int from) {
        return slice(from, size);
    }

    @Override
    public BoolColumn filter(final int[] indices) {
        for (final var index : indices) {
            Objects.checkIndex(index, size);
        }
        return pick(indices.length, i -> indices[i], nullable);
    }

    @Override
    public BoolColumn withName(final String value) {
        return new BoolColumn(value, size, bits, bitmap, nullable, start);
    }

    @Override
    public long memory() {
        return Bitmap.bytes(size) + (bitmap == null ? 0 : Bitmap.bytes(size));
    }

    /**
     * Empty, as for any non-numeric column.
     */
    @Override
    public Optional<ColumnStats> stats() {
        return Optional.empty();
    }

    @Override
    public String toString() {
        return "BoolColumn(" + name + ", " + size + " rows)";
    }
}

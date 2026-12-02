package com.libdbm.bigdata.core;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * A BINARY or UUID column whose values all have one width, held as one {@code byte[]} of {@code size x width} bytes
 * and a packed null bitmap (a set bit means null) when the column is nullable: a UUID column ({@link #uuids}), or a
 * Parquet {@code FIXED_LEN_BYTE_ARRAY} ({@link #of}), with no object a value. A value read from it with
 * {@link #value} is a new {@code byte[]} of a BINARY column, as a {@link ListColumn} of BINARY holds, and a
 * {@link UUID} of a UUID column; {@link #compare}, {@link #read} and {@link #word} read a value without allocating. A
 * slice is a view of its parent's buffer.
 */
public final class FixedColumn implements Column {

    private final String name;
    private final DataType type;
    private final int width;
    private final byte[] data;
    private final byte[] bitmap;
    // The first row's index in data (in values) and bitmap, and the rows: a slice is a view of its parent's buffers.
    private final int start;
    private final int size;
    private final boolean nulls;

    private FixedColumn(final String name, final DataType type, final int width, final byte[] data,
                        final byte[] bitmap, final int start, final int size) {
        this.name = name;
        this.type = type;
        this.width = width;
        this.data = data;
        this.bitmap = bitmap;
        this.start = start;
        this.size = size;
        this.nulls = bitmap != null && Bitmap.any(bitmap, start, size);
    }

    /**
     * A BINARY column of the values {@code data} holds, {@code width} bytes each, copied.
     *
     * @param name   the column's name
     * @param width  the bytes a value, at least 1
     * @param data   the values, end to end; a null's bytes are ignored
     * @param bitmap the packed null bitmap, a set bit a null, covering every row; or null for a column with no nulls
     * @return the column, or an Err of kind INVALID for a width below 1, a {@code data} length that is not a multiple
     * of {@code width}, or a bitmap that does not cover every row
     */
    public static Result<FixedColumn, ErrorDetails> of(final String name, final int width, final byte[] data,
                                                       final byte[] bitmap) {
        return of(name, DataType.BINARY, width, data, bitmap);
    }

    /**
     * A UUID column of the UUIDs {@code data} holds, 16 bytes each, most significant first, copied.
     *
     * @param name   the column's name
     * @param data   the values, end to end; a null's bytes are ignored
     * @param bitmap the packed null bitmap, a set bit a null, covering every row; or null for a column with no nulls
     * @return the column, or an Err of kind INVALID for a {@code data} length that is not a multiple of 16, or a
     * bitmap that does not cover every row
     */
    public static Result<FixedColumn, ErrorDetails> uuids(final String name, final byte[] data, final byte[] bitmap) {
        return of(name, DataType.UUID, 16, data, bitmap);
    }

    private static Result<FixedColumn, ErrorDetails> of(final String name, final DataType type, final int width,
                                                        final byte[] data, final byte[] bitmap) {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(data, "data");
        if (width < 1) {
            return Result.fail(Kind.INVALID, "FixedColumn width must be at least 1 (got " + width + ")");
        }
        if (data.length % width != 0) {
            return Result.fail(Kind.INVALID, "FixedColumn data of " + data.length + " bytes is not a multiple of its "
                    + "width " + width);
        }
        final var count = data.length / width;
        if (bitmap != null && bitmap.length != Bitmap.bytes(count)) {
            return Result.fail(Kind.INVALID, "FixedColumn null bitmap of " + bitmap.length + " bytes does not cover "
                    + count + " rows");
        }
        return Result.ok(adopt(name, type, width, data.clone(), bitmap == null ? null : bitmap.clone()));
    }

    /**
     * A column of {@code type}, BINARY or UUID, over {@code data} and an optional null bitmap without copying them:
     * the caller hands them over and must not change them. Throws {@link IllegalArgumentException} for the inputs
     * {@link #of} refuses, and for a UUID column whose width is not 16.
     */
    static FixedColumn adopt(final String name, final DataType type, final int width, final byte[] data,
                             final byte[] bitmap) {
        if (type != DataType.BINARY && (type != DataType.UUID || width != 16)) {
            throw new IllegalArgumentException("FixedColumn of " + type + " at width " + width);
        }
        if (width < 1 || data.length % width != 0) {
            throw new IllegalArgumentException("FixedColumn data of " + data.length + " bytes at width " + width);
        }
        final var count = data.length / width;
        if (bitmap != null && bitmap.length != Bitmap.bytes(count)) {
            throw new IllegalArgumentException("Null bitmap length " + bitmap.length + " != expected "
                    + Bitmap.bytes(count));
        }
        return new FixedColumn(name, type, width, data, bitmap, 0, count);
    }

    /**
     * {@code pieces}, all of one type and width, joined into one column named {@code name}.
     */
    static FixedColumn concat(final String name, final List<FixedColumn> pieces) {
        final var type = pieces.getFirst().type;
        final var width = pieces.getFirst().width;
        var count = 0;
        for (final var piece : pieces) {
            count += piece.size;
        }
        final var out = new byte[count * width];
        final var bits = pieces.stream().anyMatch(FixedColumn::nullable) ? Bitmap.allocate(count) : null;
        var at = 0;
        for (final var piece : pieces) {
            System.arraycopy(piece.data, piece.start * width, out, at * width, piece.size * width);
            if (bits != null && piece.bitmap != null) {
                Bitmap.copy(piece.bitmap, piece.start, bits, at, piece.size);
            }
            at += piece.size;
        }
        return new FixedColumn(name, type, width, out, bits, 0, count);
    }

    /**
     * The bytes a value.
     *
     * @return the width
     */
    public int width() {
        return width;
    }

    /**
     * The order of the value at {@code index} against {@code value}, as unsigned bytes, as
     * {@link Arrays#compareUnsigned(byte[], byte[])} orders them; a null value is below every other.
     *
     * @param index the row
     * @param value the bytes compared with
     * @return negative, zero or positive as the row's value is below, equal to or above {@code value}
     */
    public int compare(final int index, final byte[] value) {
        if (isNull(index)) {
            return -1;
        }
        final var from = (start + index) * width;
        return Arrays.compareUnsigned(data, from, from + width, value, 0, value.length);
    }

    /**
     * Copies the value at {@code index} into {@code out} from {@code at}. The bytes of a null are zeros.
     *
     * @param index the row
     * @param out   where the bytes go, with room for {@link #width} of them from {@code at}
     * @param at    where in {@code out} they start
     */
    public void read(final int index, final byte[] out, final int at) {
        if (isNull(index)) {
            Arrays.fill(out, at, at + width, (byte) 0);
            return;
        }
        System.arraycopy(data, (start + index) * width, out, at, width);
    }

    /**
     * The 8 bytes at {@code offset} in the value at {@code index}, big-endian: {@code word(i, 0)} and
     * {@code word(i, 8)} are a UUID's high and low halves. A null reads as zeros.
     *
     * @param index  the row
     * @param offset where in the value the 8 bytes start, from 0 to {@link #width} less 8
     * @return the bytes as a {@code long}
     */
    public long word(final int index, final int offset) {
        Objects.checkFromIndexSize(offset, 8, width);
        if (isNull(index)) {
            return 0;
        }
        final var from = (start + index) * width + offset;
        var out = 0L;
        for (var i = 0; i < 8; i++) {
            out = out << 8 | (data[from + i] & 0xFFL);
        }
        return out;
    }

    byte[] data() {
        return data;
    }

    byte[] bitmap() {
        return bitmap;
    }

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
        if (isNull(index)) {
            return null;
        }
        if (type == DataType.UUID) {
            return new UUID(word(index, 0), word(index, 8));
        }
        final var from = (start + index) * width;
        return Arrays.copyOfRange(data, from, from + width);
    }

    @Override
    public List<Object> values() {
        final var out = new Object[size];
        for (var i = 0; i < size; i++) {
            out[i] = value(i);
        }
        return Collections.unmodifiableList(Arrays.asList(out));
    }

    @Override
    public FixedColumn slice(final int from, final int end) {
        Objects.checkFromToIndex(from, end, size);
        return new FixedColumn(name, type, width, data, bitmap, start + from, end - from);
    }

    @Override
    public FixedColumn slice(final int from) {
        return slice(from, size);
    }

    @Override
    public FixedColumn filter(final int[] indices) {
        for (final var index : indices) {
            Objects.checkIndex(index, size);
        }
        return gather(indices);
    }

    /**
     * The rows at {@code indices}, a negative index a null.
     */
    FixedColumn gather(final int[] indices) {
        final var count = indices.length;
        final var out = new byte[count * width];
        var bits = bitmap == null ? null : Bitmap.allocate(count);
        for (var i = 0; i < count; i++) {
            final var row = indices[i];
            if (row < 0 || bitmap != null && Bitmap.get(bitmap, start + Objects.checkIndex(row, size))) {
                if (bits == null) {
                    bits = Bitmap.allocate(count);
                }
                Bitmap.set(bits, i);
            } else {
                System.arraycopy(data, (start + Objects.checkIndex(row, size)) * width, out, i * width, width);
            }
        }
        return new FixedColumn(name, type, width, out, bits, 0, count);
    }

    @Override
    public FixedColumn withName(final String value) {
        return new FixedColumn(value, type, width, data, bitmap, start, size);
    }

    @Override
    public long memory() {
        return (long) size * width + (bitmap == null ? 0 : Bitmap.bytes(size));
    }

    @Override
    public Optional<ColumnStats> stats() {
        return Optional.empty();
    }

    @Override
    public String toString() {
        return "FixedColumn(" + name + ": " + (type == DataType.UUID ? "uuid" : "binary[" + width + "]") + ", " + size
                + " rows)";
    }
}

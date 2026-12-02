package org.libdbm.bigdata.format.parquet.internal.encoding;

import org.libdbm.bigdata.core.internal.Malformed;
import org.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import org.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;

import java.util.ArrayList;
import java.util.List;

/**
 * A column chunk's dictionary and the decoding of the indices into it. The dictionary page is PLAIN; a data page is one
 * byte of index bit width, then the indices in the RLE/bit-packed hybrid with no length prefix.
 *
 * <p>An index outside the dictionary, a bit width over 32, or an index run shorter than the page declares, is
 * {@link Malformed} ({@code CORRUPT}).
 */
public final class Dictionary {

    private final ParquetType type;
    private final List<Object> values;
    private final int[] ints;
    private final long[] longs;
    private final float[] floats;
    private final double[] doubles;

    /**
     * The dictionary of {@code count} PLAIN values of {@code type} in the {@code length} bytes of {@code data} at
     * {@code offset}. A page shorter than {@code count} values is {@code CORRUPT}.
     *
     * @param type   the physical type
     * @param schema the column's element, for the type length and the text annotation; may be null
     * @param data   the buffer
     * @param offset the first byte of the dictionary page's values
     * @param length the number of bytes of values
     * @param count  the number of values
     */
    public Dictionary(final ParquetType type, final SchemaElement schema, final byte[] data, final int offset,
                      final int length, final int count) {
        this.type = type;
        this.values = List.copyOf(Plain.decode(type, schema, false, data, offset, length, count));
        final var size = values.size();
        this.ints = type == ParquetType.INT32 ? new int[size] : null;
        this.longs = type == ParquetType.INT64 ? new long[size] : null;
        this.floats = type == ParquetType.FLOAT ? new float[size] : null;
        this.doubles = type == ParquetType.DOUBLE ? new double[size] : null;
        for (var i = 0; i < size; i++) {
            switch (type) {
                case INT32 -> ints[i] = (Integer) values.get(i);
                case INT64 -> longs[i] = (Long) values.get(i);
                case FLOAT -> floats[i] = (Float) values.get(i);
                case DOUBLE -> doubles[i] = (Double) values.get(i);
                default -> {
                }
            }
        }
    }

    /**
     * Decode up to {@code count} indices into {@code into} from index 0.
     *
     * @param data   the buffer
     * @param offset the first byte of the page's values
     * @param length the number of bytes of values
     * @param count  the most indices to decode; {@code into} holds at least this many
     * @param into   the buffer the indices are written to
     * @return how many indices the page held, 0 for an empty page
     */
    public static int indices(final byte[] data, final int offset, final int length, final int count,
                              final int[] into) {
        if (length == 0) {
            return 0;
        }
        return RLE.decode(data, offset + 1, length - 1, width(data[offset]), count, into);
    }

    /**
     * Decode up to {@code count} indices, cutting a final run that overruns it.
     *
     * @param data   the buffer
     * @param offset the first byte of the page's values
     * @param length the number of bytes of values
     * @param count  the most indices to decode
     * @return the indices, none for an empty page
     */
    public static int[] indices(final byte[] data, final int offset, final int length, final int count) {
        if (length == 0) {
            return new int[0];
        }
        return RLE.decode(data, offset + 1, length - 1, width(data[offset]), false, RLE.MAX_VALUES, count);
    }

    /**
     * A data page's indices as a stream read a window at a time.
     *
     * @param data   the buffer
     * @param offset the first byte of the page's values
     * @param length the number of bytes of values
     * @return the stream, empty for an empty page
     */
    public static Runs stream(final byte[] data, final int offset, final int length) {
        if (length == 0) {
            return new Runs(data, offset, 0, 0);
        }
        return new Runs(data, offset + 1, length - 1, width(data[offset]));
    }

    /**
     * The index bit width in the page's first byte; a byte can claim up to 255, and over 32 is corrupt.
     */
    private static int width(final byte unit) {
        final var width = unit & 0xff;
        if (width > 32) {
            throw Malformed.corrupt("Corrupt dictionary page: index bit width " + width + " exceeds 32");
        }
        return width;
    }

    /**
     * The dictionary's values, as {@link Plain#decode} returns them.
     *
     * @return the values
     */
    public List<Object> values() {
        return values;
    }

    /**
     * The values a data page's {@code count} indices select, decoding no more indices than that.
     *
     * @param data   the buffer
     * @param offset the first byte of the page's values
     * @param length the number of bytes of values
     * @param count  the most values to decode
     * @return the values, fewer than {@code count} when the indices run out
     */
    public List<Object> decode(final byte[] data, final int offset, final int length, final int count) {
        final var indices = indices(data, offset, length, count);
        final var out = new ArrayList<Object>(indices.length);
        for (final var index : indices) {
            out.add(values.get(check(index)));
        }
        return out;
    }

    /**
     * Decode {@code count} INT32 values into {@code out} from {@code start}.
     *
     * @param data   the buffer
     * @param offset the first byte of the page's values
     * @param length the number of bytes of values
     * @param count  the number of values
     * @param out    the buffer the values are written to
     * @param start  the index in {@code out} of the first value
     * @throws IllegalStateException for a dictionary of another type, a programming error
     */
    public void ints(final byte[] data, final int offset, final int length, final int count, final int[] out,
                     final int start) {
        final var indices = gather(ParquetType.INT32, data, offset, length, count);
        for (var i = 0; i < count; i++) {
            out[start + i] = ints[indices[i]];
        }
    }

    /**
     * Decode {@code count} INT64 values into {@code out} from {@code start}.
     *
     * @param data   the buffer
     * @param offset the first byte of the page's values
     * @param length the number of bytes of values
     * @param count  the number of values
     * @param out    the buffer the values are written to
     * @param start  the index in {@code out} of the first value
     * @throws IllegalStateException for a dictionary of another type, a programming error
     */
    public void longs(final byte[] data, final int offset, final int length, final int count, final long[] out,
                      final int start) {
        final var indices = gather(ParquetType.INT64, data, offset, length, count);
        for (var i = 0; i < count; i++) {
            out[start + i] = longs[indices[i]];
        }
    }

    /**
     * Decode {@code count} FLOAT values into {@code out} from {@code start}.
     *
     * @param data   the buffer
     * @param offset the first byte of the page's values
     * @param length the number of bytes of values
     * @param count  the number of values
     * @param out    the buffer the values are written to
     * @param start  the index in {@code out} of the first value
     * @throws IllegalStateException for a dictionary of another type, a programming error
     */
    public void floats(final byte[] data, final int offset, final int length, final int count, final float[] out,
                       final int start) {
        final var indices = gather(ParquetType.FLOAT, data, offset, length, count);
        for (var i = 0; i < count; i++) {
            out[start + i] = floats[indices[i]];
        }
    }

    /**
     * Decode {@code count} DOUBLE values into {@code out} from {@code start}.
     *
     * @param data   the buffer
     * @param offset the first byte of the page's values
     * @param length the number of bytes of values
     * @param count  the number of values
     * @param out    the buffer the values are written to
     * @param start  the index in {@code out} of the first value
     * @throws IllegalStateException for a dictionary of another type, a programming error
     */
    public void doubles(final byte[] data, final int offset, final int length, final int count,
                        final double[] out, final int start) {
        final var indices = gather(ParquetType.DOUBLE, data, offset, length, count);
        for (var i = 0; i < count; i++) {
            out[start + i] = doubles[indices[i]];
        }
    }

    /**
     * The value at {@code index}, as {@link #values} holds it; CORRUPT for an index outside the dictionary.
     *
     * @param index the index
     * @return the value
     */
    public Object value(final int index) {
        return values.get(check(index));
    }

    /**
     * Write the values the first {@code count} of {@code indices} select into the primitive buffer {@code out} from
     * {@code start}, each index checked.
     *
     * @param indices the indices
     * @param count   the number of indices
     * @param out     the buffer, of the dictionary's type as {@link Decoder#typed} takes it
     * @param start   the index in {@code out} of the first value
     * @return false for a type with no primitive buffer
     */
    public boolean lookup(final int[] indices, final int count, final Object out, final int start) {
        for (var i = 0; i < count; i++) {
            check(indices[i]);
        }
        switch (type) {
            case INT32 -> {
                for (var i = 0; i < count; i++) {
                    ((int[]) out)[start + i] = ints[indices[i]];
                }
            }
            case INT64 -> {
                for (var i = 0; i < count; i++) {
                    ((long[]) out)[start + i] = longs[indices[i]];
                }
            }
            case FLOAT -> {
                for (var i = 0; i < count; i++) {
                    ((float[]) out)[start + i] = floats[indices[i]];
                }
            }
            case DOUBLE -> {
                for (var i = 0; i < count; i++) {
                    ((double[]) out)[start + i] = doubles[indices[i]];
                }
            }
            default -> {
                return false;
            }
        }
        return true;
    }

    /**
     * The {@code count} indices of a typed decode, each checked against the dictionary.
     */
    private int[] gather(final ParquetType expected, final byte[] data, final int offset, final int length,
                         final int count) {
        if (type != expected) {
            throw new IllegalStateException("typed " + expected + " decode of a " + type + " dictionary");
        }
        final var indices = new int[count];
        final var decoded = indices(data, offset, length, count, indices);
        if (decoded < count) {
            throw Malformed.corrupt("Dictionary index run shorter than declared: " + decoded + " < " + count);
        }
        for (final var index : indices) {
            check(index);
        }
        return indices;
    }

    private int check(final int index) {
        if (index < 0 || index >= values.size()) {
            throw Malformed.corrupt("Dictionary index out of bounds: " + index);
        }
        return index;
    }
}

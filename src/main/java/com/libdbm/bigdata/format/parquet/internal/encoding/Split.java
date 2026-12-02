package com.libdbm.bigdata.format.parquet.internal.encoding;

import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import com.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;

/**
 * The BYTE_STREAM_SPLIT encoding (Parquet encoding 9). Each value's bytes are
 * stored in W planes, W the type's width, so byte {@code j} of value {@code i} is at {@code j * count + i}; the bytes
 * of a value are little-endian. FLOAT, DOUBLE, INT32, INT64 and FIXED_LEN_BYTE_ARRAY are split.
 *
 * <p>A page shorter than {@code count} values, a FIXED_LEN_BYTE_ARRAY with no type length, or another physical type,
 * is {@link Malformed} ({@code CORRUPT}).
 */
public final class Split {

    private Split() {
    }

    /**
     * Decode {@code count} values of {@code type} from the {@code length} bytes of {@code data} at {@code offset}.
     * Values are {@code Float}, {@code Double}, {@code Integer} (INT32), {@code Long} (INT64)
     * or {@code byte[]} (FIXED_LEN_BYTE_ARRAY).
     *
     * @param type   the physical type
     * @param schema the column's element, for a FIXED_LEN_BYTE_ARRAY's type length; may be null
     * @param data   the buffer
     * @param offset the first byte of the page's values
     * @param length the number of bytes of values
     * @param count  the number of values
     * @return the values
     */
    public static List<Object> decode(final ParquetType type, final SchemaElement schema, final byte[] data,
                                      final int offset, final int length, final int count) {
        final var width = check(width(type, schema), length, count);
        final var values = new ArrayList<Object>(count);
        // Sized by the count, which the page bounds, not by a type length alone.
        final var scratch = new byte[count == 0 ? 0 : width];
        final var view = ByteBuffer.wrap(scratch).order(ByteOrder.LITTLE_ENDIAN);
        for (var i = 0; i < count; i++) {
            for (var j = 0; j < width; j++) {
                scratch[j] = data[offset + j * count + i];
            }
            values.add(switch (type) {
                case FLOAT -> view.getFloat(0);
                case DOUBLE -> view.getDouble(0);
                case INT32 -> view.getInt(0);
                case INT64 -> view.getLong(0);
                default -> scratch.clone();
            });
        }
        return values;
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
     */
    public static void ints(final byte[] data, final int offset, final int length, final int count, final int[] out,
                            final int start) {
        joined(data, offset, length, count, 4).asIntBuffer().get(out, start, count);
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
     */
    public static void longs(final byte[] data, final int offset, final int length, final int count,
                             final long[] out, final int start) {
        joined(data, offset, length, count, 8).asLongBuffer().get(out, start, count);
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
     */
    public static void floats(final byte[] data, final int offset, final int length, final int count,
                              final float[] out, final int start) {
        joined(data, offset, length, count, 4).asFloatBuffer().get(out, start, count);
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
     */
    public static void doubles(final byte[] data, final int offset, final int length, final int count,
                               final double[] out, final int start) {
        joined(data, offset, length, count, 8).asDoubleBuffer().get(out, start, count);
    }

    /**
     * The planes of {@code count} values of {@code width} bytes joined back into little-endian values.
     */
    private static ByteBuffer joined(final byte[] data, final int offset, final int length, final int count,
                                     final int width) {
        check(width, length, count);
        final var bytes = new byte[count * width];
        for (var j = 0; j < width; j++) {
            final var plane = offset + j * count;
            for (var i = 0; i < count; i++) {
                bytes[i * width + j] = data[plane + i];
            }
        }
        return ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
    }

    /**
     * The width of a value of {@code type}.
     */
    private static int width(final ParquetType type, final SchemaElement schema) {
        return switch (type) {
            case FLOAT, INT32 -> 4;
            case DOUBLE, INT64 -> 8;
            case FIXED_LEN_BYTE_ARRAY -> schema == null || schema.length() == null ? 0 : schema.length();
            default -> throw Malformed.corrupt("BYTE_STREAM_SPLIT unsupported for physical type " + type);
        };
    }

    /**
     * {@code width}, after checking the page holds {@code count} values of it.
     */
    private static int check(final int width, final int length, final int count) {
        if (width <= 0) {
            throw Malformed.corrupt("BYTE_STREAM_SPLIT requires a type width");
        }
        if (length < (long) width * count) {
            throw Malformed.corrupt("BYTE_STREAM_SPLIT truncated: need " + (long) width * count + " bytes, got "
                    + length);
        }
        return width;
    }
}

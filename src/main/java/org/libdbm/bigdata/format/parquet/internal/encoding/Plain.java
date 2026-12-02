package org.libdbm.bigdata.format.parquet.internal.encoding;

import org.libdbm.bigdata.core.internal.Malformed;
import org.libdbm.bigdata.format.parquet.internal.thrift.ConvertedType;
import org.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.Tag;
import org.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import org.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * The PLAIN encoding of every physical type, decoded and encoded. Fixed-width values are little-endian; booleans are
 * packed one bit a value, least significant first; a BYTE_ARRAY is a 4-byte little-endian length then the bytes.
 *
 * <p>The typed decoders ({@link #ints}, {@link #longs}, {@link #floats}, {@link #doubles}, {@link #booleans}) check
 * the whole page against the count before writing a value; the boxed {@link #decode} checks each value against the
 * bytes left. Either way a short page or a negative length is {@link Malformed} ({@code CORRUPT}), never a Java
 * runtime exception.
 */
public final class Plain {

    private Plain() {
    }

    /**
     * Whether {@code schema} annotates a BYTE_ARRAY as UTF-8 text: UTF8, or JSON and ENUM, which the spec defines as
     * UTF-8 too. The one place this is decided: a plain BYTE_ARRAY is binary and a DECIMAL holds two's-complement
     * bytes, so neither may be read as text.
     *
     * @param schema the column's element, or null
     * @return true for text
     */
    public static boolean text(final SchemaElement schema) {
        if (schema == null) {
            return false;
        }
        final var converted = schema.converted();
        final var logical = schema.logical();
        return converted == ConvertedType.UTF8 || converted == ConvertedType.JSON || converted == ConvertedType.ENUM
                || logical == Tag.STRING || logical == Tag.JSON || logical == Tag.ENUM;
    }

    /**
     * {@code bytes} as the value {@code schema} calls for: a {@code String} (malformed UTF-8 read as replacement
     * characters) for text, else the bytes.
     *
     * @param bytes  the value's bytes
     * @param schema the column's element, or null
     * @return the value
     */
    public static Object value(final byte[] bytes, final SchemaElement schema) {
        return text(schema) ? new String(bytes, StandardCharsets.UTF_8) : bytes;
    }

    /**
     * Decode up to {@code count} values of {@code type} from the {@code length} bytes of {@code data} at
     * {@code offset}. Values are {@code Boolean}, {@code Integer} (INT32),
     * {@code Long} (INT64), {@code Float}, {@code Double}, {@code byte[]} (INT96, FIXED_LEN_BYTE_ARRAY and binary
     * BYTE_ARRAY) or {@code String} (text BYTE_ARRAY, see {@link #text}).
     *
     * <p>A page that runs out of bytes before {@code count} values is {@code CORRUPT}, unless {@code tolerant}, when
     * the values decoded so far are returned (for spec-violating legacy files). A negative BYTE_ARRAY length, and a
     * FIXED_LEN_BYTE_ARRAY with no positive type length, are {@code CORRUPT} either way.
     *
     * @param type     the physical type
     * @param schema   the column's element, for the type length and the text annotation; may be null
     * @param tolerant whether a short page returns the values it holds
     * @param data     the buffer
     * @param offset   the first byte of the page's values
     * @param length   the number of bytes of values
     * @param count    the number of values
     * @return the values
     */
    public static List<Object> decode(final ParquetType type, final SchemaElement schema, final boolean tolerant,
                                      final byte[] data, final int offset, final int length, final int count) {
        final var values = new ArrayList<Object>();
        final var view = ByteBuffer.wrap(data, offset, length).slice().order(ByteOrder.LITTLE_ENDIAN);
        if (type == ParquetType.BOOLEAN) {
            for (var i = 0; i < count; i++) {
                if (i >> 3 >= length) {
                    return shortened(values, count, tolerant);
                }
                values.add(((data[offset + (i >> 3)] >> (i & 7)) & 1) == 1);
            }
            return values;
        }
        var at = 0;
        for (var i = 0; i < count; i++) {
            final var remaining = length - at;
            switch (type) {
                case INT32 -> {
                    if (remaining < 4) {
                        return shortened(values, count, tolerant);
                    }
                    values.add(view.getInt(at));
                    at += 4;
                }
                case INT64 -> {
                    if (remaining < 8) {
                        return shortened(values, count, tolerant);
                    }
                    values.add(view.getLong(at));
                    at += 8;
                }
                case FLOAT -> {
                    if (remaining < 4) {
                        return shortened(values, count, tolerant);
                    }
                    values.add(view.getFloat(at));
                    at += 4;
                }
                case DOUBLE -> {
                    if (remaining < 8) {
                        return shortened(values, count, tolerant);
                    }
                    values.add(view.getDouble(at));
                    at += 8;
                }
                case BYTE_ARRAY -> {
                    if (remaining < 4) {
                        return shortened(values, count, tolerant);
                    }
                    final var size = view.getInt(at);
                    // Malformed rather than short, so tolerant does not excuse it.
                    if (size < 0) {
                        throw Malformed.corrupt("Invalid PLAIN BYTE_ARRAY length " + size + " at byte " + at
                                + ": a length prefix cannot be negative");
                    }
                    if (remaining - 4 < size) {
                        return shortened(values, count, tolerant);
                    }
                    at += 4;
                    values.add(value(Arrays.copyOfRange(data, offset + at, offset + at + size), schema));
                    at += size;
                }
                case FIXED_LEN_BYTE_ARRAY -> {
                    final var size = schema == null || schema.length() == null ? 0 : schema.length();
                    if (size <= 0) {
                        throw Malformed.corrupt("Fixed length byte array requires type_length in schema");
                    }
                    if (remaining < size) {
                        return shortened(values, count, tolerant);
                    }
                    values.add(Arrays.copyOfRange(data, offset + at, offset + at + size));
                    at += size;
                }
                case INT96 -> {
                    if (remaining < 12) {
                        return shortened(values, count, tolerant);
                    }
                    values.add(Arrays.copyOfRange(data, offset + at, offset + at + 12));
                    at += 12;
                }
                case BOOLEAN -> throw new IllegalStateException("Boolean should have been handled above");
            }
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
        view(data, offset, length, count, 4).asIntBuffer().get(out, start, count);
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
        view(data, offset, length, count, 8).asLongBuffer().get(out, start, count);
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
        view(data, offset, length, count, 4).asFloatBuffer().get(out, start, count);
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
        view(data, offset, length, count, 8).asDoubleBuffer().get(out, start, count);
    }

    /**
     * Decode {@code count} BOOLEAN values into {@code out} from {@code start}, one byte (0 or 1) a value.
     *
     * @param data   the buffer
     * @param offset the first byte of the page's values
     * @param length the number of bytes of values
     * @param count  the number of values
     * @param out    the buffer the values are written to
     * @param start  the index in {@code out} of the first value
     */
    public static void booleans(final byte[] data, final int offset, final int length, final int count,
                                final byte[] out, final int start) {
        if (length * 8L < count) {
            throw Malformed.corrupt("Truncated PLAIN page: " + count + " booleans need " + ((count + 7L) >> 3)
                    + " bytes, have " + length);
        }
        for (var i = 0; i < count; i++) {
            out[start + i] = (byte) ((data[offset + (i >> 3)] >> (i & 7)) & 1);
        }
    }

    /**
     * {@code value} as an INT32, or {@link Malformed} (INVALID) when it does not fit. A
     * column's declared type is no guarantee of its values, and a narrowing write would store a different number.
     *
     * @param value the value
     * @return the value as an int
     */
    public static int int32(final long value) {
        if (value < Integer.MIN_VALUE || value > Integer.MAX_VALUE) {
            throw Malformed.invalid("Parquet INT32 cannot hold " + value + "; the column is declared int32 but "
                    + "carries a wider value (writing it would truncate to " + (int) value + ")");
        }
        return (int) value;
    }

    /**
     * The bytes of a BYTE_ARRAY value: a {@code byte[]} as it is, anything else the UTF-8 of its text, so binary is
     * never stringified.
     *
     * @param value the value
     * @return its bytes
     */
    public static byte[] bytes(final Object value) {
        return value instanceof byte[] bytes ? bytes : value.toString().getBytes(StandardCharsets.UTF_8);
    }

    /**
     * {@code values} PLAIN-encoded as {@code type}, nulls skipped (the definition levels carry them). The values are
     * the writer's physical forms: a {@code Boolean}, a {@code Long} for INT32 and INT64 (already checked to fit), a
     * {@code Double} for FLOAT and DOUBLE, and the bytes or text of a byte array.
     *
     * @param type   the physical type
     * @param values the values, null for a null row
     * @return the encoded bytes
     */
    public static byte[] encode(final ParquetType type, final List<Object> values) {
        var present = 0;
        for (final var value : values) {
            if (value != null) {
                present++;
            }
        }
        final var width = switch (type) {
            case INT32, FLOAT -> 4;
            case INT64, DOUBLE -> 8;
            default -> 0;
        };
        if (type == ParquetType.BOOLEAN) {
            final var out = new byte[(present + 7) / 8];
            var i = 0;
            for (final var value : values) {
                if (value != null) {
                    if ((Boolean) value) {
                        out[i >> 3] |= (byte) (1 << (i & 7));
                    }
                    i++;
                }
            }
            return out;
        }
        if (width != 0) {
            final var out = ByteBuffer.allocate(present * width).order(ByteOrder.LITTLE_ENDIAN);
            for (final var value : values) {
                if (value == null) {
                    continue;
                }
                switch (type) {
                    case INT32 -> out.putInt(((Long) value).intValue());
                    case INT64 -> out.putLong((Long) value);
                    case FLOAT -> out.putFloat(((Double) value).floatValue());
                    default -> out.putDouble((Double) value);
                }
            }
            return out.array();
        }
        final var out = new ByteArrayOutputStream();
        for (final var value : values) {
            if (value == null) {
                continue;
            }
            final var bytes = bytes(value);
            if (type == ParquetType.BYTE_ARRAY) {
                out.writeBytes(ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(bytes.length).array());
            }
            out.writeBytes(bytes);
        }
        return out.toByteArray();
    }

    /**
     * The values of a typed decode, after checking the page holds {@code count} of {@code width} bytes.
     */
    private static ByteBuffer view(final byte[] data, final int offset, final int length, final int count,
                                   final int width) {
        if (length < (long) count * width) {
            throw Malformed.corrupt("Truncated PLAIN page: " + count + " values need " + (long) count * width
                    + " bytes, have " + length);
        }
        return ByteBuffer.wrap(data, offset, length).slice().order(ByteOrder.LITTLE_ENDIAN);
    }

    /**
     * The partial {@code values} when {@code tolerant}, else the failure of a page that ends early.
     */
    private static List<Object> shortened(final List<Object> values, final int count, final boolean tolerant) {
        if (tolerant) {
            return values;
        }
        throw Malformed.corrupt("Truncated page: expected " + count + " values but ran out of data at "
                + values.size());
    }
}

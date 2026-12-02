package com.libdbm.bigdata.format.parquet.internal.encoding;

import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.util.Varint;

import java.util.Arrays;
import java.util.Objects;

/**
 * Reads the bytes of one Parquet encoded stream (RLE/bit-packed, DELTA_BINARY_PACKED, DELTA_BYTE_ARRAY) from a slice
 * of a {@code byte[]}. Truncated input throws {@link Malformed} ({@code CORRUPT}) naming
 * the stream's label, never a Java runtime exception.
 *
 * <p>The position is an index into the whole array, so a caller that reads the stream's bytes itself (the delta
 * encodings) indexes the array with it directly.
 */
public final class ByteReader {

    private final byte[] data;
    private final int end;
    private final String label;
    private int position;

    /**
     * A reader of all of {@code data}, labelled "Parquet stream".
     *
     * @param data the input
     */
    public ByteReader(final byte[] data) {
        this(data, 0, data.length, "Parquet stream");
    }

    /**
     * A reader of the {@code length} bytes of {@code data} from {@code offset}.
     *
     * @param data   the buffer
     * @param offset the first byte of the slice
     * @param length the slice's length
     * @param label  the stream's name in failure messages
     * @throws IndexOutOfBoundsException for a slice outside {@code data}, a programming error
     */
    public ByteReader(final byte[] data, final int offset, final int length, final String label) {
        Objects.checkFromIndexSize(offset, length, data.length);
        this.data = data;
        this.end = offset + length;
        this.label = label;
        this.position = offset;
    }

    /**
     * The index in the array of the next byte to read.
     *
     * @return the position
     */
    public int position() {
        return position;
    }

    /**
     * The index in the array just past the slice.
     *
     * @return the end
     */
    public int end() {
        return end;
    }

    /**
     * Whether a byte is left to read.
     *
     * @return true when the slice holds more bytes
     */
    public boolean more() {
        return position < end;
    }

    /**
     * The next byte, unsigned.
     *
     * @return the byte, 0 to 255
     */
    public int read() {
        if (position >= end) {
            throw Malformed.corrupt("Truncated " + label + ": no more bytes to read");
        }
        return data[position++] & 0xff;
    }

    /**
     * Advance past the next {@code count} bytes, which the caller reads from the array itself: {@link #bytes} without
     * the copy.
     *
     * @param count the number of bytes
     * @return the index in the array of the first of them
     */
    public int take(final int count) {
        if (count < 0 || count > end - position) {
            throw Malformed.corrupt("Truncated " + label + ": need " + count + " bytes at " + position + ", only "
                    + (end - position) + " left");
        }
        final var start = position;
        position += count;
        return start;
    }

    /**
     * A copy of the next {@code count} bytes.
     *
     * @param count the number of bytes
     * @return the bytes
     */
    public byte[] bytes(final int count) {
        final var start = take(count);
        return Arrays.copyOfRange(data, start, start + count);
    }

    /**
     * The next four bytes as a little-endian signed integer.
     *
     * @return the value
     */
    public int int32() {
        final var start = take(4);
        return (data[start] & 0xff) | (data[start + 1] & 0xff) << 8 | (data[start + 2] & 0xff) << 16
                | (data[start + 3] & 0xff) << 24;
    }

    /**
     * A little-endian unsigned value in the next {@code ceil(count / 8)} bytes.
     *
     * @param count the number of bits, at most 64
     * @return the value
     */
    public long bits(final int count) {
        final var size = (count + 7) / 8;
        final var start = take(size);
        var value = 0L;
        for (var i = 0; i < size; i++) {
            value |= (long) (data[start + i] & 0xff) << (i * 8);
        }
        return value;
    }

    /**
     * A base-128 varint of at most ten bytes.
     *
     * @return the value
     */
    public long varint() {
        return varint(10);
    }

    /**
     * A base-128 varint of at most {@code max} bytes (five for a 32-bit header).
     *
     * @param max the most bytes the varint may take
     * @return the value
     */
    public long varint(final int max) {
        final var read = Malformed.unwrap(Varint.read(data, position, end, max, label));
        position = read.next();
        return read.value();
    }

    /**
     * A zigzag-encoded varint.
     *
     * @return the value
     */
    public long zigzag() {
        return Varint.unzigzag(varint());
    }

    /**
     * Advance past {@code count} bit-packed values of {@code width} bits without decoding them, consuming the bytes
     * {@link #packed} would.
     *
     * @param count the number of values
     * @param width the bits of each value
     */
    public void skip(final int count, final int width) {
        final var size = ((long) count * width + 7) / 8;
        if (size > end - position) {
            throw Malformed.corrupt("Truncated " + label + ": not enough bit-packed bytes");
        }
        position += (int) size;
    }

    /**
     * The next {@code count} bit-packed values of {@code width} bits (0 to 64). A
     * stream too short for them is checked before the values are allocated.
     *
     * @param count the number of values
     * @param width the bits of each value
     * @return the values
     */
    public long[] packed(final int count, final int width) {
        if (width == 0) {
            return new long[count];
        }
        if (((long) count * width + 7) / 8 > end - position) {
            throw Malformed.corrupt("Truncated " + label + ": not enough bit-packed bytes");
        }
        final var values = new long[count];
        var unit = 0;
        var left = 0;
        for (var i = 0; i < count; i++) {
            var value = 0L;
            var have = 0;
            while (have < width) {
                if (left == 0) {
                    unit = data[position++] & 0xff;
                    left = 8;
                }
                final var take = Math.min(width - have, left);
                final var mask = (1 << take) - 1;
                value |= (long) (unit & mask) << have;
                unit >>= take;
                left -= take;
                have += take;
            }
            values[i] = value;
        }
        return values;
    }
}

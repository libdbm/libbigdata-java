package org.libdbm.bigdata.format.parquet.internal.encoding;

import org.libdbm.bigdata.core.internal.Malformed;
import org.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import org.libdbm.bigdata.util.Varint;

import java.io.ByteArrayOutputStream;
import java.util.Arrays;

/**
 * The DELTA_BINARY_PACKED encoding of integers, decoded and encoded. A stream is a
 * header (block size, miniblocks per block, value count, first value), then blocks of a minimum delta, a bit width
 * per miniblock, and the miniblocks' {@code delta - minimum} values bit-packed.
 *
 * <p>Arithmetic wraps in two's complement in the column's width, 32 bits for INT32 and 64 otherwise, as the Parquet
 * format specifies. The header is untrusted: a block size that is not a multiple of 128, a miniblock that is not a
 * multiple of 32 values, more miniblocks than bytes left, a value count past {@link RLE#MAX_VALUES}, a bit width wider
 * than the type, or missing bytes, is {@link Malformed} ({@code CORRUPT}). Values past the requested count are not
 * materialized, but their bytes must be present.
 */
public final class Delta {

    private static final String LABEL = "DELTA_BINARY_PACKED stream";
    private static final int BLOCK = 128;
    private static final int MINIBLOCKS = 4;
    private static final int SPAN = BLOCK / MINIBLOCKS;

    private Delta() {
    }

    /**
     * Decode up to {@code count} values from the {@code length} bytes of {@code data} at {@code offset}.
     *
     * @param data   the buffer
     * @param offset the first byte of the stream
     * @param length the stream's length
     * @param count  the most values to decode
     * @param bits   the column's width, 32 or 64, in which the arithmetic wraps
     * @return the values, none for an empty stream or a count of 0
     */
    public static long[] decode(final byte[] data, final int offset, final int length, final int count,
                                final int bits) {
        if (length == 0 || count == 0) {
            return new long[0];
        }
        return decode(new ByteReader(data, offset, length, LABEL), count, bits);
    }

    /**
     * Decode up to {@code count} values from {@code reader}, leaving it exactly at the end of the stream so the
     * composite encodings (DELTA_BYTE_ARRAY, DELTA_LENGTH_BYTE_ARRAY) read consecutive streams.
     *
     * @param reader the stream, read from its position
     * @param count  the most values to decode
     * @param bits   the column's width, 32 or 64, in which the arithmetic wraps
     * @return the values; fewer than {@code count} when the stream holds fewer
     */
    public static long[] decode(final ByteReader reader, final int count, final int bits) {
        final var header = header(reader);
        var values = new long[Math.max(1, Math.min(count, 16))];
        values[0] = reader.zigzag();
        var size = 1;
        if (header.total() <= 1) {
            // A header carries a first value even when it declares none, which is not a value.
            return Arrays.copyOf(values, Math.min(header.total(), Math.min(size, count)));
        }
        var read = 1;
        while (read < header.total()) {
            final var minimum = reader.zigzag();
            final var widths = new int[header.miniblocks()];
            for (var i = 0; i < widths.length; i++) {
                widths[i] = width(reader.read(), bits);
            }
            for (var i = 0; i < widths.length && read < header.total(); i++) {
                final var width = widths[i];
                final var span = Math.min(header.span(), header.total() - read);
                // Only up to count: a width-0 miniblock reads no input, so expanding it would let a few header bytes
                // claim 2^27 values. The rest of the stream is still consumed so the reader ends at its end.
                final var want = Math.min(span, count - size);
                if (((long) header.span() * width + 7) / 8 > reader.end() - reader.position()) {
                    throw truncated();
                }
                final var deltas = width == 0 || want <= 0 ? null : reader.packed(header.span(), width);
                if (deltas == null) {
                    reader.skip(header.span(), width);
                }
                if (want > 0 && size + want > values.length) {
                    values = Arrays.copyOf(values, Math.min(count, Math.max(size + want, values.length * 2)));
                }
                for (var k = 0; k < want; k++) {
                    values[size] = wrap(values[size - 1] + minimum + (deltas == null ? 0 : deltas[k]), bits);
                    size++;
                }
                read += span;
            }
        }
        return Arrays.copyOf(values, Math.min(size, count));
    }

    /**
     * Decode up to {@code count} values from the {@code length} bytes of {@code data} at {@code offset} into
     * {@code into} from {@code start}, with {@link #decode}'s checks.
     *
     * @param data   the buffer
     * @param offset the first byte of the stream
     * @param length the stream's length
     * @param count  the most values to decode; {@code into} holds at least this many from {@code start}
     * @param into   the buffer the values are written to
     * @param start  the index in {@code into} of the first value
     * @param bits   the column's width, 32 or 64, in which the arithmetic wraps
     * @return how many values were written, 0 for an empty stream or a count of 0
     */
    public static int decode(final byte[] data, final int offset, final int length, final int count,
                             final long[] into, final int start, final int bits) {
        if (length == 0 || count == 0) {
            return 0;
        }
        final var reader = new ByteReader(data, offset, length, LABEL);
        final var header = header(reader);
        var last = reader.zigzag();
        if (header.total() == 0) {
            // A header carries a first value even when it declares none, which is not a value.
            return 0;
        }
        into[start] = last;
        var written = 1;
        if (header.total() <= 1) {
            return written;
        }
        final var widths = new int[header.miniblocks()];
        var read = 1;
        while (read < header.total()) {
            final var minimum = reader.zigzag();
            for (var i = 0; i < widths.length; i++) {
                widths[i] = width(reader.read(), bits);
            }
            for (var i = 0; i < widths.length && read < header.total(); i++) {
                final var width = widths[i];
                final var span = Math.min(header.span(), header.total() - read);
                final var want = Math.min(span, count - written);
                final var size = ((long) header.span() * width + 7) / 8;
                if (size > reader.end() - reader.position()) {
                    throw truncated();
                }
                if (width > 56) {
                    // Rare: a delta wider than the inline buffer holds.
                    final var deltas = reader.packed(header.span(), width);
                    for (var k = 0; k < want; k++) {
                        last = wrap(last + minimum + deltas[k], bits);
                        into[start + written++] = last;
                    }
                } else {
                    final var mask = (1L << width) - 1;
                    var position = reader.take((int) size);
                    var buffer = 0L;
                    var held = 0;
                    for (var k = 0; k < want; k++) {
                        while (held < width) {
                            buffer |= (long) (data[position++] & 0xff) << held;
                            held += 8;
                        }
                        last = wrap(last + minimum + (buffer & mask), bits);
                        buffer >>>= width;
                        held -= width;
                        into[start + written++] = last;
                    }
                }
                read += span;
            }
        }
        return written;
    }

    /**
     * Decode {@code count} INT64 values into {@code out} from {@code start}. A stream of fewer values than {@code
     * count} is {@code CORRUPT}.
     *
     * @param data   the buffer
     * @param offset the first byte of the page's values
     * @param length the number of bytes of values
     * @param count  the number of values
     * @param out    the buffer the values are written to
     * @param start  the index in {@code out} of the first value
     * @param bits   the column's width, 32 for an INT32 column read into longs, else 64
     */
    public static void longs(final byte[] data, final int offset, final int length, final int count,
                             final long[] out, final int start, final int bits) {
        full(decode(data, offset, length, count, out, start, bits), count);
    }

    /**
     * Decode {@code count} INT32 values into {@code out} from {@code start}, wrapping in 32 bits. A stream of fewer
     * values than
     * {@code count} is {@code CORRUPT}.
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
        final var values = new long[count];
        full(decode(data, offset, length, count, values, 0, 32), count);
        for (var i = 0; i < count; i++) {
            out[start + i] = (int) values[i];
        }
    }

    /**
     * {@code values} DELTA_BINARY_PACKED in blocks of 128 values and four miniblocks, wrapping in the width of
     * {@code type} (32 bits for INT32, else 64).
     *
     * @param values the values, nulls already removed
     * @param type   the column's physical type
     * @return the encoded bytes
     */
    public static byte[] encode(final long[] values, final ParquetType type) {
        final var bits = type == ParquetType.INT32 ? 32 : 64;
        final var out = new ByteArrayOutputStream();
        Varint.write(out, BLOCK);
        Varint.write(out, MINIBLOCKS);
        Varint.write(out, values.length);
        if (values.length == 0) {
            Varint.write(out, Varint.zigzag(0));
            return out.toByteArray();
        }
        Varint.write(out, Varint.zigzag(values[0]));
        if (values.length == 1) {
            return out.toByteArray();
        }
        final var deltas = new long[values.length - 1];
        for (var i = 0; i < deltas.length; i++) {
            deltas[i] = wrap(values[i + 1] - values[i], bits);
        }
        var i = 0;
        while (i < deltas.length) {
            final var block = Math.min(BLOCK, deltas.length - i);
            var minimum = deltas[i];
            for (var j = 1; j < block; j++) {
                minimum = Math.min(minimum, deltas[i + j]);
            }
            Varint.write(out, Varint.zigzag(minimum));
            final var used = (block + SPAN - 1) / SPAN;
            final var widths = new int[MINIBLOCKS];
            final var bodies = new ByteArrayOutputStream();
            for (var miniblock = 0; miniblock < used; miniblock++) {
                final var first = miniblock * SPAN;
                final var last = Math.min(first + SPAN, block);
                final var packed = new long[SPAN];
                // The spec makes delta - minimum a UINT64, so its width is measured unsigned: a negative value is
                // exactly the type's width.
                var widest = 0;
                for (var j = first; j < last; j++) {
                    final var delta = wrap(deltas[i + j] - minimum, bits);
                    packed[j - first] = delta;
                    widest = Math.max(widest, delta < 0 ? bits : 64 - Long.numberOfLeadingZeros(delta));
                }
                widths[miniblock] = widest;
                bodies.writeBytes(RLE.pack(packed, widest));
            }
            for (final var width : widths) {
                out.write(width);
            }
            out.writeBytes(bodies.toByteArray());
            i += block;
        }
        return out.toByteArray();
    }

    /**
     * Read and check the header: block size, miniblocks per block and value count, all untrusted. The spec makes
     * the block size a multiple of 128 and each miniblock a multiple of 32 values. A stream of more than one value
     * has a width byte per miniblock, so there cannot be more miniblocks than bytes left, which bounds the width
     * table this header sizes.
     */
    private static Header header(final ByteReader reader) {
        final var block = reader.varint();
        final var miniblocks = reader.varint();
        final var total = reader.varint();
        if (total < 0 || total > RLE.MAX_VALUES) {
            throw Malformed.corrupt("DELTA_BINARY_PACKED: implausible value count " + total);
        }
        if (miniblocks <= 0 || (total > 1 && miniblocks > reader.end() - reader.position()) || block <= 0
                || block % 128 != 0 || block > RLE.MAX_VALUES || block % miniblocks != 0
                || (block / miniblocks) % 32 != 0) {
            throw Malformed.corrupt("DELTA_BINARY_PACKED: invalid header (block size " + block + ", " + miniblocks
                    + " miniblocks)");
        }
        return new Header((int) miniblocks, (int) (block / miniblocks), (int) total);
    }

    /**
     * A miniblock's bit width, which cannot exceed the column's width {@code bits}.
     */
    private static int width(final int width, final int bits) {
        if (width > bits) {
            throw Malformed.corrupt("DELTA_BINARY_PACKED: bit width " + width + " exceeds the " + bits + "-bit type");
        }
        return width;
    }

    /**
     * {@code value} wrapped to {@code bits} in two's complement, identity for 64.
     */
    private static long wrap(final long value, final int bits) {
        return value << (64 - bits) >> (64 - bits);
    }

    /**
     * A miniblock whose bytes run past the stream: one message on every path.
     */
    private static Malformed truncated() {
        return Malformed.corrupt("Truncated DELTA_BINARY_PACKED stream: not enough bytes for bit-packed data");
    }

    /**
     * The page decoder's check that the stream held every value it declared.
     */
    private static void full(final int decoded, final int count) {
        if (decoded < count) {
            throw Malformed.corrupt("DELTA_BINARY_PACKED run shorter than declared: " + decoded + " < " + count);
        }
    }

    /**
     * A checked stream header: the miniblocks per block, the values in each, and the stream's value count.
     */
    private record Header(int miniblocks, int span, int total) {
    }
}

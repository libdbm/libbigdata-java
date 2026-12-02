package com.libdbm.bigdata.format.parquet.internal.encoding;

import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.internal.thrift.Encoding;
import com.libdbm.bigdata.util.Varint;

import java.io.ByteArrayOutputStream;
import java.util.Arrays;

/**
 * The RLE/bit-packed hybrid encoding of dictionary indices, repetition and definition levels and booleans.
 *
 * <p>A run length is an unbounded varint, so a few header bytes can claim billions of values. Every run is checked
 * against a bound before anything is filled or allocated, and every run's bytes against the input, so hostile input
 * throws {@link Malformed} ({@code CORRUPT}).
 */
public final class RLE {

    /**
     * The most values any one decode may produce: the backstop when a caller gives no page value count. About 134
     * million, far above any realistic page.
     */
    public static final int MAX_VALUES = 1 << 27;

    private static final String LABEL = "RLE/bit-packed stream";

    private RLE() {
    }

    /**
     * The bit width that holds levels from 0 to {@code max}: the one formula shared by the shredder, the page decoder
     * and the schema. Integer arithmetic on purpose.
     *
     * @param max the maximum level
     * @return the width, 0 for a maximum of 0
     */
    public static int width(final int max) {
        return max <= 0 ? 0 : 32 - Integer.numberOfLeadingZeros(max);
    }

    /**
     * Reject a {@code kind} level section encoded as anything but RLE.
     * A zero bit width means the level is implicit (no section is written), so the encoding is irrelevant there.
     *
     * @param kind     "repetition" or "definition"
     * @param width    the level's bit width
     * @param encoding the section's encoding
     */
    public static void require(final String kind, final int width, final Encoding encoding) {
        if (width > 0 && encoding != Encoding.RLE) {
            throw Malformed.corrupt("Unsupported " + kind + "-level encoding " + encoding.name()
                    + ": only RLE is supported (BIT_PACKED levels were deprecated before Parquet 1.0). Reading past"
                    + " them would decode the level bytes as values.");
        }
    }

    /**
     * Decode the {@code length} bytes of {@code data} from {@code offset} with no length prefix, holding RLE runs to
     * {@code bound} values (plus one group of slack) and bit-packed runs to {@link #MAX_VALUES}: the decode of levels.
     *
     * @param data   the buffer
     * @param offset the first byte of the stream
     * @param length the stream's length
     * @param width  the bit width, 0 to 32
     * @param bound  the page's value count, or negative for none
     * @return the values
     * @throws IllegalArgumentException for a width outside 0 to 32, a programming error
     */
    public static int[] decode(final byte[] data, final int offset, final int length, final int width,
                               final int bound) {
        return decode(data, offset, length, width, false, bound, -1);
    }

    /**
     * Decode the {@code length} bytes of {@code data} from {@code offset}.
     *
     * <p>An RLE run (and any run of width 0) fills its values from a tiny header without reading more input, so it is
     * held to {@code bound} plus one group of slack; a bit-packed run must read its bytes, so it is held only to
     * {@link #MAX_VALUES}, allowing the padded final block some writers (DuckDB) write. A run past its bound is
     * {@code CORRUPT}. Decoding stops at {@code limit} values, cutting the run in progress, for a stream that may
     * legally overrun its count (dictionary indices, booleans). A value of width 32 is kept as its signed 32 bits.
     *
     * @param data     the buffer
     * @param offset   the first byte of the stream
     * @param length   the stream's length
     * @param width    the bit width, 0 to 32
     * @param prefixed whether the stream begins with a 4-byte length of the rest
     * @param bound    the page's value count, or negative for none
     * @param limit    the most values to return, or negative for no limit
     * @return the values
     * @throws IllegalArgumentException for a width outside 0 to 32, a programming error
     */
    public static int[] decode(final byte[] data, final int offset, final int length, final int width,
                               final boolean prefixed, final int bound, final int limit) {
        if (width < 0 || width > 32) {
            throw new IllegalArgumentException("Invalid bit width: " + width);
        }
        final long cap = bound < 0 ? MAX_VALUES : Math.min(bound, MAX_VALUES) + 8L;
        final var reader = new ByteReader(data, offset, length, LABEL);
        final long size = prefixed ? reader.int32() : -1;
        final long end = prefixed ? reader.position() + size : reader.end();
        final var values = new Values();
        while ((limit < 0 || values.size < limit) && reader.position() < end && reader.more()) {
            final var header = reader.varint(5);
            if (width == 0) {
                // Runs of width 0 are all zeros and read no input, so both kinds keep the tight cap.
                final var run = (header & 1) == 0 ? header >> 1 : (header >> 1) * 8;
                guard(run, values.size, cap);
                values.fill(keep(run, values.size, limit), 0);
            } else if ((header & 1) == 0) {
                final var run = header >> 1;
                guard(run, values.size, cap);
                final var value = (int) reader.bits((width + 7) / 8 * 8);
                values.fill(keep(run, values.size, limit), value);
            } else {
                final var run = (header >> 1) * 8;
                guard(run, values.size, MAX_VALUES);
                final var start = reader.take((int) ((run * width + 7) / 8));
                final var count = keep(run, values.size, limit);
                values.reserve(count);
                for (var i = 0; i < count; i++) {
                    values.items[values.size++] = (int) extract(data, start, (long) i * width, width);
                }
            }
        }
        return Arrays.copyOf(values.items, values.size);
    }

    /**
     * Decode up to {@code count} repetition or definition levels of {@code width} bits (1 to 8) into {@code into}
     * from index 0, counting the levels equal to {@code max}. No intermediate arrays;
     * decoding stops at {@code count} rather than expanding a writer's padded final block. An RLE run past
     * {@code count} plus one group, a bit-packed run past {@link #MAX_VALUES}, or a run whose bytes are missing, is
     * {@code CORRUPT}.
     *
     * @param data   the buffer
     * @param offset the first byte of the stream
     * @param length the stream's length
     * @param width  the bit width, 1 to 8
     * @param count  the most levels to decode; {@code into} holds at least this many
     * @param into   the buffer the levels are written to
     * @param max    the maximum level
     * @return how many levels the data held (fewer than {@code count} only when it ran out) and how many were
     * {@code max}
     * @throws IllegalArgumentException for a width outside 1 to 8, a programming error
     */
    public static Decoded levels(final byte[] data, final int offset, final int length, final int width,
                                 final int count, final byte[] into, final int max) {
        if (width < 1 || width > 8) {
            throw new IllegalArgumentException("Level bit width must be 1 to 8: " + width);
        }
        final long cap = Math.min(count, MAX_VALUES) + 8L;
        final var mask = (1 << width) - 1;
        final var reader = new ByteReader(data, offset, length, LABEL);
        var have = 0;
        var present = 0;
        while (have < count && reader.more()) {
            final var header = reader.varint(5);
            if ((header & 1) == 0) {
                final var run = header >> 1;
                if (have + run > cap) {
                    throw Malformed.corrupt("RLE run length " + run + " exceeds page value bound " + cap);
                }
                final var value = reader.read();
                final var take = (int) Math.min(run, count - have);
                Arrays.fill(into, have, have + take, (byte) value);
                if (value == max) {
                    present += take;
                }
                have += take;
            } else {
                final var run = (header >> 1) * 8;
                if (have + run > MAX_VALUES) {
                    throw Malformed.corrupt("RLE run length " + run + " exceeds page value bound " + MAX_VALUES);
                }
                // A whole number of groups of 8, so a whole number of bytes.
                var next = reader.take((int) (run * width / 8));
                final var take = (int) Math.min(run, count - have);
                var buffer = 0;
                var bits = 0;
                for (var i = have; i < have + take; i++) {
                    if (bits < width) {
                        buffer |= (data[next++] & 0xff) << bits;
                        bits += 8;
                    }
                    final var level = buffer & mask;
                    buffer >>= width;
                    bits -= width;
                    into[i] = (byte) level;
                    if (level == max) {
                        present++;
                    }
                }
                have += take;
            }
        }
        return new Decoded(have, present);
    }

    /**
     * Decode up to {@code count} values of {@code width} bits (0 to 32) into {@code into} from index 0, for dictionary
     * indices. The final run may overrun {@code count} and is cut there. A width
     * outside 0 to 32, a run past {@link #MAX_VALUES}, or a run whose bytes are missing, is {@code CORRUPT}.
     *
     * @param data   the buffer
     * @param offset the first byte of the stream
     * @param length the stream's length
     * @param width  the bit width
     * @param count  the most values to decode; {@code into} holds at least this many
     * @param into   the buffer the values are written to, each as its signed 32 bits
     * @return how many values the data held
     */
    public static int decode(final byte[] data, final int offset, final int length, final int width,
                             final int count, final int[] into) {
        if (width < 0 || width > 32) {
            throw Malformed.corrupt("Invalid bit width: " + width);
        }
        final var mask = width == 32 ? 0xFFFFFFFFL : (1L << width) - 1;
        final var size = (width + 7) / 8;
        final var reader = new ByteReader(data, offset, length, LABEL);
        var have = 0;
        while (have < count && reader.more()) {
            final var header = reader.varint(5);
            final var run = (header & 1) == 0 ? header >> 1 : (header >> 1) * 8;
            if (have + run > MAX_VALUES + 8L) {
                throw Malformed.corrupt("RLE run length " + run + " exceeds page value bound " + MAX_VALUES);
            }
            final var take = (int) Math.min(run, count - have);
            if ((header & 1) == 0) {
                final var value = size == 0 ? 0L : reader.bits(size * 8);
                Arrays.fill(into, have, have + take, (int) value);
            } else if (width == 0) {
                Arrays.fill(into, have, have + take, 0);
            } else {
                // The whole run is read even when cut, so a truncated run still fails.
                var next = reader.take((int) (run * width / 8));
                var buffer = 0L;
                var bits = 0;
                for (var i = have; i < have + take; i++) {
                    while (bits < width) {
                        buffer |= (long) (data[next++] & 0xff) << bits;
                        bits += 8;
                    }
                    into[i] = (int) (buffer & mask);
                    buffer >>>= width;
                    bits -= width;
                }
            }
            have += take;
        }
        return have;
    }

    /**
     * Decode up to {@code count} booleans of RLE encoding, the hybrid of width 1 after a 4-byte length (in both V1
     * and V2 data pages). The final run is cut at {@code count}; a run past the length
     * prefix is {@code CORRUPT}.
     *
     * @param data   the buffer
     * @param offset the first byte of the stream
     * @param length the stream's length
     * @param count  the most values to decode
     * @return the values, at most {@code count}
     */
    public static boolean[] booleans(final byte[] data, final int offset, final int length, final int count) {
        // A negative length holds no values; one past the page decodes what the page holds. A run past the length
        // is CORRUPT, as on the typed path.
        final var size = new ByteReader(data, offset, length, LABEL).int32();
        final var end = size < 0 ? 4 : (int) Math.min(4L + size, length);
        final var bits = new int[count];
        final var decoded = decode(data, offset + 4, end - 4, 1, count, bits);
        final var values = new boolean[decoded];
        for (var i = 0; i < values.length; i++) {
            values[i] = bits[i] != 0;
        }
        return values;
    }

    /**
     * Decode {@code count} booleans of RLE encoding, a length-prefixed stream, into {@code out} from {@code start}, one
     * byte (0 or 1) a value. A length prefix past the data, or a run shorter than
     * {@code count}, is {@code CORRUPT}.
     *
     * @param data   the buffer
     * @param offset the first byte of the stream
     * @param length the stream's length
     * @param count  the number of values
     * @param out    the buffer the values are written to
     * @param start  the index in {@code out} of the first value
     */
    public static void booleans(final byte[] data, final int offset, final int length, final int count,
                                final byte[] out, final int start) {
        final long size = length < 4 ? -1 : new ByteReader(data, offset, length, LABEL).int32() & 0xFFFFFFFFL;
        if (size < 0 || size > length - 4) {
            throw Malformed.corrupt("RLE boolean run of " + size + " bytes overruns its " + length + "-byte page");
        }
        final var bits = new int[count];
        final var decoded = decode(data, offset + 4, (int) size, 1, count, bits);
        if (decoded < count) {
            throw Malformed.corrupt("RLE boolean run shorter than declared: " + decoded + " < " + count);
        }
        for (var i = 0; i < count; i++) {
            out[start + i] = (byte) (bits[i] != 0 ? 1 : 0);
        }
    }

    /**
     * {@code values} in the RLE/bit-packed hybrid of {@code width} bits, with no length prefix. A run of eight or more
     * equal values is an RLE run; otherwise up to 128 groups of eight are bit-packed, and a remainder of fewer than
     * eight values is written as RLE runs of one.
     *
     * @param values the values, each fitting in {@code width} bits
     * @param width  the bit width, 0 to 32
     * @return the encoded bytes
     */
    public static byte[] encode(final int[] values, final int width) {
        final var out = new ByteArrayOutputStream();
        var i = 0;
        while (i < values.length) {
            final var run = run(values, i);
            if (run >= 8) {
                rle(out, values[i], run, width);
                i += run;
            } else {
                final var pack = Math.min((values.length - i) / 8 * 8, 128 * 8);
                if (pack > 0) {
                    Varint.write(out, (long) (pack / 8) << 1 | 1);
                    final var group = new long[pack];
                    for (var j = 0; j < pack; j++) {
                        group[j] = values[i + j];
                    }
                    out.writeBytes(pack(group, width));
                    i += pack;
                } else {
                    rle(out, values[i], 1, width);
                    i++;
                }
            }
        }
        return out.toByteArray();
    }

    /**
     * {@code values} packed end to end in {@code width} bits each (0 to 64), least significant bit first. Each value is
     * read as unsigned, so a 64-bit value with its top bit set packs correctly.
     *
     * @param values the values
     * @param width  the bit width
     * @return the packed bytes
     */
    public static byte[] pack(final long[] values, final int width) {
        if (width == 0) {
            return new byte[0];
        }
        final var bytes = new byte[(int) (((long) values.length * width + 7) / 8)];
        var offset = 0L;
        for (final var value : values) {
            var written = 0;
            while (written < width) {
                final var index = (int) (offset / 8);
                final var bit = (int) (offset % 8);
                final var count = Math.min(8 - bit, width - written);
                final var mask = (1L << count) - 1;
                bytes[index] |= (byte) (((value >>> written) & mask) << bit);
                written += count;
                offset += count;
            }
        }
        return bytes;
    }

    /**
     * The number of values equal to {@code values[start]} from {@code start} on.
     */
    private static int run(final int[] values, final int start) {
        var count = 1;
        while (start + count < values.length && values[start + count] == values[start]) {
            count++;
        }
        return count;
    }

    /**
     * An RLE run of {@code count} copies of {@code value}.
     */
    private static void rle(final ByteArrayOutputStream out, final int value, final int count, final int width) {
        Varint.write(out, (long) count << 1);
        for (var i = 0; i < (width + 7) / 8; i++) {
            out.write((value >> (i * 8)) & 0xFF);
        }
    }

    /**
     * The {@code width}-bit value at bit {@code offset} of the bytes from {@code start}.
     */
    private static long extract(final byte[] data, final int start, final long offset, final int width) {
        var value = 0L;
        var read = 0;
        var at = offset;
        while (read < width) {
            final var bit = (int) (at % 8);
            final var count = Math.min(8 - bit, width - read);
            final var bits = ((data[start + (int) (at / 8)] & 0xff) >> bit) & ((1 << count) - 1);
            value |= (long) bits << read;
            read += count;
            at += count;
        }
        return value;
    }

    private static void guard(final long run, final int have, final long limit) {
        if (run < 0 || have + run > limit) {
            throw Malformed.corrupt("RLE run length " + run + " exceeds page value bound " + limit);
        }
    }

    /**
     * How many of a run's values to keep under {@code limit}.
     */
    private static int keep(final long run, final int have, final int limit) {
        return (int) (limit < 0 ? run : Math.min(run, limit - have));
    }

    /**
     * Levels decoded into a buffer.
     *
     * @param decoded how many levels the data held
     * @param present how many of them were the maximum level
     */
    public record Decoded(int decoded, int present) {
    }

    /**
     * The values of a {@link #decode}, growing as runs arrive; every run is bounded before it is added.
     */
    private static final class Values {

        private int[] items = new int[16];
        private int size;

        void reserve(final int count) {
            if (size + count > items.length) {
                items = Arrays.copyOf(items, Math.max(size + count, Math.min(items.length * 2, MAX_VALUES + 8)));
            }
        }

        void fill(final int count, final int value) {
            reserve(count);
            Arrays.fill(items, size, size + count, value);
            size += count;
        }
    }
}

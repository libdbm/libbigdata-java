package org.libdbm.bigdata.format.parquet.internal.encoding;

import org.libdbm.bigdata.core.internal.Malformed;

import java.util.Arrays;

/**
 * An RLE/bit-packed hybrid stream read a window at a time. A run is expanded only as far as
 * it is read, so a run a few header bytes declare costs the window, whatever its length. The checks are those of
 * {@link RLE}: an RLE run past {@code bound} values from the start of the stream, a bit-packed run past
 * {@link RLE#MAX_VALUES}, or a run whose bytes are missing, is {@link Malformed} ({@code CORRUPT}), raised when the
 * run's header is read.
 */
public final class Runs {

    private static final String LABEL = "RLE/bit-packed stream";

    private final byte[] data;
    private final ByteReader reader;
    private final int width;
    private final long mask;
    private final long bound;

    /**
     * The values the runs read so far declare.
     */
    private long total;

    /**
     * The values left in the current run.
     */
    private long left;
    private boolean packed;

    /**
     * The current RLE run's value.
     */
    private int value;

    /**
     * The position in {@link #data} of the current bit-packed run's next byte, and the bits taken from it.
     */
    private int next;
    private long buffer;
    private int bits;

    /**
     * A stream over the {@code length} bytes of {@code data} from {@code offset}, with no length prefix.
     *
     * @param data   the buffer
     * @param offset the first byte of the stream
     * @param length the stream's length
     * @param width  the bit width, 0 to 32
     * @param bound  the most values the stream's RLE runs may declare
     */
    public Runs(final byte[] data, final int offset, final int length, final int width, final long bound) {
        if (width < 0 || width > 32) {
            throw Malformed.corrupt("Invalid bit width: " + width);
        }
        this.data = data;
        this.reader = new ByteReader(data, offset, length, LABEL);
        this.width = width;
        this.mask = width == 32 ? 0xFFFFFFFFL : (1L << width) - 1;
        this.bound = bound;
    }

    /**
     * A stream whose RLE runs are held only to {@link RLE#MAX_VALUES} and one group of slack.
     *
     * @param data   the buffer
     * @param offset the first byte of the stream
     * @param length the stream's length
     * @param width  the bit width, 0 to 32
     */
    public Runs(final byte[] data, final int offset, final int length, final int width) {
        this(data, offset, length, width, RLE.MAX_VALUES + 8L);
    }

    /**
     * Decode up to {@code count} values into {@code into} from {@code at}, each as its signed 32 bits.
     *
     * @param into  the buffer the values are written to
     * @param at    the index in {@code into} of the first value
     * @param count the most values to decode
     * @return how many the data held: fewer than {@code count} only when it ends
     */
    public int read(final int[] into, final int at, final int count) {
        var have = 0;
        while (have < count) {
            if (left == 0 && !header()) {
                break;
            }
            final var take = (int) Math.min(left, count - have);
            final var start = at + have;
            if (!packed || width == 0) {
                Arrays.fill(into, start, start + take, packed ? 0 : value);
            } else {
                for (var i = start; i < start + take; i++) {
                    into[i] = (int) bit();
                }
            }
            left -= take;
            have += take;
        }
        return have;
    }

    /**
     * Read past up to {@code count} values without writing them, counting those equal to {@code match}.
     *
     * @param count the most values to read past
     * @param match the value to count
     * @return how many of the values read were {@code match}
     */
    public long tally(final int count, final int match) {
        var have = 0;
        var matched = 0L;
        while (have < count) {
            if (left == 0 && !header()) {
                break;
            }
            final var take = (int) Math.min(left, count - have);
            if (!packed || width == 0) {
                if ((packed ? 0 : value) == match) {
                    matched += take;
                }
            } else {
                for (var i = 0; i < take; i++) {
                    if ((int) bit() == match) {
                        matched++;
                    }
                }
            }
            left -= take;
            have += take;
        }
        return matched;
    }

    /**
     * The next value of the current bit-packed run.
     */
    private long bit() {
        while (bits < width) {
            buffer |= (long) (data[next++] & 0xff) << bits;
            bits += 8;
        }
        final var out = buffer & mask;
        buffer >>>= width;
        bits -= width;
        return out;
    }

    /**
     * Reads the next run's header, or returns false at the end of the data.
     */
    private boolean header() {
        if (!reader.more()) {
            return false;
        }
        final var header = reader.varint(5);
        if ((header & 1) == 0) {
            final var run = header >> 1;
            if (total + run > bound) {
                throw Malformed.corrupt("RLE run length " + run + " exceeds page value bound " + bound);
            }
            value = width == 0 ? 0 : (int) reader.bits((width + 7) / 8 * 8);
            packed = false;
            left = run;
            total += run;
        } else {
            final var run = (header >> 1) * 8;
            if (total + run > RLE.MAX_VALUES + 8L) {
                throw Malformed.corrupt("RLE run length " + run + " exceeds page value bound " + RLE.MAX_VALUES);
            }
            // The whole run is taken, so a truncated run fails at once.
            next = reader.take((int) (run * width / 8));
            buffer = 0;
            bits = 0;
            packed = true;
            left = run;
            total += run;
        }
        return true;
    }
}

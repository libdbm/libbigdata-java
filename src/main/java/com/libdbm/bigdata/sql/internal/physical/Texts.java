package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.internal.Access;
import com.libdbm.bigdata.core.internal.Internals;

import java.util.Arrays;

/**
 * The texts of a text key part as 64-bit lanes. A text of at most 7 bytes is its length then
 * its bytes, packed into the lane, so equal texts have equal lanes with no lookup (DuckDB inlines short strings
 * likewise); the lanes of different lengths do not meet, and all are below 2^59. A longer
 * text is its number, as first met, under the tag {@link #TAG}: its UTF-8 bytes kept end to end and found by open
 * addressing over FNV-1a of the bytes then {@link Lanes#mix}. Two texts are one when their bytes are.
 */
final class Texts {

    /**
     * The tag of a longer text's lane.
     */
    static final long TAG = 1L << 62;
    private static final Access ACCESS = Internals.access();
    private static final long BASIS = -3750763034362895579L;
    private static final long PRIME = 1099511628211L;
    /**
     * The most bytes a text packed into its lane holds.
     */
    private static final int SHORT = 7;

    // Each text's bytes, from offsets[t] to offsets[t + 1].
    private byte[] bytes = new byte[1 << 14];
    private int[] offsets = new int[1025];
    // Each text's hash.
    private long[] hashes = new long[1024];
    // Each slot's text plus one, 0 for an empty slot.
    private int[] slots = new int[2048];
    // The number of texts.
    private int length;

    /**
     * The bytes of a packed {@code lane}: a lane of n bytes has 8n bits below its length, which takes 1 to 3 bits.
     */
    private static int size(final long lane) {
        return lane == 0 ? 0 : (63 - Long.numberOfLeadingZeros(lane)) >> 3;
    }

    /**
     * {@code text} as a lane reads it: each row's lane (0 for NULL), a longer text's bytes hashed and looked up in one
     * loop.
     *
     * @param text the column
     * @param add  whether a text not yet numbered is given the next number, else it reads as -2 and matches nothing
     * @return the view
     */
    Lanes.View number(final StringColumn text, final boolean add) {
        final var source = (byte[]) ACCESS.buffer(text);
        final var starts = ACCESS.offsets(text);
        // From the column's first row: a view's offsets and bitmap of its own rows.
        final var nulls = ACCESS.nulls(text);
        final var n = text.size();
        final var values = new long[n];
        for (var i = 0; i < n; i++) {
            if (nulls != null && (nulls[i >> 3] & (1 << (i & 7))) != 0) {
                continue;
            }
            final var start = starts[i];
            final var end = starts[i + 1];
            if (end - start <= SHORT) {
                long packed = end - start;
                for (var b = start; b < end; b++) {
                    packed = (packed << 8) | (source[b] & 0xFF);
                }
                values[i] = packed;
                continue;
            }
            var h = BASIS;
            for (var b = start; b < end; b++) {
                h = (h ^ (source[b] & 0xFF)) * PRIME;
            }
            h = Lanes.mix(h);
            final var mask = slots.length - 1;
            var slot = (int) (h & mask);
            var found = -1;
            while (true) {
                final var entry = slots[slot];
                if (entry == 0) {
                    break;
                }
                final var t = entry - 1;
                if (hashes[t] == h && Arrays.equals(bytes, offsets[t], offsets[t + 1], source, start, end)) {
                    found = t;
                    break;
                }
                slot = (slot + 1) & mask;
            }
            if (found < 0 && !add) {
                // A text never seen matches nothing.
                values[i] = -2;
                continue;
            }
            if (found < 0) {
                found = append(h, source, start, end);
                slots[slot] = found + 1;
                if (length * 2 > slots.length) {
                    rehash();
                }
            }
            values[i] = TAG | found;
        }
        return new Lanes.View(values, nulls, starts);
    }

    private int append(final long h, final byte[] source, final int start, final int end) {
        if (length + 1 == offsets.length) {
            final var size = length * 2;
            offsets = Arrays.copyOf(offsets, size + 1);
            hashes = Arrays.copyOf(hashes, size);
        }
        final var at = offsets[length];
        final var size = end - start;
        if (at + size > bytes.length) {
            bytes = Arrays.copyOf(bytes, Math.max(bytes.length * 2, at + size));
        }
        System.arraycopy(source, start, bytes, at, size);
        offsets[length + 1] = at + size;
        hashes[length] = h;
        return length++;
    }

    private void rehash() {
        final var grown = new int[slots.length * 2];
        final var mask = grown.length - 1;
        for (var t = 0; t < length; t++) {
            var slot = (int) (hashes[t] & mask);
            while (grown[slot] != 0) {
                slot = (slot + 1) & mask;
            }
            grown[slot] = t + 1;
        }
        slots = grown;
    }

    /**
     * The texts of the lanes {@code numbers}, the first {@code groups} of them (NULL where {@code missing} marks one),
     * as a string column named {@code name}.
     *
     * @param name    the column's name
     * @param numbers each group's lane
     * @param groups  the groups
     * @param missing the null bitmap, or null when no group is NULL
     * @return the column
     */
    Column column(final String name, final long[] numbers, final int groups, final byte[] missing) {
        final var starts = new int[groups + 1];
        var size = 0;
        for (var g = 0; g < groups; g++) {
            final var empty = missing != null && (missing[g >> 3] & (1 << (g & 7))) != 0;
            if (!empty) {
                final var lane = numbers[g];
                if ((lane & TAG) != 0) {
                    final var t = (int) (lane ^ TAG);
                    size += offsets[t + 1] - offsets[t];
                } else {
                    size += size(lane);
                }
            }
            starts[g + 1] = size;
        }
        final var out = new byte[size];
        for (var g = 0; g < groups; g++) {
            final var length = starts[g + 1] - starts[g];
            if (length == 0) {
                continue;
            }
            final var lane = numbers[g];
            if ((lane & TAG) != 0) {
                final var t = (int) (lane ^ TAG);
                System.arraycopy(bytes, offsets[t], out, starts[g], length);
            } else {
                for (var b = 0; b < length; b++) {
                    out[starts[g] + b] = (byte) (lane >>> (8 * (length - 1 - b)));
                }
            }
        }
        return ACCESS.strings(name, starts, out, missing);
    }
}

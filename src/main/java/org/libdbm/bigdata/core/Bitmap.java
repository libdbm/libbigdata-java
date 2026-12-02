package org.libdbm.bigdata.core;

/**
 * Packed bitmaps, one bit a row with row {@code i} at bit {@code i & 7} of byte {@code i >> 3}.
 */
final class Bitmap {

    private Bitmap() {
    }

    /**
     * A clear bitmap for {@code count} rows.
     */
    static byte[] allocate(final int count) {
        return new byte[bytes(count)];
    }

    /**
     * The bytes a bitmap for {@code count} rows holds.
     */
    static int bytes(final int count) {
        // Unsigned, so a count within 7 of Integer.MAX_VALUE does not wrap negative.
        return (count + 7) >>> 3;
    }

    /**
     * Whether bit {@code index} is set.
     */
    static boolean get(final byte[] bits, final int index) {
        return (bits[index >> 3] & (1 << (index & 7))) != 0;
    }

    /**
     * Set bit {@code index}.
     */
    static void set(final byte[] bits, final int index) {
        bits[index >> 3] |= (byte) (1 << (index & 7));
    }

    /**
     * Whether any bit is set.
     */
    static boolean any(final byte[] bits) {
        for (final var value : bits) {
            if (value != 0) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether any of bits {@code start} to {@code start + count} is set: a column's own range of a bitmap it may share
     * with others.
     */
    static boolean any(final byte[] bits, final int start, final int count) {
        var i = start;
        final var end = start + count;
        // Whole bytes inside the range at once, from a byte boundary; the bits at either edge one at a time.
        while (i < end && (i & 7) != 0) {
            if (get(bits, i++)) {
                return true;
            }
        }
        for (; i + 8 <= end; i += 8) {
            if (bits[i >> 3] != 0) {
                return true;
            }
        }
        for (; i < end; i++) {
            if (get(bits, i)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Bits {@code start} to {@code start + count} of {@code bits}, realigned to bit 0.
     */
    static byte[] slice(final byte[] bits, final int start, final int count) {
        final var out = allocate(count);
        for (var i = 0; i < count; i++) {
            if (get(bits, start + i)) {
                set(out, i);
            }
        }
        return out;
    }

    /**
     * Set in {@code target}, from bit {@code at}, the first {@code count} bits of {@code source}; {@code target}
     * must be clear over the range. Whole bytes copy when {@code at} falls on a byte boundary, as it does for pieces
     * of a multiple of 8 rows.
     */
    static void copy(final byte[] source, final byte[] target, final int at, final int count) {
        copy(source, 0, target, at, count);
    }

    /**
     * {@link #copy(byte[], byte[], int, int)} of the bits of {@code source} from bit {@code from}.
     */
    static void copy(final byte[] source, final int from, final byte[] target, final int at, final int count) {
        var i = 0;
        // Whole bytes at once when both ends fall on a byte boundary; the rest bit by bit.
        if ((from & 7) == 0 && (at & 7) == 0) {
            final var whole = count >> 3;
            System.arraycopy(source, from >> 3, target, at >> 3, whole);
            i = whole << 3;
        }
        for (; i < count; i++) {
            if (get(source, from + i)) {
                set(target, at + i);
            }
        }
    }
}

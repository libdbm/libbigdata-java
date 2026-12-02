package org.libdbm.bigdata.sql.internal;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Objects;

/**
 * A boolean per row in SQL three-valued logic: a set bit in {@code bits} is TRUE, a set bit in {@code nulls} is
 * UNKNOWN, and a row is TRUE only when its bit is set and it is not null. A kernel fills a new mask with {@link #set}
 * and {@link #nullify} and hands it on; nothing changes a mask after that.
 */
public final class BoolMask {

    // The mask's bytes read as little-endian words: row i is bit i & 63 of word i >> 6.
    private static final VarHandle WORDS = MethodHandles.byteArrayViewVarHandle(long[].class,
            ByteOrder.LITTLE_ENDIAN);

    private final int length;
    private final byte[] bits;
    private final byte[] nulls;

    /**
     * A mask of {@code length} FALSE rows.
     *
     * @param length the number of rows, zero or more
     */
    public BoolMask(final int length) {
        this(length, new byte[(length + 7) >> 3], new byte[(length + 7) >> 3]);
    }

    /**
     * A mask over {@code bits} and {@code nulls}, which it takes over.
     */
    BoolMask(final int length, final byte[] bits, final byte[] nulls) {
        this.length = length;
        this.bits = bits;
        this.nulls = nulls;
    }

    private static boolean get(final byte[] bytes, final int index) {
        return (bytes[index >> 3] & (1 << (index & 7))) != 0;
    }

    /**
     * Three-valued AND with {@code other}, of the same length, a byte at a time: TRUE where both are, UNKNOWN where
     * neither is FALSE and not both TRUE.
     */
    BoolMask and(final BoolMask other) {
        final var out = new byte[bits.length];
        final var unknown = new byte[bits.length];
        for (var j = 0; j < bits.length; j++) {
            final var a = bits[j] & ~nulls[j];
            final var b = other.bits[j] & ~other.nulls[j];
            out[j] = (byte) (a & b);
            unknown[j] = (byte) ((a | nulls[j]) & (b | other.nulls[j]) & ~(a & b));
        }
        return new BoolMask(length, out, unknown);
    }

    /**
     * Three-valued OR with {@code other}, a byte at a time: TRUE where either is, else UNKNOWN where either is.
     */
    BoolMask or(final BoolMask other) {
        final var out = new byte[bits.length];
        final var unknown = new byte[bits.length];
        for (var j = 0; j < bits.length; j++) {
            final var a = bits[j] & ~nulls[j];
            final var b = other.bits[j] & ~other.nulls[j];
            out[j] = (byte) (a | b);
            unknown[j] = (byte) ((nulls[j] | other.nulls[j]) & ~(a | b));
        }
        return new BoolMask(length, out, unknown);
    }

    /**
     * Three-valued NOT, a byte at a time: TRUE where FALSE, UNKNOWN kept, no bit past the length.
     */
    BoolMask not() {
        final var out = new byte[bits.length];
        final var unknown = nulls.clone();
        for (var j = 0; j < bits.length; j++) {
            out[j] = (byte) ~((bits[j] & ~nulls[j]) | nulls[j]);
        }
        if ((length & 7) != 0 && out.length > 0) {
            out[out.length - 1] &= (byte) ((1 << (length & 7)) - 1);
        }
        return new BoolMask(length, out, unknown);
    }

    /**
     * The number of rows.
     *
     * @return the length the mask was made with
     */
    public int length() {
        return length;
    }

    /**
     * Whether row {@code index} is UNKNOWN.
     *
     * @param index the row, from 0 to {@code length() - 1}
     * @return true when the row is null
     */
    public boolean isNull(final int index) {
        return get(nulls, Objects.checkIndex(index, length));
    }

    /**
     * Whether row {@code index} is TRUE.
     *
     * @param index the row, from 0 to {@code length() - 1}
     * @return true when the row's bit is set and it is not null
     */
    public boolean isTrue(final int index) {
        return !isNull(index) && get(bits, index);
    }

    /**
     * Whether row {@code index} is FALSE.
     *
     * @param index the row, from 0 to {@code length() - 1}
     * @return true when the row's bit is clear and it is not null
     */
    public boolean isFalse(final int index) {
        return !isNull(index) && !get(bits, index);
    }

    /**
     * Mark row {@code index} TRUE, unless it is also marked null.
     *
     * @param index the row, from 0 to {@code length() - 1}
     */
    public void set(final int index) {
        bits[Objects.checkIndex(index, length) >> 3] |= (byte) (1 << (index & 7));
    }

    /**
     * Mark row {@code index} UNKNOWN.
     *
     * @param index the row, from 0 to {@code length() - 1}
     */
    public void nullify(final int index) {
        nulls[Objects.checkIndex(index, length) >> 3] |= (byte) (1 << (index & 7));
    }

    /**
     * The rows that are TRUE, for a filter's gather.
     *
     * @return the indices of the TRUE rows, ascending
     */
    public int[] selected() {
        final var out = new int[length];
        var count = 0;
        // A word of 64 rows at a time, each TRUE row its lowest set bit, a word of none skipped whole; the last
        // bytes, short of a word, are put together by hand.
        final var whole = bits.length & ~7;
        for (var j = 0; j < bits.length; j += 8) {
            var word = j < whole ? (long) WORDS.get(bits, j) & ~(long) WORDS.get(nulls, j) : tail(j);
            while (word != 0) {
                final var row = (j << 3) + Long.numberOfTrailingZeros(word);
                if (row >= length) {
                    break;
                }
                out[count++] = row;
                word &= word - 1;
            }
        }
        return Arrays.copyOf(out, count);
    }

    /**
     * The TRUE bits of the bytes from {@code from} to the end, as the low bytes of a word.
     */
    private long tail(final int from) {
        var word = 0L;
        for (var k = from; k < bits.length; k++) {
            word |= (long) ((bits[k] & ~nulls[k]) & 0xFF) << ((k - from) << 3);
        }
        return word;
    }

    /**
     * The value bits; the caller must not change them.
     */
    byte[] bits() {
        return bits;
    }

    /**
     * The null bits; the caller must not change them.
     */
    byte[] nulls() {
        return nulls;
    }
}

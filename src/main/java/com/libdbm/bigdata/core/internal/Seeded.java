package com.libdbm.bigdata.core.internal;

/**
 * A seeded random generator: a multiply-with-carry generator of base 2^32 whose state is seeded by Thomas Wang's
 * 64-bit mix, so a seed always gives the same values. Its arithmetic wraps at 64 bits, as a {@code long} does. Not
 * thread-safe; not for security.
 */
public final class Seeded {

    // 2^32, the largest bound next accepts.
    private static final long POW = 1L << 32;

    private long state;

    /**
     * A generator seeded with {@code seed}: the seed mixed, then the state advanced four times.
     *
     * @param seed the seed, any value
     */
    public Seeded(final long seed) {
        state = mix(seed);
        for (var i = 0; i < 4; i++) {
            advance();
        }
    }

    /**
     * Thomas Wang's 64-bit mix.
     */
    private static long mix(final long seed) {
        var n = ~seed + (seed << 21);
        n = n ^ (n >>> 24);
        n = n * 265;
        n = n ^ (n >>> 14);
        n = n * 21;
        n = n ^ (n >>> 28);
        n = n + (n << 31);
        return n == 0 ? 0x5a17 : n;
    }

    /**
     * One multiply-with-carry step.
     */
    private void advance() {
        state = 0xffffda61L * (state & 0xFFFFFFFFL) + (state >>> 32);
    }

    /**
     * A uniform integer from 0 (inclusive) to {@code max} (exclusive).
     *
     * @param max the bound, from 1 to 2^32
     * @return the integer
     * @throws IllegalArgumentException when {@code max} is out of range
     */
    public long next(final long max) {
        if (max <= 0 || max > POW) {
            throw new IllegalArgumentException("max must be positive and <= 2^32, got " + max);
        }
        if ((max & -max) == max) {
            advance();
            return state & 0xFFFFFFFFL & (max - 1);
        }
        long value;
        long result;
        do {
            advance();
            value = state & 0xFFFFFFFFL;
            result = value % max;
        } while (value - result + max > POW);
        return result;
    }

    /**
     * A uniform double from 0 (inclusive) to 1 (exclusive), from 53 random bits.
     *
     * @return the double
     */
    public double uniform() {
        final var high = next(1L << 26);
        final var low = next(1L << 27);
        return (high * (double) (1L << 27) + low) / (double) (1L << 53);
    }
}

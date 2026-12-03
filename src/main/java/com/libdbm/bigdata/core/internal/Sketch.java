package com.libdbm.bigdata.core.internal;

import com.libdbm.compress.hash.XXH64;

import java.nio.charset.StandardCharsets;

/**
 * A HyperLogLog sketch of how many distinct values a stream holds (Flajolet et al. 2007, with linear counting for small
 * counts): 4,096 one-byte registers, a standard error of about 1.6%. A join's cost estimate and a column's
 * profile use it. Not thread-safe.
 */
public final class Sketch {

    /**
     * The bits of a hash that pick the register.
     */
    private static final int BITS = 12;

    private static final int SIZE = 1 << BITS;

    private static final double ALPHA = 0.7213 / (1 + 1.079 / SIZE);

    private final byte[] registers = new byte[SIZE];

    /**
     * A 64-bit finalizer (MurmurHash3's), spreading a value's bits over the whole hash.
     */
    private static long mix(final long value) {
        var hash = value;
        hash ^= hash >>> 33;
        hash *= 0xff51afd7ed558ccdL;
        hash ^= hash >>> 33;
        hash *= 0xc4ceb93e1a85ec53L;
        hash ^= hash >>> 33;
        return hash;
    }

    /**
     * Adds a value: a number by its value (an integer and a float of equal value alike), text by its UTF-8 bytes,
     * bytes as they are, anything else by its hash code; a NULL adds nothing.
     *
     * @param value the value, or null
     */
    public void add(final Object value) {
        switch (value) {
            case null -> {
            }
            case Long number -> hashed(mix(number));
            case Integer number -> hashed(mix(number.longValue()));
            case Short number -> hashed(mix(number.longValue()));
            case Byte number -> hashed(mix(number.longValue()));
            case Float number -> add(number.doubleValue());
            case Double number -> hashed(number == Math.rint(number) && Math.abs(number) < 0x1p63
                    ? mix((long) (double) number) : mix(Double.doubleToLongBits(number)));
            case String text -> {
                final var bytes = text.getBytes(StandardCharsets.UTF_8);
                hashed(XXH64.hash(bytes, 0, bytes.length, 0));
            }
            case byte[] bytes -> hashed(XXH64.hash(bytes, 0, bytes.length, 0));
            default -> hashed(mix(value.hashCode()));
        }
    }

    /**
     * Adds a value by its 64-bit hash, whose bits must be evenly spread.
     *
     * @param hash the hash
     */
    public void hashed(final long hash) {
        final var index = (int) (hash >>> (64 - BITS));
        // The rank of the first 1 bit after the index's bits, bounded by a 1 past the last of them.
        final var rank = (byte) (Long.numberOfLeadingZeros(hash << BITS | 1L << (BITS - 1)) + 1);
        if (rank > registers[index]) {
            registers[index] = rank;
        }
    }

    /**
     * The estimated number of distinct values added.
     *
     * @return the estimate, 0 for none
     */
    public long estimate() {
        var sum = 0.0;
        var zeros = 0;
        for (final var register : registers) {
            sum += Math.scalb(1.0, -register);
            if (register == 0) {
                zeros++;
            }
        }
        final var raw = ALPHA * SIZE * SIZE / sum;
        if (raw <= 2.5 * SIZE && zeros > 0) {
            return Math.round(SIZE * Math.log((double) SIZE / zeros));
        }
        return Math.round(raw);
    }
}

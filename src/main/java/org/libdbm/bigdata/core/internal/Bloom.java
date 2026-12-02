package org.libdbm.bigdata.core.internal;

/**
 * A split-block bloom filter, Parquet's form (parquet-format, BloomFilter.md): blocks of eight 32-bit words, a value's
 * 64-bit hash choosing a block by its high 32 bits and, by its low 32 bits times eight salts, one bit in each word. A
 * probe answers "absent" or "may be present". One kernel for the filters Parquet files carry
 * and the ones a join builds.
 *
 * @param words the bitset as 32-bit words, eight a block
 */
public record Bloom(int[] words) {

    private static final int[] SALT = {0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d, 0x705495c7, 0x2df1424b,
            0x9efc4947, 0x5c6bfb31};

    /**
     * The filter in {@code bytes}, its words little-endian, as a Parquet file stores it.
     *
     * @param bytes the bitset, a positive multiple of 32 bytes
     * @return the filter
     */
    public static Bloom of(final byte[] bytes) {
        if (bytes.length == 0 || bytes.length % 32 != 0) {
            throw new IllegalArgumentException("A bloom filter of " + bytes.length + " bytes is not of 32-byte blocks");
        }
        final var words = new int[bytes.length / 4];
        for (var i = 0; i < words.length; i++) {
            final var at = i * 4;
            words[i] = bytes[at] & 0xff | (bytes[at + 1] & 0xff) << 8 | (bytes[at + 2] & 0xff) << 16
                    | (bytes[at + 3] & 0xff) << 24;
        }
        return new Bloom(words);
    }

    /**
     * An empty filter sized for {@code distinct} values at a false-positive {@code rate}, as Parquet's writers size it:
     * {@code -8 n / ln(1 - rate^(1/8))} bits, rounded up to a power of two bytes, from 32 to {@code largest}.
     *
     * @param distinct the distinct values it will hold
     * @param rate     the false-positive rate, above 0 and below 1
     * @param largest  the most bytes, a power of two of at least 32
     * @return the filter
     */
    public static Bloom sized(final long distinct, final double rate, final int largest) {
        final var bits = -8.0 * distinct / Math.log(1 - Math.pow(rate, 1.0 / 8));
        var bytes = 32;
        while (bytes < bits / 8 && bytes < largest) {
            bytes <<= 1;
        }
        return new Bloom(new int[bytes / 4]);
    }

    /**
     * The bitset, its words little-endian, as a Parquet file stores it.
     *
     * @return the bytes
     */
    public byte[] bytes() {
        final var out = new byte[words.length * 4];
        for (var i = 0; i < words.length; i++) {
            final var word = words[i];
            out[i * 4] = (byte) word;
            out[i * 4 + 1] = (byte) (word >>> 8);
            out[i * 4 + 2] = (byte) (word >>> 16);
            out[i * 4 + 3] = (byte) (word >>> 24);
        }
        return out;
    }

    /**
     * Whether the value hashed to {@code hash} may be in the filter: false only when it is not.
     *
     * @param hash the value's XXH64, seed 0
     * @return false when absent
     */
    public boolean contains(final long hash) {
        final var block = block(hash) * 8;
        final var key = (int) hash;
        for (var i = 0; i < 8; i++) {
            if ((words[block + i] & 1 << (key * SALT[i] >>> 27)) == 0) {
                return false;
            }
        }
        return true;
    }

    /**
     * Add the value hashed to {@code hash}.
     *
     * @param hash the value's XXH64, seed 0
     */
    public void insert(final long hash) {
        final var block = block(hash) * 8;
        final var key = (int) hash;
        for (var i = 0; i < 8; i++) {
            words[block + i] |= 1 << (key * SALT[i] >>> 27);
        }
    }

    /**
     * The block of {@code hash}: its high 32 bits scaled to the number of blocks.
     */
    private int block(final long hash) {
        return (int) ((hash >>> 32) * (words.length / 8) >>> 32);
    }
}

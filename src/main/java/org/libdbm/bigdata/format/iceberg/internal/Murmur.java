package org.libdbm.bigdata.format.iceberg.internal;

/**
 * The 32-bit Murmur3 hash (x86 variant, seed 0) the Iceberg spec's bucket transform uses,
 * hand-written as the spec has no library to depend on.
 */
public final class Murmur {

    private static final int C1 = 0xcc9e2d51;
    private static final int C2 = 0x1b873593;

    private Murmur() {
    }

    /**
     * The hash of {@code bytes}.
     *
     * @param bytes the bytes hashed
     * @return the 32-bit hash, signed
     */
    public static int hash(final byte[] bytes) {
        var hash = 0;
        final var blocks = bytes.length / 4;
        for (var i = 0; i < blocks; i++) {
            final var at = i * 4;
            final var block = (bytes[at] & 0xff) | (bytes[at + 1] & 0xff) << 8 | (bytes[at + 2] & 0xff) << 16
                    | (bytes[at + 3] & 0xff) << 24;
            hash ^= mix(block);
            hash = Integer.rotateLeft(hash, 13) * 5 + 0xe6546b64;
        }
        var tail = 0;
        final var rest = bytes.length & 3;
        for (var i = rest - 1; i >= 0; i--) {
            tail = tail << 8 | bytes[blocks * 4 + i] & 0xff;
        }
        if (rest > 0) {
            hash ^= mix(tail);
        }
        hash ^= bytes.length;
        hash ^= hash >>> 16;
        hash *= 0x85ebca6b;
        hash ^= hash >>> 13;
        hash *= 0xc2b2ae35;
        hash ^= hash >>> 16;
        return hash;
    }

    private static int mix(final int block) {
        return Integer.rotateLeft(block * C1, 15) * C2;
    }
}

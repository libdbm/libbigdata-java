package com.libdbm.bigdata.core.internal;

import java.security.SecureRandom;

/**
 * Random identifiers from one secure generator shared across the library, so concurrent writers cannot collide
 * through identically seeded generators. Secure entropy is the point: do not replace it with a seeded one.
 */
public final class Ids {

    private static final SecureRandom SECURE = new SecureRandom();
    private static final char[] HEX = "0123456789abcdef".toCharArray();

    private Ids() {
    }

    /**
     * A random lowercase-hex token of 12 characters (48 bits), for collision-free temporary and part-file names.
     */
    public static String token() {
        return token(12);
    }

    /**
     * A random lowercase-hex token of {@code chars} characters.
     */
    public static String token(final int chars) {
        final var out = new char[chars];
        for (var i = 0; i < chars; i++) {
            out[i] = HEX[SECURE.nextInt(16)];
        }
        return new String(out);
    }

    /**
     * A random hex identifier in 8-4-4-4-12 (UUID) shape, for opaque data-file and table names. Not RFC 4122 versioned:
     * callers that need a real version 4 UUID (deletion vectors) make their own.
     */
    public static String uuid() {
        return hex(4) + "-" + hex(2) + "-" + hex(2) + "-" + hex(2) + "-" + hex(6);
    }

    private static String hex(final int count) {
        final var out = new char[count * 2];
        for (var i = 0; i < count; i++) {
            final var value = SECURE.nextInt(256);
            out[2 * i] = HEX[value >> 4];
            out[2 * i + 1] = HEX[value & 0xf];
        }
        return new String(out);
    }
}

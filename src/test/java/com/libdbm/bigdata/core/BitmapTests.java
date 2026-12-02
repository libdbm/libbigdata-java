package com.libdbm.bigdata.core;

import org.junit.jupiter.api.Test;

import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Tests {@link Bitmap}: its sizes up to the largest row count, and copies at every alignment.
 */
class BitmapTests {

    @Test
    void testTheBytesOfTheLargestCountArePositive() {
        assertEquals(268435456, Bitmap.bytes(Integer.MAX_VALUE));
        assertEquals(268435455, Bitmap.bytes(Integer.MAX_VALUE - 7));
        assertEquals(1, Bitmap.bytes(1));
        assertEquals(0, Bitmap.bytes(0));
    }

    /**
     * A copy from any bit to any bit sets what a bit-by-bit copy sets, byte-aligned or not.
     */
    @Test
    void testACopyAgreesWithABitLoopAtEveryAlignment() {
        final var random = new Random(7);
        final var source = new byte[64];
        random.nextBytes(source);
        for (final var from : new int[]{0, 3, 8, 16, 21}) {
            for (final var at : new int[]{0, 5, 8, 24}) {
                for (final var count : new int[]{0, 1, 7, 8, 9, 64, 100, 300}) {
                    final var expected = new byte[64];
                    for (var i = 0; i < count; i++) {
                        if (Bitmap.get(source, from + i)) {
                            Bitmap.set(expected, at + i);
                        }
                    }
                    final var target = new byte[64];
                    Bitmap.copy(source, from, target, at, count);
                    assertArrayEquals(expected, target, from + " " + at + " " + count);
                }
            }
        }
    }
}

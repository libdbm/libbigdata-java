package com.libdbm.bigdata.sql.internal;

import org.junit.jupiter.api.Test;

import java.util.Random;
import java.util.stream.IntStream;

import static com.libdbm.bigdata.sql.internal.Fixtures.mask;
import static com.libdbm.bigdata.sql.internal.Fixtures.text;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link BoolMask}: TRUE, FALSE and UNKNOWN per row, and the TRUE rows a filter keeps.
 */
class BoolMaskTests {

    @Test
    void testNewMaskIsFalse() {
        final var mask = new BoolMask(3);
        assertEquals(3, mask.length());
        assertEquals("FFF", text(mask));
    }

    @Test
    void testNullWinsOverTheBit() {
        final var mask = new BoolMask(10);
        mask.set(1);
        mask.nullify(8);
        mask.set(9);
        mask.nullify(9);
        assertTrue(mask.isTrue(1));
        assertFalse(mask.isFalse(1));
        assertFalse(mask.isNull(1));
        assertTrue(mask.isFalse(0));
        assertTrue(mask.isNull(8));
        assertFalse(mask.isTrue(9));
        assertFalse(mask.isFalse(9));
        assertEquals("FTFFFFFFNN", text(mask));
    }

    @Test
    void testSelectedIsTheTrueRows() {
        // mask('TFNTTN').selected() is [0, 3, 4].
        assertArrayEquals(new int[]{0, 3, 4}, mask("TFNTTN").selected());
        assertArrayEquals(new int[0], new BoolMask(0).selected());
    }

    /**
     * The TRUE rows read a word at a time are those read a row at a time, over lengths that end
     * inside a word and after one, a NOT's high bits past the length never among them.
     */
    @Test
    void testSelectedAgreesWithEachRowAcrossWords() {
        final var random = new Random(5);
        for (final var length : new int[]{1, 7, 8, 63, 64, 65, 127, 200, 1000}) {
            final var mask = new BoolMask(length);
            for (var i = 0; i < length; i++) {
                switch (random.nextInt(3)) {
                    case 0 -> mask.set(i);
                    case 1 -> mask.nullify(i);
                    default -> {
                    }
                }
            }
            for (final var each : new BoolMask[]{mask, mask.not()}) {
                final var expected = IntStream.range(0, length).filter(each::isTrue).toArray();
                assertArrayEquals(expected, each.selected(), "length " + length);
            }
        }
    }

    @Test
    void testIndexOutsideTheMaskThrows() {
        final var mask = new BoolMask(3);
        assertThrows(IndexOutOfBoundsException.class, () -> mask.set(3));
        assertThrows(IndexOutOfBoundsException.class, () -> mask.isNull(-1));
    }
}

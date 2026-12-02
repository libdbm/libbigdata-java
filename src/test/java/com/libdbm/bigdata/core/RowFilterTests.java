package com.libdbm.bigdata.core;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link RowFilter.Compare} with a {@code byte[]} literal: copied, equal by content, and ordered as unsigned bytes.
 */
class RowFilterTests {

    @Test
    void testEqualByContent() {
        final var a = RowFilter.compare("k", FilterOp.EQ, new byte[]{1, 2, 3});
        final var b = RowFilter.compare("k", FilterOp.EQ, new byte[]{1, 2, 3});
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
        assertNotEquals(a, RowFilter.compare("k", FilterOp.EQ, new byte[]{1, 2, 4}));
        assertEquals("Compare[column=k, operation=EQ, value=010203]", a.toString());
    }

    @Test
    void testCopied() {
        final var bytes = new byte[]{1, 2, 3};
        final var filter = (RowFilter.Compare) RowFilter.compare("k", FilterOp.EQ, bytes);
        bytes[0] = 9;
        assertArrayEquals(new byte[]{1, 2, 3}, (byte[]) filter.value());
        ((byte[]) filter.value())[0] = 9;
        assertArrayEquals(new byte[]{1, 2, 3}, (byte[]) filter.value());
    }

    @Test
    void testUnsigned() {
        final var high = new byte[]{(byte) 0x80};
        final var bounds = Map.of("k", new ColumnBounds(new byte[]{0x01}, new byte[]{0x7F}, 0L, null, 10, true));
        assertFalse(RowFilter.compare("k", FilterOp.EQ, high).keep(bounds));
        assertFalse(RowFilter.compare("k", FilterOp.GT, new byte[]{0x7F}).keep(bounds));
        assertTrue(RowFilter.compare("k", FilterOp.LT, high).keep(bounds));
        assertTrue(RowFilter.compare("k", FilterOp.GE, high).matches(Map.of("k", new byte[]{(byte) 0xFF})));
    }

    @Test
    void testOtherColumnsKept() {
        final var bounds = Map.of("k", new ColumnBounds("a", "z", 0L, null, 10, true));
        assertTrue(RowFilter.compare("k", FilterOp.EQ, new byte[]{0}).keep(bounds));
    }
}

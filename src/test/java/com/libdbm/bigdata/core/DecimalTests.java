package com.libdbm.bigdata.core;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.math.BigInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link Decimal}'s order across scales.
 */
class DecimalTests {

    @Test
    void testValuesCompareAcrossScales() {
        assertEquals(0, new Decimal(BigInteger.valueOf(15), 1).compareTo(new Decimal(BigInteger.valueOf(150), 2)));
        assertTrue(new Decimal(BigInteger.valueOf(-15), 1).compareTo(new Decimal(BigInteger.valueOf(149), 2)) < 0);
        assertTrue(new Decimal(BigInteger.valueOf(151), 2).compareTo(new Decimal(BigInteger.valueOf(15), 1)) > 0);
    }

    /**
     * Scales a hundred million apart compare by sign and magnitude, never by a power of ten of their difference.
     */
    @Test
    @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void testScalesFarApartCompareAtOnce() {
        final var one = new Decimal(BigInteger.ONE, 0);
        final var tiny = new Decimal(BigInteger.ONE, 100_000_000);
        assertTrue(one.compareTo(tiny) > 0);
        assertTrue(tiny.compareTo(one) < 0);
        assertTrue(new Decimal(BigInteger.ONE.negate(), 0).compareTo(tiny) < 0);
    }
}

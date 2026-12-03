package com.libdbm.bigdata.core;

import com.libdbm.bigdata.core.internal.Calendar;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link Interval}: its normalization, text form and arithmetic, and the 32-bit months and days DuckDB holds, a value
 * past which is refused as DuckDB refuses it.
 */
class IntervalTests {

    private static final long DAY = 86_400_000_000L;

    @Test
    void testSpansCompareAndHashByTheirNormalizedValue() {
        final var month = new Interval(1, 0, 0);
        assertEquals(month, new Interval(0, 30, 0));
        assertEquals(month, new Interval(0, 0, 720 * 3_600_000_000L));
        assertEquals(month, new Interval(0, 29, DAY));
        assertEquals(month.hashCode(), new Interval(0, 29, DAY).hashCode());
        assertTrue(new Interval(0, 29, 25 * 3_600_000_000L).compareTo(month) > 0);
        assertTrue(new Interval(0, -1, 0).compareTo(Interval.ZERO) < 0);
        assertNotEquals(new Interval(0, 31, 0), month);
        // The normalized months pass 32 bits without wrapping.
        assertTrue(new Interval(Integer.MAX_VALUE, 30, 0).compareTo(new Interval(Integer.MAX_VALUE, 0, 0)) > 0);
        assertEquals(DataType.INTERVAL, DataType.of(month));
    }

    @Test
    void testTheTextFormIsDuckDBs() {
        assertEquals("00:00:00", Interval.ZERO.toString());
        assertEquals("1 year 2 months 3 days 04:05:06.789", new Interval(14, 3, 14_706_789_000L).toString());
        assertEquals("1 month -2 days 00:00:00.000003", new Interval(1, -2, 3).toString());
        assertEquals("-1 year -1 month -01:30:00", new Interval(-13, 0, -5_400_000_000L).toString());
        assertEquals("25:00:00", new Interval(0, 0, 25 * 3_600_000_000L).toString());
        assertEquals("-2562047788:00:54.775808", new Interval(0, 0, Long.MIN_VALUE).toString());
    }

    @Test
    void testArithmeticFieldByField() {
        assertEquals("1 day 02:00:00", ok(new Interval(0, 1, 0).plus(new Interval(0, 0, 7_200_000_000L)))
                .toString());
        assertEquals("1 day -25:00:00", ok(new Interval(0, 1, 0).minus(new Interval(0, 0, 25 * 3_600_000_000L)))
                .toString());
        assertEquals("-1 day", ok(new Interval(0, 1, 0).negate()).toString());
        assertEquals("3 days", ok(new Interval(0, 1, 0).times(3L)).toString());
    }

    @Test
    void testAFractionCarriesDownRoundedHalfToEven() {
        assertEquals("1 month 15 days", ok(new Interval(1, 0, 0).times(1.5)).toString());
        assertEquals("15 days 12:00:00", ok(new Interval(1, 1, 0).times(0.5)).toString());
        assertEquals("1 day 04:48:00", ok(new Interval(0, 3, 0).divide(2.5)).toString());
        assertEquals("00:00:00", ok(new Interval(0, 0, 1).times(0.5)).toString());
        assertEquals("00:00:00.000002", ok(new Interval(0, 0, 3).divide(2)).toString());
        assertEquals("-1 month -15 days", ok(new Interval(-1, 0, 0).times(1.5)).toString());
        assertNull(ok(new Interval(0, 0, 3_600_000_000L).divide(0)));
    }

    @Test
    void testAFieldPastItsRangeIsAnOverflow() {
        final var message = "interval overflow: the result is outside the range of an INTERVAL";
        for (final var result : List.of(new Interval(Integer.MAX_VALUE, 0, 0).plus(new Interval(1, 0, 0)),
                new Interval(0, Integer.MIN_VALUE, 0).negate(), new Interval(0, 0, Long.MAX_VALUE).plus(
                        new Interval(0, 0, 1)),
                new Interval(0, 1, 0).times(3_000_000_000L),
                new Interval(0, 1, 0).times(1e20), new Interval(0, 0, 1).times(1e300),
                new Interval(0, 1, 0).times(Double.NaN), new Interval(1, 0, 0).divide(1e-300))) {
            failsWith(result, Kind.INVALID, message);
        }
    }

    @Test
    void testTextReadAsASpan() {
        assertEquals(Optional.of(new Interval(0, 1, 43_200_000_000L)), Calendar.interval("1.5 days"));
        assertEquals(Optional.of(new Interval(18, 0, 0)), Calendar.interval("1.5 years"));
        assertEquals("12:00:00", Calendar.interval(".5 day").orElseThrow().toString());
        assertEquals("-1 day -12:00:00", Calendar.interval("-1.5 days").orElseThrow().toString());
        assertEquals(Optional.empty(), Calendar.interval("3000000000 days"));
        assertEquals(Optional.empty(), Calendar.interval("2147483647 days 1 day"));
        assertEquals(Optional.of(new Interval(Integer.MIN_VALUE, 0, 0)), Calendar.interval("-2147483648 months"));
    }
}

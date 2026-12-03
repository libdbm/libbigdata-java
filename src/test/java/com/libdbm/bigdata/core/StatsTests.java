package com.libdbm.bigdata.core;

import com.libdbm.bigdata.core.internal.Stats;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the statistics bounds, the Iceberg bound encoding and pruning by bounds.
 */
class StatsTests {

    private static ColumnBounds strings(final String min, final String max) {
        return new ColumnBounds(min, max, 0L, null, 10, true);
    }

    private static ColumnBounds range(final Object min, final Object max, final Long nulls, final Long nans) {
        return new ColumnBounds(min, max, nulls, nans, 10, true);
    }

    private static Map<String, Object> row(final String column, final Object value) {
        final var out = new HashMap<String, Object>();
        out.put(column, value);
        return out;
    }

    @Test
    void testStringsOrderByCodePointAsUTF8BytesDo() {
        // U+1F600 is a surrogate pair in UTF-16, which sorts below U+FF01 by code unit but above it by code point.
        final var column = ListColumn.of("s", DataType.STRING, List.of("！", "😀", "a")).value();
        final var stats = Stats.EMPTY.add(column);
        assertEquals("a", stats.min());
        assertEquals("😀", stats.max());
        assertTrue(Stats.compare("！", "😀") < 0);
        assertTrue("！".compareTo("😀") > 0, "UTF-16 order differs, which is the point");
    }

    @Test
    void testInfinityIsABoundAndOnlyNaNIsCountedAsNaN() {
        final var column = FloatColumn.of("x", DataType.FLOAT64, List.of(1.0, Double.POSITIVE_INFINITY,
                Double.NEGATIVE_INFINITY, Double.NaN), false).value();
        final var stats = Stats.EMPTY.add(column);
        assertEquals(Double.NEGATIVE_INFINITY, stats.min());
        assertEquals(Double.POSITIVE_INFINITY, stats.max());
        assertEquals(1, stats.nans());
    }

    @Test
    void testStatsMergeAcrossBatchesAndCountNulls() {
        final var first = IntegerColumn.of("n", DataType.INT64, Arrays.asList(5L, null)).value();
        final var second = IntegerColumn.of("n", DataType.INT64, Arrays.asList(-3L, 9L, null)).value();
        final var stats = Stats.EMPTY.add(first).add(second);
        assertEquals(5, stats.count());
        assertEquals(2, stats.nulls());
        assertEquals(-3L, stats.min());
        assertEquals(9L, stats.max());
        assertEquals(0, Stats.EMPTY.count());
    }

    @Test
    void testBoxedValuesOfOrderableTypesBound() {
        final var times = ListColumn.of("t", DataType.TIMESTAMP, Arrays.asList(Instant.parse("2024-01-02T00:00:00Z"),
                null, Instant.parse("2023-05-06T00:00:00Z"))).value();
        final var stats = Stats.EMPTY.add(times);
        assertEquals(Instant.parse("2023-05-06T00:00:00Z"), stats.min());
        assertEquals(1, stats.nulls());
        final var decimals = ListColumn.of("d", DataType.DECIMAL, List.of(BigInteger.TWO, BigInteger.ONE)).value();
        assertEquals(BigInteger.TWO, Stats.EMPTY.add(decimals).max());
        // Booleans are ordered, false first, for Iceberg's boolean bounds.
        final var booleans = BoolColumn.of("b", List.of(true, false)).value();
        assertEquals(false, Stats.EMPTY.add(booleans).min());
    }

    @Test
    void testIcebergBoundsEncodePrimitivesLittleEndian() {
        assertArrayEquals(new byte[]{2, 1, 0, 0}, Stats.bound(258L, DataType.INT32));
        assertArrayEquals(new byte[]{1, 0, 0, 0, 0, 0, 0, 0}, Stats.bound(1L, DataType.INT64));
        // A boolean is one byte.
        assertArrayEquals(new byte[]{1}, Stats.bound(true, DataType.BOOLEAN));
        assertArrayEquals(new byte[]{65, 66}, Stats.bound("AB", DataType.STRING));
        // 1.0 is 0x3FF0000000000000.
        assertArrayEquals(new byte[]{0, 0, 0, 0, 0, 0, (byte) 240, 63}, Stats.bound(1.0, DataType.FLOAT64));
    }

    @Test
    void testIcebergBoundsDeclineTypesTheyCannotBoundSafely() {
        // Decimal, date and timestamp bounds are written in the Iceberg spec's single-value form (iceberg's
        // StatisticsTests check each form), and only a type with no such form, a nested one, is declined.
        assertArrayEquals(new byte[]{5}, Stats.bound(BigInteger.valueOf(5), DataType.DECIMAL));
        assertArrayEquals(new byte[]{0, 0, 0, 0}, Stats.bound(Instant.EPOCH, DataType.DATE));
        assertArrayEquals(new byte[8], Stats.bound(Instant.EPOCH, DataType.TIMESTAMP));
        assertNull(Stats.bound(List.of(), DataType.LIST));
    }

    @Test
    void testExactBoundsDescribeAUnitHoldingOneValue() {
        final var bounds = ColumnBounds.exact(5L, 10L);
        assertEquals(5L, bounds.min());
        assertEquals(5L, bounds.max());
        assertEquals(0L, bounds.nulls());
        assertEquals(10L, bounds.rows());
        assertEquals(1L, ColumnBounds.exact(null, null).nulls());
        assertFalse(RowFilter.compare("a", FilterOp.EQ, 6L).keep(Map.of("a", bounds)));
    }

    /**
     * Judged types are read in their own type.
     */
    @Test
    void testJudgedTypesAreReadInTheirOwnType() {
        assertTrue(ColumnBounds.judged(DataType.INT32));
        assertTrue(ColumnBounds.judged(DataType.STRING));
        // Dates, timestamps and decimals are judged.
        assertTrue(ColumnBounds.judged(DataType.DECIMAL));
        assertTrue(ColumnBounds.judged(DataType.DATE));
        assertFalse(ColumnBounds.judged(DataType.TIME));
        assertEquals(Instant.parse("2024-01-02T00:00:00Z"), ColumnBounds.typed("2024-01-02", DataType.DATE));
        assertNull(ColumnBounds.typed("2024-01-02T03:04:05", DataType.DATE));
        assertEquals(new Decimal(BigInteger.valueOf(150), 2), ColumnBounds.typed(BigInteger.valueOf(150),
                DataType.DECIMAL, 2, false));
        assertEquals(3.0, ColumnBounds.typed(3L, DataType.FLOAT64));
        assertNull(ColumnBounds.typed("3", DataType.INT64));
        assertEquals(true, ColumnBounds.typed(true, DataType.BOOLEAN));
        assertEquals(3L, ColumnBounds.typed(3, DataType.INT64));
    }

    /**
     * The forms {@code typed} reads a decimal and a timestamp from, and an upper
     * timestamp bound written in milliseconds widened to the end of its millisecond, as Delta truncates statistics.
     */
    @Test
    void testDecimalAndTimestampBoundsAreReadFromEachForm() {
        final var decimal = new Decimal(BigInteger.valueOf(-1250), 2);
        assertEquals(decimal, ColumnBounds.typed("-12.50", DataType.DECIMAL));
        assertEquals(decimal, ColumnBounds.typed(decimal, DataType.DECIMAL));
        assertEquals(new Decimal(BigInteger.valueOf(7), 0), ColumnBounds.typed(7L, DataType.DECIMAL));
        assertEquals(new Decimal(BigInteger.valueOf(15), 1), ColumnBounds.typed(1.5, DataType.DECIMAL));
        assertNull(ColumnBounds.typed(Double.NaN, DataType.DECIMAL));
        assertNull(ColumnBounds.typed("1e5", DataType.DECIMAL));
        final var at = Instant.parse("2024-01-02T03:04:05.123Z");
        assertEquals(at, ColumnBounds.typed("2024-01-02T03:04:05.123Z", DataType.TIMESTAMP));
        assertEquals(at.plusNanos(999_000), ColumnBounds.typed("2024-01-02T03:04:05.123Z", DataType.TIMESTAMP, 0,
                true));
        // Written in microseconds, the bound is exact.
        assertEquals(at.plusNanos(456_000), ColumnBounds.typed("2024-01-02T03:04:05.123456Z", DataType.TIMESTAMP, 0,
                true));
        assertEquals(at, ColumnBounds.typed(at, DataType.DATE));
    }

    @Test
    void testAnAstralBoundKeepsABMPValueInsideItsByteRange() {
        // U+E000 < U+F000 < U+10000 by UTF-8 bytes; in UTF-16 order the max reads as its lead surrogate, putting
        // U+F000 above it, and the unit would be pruned away.
        assertTrue(RowFilter.compare("s", FilterOp.EQ, "\uF000").keep(Map.of("s", strings("\uE000",
                "\uD800\uDC00"))));
        assertFalse(RowFilter.compare("s", FilterOp.EQ, "A").keep(Map.of("s", strings("\uE000", "\uD800\uDC00"))));
        assertTrue(RowFilter.compare("s", FilterOp.EQ, "m").keep(Map.of("s", strings("a", "z"))));
        assertFalse(RowFilter.compare("s", FilterOp.EQ, "Z").keep(Map.of("s", strings("a", "z"))));
    }

    @Test
    void testKeepJudgesEachOperatorAgainstTheBounds() {
        final var bounds = Map.of("x", range(10L, 20L, 0L, null));
        assertTrue(RowFilter.compare("x", FilterOp.LT, 11L).keep(bounds));
        assertFalse(RowFilter.compare("x", FilterOp.LT, 10L).keep(bounds));
        assertTrue(RowFilter.compare("x", FilterOp.LE, 10L).keep(bounds));
        assertFalse(RowFilter.compare("x", FilterOp.GT, 20L).keep(bounds));
        assertTrue(RowFilter.compare("x", FilterOp.GE, 20.0).keep(bounds));
        assertFalse(RowFilter.compare("x", FilterOp.EQ, 20.5).keep(bounds));
        assertTrue(RowFilter.compare("x", FilterOp.NE, 15L).keep(bounds));
        // Every value equals the literal and none is null: != matches nothing.
        assertFalse(RowFilter.compare("x", FilterOp.NE, 7L).keep(Map.of("x", range(7L, 7L, 0L, null))));
        // A float unit may hide NaN, which != matches.
        assertTrue(RowFilter.compare("x", FilterOp.NE, 7.0).keep(Map.of("x", range(7.0, 7.0, 0L, null))));
        assertFalse(RowFilter.compare("x", FilterOp.NE, 7.0).keep(Map.of("x", range(7.0, 7.0, 0L, 0L))));
    }

    @Test
    void testKeepCannotPruneWithoutUsableStatistics() {
        final var filter = RowFilter.compare("x", FilterOp.EQ, 99L);
        assertTrue(filter.keep(Map.of()));
        assertTrue(filter.keep(Map.of("x", new ColumnBounds(10L, 20L, 0L, null, 10, false))));
        assertTrue(filter.keep(Map.of("x", range(null, 20L, 0L, null))));
        assertTrue(filter.keep(Map.of("x", range("a", "b", 0L, null))));
        // A unit of only nulls matches no comparison.
        assertFalse(filter.keep(Map.of("x", range(null, null, 10L, null))));
    }

    @Test
    void testNullFiltersAndCompositesPrune() {
        final var none = Map.of("x", range(1L, 2L, 0L, null));
        final var all = Map.of("x", range(null, null, 10L, null));
        assertFalse(RowFilter.nulls("x", true).keep(none));
        assertTrue(RowFilter.nulls("x", false).keep(none));
        assertFalse(RowFilter.nulls("x", false).keep(all));
        final var low = RowFilter.compare("x", FilterOp.LT, 0L);
        final var high = RowFilter.compare("x", FilterOp.GT, 1L);
        assertFalse(RowFilter.and(List.of(low, high)).keep(none));
        assertTrue(RowFilter.or(List.of(low, high)).keep(none));
        assertEquals(Set.of("x", "y"), RowFilter.and(List.of(low, RowFilter.nulls("y", true))).columns());
    }

    @Test
    void testMatchesReadsTextInTheLiteralsType() {
        final var filter = RowFilter.compare("x", FilterOp.GT, 5L);
        assertTrue(filter.matches(row("x", 10L)));
        assertTrue(filter.matches(row("x", "10")));
        assertTrue(filter.matches(row("x", " 10 ")));
        assertTrue(filter.matches(row("x", "5.5")));
        assertTrue(filter.matches(row("x", "0x10")));
        assertFalse(filter.matches(row("x", "abc")));
        assertFalse(filter.matches(row("x", "6d")));
        assertFalse(filter.matches(row("x", null)));
        assertTrue(RowFilter.compare("b", FilterOp.EQ, true).matches(row("b", "TRUE")));
        assertFalse(RowFilter.compare("b", FilterOp.EQ, true).matches(row("b", "yes")));
        assertTrue(RowFilter.compare("s", FilterOp.LT, "b").matches(row("s", "a")));
        assertTrue(RowFilter.nulls("x", true).matches(row("x", null)));
        assertTrue(RowFilter.or(List.of(RowFilter.nulls("x", true), filter)).matches(row("x", 7L)));
    }

    @Test
    void testIntegersAndDoublesCompareExactly() {
        // 2^53 + 1 rounds to 2^53 as a double; the comparison compares them exactly.
        final var big = (1L << 53) + 1;
        assertTrue(RowFilter.compare("x", FilterOp.GT, (double) (1L << 53)).matches(row("x", big)));
        assertFalse(RowFilter.compare("x", FilterOp.EQ, (double) (1L << 53)).matches(row("x", big)));
        assertTrue(RowFilter.compare("x", FilterOp.LT, Double.NaN).matches(row("x", 1L)));
    }

    @Test
    void testDecodeReadsStatisticBytesByWidth() {
        assertEquals(-2L, ColumnBounds.decode(new byte[]{(byte) 0xfe, (byte) 0xff}, DataType.INT16));
        assertEquals(258L, ColumnBounds.decode(new byte[]{2, 1, 0, 0}, DataType.INT32));
        assertEquals(1L, ColumnBounds.decode(new byte[]{1, 0, 0, 0, 0, 0, 0, 0}, DataType.INT64));
        assertEquals(1.0, ColumnBounds.decode(new byte[]{0, 0, 0, 0, 0, 0, (byte) 240, 63}, DataType.FLOAT64));
        assertEquals(1.5, ColumnBounds.decode(new byte[]{0, 0, (byte) 0xc0, 0x3f}, DataType.FLOAT32));
        assertEquals("AB", ColumnBounds.decode(new byte[]{65, 66}, DataType.STRING));
        assertEquals(true, ColumnBounds.decode(new byte[]{1}, DataType.BOOLEAN));
        assertNull(ColumnBounds.decode(new byte[]{(byte) 0xc3}, DataType.STRING));
        assertNull(ColumnBounds.decode(new byte[]{1, 2, 3}, DataType.INT32));
        assertNull(ColumnBounds.decode(new byte[0], DataType.INT32));
        assertNull(ColumnBounds.decode(new byte[]{5}, DataType.DECIMAL));
    }
}

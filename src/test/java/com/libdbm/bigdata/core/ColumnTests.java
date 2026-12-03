package com.libdbm.bigdata.core;

import com.libdbm.bigdata.core.internal.Internals;
import com.libdbm.bigdata.core.internal.Stats;
import com.libdbm.bigdata.sql.internal.Kernels;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the column classes: the contract every column type shares, concat, casts, statistics, memory and order.
 */
class ColumnTests {

    // Pieces of 16 and 8 rows start on byte boundaries, so their bitmaps copy a byte at a time; the 5-row tail and
    // a piece after it do not.
    private static final int[] SIZES = {16, 8, 5, 11};
    private static final Instant DAY = Instant.parse("2024-01-01T00:00:00Z");

    private static ListColumn boxed(final List<Object> values, final boolean nullable) {
        return ListColumn.of("v", DataType.STRING, values, nullable).value();
    }

    private static List<Long> ints(final int from, final int count) {
        final var out = new ArrayList<Long>();
        for (var i = from; i < from + count; i++) {
            out.add(i % 3 == 0 ? null : (long) i);
        }
        return out;
    }

    private static StringColumn strings(final String... values) {
        return StringColumn.of("s", Arrays.asList(values)).value();
    }

    private static int runes(final String a, final String b) {
        final var x = a.codePoints().toArray();
        final var y = b.codePoints().toArray();
        for (var i = 0; i < x.length && i < y.length; i++) {
            if (x[i] != y[i]) {
                return x[i] - y[i];
            }
        }
        return x.length - y.length;
    }

    private static Result<IntegerColumn, ErrorDetails> int64(final Long... values) {
        return IntegerColumn.of("v", DataType.INT64, Arrays.asList(values), true);
    }

    /**
     * A column of each kind, its {@code boxed} one an INTERVAL column.
     */
    static List<Arguments> helpers() {
        return List.of(Arguments.of("ints", IntegerColumn.of("c", DataType.INT64, Arrays.asList(1L, null, 3L))
                .value()),
                Arguments.of("text", StringColumn.of("c", Arrays.asList("a", null, "c")).value()),
                Arguments.of("flags", BoolColumn.of("c", Arrays.asList(true, null, false)).value()),
                Arguments.of("dates", Column.of(Field.of("c", DataType.DATE), Arrays.asList(DAY, null, DAY)).value()),
                Arguments.of("boxed", Column.of(Field.of("c", DataType.INTERVAL), Arrays.asList(new Interval(0, 1, 0),
                        null, new Interval(0, 2, 0))).value()));
    }

    static List<Arguments> pieces() {
        return List.of(Arguments.of("ints", IntegerColumn.of("c", DataType.INT64, List.of(1L, 2L)).value()),
                Arguments.of("text", StringColumn.of("c", List.of("a", "b")).value()),
                Arguments.of("flags", BoolColumn.of("c", List.of(true, false)).value()),
                Arguments.of("dates", Column.of(Field.of("c", DataType.DATE), List.of(DAY, DAY)).value()));
    }

    @Test
    void testANullableBoxedColumnReportsTheNullsItHolds() {
        assertTrue(boxed(Arrays.asList("a", null, "c"), true).nulls());
        assertTrue(boxed(Arrays.asList(null, null), true).nulls());
        assertFalse(boxed(List.of("a", "b"), true).nulls());
        assertFalse(boxed(List.of(), true).nulls());
        assertFalse(boxed(List.of("a", "b"), false).nulls());
    }

    @Test
    void testANonNullableBoxedColumnRejectsANull() {
        final var result = ListColumn.of("v", DataType.STRING, Arrays.asList("a", null), false);
        assertEquals(Kind.INVALID, result.error().kind());
        assertEquals("Column \"v\" is non-nullable but contains a null value", result.error().message());
    }

    @Test
    void testAMostlyNullColumnCostsNoMoreThanItsData() {
        final var rows = 100000;
        final var column = boxed(Collections.nCopies(rows, null), true);
        assertTrue(column.nulls());
        assertEquals(rows * 8L, column.memory());
    }

    @Test
    void testTimestampMemoryCountsThePayload() {
        final var values = new ArrayList<Object>();
        for (var i = 0; i < 100; i++) {
            values.add(Instant.parse("2020-01-01T00:00:00Z").plus(i % 27, ChronoUnit.DAYS));
        }
        final var column = ListColumn.of("t", DataType.TIMESTAMP, values, false).value();
        assertTrue(column.memory() > 100 * 8);
    }

    @Test
    void testListStatsCapsTheDistinctCount() {
        final var values = new ArrayList<Object>();
        for (var i = 0; i < 70000; i++) {
            values.add((long) i);
        }
        final var stats = ListColumn.of("v", DataType.INT64, values, false).value().stats().orElseThrow();
        assertTrue(stats.distinct() <= 1 << 16);
        assertEquals(0L, stats.min());
        assertEquals(69999L, stats.max());
    }

    @Test
    void testListStatsVarianceIsStableForLargeMagnitudes() {
        final var column = ListColumn.of("v", DataType.FLOAT64,
                List.of(1000000000.0, 1000000001.0, 1000000002.0), false).value();
        // The population deviation of {0, 1, 2} is sqrt(2/3); a sum of squares would cancel here.
        assertEquals(0.8164965809, column.stats().orElseThrow().deviation(), 1e-6);
    }

    @Test
    void testDecimalColumnsHaveStatsOnlyAtAScale() {
        final var column = ListColumn.of("d", DataType.DECIMAL,
                Arrays.asList(BigInteger.valueOf(150), null, BigInteger.valueOf(-25)), true).value();
        assertTrue(column.stats().isEmpty());
        final var stats = column.stats(2).orElseThrow();
        assertEquals(-0.25, stats.min());
        assertEquals(1.5, stats.max());
        assertEquals(1, stats.nulls());
    }

    @Test
    void testNestedMemoryAccountingIncludesTheDeepPayload() {
        final var count = 4 * 1024 * 1024;
        final List<Object> inner = Collections.nCopies(count, 0L);
        final var column = ListColumn.of("x", DataType.LIST, List.of(inner), true).value();
        assertTrue(column.memory() >= count);
    }

    @Test
    void testAFatBinaryValueIsNotCountedAsEightBytes() {
        final var payload = new byte[4 * 1024 * 1024];
        final var column = ListColumn.of("blob", DataType.BINARY, List.of(payload), true).value();
        assertTrue(column.memory() >= payload.length);
    }

    @Test
    void testANestedListValueContributesMoreThanEightBytes() {
        final List<Object> inner = Collections.nCopies(1000, 1L);
        final var column = ListColumn.of("items", DataType.LIST, List.of(inner), true).value();
        assertTrue(column.memory() > 1000);
    }

    @Test
    void testMapOverANonNullableColumnRejectsANullResult() {
        final var column = IntegerColumn.of("n", DataType.INT64, List.of(1L), false).value();
        assertEquals(Kind.INVALID, column.map(value -> null, DataType.INT64).error().kind());
    }

    @Test
    void testConcatOfByteAlignedNumericPieces() {
        var from = 0;
        final var pieces = new ArrayList<Column>();
        for (final var size : SIZES) {
            pieces.add(IntegerColumn.of("c", DataType.INT64, ints(from, size)).value());
            from += size;
        }
        assertEquals(new ArrayList<Object>(ints(0, from)), Column.concat(pieces).value().values());
    }

    @Test
    void testConcatOfByteAlignedStringPieces() {
        var from = 0;
        final var pieces = new ArrayList<Column>();
        for (final var size : SIZES) {
            pieces.add(StringColumn.of("c", ints(from, size).stream().map(v -> v == null ? null : v.toString())
                    .toList()).value());
            from += size;
        }
        assertEquals(ints(0, from).stream().map(v -> v == null ? null : v.toString()).toList(),
                Column.concat(pieces).value().values());
    }

    @Test
    void testConcatOfByteAlignedBoolPieces() {
        var from = 0;
        final var pieces = new ArrayList<Column>();
        for (final var size : SIZES) {
            pieces.add(BoolColumn.of("c", ints(from, size).stream().map(v -> v == null ? null : v % 2 == 0).toList())
                    .value());
            from += size;
        }
        assertEquals(ints(0, from).stream().map(v -> v == null ? null : v % 2 == 0).toList(),
                Column.concat(pieces).value().values());
    }

    @Test
    void testConcatenatingBoolColumnsStaysABoolColumn() {
        final var joined = Column.concat(List.of(BoolColumn.of("b", Arrays.asList(true, null, false)).value(),
                BoolColumn.of("b", List.of(false, true), false).value())).value();
        assertInstanceOf(BoolColumn.class, joined);
        assertEquals(Arrays.asList(true, null, false, false, true), joined.values());
    }

    @Test
    void testConcatenatingStringColumnsStaysAStringColumn() {
        final var joined = Column.concat(List.of(strings("a", null), strings("\u00e9", "bc"))).value();
        assertInstanceOf(StringColumn.class, joined);
        assertEquals(Arrays.asList("a", null, "\u00e9", "bc"), joined.values());
        assertTrue(joined.nulls());
    }

    @Test
    void testConcatPromotesToTheWidestPiece() {
        final var joined = Column.concat(List.of(IntegerColumn.of("c", DataType.INT8, List.of(1L)).value(),
                IntegerColumn.of("c", DataType.INT64, List.of(1L << 40)).value())).value();
        assertEquals(DataType.INT64, joined.type());
        assertInstanceOf(IntegerColumn.class, joined);
        assertEquals(List.of(1L, 1L << 40), joined.values());
        final var narrow = Column.concat(List.of(IntegerColumn.of("c", DataType.INT8, List.of(1L)).value(),
                IntegerColumn.of("c", DataType.INT8, List.of(2L)).value())).value();
        assertEquals(DataType.INT8, narrow.type());
        final var floats = Column.concat(List.of(FloatColumn.of("c", DataType.FLOAT32, List.of(0.5)).value(),
                FloatColumn.of("c", DataType.FLOAT64, List.of(0.25)).value())).value();
        assertEquals(DataType.FLOAT64, floats.type());
        assertEquals(List.of(0.5, 0.25), floats.values());
    }

    @Test
    void testConcatWidensANullPieceToTheConcreteType() {
        final var empty = ListColumn.of("c", DataType.NULL, Arrays.asList(null, null)).value();
        final var joined = Column.concat(List.of(empty, strings("a").withName("c"))).value();
        assertEquals(DataType.STRING, joined.type());
        assertEquals(Arrays.asList(null, null, "a"), joined.values());
    }

    @Test
    void testConcatRejectsMismatchedNamesAndTypes() {
        final var names = Column.concat(List.of(strings("a"), strings("b").withName("t")));
        assertEquals(Kind.INVALID, names.error().kind());
        assertEquals("concat: column name mismatch (\"t\" vs \"s\")", names.error().message());
        final var types = Column.concat(List.of(strings("a"), IntegerColumn.of("s", DataType.INT64, List.of(1L))
                .value()));
        assertEquals(Kind.INVALID, types.error().kind());
        assertEquals("concat: incompatible column types (int64 vs string) for \"s\"", types.error().message());
    }

    @Test
    void testCastToTheSameTypeIsTheColumnItself() {
        final var column = int64(1L, 2L).value();
        assertSame(column, column.cast(DataType.INT64).value());
    }

    @Test
    void testCastWidensIntegersAndFloats() {
        final var wide = IntegerColumn.of("n", DataType.INT8, Arrays.asList(1L, null)).value().cast(DataType.INT64)
                .value();
        assertEquals(DataType.INT64, wide.type());
        assertEquals(Arrays.asList(1L, null), wide.values());
        final var floats = int64(3L, null).value().cast(DataType.FLOAT64).value();
        assertEquals(Arrays.asList(3.0, null), floats.values());
        final var doubled = FloatColumn.of("f", DataType.FLOAT32, List.of(0.5)).value().cast(DataType.FLOAT64).value();
        assertEquals(List.of(0.5), doubled.values());
    }

    @Test
    void testCastRejectsAnIntegerAFloatWouldRound() {
        final var result = int64((1L << 53) + 1).value().cast(DataType.FLOAT64);
        assertEquals(Kind.INVALID, result.error().kind());
        assertEquals("Column \"v\": 9007199254740993 cannot be represented exactly as float64 (it would become "
                + "9007199254740992). CAST the operands explicitly to choose how to handle the loss.",
                result.error().message());
        assertEquals(Kind.INVALID, int64((1L << 24) + 1).value().cast(DataType.FLOAT32).error().kind());
        assertTrue(int64(1L << 24).value().cast(DataType.FLOAT32).ok());
    }

    /**
     * A cast widens only: a narrowing is refused, even of values that fit.
     */
    @Test
    void testCastRefusesNarrowing() {
        final var narrowed = int64(1L).value().cast(DataType.INT8);
        assertEquals(Kind.INVALID, narrowed.error().kind());
        assertEquals("Cannot cast column \"v\" from int64 to int8: castTo widens only", narrowed.error().message());
        assertEquals(Kind.INVALID, FloatColumn.of("f", DataType.FLOAT64, List.of(1.0)).value().cast(DataType.FLOAT32)
                .error().kind());
    }

    @Test
    void testCastToWidensAndRefusesAnythingElse() {
        final var ints = IntegerColumn.of("x", DataType.INT32, Arrays.asList(1L, null, -3L)).value();
        assertEquals(Arrays.asList(1L, null, -3L), ints.cast(DataType.INT64).value().values());
        assertEquals(Arrays.asList(1.0, null, -3.0), ints.cast(DataType.FLOAT64).value().values());
        assertEquals(Arrays.asList(BigInteger.ONE, null, BigInteger.valueOf(-3)),
                ints.cast(DataType.DECIMAL).value().values());
        final var floats = FloatColumn.of("f", DataType.FLOAT64, List.of(2.7, -2.7)).value();
        assertEquals(Kind.INVALID, floats.cast(DataType.INT32).error().kind());
        final var wide = IntegerColumn.of("w", DataType.INT64, List.of(300L)).value();
        assertEquals(Kind.INVALID, wide.cast(DataType.INT8).error().kind());
        final var decimals = ListColumn.of("d", DataType.DECIMAL, List.of(BigInteger.valueOf(15))).value();
        assertEquals(Kind.INVALID, decimals.cast(DataType.FLOAT64).error().kind());
    }

    @Test
    void testCastToGivesTheTypedClasses() {
        final var ints = IntegerColumn.of("c", DataType.INT32, Arrays.asList(1L, null, 3L)).value();
        assertInstanceOf(IntegerColumn.class, ints.cast(DataType.INT64).value());
        assertInstanceOf(FloatColumn.class, ints.cast(DataType.FLOAT64).value());
        assertInstanceOf(PrimitiveColumn.class, ints.cast(DataType.DECIMAL).value());
    }

    @Test
    void testCastOfANullColumnTakesAnyType() {
        final var empty = ListColumn.of("x", DataType.NULL, Arrays.asList(null, null)).value();
        final var strings = empty.cast(DataType.STRING).value();
        assertInstanceOf(StringColumn.class, strings);
        assertEquals(Arrays.asList(null, null), strings.values());
        assertInstanceOf(IntegerColumn.class, empty.cast(DataType.INT32).value());
        assertInstanceOf(PrimitiveColumn.class, empty.cast(DataType.TIMESTAMP).value());
        assertInstanceOf(ListColumn.class, empty.cast(DataType.INTERVAL).value());
    }

    @Test
    void testCastIntegerToDecimalIsScaleZero() {
        final var decimal = int64(5L, null).value().cast(DataType.DECIMAL).value();
        assertEquals(DataType.DECIMAL, decimal.type());
        assertEquals(Arrays.asList(BigInteger.valueOf(5), null), decimal.values());
    }

    @Test
    void testCastRejectsUnsupportedConversions() {
        assertEquals("Cannot cast column \"s\" from string to int64: castTo widens only",
                strings("1").cast(DataType.INT64).error().message());
        assertEquals(Kind.INVALID, FloatColumn.of("f", DataType.FLOAT64, List.of(1.5)).value().cast(DataType.DECIMAL)
                .error().kind());
    }

    @Test
    void testRescaleWidensDecimalValues() {
        final var column = ListColumn.of("d", DataType.DECIMAL, Arrays.asList(BigInteger.valueOf(15), null)).value();
        assertEquals(Arrays.asList(BigInteger.valueOf(1500), null), column.rescale(1, 3).values());
        assertSame(column, column.rescale(2, 2));
        assertThrows(IllegalArgumentException.class, () -> column.rescale(3, 1));
        assertThrows(IllegalArgumentException.class, () -> int64(1L).value().rescale(0, 1));
    }

    @Test
    void testBoolColumnCostsAtMostTwoBitsAValue() {
        final var values = new ArrayList<Boolean>();
        for (var i = 0; i < 10000; i++) {
            values.add(i % 3 == 0 ? null : i % 2 == 0);
        }
        final var column = BoolColumn.of("b", values).value();
        assertTrue(column.memory() * 8.0 / column.size() <= 2);
        assertEquals(Boolean.FALSE, column.value(1));
        assertTrue(column.toBoolean(2));
    }

    @Test
    void testBoolGatherReadsANegativeIndexAsNull() {
        final var column = BoolColumn.of("b", Arrays.asList(true, null, false)).value();
        assertEquals(Arrays.asList(false, null, true, null), column.gather(new int[]{2, -1, 0, 1}).values());
    }

    @Test
    void testAnEightCharacterASCIIValueCostsUnder14Bytes() {
        final var values = new ArrayList<String>();
        for (var i = 0; i < 10000; i++) {
            values.add("v" + (i + 1000000));
        }
        final var column = StringColumn.of("s", values).value();
        assertTrue((double) column.memory() / column.size() < 14);
    }

    @Test
    void testStringColumnHasNoNumericStatistics() {
        assertTrue(strings("a", "b").stats().isEmpty());
    }

    /**
     * A lone surrogate is refused, never stored as U+FFFD.
     */
    @Test
    void testALoneSurrogateIsRefusedWhereItWasStoredAsUFFFD() {
        final var high = StringColumn.of("s", List.of("fine", "a\ud800b"));
        assertEquals(Kind.INVALID, high.error().kind());
        assertEquals("Column \"s\" value at index 1 holds an unpaired UTF-16 surrogate, which UTF-8 cannot represent",
                high.error().message());
        assertEquals(Kind.INVALID, StringColumn.of("s", List.of("c\udc00")).error().kind());
        assertEquals(Kind.INVALID, ListColumn.of("s", DataType.STRING, List.of("x\ud83d")).error().kind());
        // A pair is one code point and survives.
        assertEquals(List.of("\ud83d\ude00"), strings("\ud83d\ude00").values());
        assertEquals(Kind.INVALID, Table.rows("t", List.of(Map.of("s", "x\ud800"))).error().kind());
    }

    @Test
    void testComparesInCodePointOrder() {
        // U+E000..U+FFFF sorts after a surrogate pair in UTF-16 but before it in code point (UTF-8 byte) order, which
        // the comparison follows.
        final var values = List.of("", "a", "ab", "b", "Z", "\u00e9", "\u65e5", "\ue000", "\ufffd", "\uD800\uDC00",
                "\uD83D\uDE00", "\uD83D\uDE00a");
        final var column = StringColumn.of("s", values).value();
        for (var i = 0; i < values.size(); i++) {
            for (var j = 0; j < values.size(); j++) {
                final var expected = Integer.signum(Stats.compare(values.get(i), values.get(j)));
                final var reason = values.get(i) + " vs " + values.get(j);
                assertEquals(expected, Integer.signum(column.compare(i, column, j)), reason);
                assertEquals(expected,
                        Integer.signum(column.compare(i, values.get(j).getBytes(StandardCharsets.UTF_8))),
                        reason + " as bytes");
            }
        }
    }

    @Test
    void testCompareCodePointsAndStringVectorAgreeWithTheRunes() {
        final var words = List.of("", "a", "ab", "Z", "\uff71", "\ue000", "\uffff", "\uD834\uDD1E", "\uD834\uDD1F",
                "\uD83D\uDE00", "\uDBFF\uDFFF", "a\uD834\uDD1E", "a\uff71", "\u00e9");
        final var column = StringColumn.of("k", words).value();
        for (var i = 0; i < words.size(); i++) {
            for (var j = 0; j < words.size(); j++) {
                final var a = words.get(i);
                final var b = words.get(j);
                final var expected = Integer.signum(runes(a, b));
                final var reason = a + " " + b;
                assertEquals(expected, Integer.signum(Stats.compare(a, b)), reason);
                assertEquals(expected, Integer.signum(column.compare(i, column, j)), reason);
                assertEquals(expected, Integer.signum(Kernels.compare(a, b)), reason);
            }
        }
    }

    // code point order: prefixes, U+E000 to U+FFFF against surrogate pairs, two pairs that differ only in
    // the low surrogate, and plain ASCII.

    @Test
    void testEncodeGivesEqualValuesOneCodeNullIncluded() {
        final var access = Internals.access();
        final var encoded = access.codes(strings("b", null, "a", "b", null, "", "a", ""));
        assertArrayEquals(new int[]{0, 1, 2, 0, 1, 3, 2, 3}, encoded.codes());
        assertArrayEquals(new int[]{0, 1, 2, 5}, encoded.firsts());
        final var values = new ArrayList<String>();
        for (var i = 0; i < 5000; i++) {
            values.add("v" + i % 1234);
        }
        final var wide = access.codes(StringColumn.of("s", values).value());
        assertEquals(1234, wide.firsts().length);
        for (var i = 0; i < 5000; i++) {
            assertEquals(i % 1234, wide.codes()[i]);
        }
    }

    @Test
    void testInternedSharesOneStringPerDistinctValue() {
        final var values = strings("x", "y", "x", null).interned();
        assertEquals(Arrays.asList("x", "y", "x", null), values);
        assertSame(values.getFirst(), values.get(2));
    }

    @Test
    void testStringGatherReadsANegativeIndexAsNull() {
        final var column = strings("a", null, "c");
        assertEquals(Arrays.asList("c", null, "a", null, "c"), column.gather(new int[]{2, -1, 0, 1, 2}).values());
        final var required = StringColumn.of("s", List.of("a", "b"), false).value();
        assertFalse(required.gather(new int[]{1, 0}).nullable());
        assertEquals(Arrays.asList("b", null), required.gather(new int[]{1, -1}).values());
    }

    @Test
    void testStringAdoptRejectsOffsetsThatRunPastTheBytes() {
        final var access = Internals.access();
        assertThrows(IllegalArgumentException.class,
                () -> access.strings("s", new int[]{0, 2, 5}, new byte[4], null));
        assertThrows(IllegalArgumentException.class,
                () -> access.strings("s", new int[]{0, 3, 2}, new byte[4], null));
    }

    @Test
    void testBoolAdoptRejectsBitmapsOfTheWrongSize() {
        assertThrows(IllegalArgumentException.class,
                () -> Internals.access().booleans("b", 9, new byte[1], null));
    }

    @Test
    void testNullableNumericColumnReportsActualNulls() {
        assertTrue(int64(1L, null).value().nulls());
        assertFalse(int64(1L, 2L).value().nulls());
        assertFalse(IntegerColumn.of("v", DataType.INT64, List.of(1L, 2L), false).value().nulls());
    }

    @Test
    void testInt32RejectsAnOutOfRangeValue() {
        final var result = IntegerColumn.of("n", DataType.INT32, List.of(1L << 40), false);
        assertEquals(Kind.INVALID, result.error().kind());
        assertEquals("Column \"n\": value 1099511627776 at index 0 is outside the [-2147483648, 2147483647] range "
                + "of its integer type", result.error().message());
    }

    @Test
    void testInt8Rejects300() {
        assertEquals(Kind.INVALID, IntegerColumn.of("n", DataType.INT8, List.of(300L), false).error().kind());
    }

    @Test
    void testInt16Rejects40000() {
        assertEquals(Kind.INVALID, IntegerColumn.of("n", DataType.INT16, List.of(40000L), false).error().kind());
    }

    @Test
    void testInRangeValuesStillBuild() {
        final var column = IntegerColumn.of("n", DataType.INT32, List.of(-2147483648L, 0L, 2147483647L), false);
        assertEquals(List.of(-2147483648L, 0L, 2147483647L), column.value().values());
    }

    @Test
    void testEachWidthReadsBackAsLong() {
        for (final var type : List.of(DataType.INT8, DataType.INT16, DataType.INT32, DataType.INT64)) {
            final var column = IntegerColumn.of("n", type, List.of(-5L, 100L), false).value();
            assertEquals(type, column.type());
            assertEquals(-5L, column.toLong(0));
            assertEquals(100L, column.toLong(1));
            assertEquals(2L * type.size(), column.memory());
        }
    }

    @Test
    void testFloat32StoresSinglePrecision() {
        final var column = FloatColumn.of("f", DataType.FLOAT32, List.of(0.1), false).value();
        assertEquals(0.1f, column.toDouble(0));
        assertEquals(4L, column.memory());
    }

    @Test
    void testNonIntegerTypeIsAPrecondition() {
        assertThrows(IllegalArgumentException.class, () -> IntegerColumn.of("n", DataType.FLOAT64, List.of(1L), true));
        assertThrows(IllegalArgumentException.class, () -> FloatColumn.of("f", DataType.INT64, List.of(1.0), true));
    }

    @Test
    void testAdoptRejectsABufferThatMismatchesTheType() {
        assertThrows(IllegalArgumentException.class,
                () -> IntegerColumn.adopt("v", DataType.INT8, new long[1], null));
        assertThrows(IllegalArgumentException.class,
                () -> FloatColumn.adopt("v", DataType.FLOAT32, new double[1], null));
    }

    @Test
    void testAdoptRejectsAWrongLengthNullBitmap() {
        assertThrows(IllegalArgumentException.class,
                () -> IntegerColumn.adopt("v", DataType.INT64, new long[2], new byte[5]));
    }

    @Test
    void testInternalAccessAdoptsAndExposesBuffers() {
        final var access = Internals.access();
        final var data = new long[]{4L, 5L};
        final var bitmap = new byte[]{2};
        final var integers = access.integers("v", DataType.INT64, data, bitmap);
        assertSame(data, access.buffer(integers));
        assertSame(bitmap, access.bitmap(integers));
        assertEquals(Arrays.asList(4L, null), integers.values());
        final var floats = access.floats("f", DataType.FLOAT32, new float[]{1.5f}, null);
        assertEquals(1.5, floats.toDouble(0));
        assertNull(access.bitmap(floats));
    }

    @Test
    void testInternalPackageIsNotExported() {
        final var module = Column.class.getModule();
        assertTrue(module.isNamed(), "the library runs as a named module");
        assertTrue(module.isExported("com.libdbm.bigdata.core"));
        assertFalse(module.isExported("com.libdbm.bigdata.core.internal"));
    }

    @Test
    void testNumericStats() {
        final var stats = int64(1L, null, 3L, 3L).value().stats().orElseThrow();
        assertEquals(1L, stats.min());
        assertEquals(3L, stats.max());
        assertEquals(7.0 / 3.0, stats.mean(), 1e-12);
        assertEquals(1, stats.nulls());
        assertEquals(2, stats.distinct());
        assertEquals(Math.sqrt(8.0 / 9.0), stats.deviation(), 1e-12);
        assertTrue(int64(null, null).value().stats().isEmpty());
        assertTrue(int64().value().stats().isEmpty());
    }

    @ParameterizedTest(name = "{0} carries hasNulls through rename and slice")
    @MethodSource("helpers")
    void testCarriesHasNullsThroughRenameAndSlice(final String label, final Column column) {
        final var renamed = column.withName("d");
        assertEquals("d", renamed.name());
        assertTrue(renamed.nulls());
        assertEquals(column.values(), renamed.values());
        assertEquals(column.getClass(), renamed.getClass());
        assertFalse(column.slice(0, 1).nulls());
        assertTrue(column.slice(1, 3).nulls());
        assertEquals(List.of(column.values().get(2)), column.slice(2).values());
    }

    @Test
    void testAColumnWithNoNULLKeepsNoneThroughRenameAndSlice() {
        final var ints = IntegerColumn.of("c", DataType.INT64, List.of(1L, 2L, 3L)).value();
        assertTrue(ints.nullable());
        assertFalse(ints.withName("d").nulls());
        assertFalse(ints.slice(1).nulls());
    }

    /**
     * A concat stays typed when the odd pieces are all NULL, in its values, type and nulls. The joined column is
     * boxed, a {@link ListColumn} of the piece's type.
     */
    @ParameterizedTest(name = "concat stays typed when the odd pieces are all NULL: {0}")
    @MethodSource("pieces")
    void testConcatStaysTypedWhenTheOddPiecesAreAllNULL(final String label, final Column piece) {
        final var nulls = ListColumn.of("c", DataType.NULL, Arrays.asList(null, null)).value();
        final var empty = ListColumn.of("c", piece.type(), List.of()).value();
        final var joined = Column.concat(List.of(piece, nulls, empty, piece)).value();
        assertEquals(piece.type(), joined.type());
        assertTrue(joined.nulls());
        final var expected = new ArrayList<Object>(piece.values());
        expected.add(null);
        expected.add(null);
        expected.addAll(piece.values());
        assertEquals(expected, joined.values());
        assertFalse(Column.concat(List.of(piece, piece)).value().nulls());
    }

    /**
     * A negative decimal scale is refused.
     */
    @Test
    void testANegativeDecimalScaleIsRefused() {
        assertThrows(IllegalArgumentException.class, () -> new Decimal(BigInteger.valueOf(15), -1));
        assertEquals("150", new Decimal(BigInteger.valueOf(150), 0).toString());
    }

    /**
     * The behaviour every column type shares. Each nested class supplies a
     * factory and sample values holding nulls at indices 2 and 5.
     */
    abstract static class Contract {

        abstract Result<? extends Column, ErrorDetails> make(List<Object> values, boolean nullable);

        abstract List<Object> sample();

        Column column(final List<Object> values) {
            return make(values, true).value();
        }

        List<Object> present() {
            return sample().stream().filter(Objects::nonNull).toList();
        }

        @Test
        void testReadsBackWhatItWasBuiltFrom() {
            final var values = sample();
            final var column = column(values);
            assertEquals(values.size(), column.size());
            assertEquals(values, column.values());
            for (var i = 0; i < values.size(); i++) {
                assertEquals(values.get(i), column.value(i), "index " + i);
                assertEquals(values.get(i) == null, column.isNull(i), "index " + i);
            }
            assertTrue(column.nulls());
            assertEquals(present(), column(present()).values());
        }

        @Test
        void testNonNullableColumnHasNoNullsAndRejectsOne() {
            final var column = make(present(), false).value();
            assertFalse(column.nullable());
            assertFalse(column.nulls());
            assertEquals(Kind.INVALID, make(sample(), false).error().kind());
        }

        @Test
        void testIndexingOutOfRangeThrows() {
            final var column = column(sample());
            assertThrows(IndexOutOfBoundsException.class, () -> column.value(-1));
            assertThrows(IndexOutOfBoundsException.class, () -> column.value(sample().size()));
        }

        @Test
        void testSlice() {
            final var values = sample();
            final var column = column(values);
            assertEquals(values.subList(2, 5), column.slice(2, 5).values());
            assertEquals(values.subList(3, values.size()), column.slice(3).values());
            assertEquals(0, column.slice(4, 4).size());
            assertEquals("c", column.slice(1, 3).name());
            assertThrows(IndexOutOfBoundsException.class, () -> column.slice(5, 3));
            assertThrows(IndexOutOfBoundsException.class, () -> column.slice(0, values.size() + 1));
        }

        @Test
        void testFilter() {
            final var values = sample();
            final var column = column(values);
            assertEquals(Arrays.asList(values.get(6), values.getFirst(), values.get(2), values.getFirst()),
                    column.filter(new int[]{6, 0, 2, 0}).values());
            assertEquals(0, column.filter(new int[0]).size());
            assertThrows(IndexOutOfBoundsException.class, () -> column.filter(new int[]{values.size()}));
        }

        @Test
        void testConcatOfItsSlicesIsTheWholeColumn() {
            final var values = sample();
            final var column = column(values);
            final var joined = Column.concat(List.of(column.slice(0, 3), column.slice(3, 3), column.slice(3))).value();
            assertEquals(values, joined.values());
            assertEquals(column.type(), joined.type());
        }

        @Test
        void testValuesCannotBeModified() {
            final var column = column(sample());
            assertThrows(UnsupportedOperationException.class, () -> column.values().set(0, null));
        }

        @Test
        void testWithName() {
            final var renamed = column(sample()).withName("d");
            assertEquals("d", renamed.name());
            assertEquals(sample(), renamed.values());
        }

        @Test
        void testMap() {
            final var values = sample();
            final var mapped = column(values).map(value -> value == null, DataType.BOOLEAN).value();
            assertEquals(DataType.BOOLEAN, mapped.type());
            assertEquals(values.stream().map(value -> (Object) (value == null)).toList(), mapped.values());
        }

        @Test
        void testMemoryGrowsWithTheData() {
            final var values = sample();
            final var doubled = new ArrayList<>(values);
            doubled.addAll(values);
            assertTrue(column(values).memory() > 0);
            assertTrue(column(doubled).memory() > column(values).memory());
        }
    }

    @Nested
    class IntegerContractTests extends Contract {

        @Override
        @SuppressWarnings("unchecked")
        Result<? extends Column, ErrorDetails> make(final List<Object> values, final boolean nullable) {
            return IntegerColumn.of("c", DataType.INT64, (List<Long>) (List<?>) values, nullable);
        }

        @Override
        List<Object> sample() {
            return Arrays.asList(1L, -2L, null, 0L, 1L << 40, null, 7L);
        }
    }

    @Nested
    class FloatContractTests extends Contract {

        @Override
        @SuppressWarnings("unchecked")
        Result<? extends Column, ErrorDetails> make(final List<Object> values, final boolean nullable) {
            return FloatColumn.of("c", DataType.FLOAT64, (List<Double>) (List<?>) values, nullable);
        }

        @Override
        List<Object> sample() {
            return Arrays.asList(1.5, -2.25, null, 0.0, 1e300, null, 7.0);
        }
    }

    @Nested
    class StringContractTests extends Contract {

        @Override
        @SuppressWarnings("unchecked")
        Result<? extends Column, ErrorDetails> make(final List<Object> values, final boolean nullable) {
            return StringColumn.of("c", (List<String>) (List<?>) values, nullable);
        }

        @Override
        List<Object> sample() {
            return Arrays.asList("a", "h\u00e9llo", null, "", "\u65e5\u672c", null, "\uD83D\uDE00x");
        }
    }

    @Nested
    class BoolContractTests extends Contract {

        @Override
        @SuppressWarnings("unchecked")
        Result<? extends Column, ErrorDetails> make(final List<Object> values, final boolean nullable) {
            return BoolColumn.of("c", (List<Boolean>) (List<?>) values, nullable);
        }

        @Override
        List<Object> sample() {
            return Arrays.asList(true, false, null, true, false, null, true);
        }
    }

    @Nested
    class ListContractTests extends Contract {

        @Override
        Result<? extends Column, ErrorDetails> make(final List<Object> values, final boolean nullable) {
            return ListColumn.of("c", DataType.STRING, values, nullable);
        }

        @Override
        List<Object> sample() {
            return Arrays.asList("a", "bb", null, "", "ccc", null, "d");
        }
    }
}

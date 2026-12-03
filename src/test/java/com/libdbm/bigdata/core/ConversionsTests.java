package com.libdbm.bigdata.core;

import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link Conversions}, against expected values captured from a reference implementation's conversions.
 */
class ConversionsTests {

    private static void parts(final double value, final String unscaled, final int scale) {
        final var parts = Conversions.parts(value);
        assertEquals(new BigInteger(unscaled), parts.unscaled(), "unscaled of " + value);
        assertEquals(scale, parts.scale(), "scale of " + value);
    }

    private static void parsed(final String text, final String expected) {
        final var result = Conversions.parse(text);
        if (expected == null) {
            assertTrue(result.isEmpty(), text);
        } else {
            assertEquals(Instant.parse(expected), result.orElseThrow(), text);
        }
    }

    @Test
    void testPartsGiveTheShortestForm() {
        parts(0.0, "0", 1);
        parts(1.0, "10", 1);
        parts(100.0, "1000", 1);
        parts(0.5, "5", 1);
        parts(1.25, "125", 2);
        parts(12345678.0, "123456780", 1);
        parts(1e-7, "1", 7);
        parts(1.5e-7, "15", 8);
        parts(1e21, "1000000000000000000000", 0);
        parts(1.5e21, "1500000000000000000000", 0);
        parts(123.456, "123456", 3);
        parts(-0.99, "-99", 2);
        parts(1e20, "1000000000000000000000", 1);
        parts(0.000001, "1", 6);
        // Java's Double.toString writes two digits here (4.9E-324, 9.9E-324); the parts are the shortest form.
        parts(5e-324, "5", 324);
        parts(1e-323, "1", 323);
        parts(1.5e-323, "15", 324);
    }

    @Test
    void testParseReadsEveryForm() {
        parsed("2024-01-15", "2024-01-15T00:00:00Z");
        parsed("2024-01-15 10:30:00", "2024-01-15T10:30:00Z");
        parsed("2024-01-15T10:30:00Z", "2024-01-15T10:30:00Z");
        parsed("2024-01-15T10:30:00.123456789+02:00", "2024-01-15T08:30:00.123456Z");
        parsed("20240115T103000", "2024-01-15T10:30:00Z");
        parsed("2024-01-15T10:30", "2024-01-15T10:30:00Z");
        parsed("2024-02-30", null);
        parsed("2024-13-01", null);
        parsed("2024-01-15T24:00:00", null);
        parsed("abc", null);
    }

    @Test
    void testFormatAndUnscaledRoundTrip() {
        assertEquals("123.45", Conversions.format(BigInteger.valueOf(12345), 2));
        assertEquals("-0.99", Conversions.format(BigInteger.valueOf(-99), 2));
        assertEquals("42", Conversions.format(BigInteger.valueOf(42), 0));
        assertEquals(BigInteger.valueOf(12345), Conversions.unscaled("123.45", 2).value());
        assertEquals(BigInteger.valueOf(-9900), Conversions.unscaled("-0.99", 4).value());
        assertEquals(Kind.CORRUPT, Conversions.unscaled("1.234", 2).error().kind());
        assertEquals(Kind.CORRUPT, Conversions.unscaled("0x10", 0).error().kind());
    }

    @Test
    void testRescale() {
        assertEquals(BigInteger.valueOf(1500), Conversions.rescale(BigInteger.valueOf(15), 1, 3).value());
        assertEquals(BigInteger.valueOf(15), Conversions.rescale(BigInteger.valueOf(1500), 3, 1).value());
        assertFalse(Conversions.rescale(BigInteger.valueOf(1501), 3, 1).ok());
    }

    @Test
    void testBytesRoundTrip() {
        for (final var value : List.of(0L, 1L, -1L, 127L, -128L, 32767L, -32768L)) {
            final var big = BigInteger.valueOf(value);
            for (final var little : List.of(true, false)) {
                final var bytes = Conversions.bytes(big, 2, little).value();
                assertEquals(2, bytes.length);
                assertEquals(big, Conversions.integer(bytes, little), value + " " + little);
            }
        }
        assertEquals(Kind.INVALID, Conversions.bytes(BigInteger.valueOf(32768), 2, false).error().kind());
        assertArrayEquals(new byte[]{(byte) 0xff, (byte) 0xfe},
                Conversions.bytes(BigInteger.valueOf(-2), 2, false).value());
    }

    @Test
    void testTemporalRoundTrip() {
        final var instant = Instant.parse("2024-01-15T10:30:00.123456Z");
        assertEquals(instant, Conversions.timestamp(Conversions.micros(instant)));
        assertEquals(Instant.parse("1969-12-31T23:59:59.999999Z"), Conversions.timestamp(-1));
        assertEquals(19737, Conversions.days(instant));
        assertEquals(Instant.parse("2024-01-15T00:00:00Z"), Conversions.day(instant));
        assertEquals(-1, Conversions.days(Instant.parse("1969-12-31T12:00:00Z")));
    }

    @Test
    void testDecimalValueEquality() {
        final var a = new Decimal(BigInteger.valueOf(15), 1);
        final var b = new Decimal(BigInteger.valueOf(150), 2);
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
        assertEquals("1.50", b.toString());
        assertEquals(new Decimal(BigInteger.valueOf(15), 1), b.normalized());
        assertEquals(new Decimal(BigInteger.valueOf(15), 1), Decimal.of(1.5));
    }

    @Test
    void testInferPromotesMixedIntegersAndFloatsToDecimal() {
        final List<Map<String, Object>> records = List.of(Map.of("x", 1L), Map.of("x", 0.05));
        final var schema = Schema.infer(records);
        final var field = schema.field("x").orElseThrow();
        assertEquals(DataType.DECIMAL, field.type());
        assertEquals(2, field.scale());
        assertEquals(3, field.precision());
    }

    @Test
    void testInferGivesNoDecimalForANonFiniteFloat() {
        assertTrue(Conversions.infer(List.of(1.5f, Float.NaN)).isEmpty());
        assertTrue(Conversions.infer(List.of(Float.POSITIVE_INFINITY)).isEmpty());
        assertTrue(Conversions.infer(List.of(Double.NaN)).isEmpty());
    }

    @Test
    void testSchemaRejectsDuplicatesAndAmbiguity() {
        final var x = Field.of("x", DataType.INT64);
        assertEquals(Kind.INVALID, Schema.of(List.of(x, x)).error().kind());
        final var joined = new Schema(List.of(x.withQualifier("a"), x.withQualifier("b")));
        assertEquals(Kind.INVALID, joined.resolve("x").error().kind());
        assertEquals(1, joined.resolve("x", "b", true).value());
        assertEquals(-1, joined.resolve("x", "c", true).value());
    }

    @Test
    void testDecimalParametersAreBounded() {
        assertEquals(new Conversions.Meta(10, 2), Conversions.meta("decimal(10,2)").value());
        for (final var type : List.of("decimal(10,2000000000)", "decimal(5,6)", "decimal(39,2)", "decimal(0,0)",
                "decimal(10,99999999999)")) {
            assertEquals(Kind.CORRUPT, Conversions.meta(type).error().kind(), type);
        }
        assertEquals(new Conversions.Meta(76, 10), Conversions.checked(76, 10).value());
        assertEquals(Kind.CORRUPT, Conversions.checked(77, 0).error().kind());
        assertEquals(Kind.CORRUPT, Conversions.checked(10, -1).error().kind());
        assertEquals(new Conversions.Meta(38, 0), Conversions.meta("string").value());
    }

    @Test
    void testDecimalTextMustBePlainDigits() {
        assertEquals(BigInteger.valueOf(-125), Conversions.unscaled("-1.25", 2).value());
        assertEquals(BigInteger.valueOf(30), Conversions.unscaled("+3", 1).value());
        for (final var text : List.of("0x10", "--5", "1e3", "1_000", "1.2.3", "")) {
            assertEquals(Kind.CORRUPT, Conversions.unscaled(text, 2).error().kind(), text);
        }
    }

    @Test
    void testStatisticsOfAnUnexpectedWidthGiveNoBounds() {
        for (final var width : List.of(3, 5, 6, 7, 9)) {
            assertNull(ColumnBounds.decode(new byte[width], DataType.INT64), "int64 width " + width);
        }
        for (final var width : List.of(1, 2, 3, 5, 9)) {
            assertNull(ColumnBounds.decode(new byte[width], DataType.FLOAT64), "float64 width " + width);
        }
        // A truncated bound decoded with replacement characters could rank above real values.
        assertNull(ColumnBounds.decode(new byte[]{0x61, (byte) 0xe2, (byte) 0x82}, DataType.STRING));
        assertEquals("ab", ColumnBounds.decode(new byte[]{0x61, 0x62}, DataType.STRING));
    }

    @Test
    void testOutOfRangeFieldsAreRejectedNotRolledOver() {
        for (final var text : List.of("2024-13-45", "2024-02-30", "2023-02-29", "2024-00-10", "2024-01-00",
                "2024-01-01 24:00:00", "2024-01-01 10:60:00", "2024-01-01 10:00:60", "2024-01-01T25:00:00Z")) {
            assertTrue(Conversions.parse(text).isEmpty(), text);
        }
        assertEquals(Instant.parse("2024-02-29T00:00:00Z"), Conversions.parse("2024-02-29").orElseThrow());
        assertEquals(Instant.parse("2024-12-31T23:59:59.500Z"), Conversions.parse("2024-12-31 23:59:59.5")
                .orElseThrow());
        assertEquals(Instant.parse("2024-01-02T01:30:00Z"), Conversions.parse("2024-01-01T23:30:00-02:00")
                .orElseThrow());
    }

    @Test
    void testNanosecondTimestampsTruncateToMicroseconds() {
        assertEquals(1500000000123456L, Conversions.micros(Conversions.nanos(1500000000123456789L)));
    }

    @Test
    void testIntegralAndFloatingReadNumberSyntax() {
        assertEquals(Optional.of(5L), Conversions.integral(" 5 "));
        assertEquals(Optional.of(-16L), Conversions.integral("-0x10"));
        assertEquals(Optional.empty(), Conversions.integral("1.5"));
        assertEquals(Optional.empty(), Conversions.integral("99999999999999999999"));
        assertEquals(Optional.of(1.5), Conversions.floating("1.5"));
        assertEquals(Optional.of(Double.NEGATIVE_INFINITY), Conversions.floating("-Infinity"));
        assertEquals(Optional.empty(), Conversions.floating("1d"));
        assertEquals(Optional.empty(), Conversions.floating("0x1p3"));
    }

    @Test
    void testTemporalInfersDatesAndTimestampsAndLeavesTheRestText() {
        assertEquals(Optional.of(DataType.DATE), Conversions.temporal(List.of("2024-01-02", "1999-12-31")));
        assertEquals(Optional.of(DataType.TIMESTAMP), Conversions.temporal(List.of("2024-01-02 03:04:05",
                "2024-01-02T03:04:05.123456789Z", "2024-01-02T03:04:05+02", "2024-01-02T03:04:05-0130")));
        for (final var values : List.of(List.of("2024-01-02", "2024-01-02 03:04:05"), List.of("2024-02-30"),
                List.of("2024-01-02 24:00:00"), List.of("20240102"), List.of("2024-01-02 03:04"), List.<String>of())) {
            assertEquals(Optional.empty(), Conversions.temporal(values), values.toString());
        }
    }
}

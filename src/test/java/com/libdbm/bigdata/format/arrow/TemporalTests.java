package com.libdbm.bigdata.format.arrow;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.arrow.internal.Declared;
import com.libdbm.bigdata.format.arrow.internal.Encoder;
import com.libdbm.bigdata.format.arrow.internal.Encoder.Encoded;
import com.libdbm.bigdata.format.arrow.internal.Messages.Node;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

import static com.libdbm.bigdata.format.arrow.DecoderTests.declared;
import static com.libdbm.bigdata.format.arrow.DecoderTests.decode;
import static com.libdbm.bigdata.format.arrow.DecoderTests.little;
import static com.libdbm.bigdata.format.arrow.DecoderTests.slices;
import static com.libdbm.bigdata.format.arrow.DecoderTests.trip;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Temporal and decimal columns through {@link Encoder} and the decoder: DATE in days or milliseconds (a date with no
 * unit read by its width, a date64 read as its day), TIME in its four units, TIMESTAMP in every unit, dates and
 * timestamps within the representable range of 10^8 days either side of 1970, and DECIMAL in 128 or 256 bits.
 */
class TemporalTests {

    private static Column column(final DataType type, final Object... values) {
        return ok(ListColumn.of("a", type, Arrays.asList(values), true));
    }

    // A crafted field of an Arrow code, width and unit.
    private static Declared crafted(final Field field, final int code, final int width, final int unit) {
        return new Declared(field, code, width, unit, false, List.of());
    }

    // One row's value from a buffer of raw values at the body's start.
    private static Result<Column, ErrorDetails> read(final Declared declared, final int size, final long... raw) {
        return decode(declared, new Node(raw.length, 0), slices(0, 0, 0, (long) raw.length * size),
                little(size, raw));
    }

    private static Result<Encoded, ErrorDetails> encode(final Column column, final Field field) {
        return Malformed.capture(() -> Encoder.column(column, field));
    }

    @Nested
    class Dates {

        @Test
        void testDatesRoundTripAsDays() {
            final var dates = column(DataType.DATE, Instant.parse("2024-02-29T00:00:00Z"), null,
                    Instant.parse("1969-12-31T00:00:00Z"), Instant.parse("0001-01-01T00:00:00Z"));
            final var field = Field.of("a", DataType.DATE, true);
            final var back = trip(dates, field);
            assertEquals(DataType.DATE, back.type());
            assertEquals(dates.values(), back.values());
            // date32: 4 bytes per value, in days since the epoch.
            assertArrayEquals(little(4, 19782, 0, -1, -719162), Encoder.column(dates, field).buffers().get(1));
        }

        @Test
        void testADateIsWrittenAsItsDay() {
            final var back = trip(column(DataType.DATE, Instant.parse("2024-03-01T23:59:59Z")),
                    Field.of("a", DataType.DATE, true));
            assertEquals(Instant.parse("2024-03-01T00:00:00Z"), back.value(0));
        }

        @Test
        void testADate64WithATimeOfDayReadsAsItsDay() {
            // The time of day is dropped.
            final var field = Field.of("a", DataType.DATE, true);
            final var back = ok(read(crafted(field, Declared.DATE, 0, Declared.MILLISECOND), 8, 86_400_000L + 1_500,
                    -1L));
            assertEquals(List.of(Instant.parse("1970-01-02T00:00:00Z"), Instant.parse("1969-12-31T00:00:00Z")),
                    back.values());
        }

        @Test
        void testADatePastWhatADateTimeHoldsIsCorruptNamingIt() throws URISyntaxException {
            // The fixture holds a date64 of 2^62 milliseconds.
            final var location = Location.file(Path.of(Objects.requireNonNull(TemporalTests.class
                    .getResource("date_range.arrow")).toURI()).toString());
            failsWith(new ArrowReader(ArrowOptions.defaults()).read(new LocalStorage(), location,
                    ScanOptions.defaults()), Kind.CORRUPT, "Arrow column d");
        }

        @Test
        void testADateIsReadWithinTheSupportedRange() {
            // 10^8 days either side of 1970 read, one more is CORRUPT; a date64 past 8.64 * 10^15 milliseconds is
            // CORRUPT, naming its instant in microseconds.
            final var field = Field.of("d", DataType.DATE, true);
            final var days = crafted(field, Declared.DATE, 0, Declared.DAY);
            assertEquals(List.of(Conversions.date(100_000_000), Conversions.date(-100_000_000)),
                    ok(read(days, 4, 100_000_000, -100_000_000)).values());
            failsWith(read(days, 4, -100_000_001), Kind.CORRUPT,
                    "Arrow column d: date -100000001 days from 1970-01-01 is outside the representable range");
            final var millis = crafted(field, Declared.DATE, 0, Declared.MILLISECOND);
            assertEquals(List.of(Conversions.date(100_000_000), Conversions.date(-100_000_000)),
                    ok(read(millis, 8, 8_640_000_000_000_000L, -8_640_000_000_000_000L)).values());
            for (final var raw : new long[]{8_640_000_000_000_001L, Long.MIN_VALUE}) {
                failsWith(read(millis, 8, raw), Kind.CORRUPT, "Arrow column d: timestamp 8640000000000000001 "
                        + "microseconds from 1970-01-01 is outside the representable range");
            }
        }

        @Test
        void testADateWithoutAUnitIsReadByItsWidth() {
            final var field = Field.of("a", DataType.DATE, true);
            final var bare = crafted(field, Declared.DATE, 0, -1);
            assertEquals(List.of(Instant.parse("1970-01-03T00:00:00Z")), ok(read(bare, 4, 2)).values());
            // Milliseconds read as their day, so the 2,000 milliseconds past midnight are dropped.
            assertEquals(List.of(Instant.parse("1970-01-03T00:00:00Z")), ok(read(bare, 8, 2 * 86_400_000L + 2_000))
                    .values());
        }
    }

    @Nested
    class Times {

        @Test
        void testTimesRoundTripAsMicroseconds() {
            final var times = column(DataType.TIME, Duration.ZERO, null, Duration.ofNanos(86_399_999_999_000L));
            final var field = Field.of("a", DataType.TIME, true);
            assertEquals(times.values(), trip(times, field).values());
            // time64[us]: 8 bytes per value.
            assertArrayEquals(little(8, 0, 0, 86_399_999_999L), Encoder.column(times, field).buffers().get(1));
        }

        @Test
        void testEachTimeUnitReads() {
            final var field = Field.of("a", DataType.TIME, true);
            assertEquals(List.of(Duration.ofSeconds(3_723)),
                    ok(read(crafted(field, Declared.TIME, 32, Declared.SECOND), 4, 3_723)).values());
            assertEquals(List.of(Duration.ofMillis(3_723_004)),
                    ok(read(crafted(field, Declared.TIME, 32, Declared.MILLISECOND), 4, 3_723_004)).values());
            assertEquals(List.of(Duration.ofNanos(3_723_004_005_000L)),
                    ok(read(crafted(field, Declared.TIME, 64, Declared.MICROSECOND), 8, 3_723_004_005L)).values());
            // Nanoseconds truncate to microseconds.
            assertEquals(List.of(Duration.ofNanos(3_723_004_005_000L)),
                    ok(read(crafted(field, Declared.TIME, 64, Declared.NANOSECOND), 8, 3_723_004_005_999L))
                            .values());
        }

        @Test
        void testATimeOutsideADayIsCorrupt() {
            final var field = Field.of("a", DataType.TIME, true);
            failsWith(read(crafted(field, Declared.TIME, 32, Declared.SECOND), 4, 86_400), Kind.CORRUPT,
                    "Arrow time value 86400 is outside a day");
            failsWith(read(crafted(field, Declared.TIME, 64, Declared.MICROSECOND), 8, -1), Kind.CORRUPT,
                    "Arrow time value -1 is outside a day");
            // Under a microsecond before midnight, which would divide to 0.
            failsWith(read(crafted(field, Declared.TIME, 64, Declared.NANOSECOND), 8, -999), Kind.CORRUPT,
                    "Arrow time value -999 is outside a day");
        }

        @Test
        void testATimeBufferTooShortIsCorrupt() {
            final var field = Field.of("a", DataType.TIME, true);
            failsWith(decode(crafted(field, Declared.TIME, 64, Declared.MICROSECOND), new Node(2, 0),
                    slices(0, 0, 0, 15), new byte[16]), Kind.CORRUPT, "declares 2 64-bit values");
        }
    }

    @Nested
    class Timestamps {

        @Test
        void testTimestampsRoundTripAsMicroseconds() {
            final var stamps = column(DataType.TIMESTAMP, Instant.parse("2024-02-29T12:34:56.789012Z"), null,
                    Instant.parse("1969-12-31T23:59:59.999999Z"));
            final var field = Field.of("a", DataType.TIMESTAMP, true);
            assertEquals(stamps.values(), trip(stamps, field).values());
            assertArrayEquals(little(8, 1_709_210_096_789_012L, 0, -1),
                    Encoder.column(stamps, field).buffers().get(1));
        }

        @Test
        void testEachTimestampUnitReads() {
            final var field = Field.of("a", DataType.TIMESTAMP, true);
            final var at = Instant.parse("2024-02-29T12:34:56Z");
            assertEquals(List.of(at), ok(read(crafted(field, Declared.TIMESTAMP, 0, Declared.SECOND), 8,
                    at.getEpochSecond())).values());
            assertEquals(List.of(at.plusMillis(7)), ok(read(crafted(field, Declared.TIMESTAMP, 0,
                    Declared.MILLISECOND), 8, at.toEpochMilli() + 7)).values());
            assertEquals(List.of(at.plusNanos(7_000)), ok(read(crafted(field, Declared.TIMESTAMP, 0,
                    Declared.MICROSECOND), 8, at.getEpochSecond() * 1_000_000 + 7)).values());
        }

        @Test
        void testANanosecondTimestampTruncatesToMicroseconds() {
            // At the decoder level, timestamp[ns] truncates toward zero.
            final var field = Field.of("a", DataType.TIMESTAMP, true);
            assertEquals(List.of(Instant.parse("1970-01-01T00:00:01.000001Z"), Instant.parse("1970-01-01T00:00:00Z"),
                    Instant.parse("1969-12-31T23:59:59.999999Z")),
                    ok(read(crafted(field, Declared.TIMESTAMP, 0,
                            Declared.NANOSECOND), 8, 1_000_001_999L, -999L, -1_999L)).values());
        }

        @Test
        void testAZoneIsDroppedOnRead() {
            // The parsed field of a timestamp written here reads as microseconds; a zone, when declared, is dropped
            // by the schema parse, so the value is the UTC instant.
            final var declared = declared(Field.of("a", DataType.TIMESTAMP, true));
            assertEquals(Declared.MICROSECOND, declared.unit());
            assertEquals(List.of(Instant.parse("1970-01-01T00:00:00.000005Z")), ok(read(declared, 8, 5)).values());
        }

        @Test
        void testASecondsTimestampAtTheLimitReads() {
            // The limit is 8.64 * 10^12 seconds either side of 1970; past the range of a 64-bit count of
            // microseconds, the message names the column and the seconds.
            final var field = Field.of("t", DataType.TIMESTAMP, true);
            final var seconds = crafted(field, Declared.TIMESTAMP, 0, Declared.SECOND);
            ok(read(seconds, 8, 8_640_000_000_000L));
            ok(read(seconds, 8, -8_640_000_000_000L));
            failsWith(read(seconds, 8, 8_640_000_000_001L), Kind.CORRUPT, "Arrow column t: timestamp "
                    + "8640000000001000000 microseconds from 1970-01-01 is outside the representable range");
            failsWith(read(seconds, 8, -9_223_372_036_855L), Kind.CORRUPT,
                    "Arrow column t: Arrow timestamp of -9223372036855 seconds is out of range");
        }

        @Test
        void testATimestampPastWhatADateTimeHoldsIsCorruptNamingIt() {
            // 8.64 * 10^18 microseconds reads; one more is CORRUPT.
            final var field = Field.of("t", DataType.TIMESTAMP, true);
            final var micros = crafted(field, Declared.TIMESTAMP, 0, Declared.MICROSECOND);
            ok(read(micros, 8, 8_640_000_000_000_000_000L));
            failsWith(read(micros, 8, -8_640_000_000_000_000_001L), Kind.CORRUPT, "Arrow column t: timestamp "
                    + "-8640000000000000001 microseconds from 1970-01-01 is outside the representable range");
            final var millis = crafted(field, Declared.TIMESTAMP, 0, Declared.MILLISECOND);
            ok(read(millis, 8, -8_640_000_000_000_000L));
            failsWith(read(millis, 8, -8_640_000_000_000_001L), Kind.CORRUPT, "Arrow column t: timestamp "
                    + "8640000000000000001 microseconds from 1970-01-01 is outside the representable range");
            final var nanos = crafted(field, Declared.TIMESTAMP, 0, Declared.NANOSECOND);
            ok(read(nanos, 8, Long.MIN_VALUE));
        }
    }

    @Nested
    class Decimals {

        @Test
        void testDecimalsRoundTripIn128Bits() {
            final var high = BigInteger.TEN.pow(38).subtract(BigInteger.ONE);
            final var decimals = column(DataType.DECIMAL, BigInteger.valueOf(12_345), null, BigInteger.valueOf(-1),
                    high, high.negate());
            final var field = Field.decimal("a", 38, 4);
            assertEquals(decimals.values(), trip(decimals, field).values());
            final var parsed = declared(field);
            assertEquals(128, parsed.width());
            assertEquals(38, parsed.field().precision());
            assertEquals(4, parsed.field().scale());
            final var data = Encoder.column(decimals, field).buffers().get(1);
            assertEquals(5 * 16, data.length);
            // Little-endian two's complement: -1 is sixteen 0xFF bytes.
            assertArrayEquals(little(8, -1, -1), Arrays.copyOfRange(data, 32, 48));
        }

        @Test
        void testADecimalAbovePrecision38RoundTripsIn256Bits() {
            // In 256 bits: 128 bits cannot hold a precision above 38.
            final var high = BigInteger.TEN.pow(76).subtract(BigInteger.ONE);
            final var decimals = column(DataType.DECIMAL, high, null, high.negate(), BigInteger.TWO);
            final var field = Field.decimal("a", 76, 2);
            assertEquals(decimals.values(), trip(decimals, field).values());
            final var parsed = declared(field);
            assertEquals(256, parsed.width());
            assertEquals(76, parsed.field().precision());
            assertEquals(2, parsed.field().scale());
            assertEquals(4 * 32, Encoder.column(decimals, field).buffers().get(1).length);
        }

        @Test
        void testADecimalWithoutPrecisionIsWrittenIn128Bits() {
            final var decimals = column(DataType.DECIMAL, BigInteger.valueOf(7));
            final var field = Field.of("a", DataType.DECIMAL, true);
            assertEquals(16, Encoder.column(decimals, field).buffers().get(1).length);
            assertEquals(decimals.values(), trip(decimals, field).values());
        }

        @Test
        void testADecimalValueTooWideForItsBytesIsInvalid() {
            final var wide = BigInteger.ONE.shiftLeft(127);
            failsWith(encode(column(DataType.DECIMAL, wide), Field.decimal("price", 38, 0)), Kind.INVALID,
                    "Arrow column \"price\": Value " + wide + " does not fit in a 16-byte two's-complement integer");
            ok(encode(column(DataType.DECIMAL, wide.subtract(BigInteger.ONE)), Field.decimal("price", 38, 0)));
            ok(encode(column(DataType.DECIMAL, wide.negate()), Field.decimal("price", 38, 0)));
        }

        @Test
        void testA256BitDecimalReads() {
            final var field = Field.decimal("a", 50, 0);
            final var raw = new byte[64];
            Arrays.fill(raw, 32, 64, (byte) 0xFF);
            raw[0] = 5;
            final var back = ok(decode(crafted(field, Declared.DECIMAL, 256, -1), new Node(2, 0),
                    slices(0, 0, 0, 64), raw));
            assertEquals(List.of(BigInteger.valueOf(5), BigInteger.valueOf(-1)), back.values());
        }

        @Test
        void test32And64BitDecimalsRead() {
            final var field = Field.decimal("a", 9, 2);
            assertEquals(List.of(BigInteger.valueOf(12_345), BigInteger.valueOf(-1)),
                    ok(read(crafted(field, Declared.DECIMAL, 32, -1), 4, 12_345, -1)).values());
            assertEquals(List.of(BigInteger.valueOf(1L << 40), BigInteger.valueOf(-7)),
                    ok(read(crafted(field, Declared.DECIMAL, 64, -1), 8, 1L << 40, -7)).values());
        }
    }

    @Nested
    class CorruptHandling {

        @Test
        void testADecimalBufferShorterThanDeclaredThrowsFormatException() {
            // Four 128-bit values need 64 bytes; the buffer declares 32.
            failsWith(decode(crafted(Field.of("d", DataType.DECIMAL, true), Declared.DECIMAL, 128, -1),
                    new Node(4, 0), slices(0, 0, 0, 32), new byte[64]), Kind.CORRUPT);
        }
    }

    @Nested
    class CraftedBuffersFailAsCorrupt {

        private final byte[] body = new byte[256];

        private void corrupt(final Declared declared, final int rows, final long... pairs) {
            failsWith(decode(declared, new Node(rows, 0), slices(pairs), body), Kind.CORRUPT);
        }

        @Test
        void testInt16BooleanDateAndTimestampBuffersTooShort() {
            corrupt(declared(Field.of("a", DataType.INT16, true)), 16, 0, 0, 0, 2);
            corrupt(declared(Field.of("a", DataType.BOOLEAN, true)), 64, 0, 0, 0, 1);
            // A field with no date unit, so the width decides: 4 bytes over 8 rows is not 8 per row.
            corrupt(crafted(Field.of("a", DataType.DATE, true), Declared.DATE, 0, -1), 8, 0, 0, 0, 4);
            corrupt(declared(Field.of("a", DataType.TIMESTAMP, true)), 8, 0, 0, 0, 8);
        }

        @Test
        void testASecondsTimestampThatOverflowsMicroseconds() {
            final var raw = little(8, 1L << 62);
            System.arraycopy(raw, 0, body, 0, 8);
            corrupt(crafted(Field.of("t", DataType.TIMESTAMP, true), Declared.TIMESTAMP, 0, Declared.SECOND), 1, 0,
                    0, 0, 8);
        }
    }

    @Nested
    class Values {

        @Test
        void testAValueOfAnotherClassIsInvalid() {
            failsWith(encode(column(DataType.DATE, "2024-01-01"), Field.of("a", DataType.DATE, true)), Kind.INVALID,
                    "Arrow column \"a\": a date value must be of class Instant, not String");
        }

        @Test
        void testADateOutsideA32BitDayCountIsInvalid() {
            failsWith(encode(column(DataType.DATE, Instant.MAX), Field.of("a", DataType.DATE, true)), Kind.INVALID,
                    "Arrow column \"a\": the date " + Instant.MAX + " is outside a 32-bit day count");
        }

        @Test
        void testATimestampOutsideA64BitMicrosecondCountIsInvalid() {
            failsWith(encode(column(DataType.TIMESTAMP, Instant.MIN), Field.of("a", DataType.TIMESTAMP, true)),
                    Kind.INVALID, "Arrow column \"a\": the timestamp " + Instant.MIN
                            + " is outside a 64-bit microsecond count");
        }
    }
}

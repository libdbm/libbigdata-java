package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.format.iceberg.internal.Murmur;
import com.libdbm.bigdata.format.iceberg.internal.Transform;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link Transform} and {@link Murmur} at the transform level: each transform's parsing and values over each source
 * type. The tests through the writer are in {@code PartitionTests}.
 */
class TransformTests {

    private static Transform parse(final String text) {
        return Transform.parse(text).orElseThrow();
    }

    private static Instant at(final String text) {
        return Instant.parse(text);
    }

    @Test
    void testBucketMasksTheHashToAPositiveNumberModuloN() {
        final var bucket = parse("bucket[16]");
        assertEquals((long) ((2017239379 & 0x7fffffff) % 16), bucket.apply(34L, DataType.INT32));
        assertEquals((long) ((-2047944441 & 0x7fffffff) % 16),
                bucket.apply(at("2017-11-16T22:31:08Z"), DataType.TIMESTAMP));
        assertNull(bucket.apply(null, DataType.INT32));
        assertEquals(Optional.of(DataType.INT32), bucket.result(DataType.STRING));
        assertEquals(Optional.empty(), bucket.result(DataType.FLOAT64));
        assertEquals(Optional.empty(), bucket.result(DataType.BOOLEAN));
    }

    @Test
    void testTruncateRoundsDownAndKeepsAPrefix() {
        final var truncate = parse("truncate[10]");
        assertEquals(0L, truncate.apply(1L, DataType.INT32));
        assertEquals(-10L, truncate.apply(-1L, DataType.INT32));
        assertEquals(10L, truncate.apply(10L, DataType.INT64));
        // decimal 10.65 at scale 2 truncated by 50 (in unscaled units) is 10.50.
        assertEquals(BigInteger.valueOf(1050), parse("truncate[50]").apply(BigInteger.valueOf(1065),
                DataType.DECIMAL));
        assertEquals("ice", parse("truncate[3]").apply("iceberg", DataType.STRING));
        assertEquals("𝄞𝄞", parse("truncate[2]").apply("𝄞𝄞𝄞",
                DataType.STRING));
        assertArrayEquals(new byte[]{1, 2}, (byte[]) parse("truncate[2]").apply(new byte[]{1, 2, 3},
                DataType.BINARY));
        assertEquals(Optional.empty(), truncate.result(DataType.DATE));
    }

    @Test
    void testYearMonthDayAndHourCountFrom1970() {
        final var at = at("2017-11-16T22:31:08Z");
        final var before = at("1969-12-31T23:59:59Z");
        assertEquals(47L, parse("year").apply(at, DataType.TIMESTAMP));
        assertEquals(574L, parse("month").apply(at, DataType.TIMESTAMP));
        assertEquals(at("2017-11-16T00:00:00Z"), parse("day").apply(at, DataType.TIMESTAMP));
        assertEquals(419686L, parse("hour").apply(at, DataType.TIMESTAMP));
        assertEquals(-1L, parse("year").apply(before, DataType.TIMESTAMP));
        assertEquals(-1L, parse("month").apply(before, DataType.TIMESTAMP));
        assertEquals(at("1969-12-31T00:00:00Z"), parse("day").apply(before, DataType.TIMESTAMP));
        assertEquals(-1L, parse("hour").apply(before, DataType.TIMESTAMP));
        assertEquals(574L, parse("month").apply(at("2017-11-16T00:00:00Z"), DataType.DATE));
        assertEquals(Optional.of(DataType.DATE), parse("day").result(DataType.TIMESTAMP));
        assertEquals(Optional.empty(), parse("hour").result(DataType.DATE));
    }

    @Test
    void testIdentityAndVoidAndNames() {
        assertEquals("x", parse("identity").apply("x", DataType.STRING));
        assertNull(parse("void").apply("x", DataType.STRING));
        for (final var name : List.of("identity", "bucket[16]", "truncate[4]", "year", "month", "day", "hour",
                "void")) {
            assertEquals(name, parse(name).name());
        }
        for (final var name : List.of("bucket[0]", "bucket", "zorder", "truncate[x]")) {
            assertTrue(Transform.parse(name).isEmpty(), name);
        }
    }

    @Test
    void testNegativeValuesHashAsTheirLongForm() {
        assertEquals(-2117612851, Transform.hash(-34L, DataType.INT32));
        assertEquals(1366273829, Transform.hash(Long.MIN_VALUE, DataType.INT64));
        assertEquals(667775751, Transform.hash(BigInteger.valueOf(-1420), DataType.DECIMAL));
        // The minimal two's complement keeps a sign byte: 0 is one zero byte, 128 is 00 80.
        assertEquals(1364076727, Transform.hash(BigInteger.ZERO, DataType.DECIMAL));
        assertEquals(1544076949, Transform.hash(BigInteger.valueOf(128), DataType.DECIMAL));
        assertEquals(1669671676, Transform.hash(Duration.ZERO, DataType.TIME));
        assertEquals(0, Transform.hash("", DataType.STRING));
        assertEquals(-1567508024, Transform.hash(new byte[]{1, 2, 3, 4, 5}, DataType.BINARY));
        final var bucket = parse("bucket[7]");
        assertEquals(5L, bucket.apply(-34L, DataType.INT64));
        assertEquals(6L, bucket.apply(BigInteger.valueOf(-1420), DataType.DECIMAL));
    }

    @Test
    void testDatesAndTimestampsBefore1970() {
        // A date hashes its epoch day, a timestamp its microseconds: both -1 here.
        assertEquals(1651860712, Transform.hash(at("1969-12-31T00:00:00Z"), DataType.DATE));
        assertEquals(1651860712, Transform.hash(at("1969-12-31T23:59:59.999999Z"), DataType.TIMESTAMP));
        assertEquals(5L, parse("bucket[7]").apply(at("1969-12-31T00:00:00Z"), DataType.DATE));
        final var old = at("1900-03-01T05:30:00Z");
        assertEquals(-70L, parse("year").apply(old, DataType.TIMESTAMP));
        assertEquals(-838L, parse("month").apply(old, DataType.TIMESTAMP));
        assertEquals(at("1900-03-01T00:00:00Z"), parse("day").apply(old, DataType.TIMESTAMP));
        assertEquals(-612187L, parse("hour").apply(old, DataType.TIMESTAMP));
        assertEquals(-1L, parse("year").apply(at("1969-01-01T00:00:00Z"), DataType.DATE));
        assertEquals(-1L, parse("month").apply(at("1969-12-01T00:00:00Z"), DataType.DATE));
        assertEquals(at("1969-12-31T00:00:00Z"), parse("day").apply(at("1969-12-31T00:00:00Z"), DataType.DATE));
        assertEquals(-1L, parse("hour").apply(at("1969-12-31T23:59:59.999999Z"), DataType.TIMESTAMP));
    }

    @Test
    void testTruncateRoundsNegativesDownAndCountsCodePoints() {
        final var truncate = parse("truncate[10]");
        assertEquals(-20L, truncate.apply(-11L, DataType.INT64));
        assertEquals(-10L, truncate.apply(-10L, DataType.INT64));
        assertEquals(BigInteger.valueOf(-1100), parse("truncate[50]").apply(BigInteger.valueOf(-1065),
                DataType.DECIMAL));
        assertEquals("a𝄞", parse("truncate[2]").apply("a𝄞b", DataType.STRING));
        assertEquals("ab", parse("truncate[5]").apply("ab", DataType.STRING));
        assertArrayEquals(new byte[]{1}, (byte[]) parse("truncate[5]").apply(new byte[]{1}, DataType.BINARY));
        for (final var name : List.of("identity", "bucket[2]", "truncate[2]", "year", "month", "day", "hour")) {
            assertNull(parse(name).apply(null, DataType.STRING), name);
        }
    }

    @Test
    void testAValueNotOfItsSourceTypeIsAProgrammingError() {
        assertThrows(IllegalArgumentException.class, () -> parse("truncate[2]").apply(1.5, DataType.FLOAT64));
        assertThrows(IllegalArgumentException.class, () -> Transform.hash(true, DataType.BOOLEAN));
        assertThrows(IllegalArgumentException.class, () -> Transform.hash("x", DataType.INT64));
        assertThrows(IllegalArgumentException.class, () -> parse("year").apply(5L, DataType.DATE));
    }

    @Test
    void testTheResultOfEachTransformForEverySourceType() {
        // The result for each source type, in DataType's order; "-" is none.
        final var expected = List.of(
                "identity boolean int8 int16 int32 int64 float32 float64 string binary date timestamp time decimal"
                        + " - - - null",
                "bucket[2] - int32 int32 int32 int32 - - int32 int32 int32 int32 int32 int32 - - - -",
                "truncate[2] - int8 int16 int32 int64 - - string binary - - - decimal - - - -",
                "year - - - - - - - - - int32 int32 - - - - - -",
                "month - - - - - - - - - int32 int32 - - - - - -",
                "day - - - - - - - - - date date - - - - - -",
                "hour - - - - - - - - - - int32 - - - - - -",
                "void boolean int8 int16 int32 int64 float32 float64 string binary date timestamp time decimal list"
                        + " map struct null");
        final var order = List.of(DataType.BOOLEAN, DataType.INT8, DataType.INT16, DataType.INT32, DataType.INT64,
                DataType.FLOAT32, DataType.FLOAT64, DataType.STRING, DataType.BINARY, DataType.DATE,
                DataType.TIMESTAMP, DataType.TIME, DataType.DECIMAL, DataType.LIST, DataType.MAP, DataType.STRUCT,
                DataType.NULL);
        for (final var line : expected) {
            final var name = line.substring(0, line.indexOf(' '));
            final var transform = parse(name);
            final var actual = new StringBuilder(name);
            for (final var type : order) {
                actual.append(' ').append(transform.result(type).map(DataType::label).orElse("-"));
            }
            assertEquals(line, actual.toString());
        }
    }

    @Test
    void testASizeTooLargeForAnIntIsNoTransform() {
        assertTrue(Transform.parse("bucket[99999999999]").isEmpty());
        assertEquals(new Transform.Truncate(4), parse("truncate[4]"));
        assertEquals(new Transform.Bucket(16), parse("bucket[016]"));
    }

    @Nested
    class TheBucketHashMatchesTheIcebergSpecVectors {

        static Stream<Arguments> vectors() {
            return Stream.of(
                    Arguments.of("int 34", 34L, DataType.INT32, 2017239379),
                    Arguments.of("long 34", 34L, DataType.INT64, 2017239379),
                    // decimal(9,2) 14.20, unscaled 1420.
                    Arguments.of("decimal 14.20", BigInteger.valueOf(1420), DataType.DECIMAL, -500754589),
                    Arguments.of("date 2017-11-16", at("2017-11-16T00:00:00Z"), DataType.DATE, -653330422),
                    Arguments.of("time 22:31:08", Duration.ofHours(22).plusMinutes(31).plusSeconds(8), DataType.TIME,
                            -662762989),
                    Arguments.of("timestamp 2017-11-16T22:31:08", at("2017-11-16T22:31:08Z"), DataType.TIMESTAMP,
                            -2047944441),
                    Arguments.of("string iceberg", "iceberg", DataType.STRING, 1210000089),
                    Arguments.of("binary 00 01 02 03", new byte[]{0, 1, 2, 3}, DataType.BINARY, -188683207));
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource("vectors")
        void testLabel(final String label, final Object value, final DataType type, final int expected) {
            assertEquals(expected, Transform.hash(value, type), label);
        }

        @Test
        void testUuidF79c3e09677c4bbdA4793f349cb785e7AsIts16Bytes() {
            final var bytes = HexFormat.of().parseHex("f79c3e09677c4bbda4793f349cb785e7");
            assertEquals(1488055340, Murmur.hash(bytes));
        }

        @Test
        void testAStringHashesItsUTF8Bytes() {
            assertEquals(Murmur.hash("ü".getBytes(StandardCharsets.UTF_8)), Transform.hash("ü", DataType.STRING));
        }
    }
}

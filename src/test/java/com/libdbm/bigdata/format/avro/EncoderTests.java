package com.libdbm.bigdata.format.avro;

import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.avro.internal.Cursor;
import com.libdbm.bigdata.format.avro.internal.Decoder;
import com.libdbm.bigdata.format.avro.internal.Definition;
import com.libdbm.bigdata.format.avro.internal.Encoder;
import com.libdbm.bigdata.format.avro.internal.Parser;
import com.libdbm.bigdata.format.avro.internal.Sink;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * The encoder: each type and logical type encoded and decoded back, the widenings and the invalid values. Expected
 * bytes are the reference bytes.
 */
class EncoderTests {

    private static final Instant WHEN = Instant.parse("2024-01-01T12:30:00Z");
    private static final String DECIMAL = "{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":10,"
            + "\"scale\":2}";
    private static final String FIXED = "{\"type\":\"fixed\",\"name\":\"f\",\"size\":4,\"logicalType\":\"decimal\","
            + "\"precision\":9,\"scale\":2}";
    private static final String LINKED = "{\"type\":\"record\",\"name\":\"Node\",\"fields\":["
            + "{\"name\":\"next\",\"type\":[\"null\",\"Node\"]}]}";

    private static Definition parse(final String json) {
        return ok(Parser.parse(json));
    }

    private static byte[] encode(final String schema, final Object value) {
        return ok(Malformed.capture(() -> {
            final var sink = new Sink();
            new Encoder(parse(schema)).encode(sink, value);
            return sink.bytes();
        }));
    }

    private static Object decode(final String schema, final byte[] data) {
        return ok(Malformed.capture(() -> new Decoder(parse(schema)).decode(new Cursor(data))));
    }

    // Encode, check the expected bytes, and decode back.
    private static Object back(final String schema, final Object value, final String hex) {
        final var data = encode(schema, value);
        assertEquals(hex, HexFormat.ofDelimiter(" ").formatHex(data));
        return decode(schema, data);
    }

    private static Object back(final String schema, final Object value) {
        return decode(schema, encode(schema, value));
    }

    private static void invalid(final String schema, final Object value, final String message) {
        failsWith(Malformed.capture(() -> {
            new Encoder(parse(schema)).encode(new Sink(), value);
            return null;
        }), Kind.INVALID, message);
    }

    private static String logical(final String physical, final String logical) {
        return "{\"type\":\"" + physical + "\",\"logicalType\":\"" + logical + "\"}";
    }

    private static String record(final String type) {
        return "{\"type\":\"record\",\"name\":\"r\",\"fields\":[{\"name\":\"x\",\"type\":" + type + "}]}";
    }

    private static String nullable(final String type) {
        return record("[\"null\"," + type + "]");
    }

    private static Map<String, Object> x(final Object value) {
        final var out = new HashMap<String, Object>();
        out.put("x", value);
        return out;
    }

    @Nested
    class LogicalTypeEncoding {

        @Test
        void testANullableTimestampMicrosRoundTrips() {
            assertEquals(x(WHEN), back(nullable(logical("long", "timestamp-micros")), x(WHEN),
                    "02 80 88 b5 a5 b1 f8 86 06"));
        }

        @Test
        void testANullableTimestampMillisRoundTrips() {
            assertEquals(x(WHEN), back(nullable(logical("long", "timestamp-millis")), x(WHEN), "02 80 e5 84 d0 98 63"));
        }

        @Test
        void testANullableDateRoundTrips() {
            final var day = Instant.parse("2021-01-01T00:00:00Z");
            assertEquals(x(day), back(nullable(logical("int", "date")), x(day), "02 88 a3 02"));
        }

        @Test
        void testANullableBytesBackedDecimalRoundTrips() {
            // An unscaled integer reads back as a Decimal with the schema's scale.
            assertEquals(x(new Decimal(BigInteger.valueOf(12345), 2)),
                    back(nullable(DECIMAL), x(BigInteger.valueOf(12345)), "02 04 30 39"));
        }

        @Test
        void testANullableLogicalValueIsStillWritableAsNull() {
            assertEquals(x(null), back(nullable(logical("int", "date")), x(null), "00"));
        }

        @Test
        void testANonNullableLogicalValueRoundTrips() {
            final var day = Instant.parse("2021-06-15T00:00:00Z");
            assertEquals(x(day), back(record(logical("int", "date")), x(day), "d2 a5 02"));
        }

        @Test
        void testAValueMatchingNoUnionBranchThrows() {
            invalid(nullable("\"int\""), x(3.5), "No branch of union [null, int] accepts Double (3.5)");
        }

        @Test
        void testAPlainUnionStillSelectsByPhysicalType() {
            final var schema = record("[\"null\",\"int\",\"string\"]");
            assertEquals(x(7), back(schema, x(7), "02 0e"));
            assertEquals(x("x"), back(schema, x("x"), "04 02 78"));
            assertEquals(x(null), back(schema, x(null), "00"));
        }
    }

    @Nested
    class Types {

        @Test
        void testEachPrimitiveRoundTrips() {
            assertNull(back("\"null\"", null, ""));
            assertEquals(true, back("\"boolean\"", true, "01"));
            assertEquals(-3, back("\"int\"", -3, "05"));
            assertEquals(Long.MIN_VALUE, back("\"long\"", Long.MIN_VALUE, "ff ff ff ff ff ff ff ff ff 01"));
            assertEquals(1.5f, back("\"float\"", 1.5f, "00 00 c0 3f"));
            assertEquals(-2.25, back("\"double\"", -2.25, "00 00 00 00 00 00 02 c0"));
            assertArrayEquals(new byte[]{1, 2}, (byte[]) back("\"bytes\"", new byte[]{1, 2}, "04 01 02"));
            assertEquals("héllo 😀", back("\"string\"", "héllo 😀"));
        }

        @Test
        void testEachLogicalTypeRoundTripsWithItsBytes() {
            assertEquals(WHEN, back(logical("long", "local-timestamp-micros"), WHEN, "80 88 b5 a5 b1 f8 86 06"));
            assertEquals(WHEN, back(logical("long", "local-timestamp-millis"), WHEN, "80 e5 84 d0 98 63"));
            final var millis = Duration.ofHours(13).plusMinutes(5).plusMillis(7);
            assertEquals(millis, back(logical("int", "time-millis"), millis, "ce c1 f5 2c"));
            final var micros = Duration.ofHours(13).plusMinutes(5).plusNanos(7_000);
            assertEquals(micros, back(logical("long", "time-micros"), micros, "8e dc 87 f6 de 02"));
            final var uuid = "123e4567-e89b-12d3-a456-426614174000";
            // Text or a UUID, it is written as its text and reads back as the UUID.
            for (final var value : List.<Object>of(uuid, UUID.fromString(uuid))) {
                assertEquals(UUID.fromString(uuid), back(logical("string", "uuid"), value, "48 31 32 33 65 34 35 36 37"
                        + " 2d 65 38 39 62 2d 31 32 64 33 2d 61 34 35 36 2d 34 32 36 36 31 34 31 37 34 30 30 30"));
            }
            assertEquals(new Decimal(BigInteger.valueOf(-12345), 2), back(DECIMAL, BigInteger.valueOf(-12345),
                    "04 cf c7"));
            assertEquals(new Decimal(BigInteger.ZERO, 2), back(DECIMAL, BigInteger.ZERO, "02 00"));
            assertEquals(new Decimal(BigInteger.valueOf(128), 2), back(DECIMAL, BigInteger.valueOf(128), "04 00 80"));
            assertEquals(new Decimal(BigInteger.valueOf(-12345), 2), back(FIXED, BigInteger.valueOf(-12345),
                    "ff ff cf c7"));
            final var early = Instant.parse("1900-03-01T00:00:00Z");
            assertEquals(early, back(logical("int", "date"), early, "c7 8e 03"));
            final var before = Instant.parse("1969-12-31T23:59:59.999999Z");
            assertEquals(before, back(logical("long", "timestamp-micros"), before, "01"));
            // Milliseconds are floored, as Instant.toEpochMilli does.
            assertEquals(Instant.parse("1969-12-31T23:59:59.999Z"), back(logical("long", "timestamp-millis"),
                    Instant.parse("1969-12-31T23:59:59.9995Z"), "01"));
        }

        @Test
        void testTheDecodedDecimalEncodesAsItsUnscaledValue() {
            final var decimal = new Decimal(BigInteger.valueOf(12345), 2);
            assertEquals(decimal, back(DECIMAL, decimal, "04 30 39"));
            assertEquals(decimal, back(FIXED, decimal, "00 00 30 39"));
        }

        @Test
        void testThePhysicalFormsEncodeAsTheDecodedFormsDo() {
            final var day = Instant.parse("2021-01-01T00:00:00Z");
            assertEquals(day, back(logical("int", "date"), 18628, "88 a3 02"));
            assertEquals(day, back(logical("int", "date"), 18628L, "88 a3 02"));
            assertEquals(WHEN, back(logical("long", "timestamp-micros"), 1_704_112_200_000_000L,
                    "80 88 b5 a5 b1 f8 86 06"));
            assertEquals(WHEN, back(logical("long", "timestamp-millis"), 1_704_112_200_000L, "80 e5 84 d0 98 63"));
            assertEquals(Duration.ofMillis(7), back(logical("int", "time-millis"), 7, "0e"));
            assertEquals(Duration.ofNanos(7_000), back(logical("long", "time-micros"), 7L, "0e"));
            final var decimal = new Decimal(BigInteger.valueOf(12345), 2);
            assertEquals(decimal, back(DECIMAL, new byte[]{0x30, 0x39}, "04 30 39"));
            assertEquals(decimal, back(FIXED, new byte[]{0, 0, 0x30, 0x39}, "00 00 30 39"));
        }

        @Test
        void testAnUnknownLogicalTypeKeepsThePhysicalForm() {
            assertEquals(5L, back(logical("long", "mystery"), 5L, "0a"));
            assertEquals(5L, back("[\"null\"," + logical("long", "mystery") + "]", 5L, "02 0a"));
        }

        @Test
        void testRecordEnumArrayMapAndFixedRoundTrip() {
            final var schema = "{\"type\":\"record\",\"name\":\"r\",\"fields\":["
                    + "{\"name\":\"e\",\"type\":{\"type\":\"enum\",\"name\":\"e\",\"symbols\":[\"A\",\"B\"]}},"
                    + "{\"name\":\"a\",\"type\":{\"type\":\"array\",\"items\":\"int\"}},"
                    + "{\"name\":\"m\",\"type\":{\"type\":\"map\",\"values\":\"string\"}},"
                    + "{\"name\":\"f\",\"type\":{\"type\":\"fixed\",\"name\":\"f\",\"size\":2}},"
                    + "{\"name\":\"empty\",\"type\":{\"type\":\"array\",\"items\":\"int\"}}]}";
            final var map = new LinkedHashMap<String, Object>();
            map.put("k", "v");
            map.put("j", "w");
            final var value = new LinkedHashMap<String, Object>();
            value.put("e", "B");
            value.put("a", List.of(1, 2));
            value.put("m", map);
            value.put("f", new byte[]{7, 8});
            value.put("empty", List.of());
            final var decoded = assertInstanceOf(Map.class, back(schema, value,
                    "02 04 02 04 00 04 02 6b 02 76 02 6a 02 77 00 07 08 00"));
            assertEquals("B", decoded.get("e"));
            assertEquals(List.of(1, 2), decoded.get("a"));
            assertEquals(List.copyOf(map.entrySet()), List.copyOf(((Map<?, ?>) decoded.get("m")).entrySet()));
            assertArrayEquals(new byte[]{7, 8}, (byte[]) decoded.get("f"));
            assertEquals(List.of(), decoded.get("empty"));
        }

        @Test
        void testUnionsWithAndWithoutNull() {
            final var plain = "[\"int\",\"string\",{\"type\":\"array\",\"items\":\"long\"}]";
            assertEquals(4, back(plain, 4, "00 08"));
            assertEquals("a", back(plain, "a", "02 02 61"));
            assertEquals(List.of(1L), back(plain, List.of(1L), "04 02 02 00"));
            final var nullable = "[\"null\",\"double\"]";
            assertNull(back(nullable, null, "00"));
            assertEquals(0.5, back(nullable, 0.5, "02 00 00 00 00 00 00 e0 3f"));
        }

        @Test
        void testANamedReferenceRoundTrips() {
            final var schema = "{\"type\":\"record\",\"name\":\"r\",\"namespace\":\"n\",\"fields\":["
                    + "{\"name\":\"a\",\"type\":{\"type\":\"enum\",\"name\":\"e\",\"symbols\":[\"A\",\"B\"]}},"
                    + "{\"name\":\"b\",\"type\":\"n.e\"},{\"name\":\"c\",\"type\":[\"null\",\"e\"]}]}";
            final var value = new LinkedHashMap<String, Object>();
            value.put("a", "A");
            value.put("b", "B");
            value.put("c", "B");
            assertEquals(value, back(schema, value, "00 02 02 02"));
        }

        @Test
        void testARecursiveSchemaRoundTrips() {
            final var last = new HashMap<String, Object>();
            last.put("next", null);
            assertEquals(Map.of("next", Map.of("next", last)), back(LINKED, Map.of("next", Map.of("next", last)),
                    "02 02 00"));
        }
    }

    @Nested
    class Widening {

        @Test
        void testALongWithinRangeEncodesAsAnInt() {
            assertEquals(5, back("\"int\"", 5L, "0a"));
            assertEquals(Integer.MIN_VALUE, back("\"int\"", (long) Integer.MIN_VALUE, "ff ff ff ff 0f"));
        }

        @Test
        void testAnIntegerEncodesAsALong() {
            assertEquals(5L, back("\"long\"", 5, "0a"));
        }

        @Test
        void testAFloatEncodesAsADouble() {
            assertEquals(1.5, back("\"double\"", 1.5f, "00 00 00 00 00 00 f8 3f"));
        }

        @Test
        void testADecimalOfAnotherScaleIsRescaledWhenExact() {
            final var decimal = new Decimal(BigInteger.valueOf(12345), 2);
            assertEquals(decimal, back(DECIMAL, new Decimal(BigInteger.valueOf(1234500), 4), "04 30 39"));
            assertEquals(new Decimal(BigInteger.valueOf(150), 2), back(DECIMAL, new Decimal(BigInteger.valueOf(15), 1),
                    "04 00 96"));
            assertEquals(new Decimal(BigInteger.valueOf(-150), 2), back(FIXED, new Decimal(BigInteger.valueOf(-15), 1),
                    "ff ff ff 6a"));
        }

        @Test
        void testAnIntegerEncodesAsAFloatOrDouble() {
            // As SQL's assignment of an integer to REAL or DOUBLE PRECISION, rounding to nearest.
            assertEquals(1.0, back("\"double\"", 1, "00 00 00 00 00 00 f0 3f"));
            assertEquals(3.0, back("\"double\"", 3L, "00 00 00 00 00 00 08 40"));
            assertEquals(1.0f, back("\"float\"", 1, "00 00 80 3f"));
            assertEquals(16_777_216f, back("\"float\"", (1L << 24) + 1, "00 00 80 4b"));
            assertEquals(Map.of("x", 2.0), back(nullable("\"double\""), x(2)));
        }

        @Test
        void testAUnionTakesTheFirstBranchThatHoldsTheValue() {
            final var schema = "[\"null\",\"int\",\"long\"]";
            assertEquals(5, back(schema, 5L, "02 0a"));
            assertEquals(1L << 40, back(schema, 1L << 40, "04 80 80 80 80 80 40"));
            // A Double takes a double branch wherever it is, ahead of an earlier float branch.
            assertEquals(1.5, back("[\"float\",\"double\"]", 1.5, "02 00 00 00 00 00 00 f8 3f"));
            assertEquals(1.5f, back("[\"float\",\"double\"]", 1.5f, "00 00 00 c0 3f"));
            assertEquals(1.5f, back("[\"float\",\"double\"]", 1.5f, "00 00 00 c0 3f"));
        }
    }

    @Nested
    class Invalid {

        private static Map<String, Object> chain(final int levels) {
            final var last = new HashMap<String, Object>();
            last.put("next", null);
            Map<String, Object> value = last;
            for (var level = 1; level < levels; level++) {
                value = Map.of("next", value);
            }
            return value;
        }

        @Test
        void testALongOutsideTheIntRangeIsInvalid() {
            invalid("\"int\"", 3_000_000_000L, "Avro int cannot encode Long (3000000000)");
            invalid(logical("int", "date"), Instant.parse("+9999999-01-01T00:00:00Z"),
                    "Avro int/date cannot encode Instant (+9999999-01-01T00:00:00Z)");
        }

        @Test
        void testANarrowerOrOtherNumberIsInvalid() {
            // A Double for float is taken within the float range.
            invalid("\"float\"", 3.5e38, "Avro float cannot encode Double (3.5E38)");
            invalid("\"float\"", -3.5e38, "Avro float cannot encode Double (-3.5E38)");
            invalid("\"long\"", 1.5, "Avro long cannot encode Double (1.5)");
        }

        @Test
        void testADoubleInAUnionOfFloatAndDoubleReadsBackExactly() {
            // 0.1 goes to the double branch; the float branch would read back as 0.10000000149.
            assertEquals(0.1, back("[\"float\",\"double\"]", 0.1));
            assertEquals(0.1, back("[\"null\",\"float\",\"double\"]", 0.1));
        }

        @Test
        void testAnyNumberWithinTheFloatRangeIsAFloat() {
            // A float takes any number, INVALID only outside the float range;
            // a Double is rounded to nearest, and an infinity or NaN is written as it is.
            assertEquals(1.5f, back("\"float\"", 1.5, "00 00 c0 3f"));
            assertEquals(0.1f, back("\"float\"", 0.1, "cd cc cc 3d"));
            assertEquals(Float.MAX_VALUE, back("\"float\"", (double) Float.MAX_VALUE, "ff ff 7f 7f"));
            assertEquals(Float.POSITIVE_INFINITY, back("\"float\"", Double.POSITIVE_INFINITY, "00 00 80 7f"));
            assertEquals(Float.NaN, back("\"float\"", Double.NaN, "00 00 c0 7f"));
            assertEquals(2.0f, back("[\"null\",\"float\"]", 2.0, "02 00 00 00 40"));
            // With no double branch, a Double within the float range takes the float branch.
            assertEquals(1.5f, back("[\"null\",\"float\",\"long\"]", 1.5, "02 00 00 c0 3f"));
            assertEquals(1e300, back("[\"float\",\"double\"]", 1e300));
        }

        @Test
        void testADecimalThatWouldDropDigitsIsInvalid() {
            invalid(DECIMAL, new Decimal(BigInteger.valueOf(12345), 3),
                    "rescale from scale 3 to 2 would drop non-zero fractional digits of 12.345");
        }

        @Test
        void testADecimalTooWideForItsFixedIsInvalid() {
            invalid("{\"type\":\"fixed\",\"name\":\"f\",\"size\":2,\"logicalType\":\"decimal\",\"precision\":9,"
                    + "\"scale\":2}", BigInteger.valueOf(123456),
                    "Value 123456 does not fit in a 2-byte two's-complement integer");
        }

        @Test
        void testAnUnknownEnumSymbolIsInvalid() {
            invalid("{\"type\":\"enum\",\"name\":\"e\",\"symbols\":[\"A\",\"B\"]}", "C",
                    "Value \"C\" is not one of enum [A, B]");
        }

        @Test
        void testAWrongTypeIsInvalid() {
            invalid("\"int\"", "1", "Avro int cannot encode String (1)");
            invalid("\"string\"", 1, "Avro string cannot encode Integer (1)");
            invalid("\"boolean\"", null, "Avro boolean cannot encode Null (null)");
            invalid("\"null\"", 0, "Avro null cannot encode Integer (0)");
            invalid("\"bytes\"", new ArrayList<>(List.of(1)), "Avro bytes cannot encode ArrayList ([1])");
            invalid(logical("long", "timestamp-micros"), "2024",
                    "Avro long/timestamp-micros cannot encode String (2024)");
            invalid("{\"type\":\"array\",\"items\":\"int\"}", null, "Avro array cannot encode Null (null)");
            invalid("{\"type\":\"map\",\"values\":\"int\"}", new ArrayList<>(),
                    "Avro map cannot encode ArrayList ([])");
            invalid(record("\"int\""), new ArrayList<>(), "Avro record r cannot encode ArrayList ([])");
            invalid("{\"type\":\"fixed\",\"name\":\"f\",\"size\":2}", "ab", "Avro fixed(2) cannot encode String (ab)");
            invalid("{\"type\":\"enum\",\"name\":\"e\",\"symbols\":[\"A\"]}", 0, "Avro enum cannot encode Integer (0)");
            invalid("{\"type\":\"array\",\"items\":\"int\"}", List.of(1, "2"), "Avro int cannot encode String (2)");
        }

        @Test
        void testANonStringMapKeyIsInvalid() {
            invalid("{\"type\":\"map\",\"values\":\"int\"}", Map.of(1, 2),
                    "Avro map key must be a String, not Integer (1)");
        }

        @Test
        void testAMissingRecordFieldWithoutANullBranchIsInvalid() {
            invalid(record("\"int\""), Map.of(), "Avro record r has no value for field x");
            invalid(record("\"int\""), x(null), "Avro record r has no value for field x");
            invalid(record(logical("int", "date")), Map.of(), "Avro record r has no value for field x");
            assertEquals(x(null), back(nullable("\"int\""), Map.of(), "00"));
            assertEquals(Collections.singletonMap("x", null), back(record("\"null\""), Map.of(), ""));
        }

        @Test
        void testAFixedOfTheWrongSizeIsInvalid() {
            invalid("{\"type\":\"fixed\",\"name\":\"f\",\"size\":4}", new byte[]{1, 2, 3},
                    "Avro fixed(4) value has 3 bytes, expected 4");
            invalid(FIXED, new byte[]{1}, "Avro fixed(4) value has 1 bytes, expected 4");
        }

        @Test
        void testAnUnpairedSurrogateIsInvalid() {
            invalid("\"string\"", "a\uD800b", "Avro string is not valid UTF-16: an unpaired surrogate at index 1");
            invalid("\"string\"", "\uDC00", "Avro string is not valid UTF-16: an unpaired surrogate at index 0");
            invalid("\"string\"", "ab\uD83D", "Avro string is not valid UTF-16: an unpaired surrogate at index 2");
            invalid("{\"type\":\"map\",\"values\":\"int\"}", Map.of("\uD800", 1),
                    "Avro string is not valid UTF-16: an unpaired surrogate at index 0");
            assertEquals("😀", back("\"string\"", "😀", "08 f0 9f 98 80"));
        }

        @Test
        void testAValueOutsideTheLongRangeIsInvalid() {
            invalid(logical("long", "timestamp-micros"), Instant.MAX,
                    "Avro timestamp-micros value +1000000000-12-31T23:59:59.999999999Z is outside the range of a long");
            invalid(logical("long", "timestamp-millis"), Instant.MAX,
                    "Avro timestamp-millis value +1000000000-12-31T23:59:59.999999999Z is outside the range of a long");
            invalid(logical("long", "time-micros"), Duration.ofDays(300 * 365L),
                    "Avro time-micros value PT2628000H is outside the range of a long");
        }

        @Test
        void testAnUnknownReferenceIsRefusedWhenParsed() {
            failsWith(Parser.parse(record("\"Missing\"")), Kind.CORRUPT, "Avro schema: unknown type \"Missing\"");
            failsWith(Parser.parse(record("[\"null\",\"Missing\"]")), Kind.CORRUPT,
                    "Avro schema: unknown type \"Missing\"");
        }

        @Test
        void testAValueTheDecoderWouldRejectIsInvalid() {
            // A writer that wrote these would write a file the reader then fails on.
            invalid(logical("long", "time-micros"), Duration.ofDays(1),
                    "Avro time-micros value 86400000000 is outside a day");
            invalid(logical("int", "time-millis"), -1, "Avro time-millis value -1 is outside a day");
            invalid(logical("int", "date"), 200_000_000,
                    "Avro date value 200000000 is outside the supported date range");
            invalid(logical("long", "timestamp-micros"), Long.MIN_VALUE,
                    "Avro timestamp-micros value -9223372036854775808 is outside the supported date range");
            final var far = Instant.parse("+300000-01-01T00:00:00Z");
            invalid(nullable(logical("long", "timestamp-millis")), x(far), "Avro timestamp-millis value "
                    + far.toEpochMilli() + " is outside the supported date range");
        }

        @Test
        void testAValueNestedPastTheDepthIsInvalid() {
            // Each level is a record, a union and a reference: 33 levels reach the decoder's depth of 100.
            assertInstanceOf(Map.class, back(LINKED, chain(33)));
            invalid(LINKED, chain(34), "Avro encoding nesting exceeds depth 100");
        }
    }
}

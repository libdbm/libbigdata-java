package com.libdbm.bigdata.format.avro;

import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.avro.internal.Cursor;
import com.libdbm.bigdata.format.avro.internal.Decoder;
import com.libdbm.bigdata.format.avro.internal.Definition;
import com.libdbm.bigdata.format.avro.internal.Parser;
import com.libdbm.bigdata.format.avro.internal.Sink;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Consumer;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The decoder: each type, logical type and guard.
 */
class DecoderTests {

    private static Definition parse(final String json) {
        return ok(Parser.parse(json));
    }

    private static byte[] encode(final Consumer<Sink> writes) {
        final var sink = new Sink();
        writes.accept(sink);
        return sink.bytes();
    }

    private static byte[] bytes(final int... values) {
        final var out = new byte[values.length];
        for (var index = 0; index < values.length; index++) {
            out[index] = (byte) values[index];
        }
        return out;
    }

    private static Object decode(final String schema, final byte[] data) {
        return ok(Malformed.capture(() -> new Decoder(parse(schema)).decode(new Cursor(data))));
    }

    private static void corrupt(final String schema, final byte[] data, final String message) {
        failsWith(Malformed.capture(() -> new Decoder(parse(schema)).decode(new Cursor(data))), Kind.CORRUPT,
                message);
    }

    private static String logical(final String physical, final String logical) {
        return "{\"type\":\"" + physical + "\",\"logicalType\":\"" + logical + "\"}";
    }

    @Nested
    class BranchIndexValidation {

        @Test
        void testAnOutOfRangeUnionIndexThrowsFormatException() {
            corrupt("[\"int\",\"string\"]", bytes(0x0A), "Avro union branch index 5 out of range");
        }

        @Test
        void testAnOutOfRangeEnumIndexThrowsFormatException() {
            corrupt("{\"type\":\"enum\",\"name\":\"e\",\"symbols\":[\"A\",\"B\"]}", bytes(0x12),
                    "Avro enum symbol index 9 out of range");
        }

        @Test
        void testAValidUnionBranchStillDecodes() {
            assertEquals(7, decode("[\"null\",\"int\"]", bytes(0x02, 0x0E)));
        }
    }

    @Nested
    class CollectionCardinality {

        private static final String NULLS = "{\"type\":\"array\",\"items\":\"null\"}";

        @Test
        void testAnArrayDeclaringAHugeNullCountThrowsBeforeExpansion() {
            corrupt(NULLS, encode(sink -> sink.writeLong(20_000_000)),
                    "Avro collection declares 20000000 items, over the remaining value budget (10000000)");
        }

        @Test
        void testTheValueBudgetSpansTheReadNotEachRecord() {
            // The value budget spans the decoder's read: two records of 6M nulls under one decoder.
            final var schema = "{\"type\":\"record\",\"name\":\"r\",\"fields\":[{\"name\":\"a\",\"type\":" + NULLS
                    + "}]}";
            final var record = encode(sink -> {
                sink.writeLong(6_000_000);
                sink.writeLong(0);
            });
            final var data = new byte[record.length * 2];
            System.arraycopy(record, 0, data, 0, record.length);
            System.arraycopy(record, 0, data, record.length, record.length);
            final var decoder = new Decoder(parse(schema));
            final var cursor = new Cursor(data);
            final var first = (Map<?, ?>) ok(Malformed.capture(() -> decoder.decode(cursor)));
            assertEquals(6_000_000, ((List<?>) first.get("a")).size());
            failsWith(Malformed.capture(() -> decoder.decode(cursor)), Kind.CORRUPT,
                    "Avro collection declares 6000000 items, over the remaining value budget (4000000)");
        }

        @Test
        void testASecondDecoderStartsWithAFreshBudget() {
            final var definition = parse(NULLS);
            final var data = encode(sink -> {
                sink.writeLong(6_000_000);
                sink.writeLong(0);
            });
            for (var round = 0; round < 2; round++) {
                final var decoder = new Decoder(definition);
                final var list = (List<?>) ok(Malformed.capture(() -> decoder.decode(new Cursor(data))));
                assertEquals(6_000_000, list.size());
            }
        }

        @Test
        void testTheMinimumCountWrapIsRejected() {
            // -Long.MIN_VALUE is still negative, so a `count < 0` check alone misses it.
            corrupt(NULLS, encode(sink -> {
                sink.writeLong(Long.MIN_VALUE);
                sink.writeLong(0);
            }), "Avro collection declares -9223372036854775808 items, over the remaining value budget (10000000)");
        }

        @Nested
        class RecursiveSchemaDepth {

            private static final String LINKED = "{\"type\":\"record\",\"name\":\"Node\",\"fields\":["
                    + "{\"name\":\"next\",\"type\":[\"null\",\"Node\"]}]}";

            @Test
            void testADeeplySelfReferentialValueThrowsNotStackOverflow() {
                final var data = new byte[41];
                Arrays.fill(data, 0, 40, (byte) 0x02);
                corrupt(LINKED, data, "Avro decoding nesting exceeds depth 100");
            }

            @Test
            void testAShallowSelfReferentialValueStillDecodes() {
                final var decoded = decode(LINKED, bytes(0x02, 0x02, 0x02, 0x00));
                final Map<String, Object> last = new HashMap<>();
                last.put("next", null);
                assertEquals(Map.of("next", Map.of("next", Map.of("next", last))), decoded);
            }
        }
    }

    @Nested
    class Types {

        @Test
        void testPrimitivesDecodeToTheirJavaForms() {
            assertNull(decode("\"null\"", bytes()));
            assertEquals(true, decode("\"boolean\"", bytes(1)));
            assertEquals(false, decode("\"boolean\"", bytes(0)));
            assertEquals(Integer.MIN_VALUE, decode("\"int\"", encode(sink -> sink.writeLong(Integer.MIN_VALUE))));
            assertEquals(Long.MAX_VALUE, decode("\"long\"", encode(sink -> sink.writeLong(Long.MAX_VALUE))));
            assertEquals(1.5f, decode("\"float\"", encode(sink -> sink.writeFloat(1.5f))));
            assertEquals(-2.25, decode("\"double\"", encode(sink -> sink.writeDouble(-2.25))));
            assertArrayEquals(bytes(1, 2, 3), (byte[]) decode("\"bytes\"", encode(sink -> sink.writeBytes(bytes(1, 2,
                    3)))));
            assertEquals("héllo", decode("\"string\"", encode(sink -> sink.writeString("héllo"))));
        }

        @Test
        void testAnIntOutsideTheIntRangeIsCorrupt() {
            corrupt("\"int\"", encode(sink -> sink.writeLong(1L << 31)),
                    "Avro int value 2147483648 is outside the int range");
        }

        @Test
        void testEnumFixedAndUnknownReferences() {
            assertEquals("B", decode("{\"type\":\"enum\",\"name\":\"e\",\"symbols\":[\"A\",\"B\"]}", bytes(0x02)));
            assertArrayEquals(bytes(9, 8), (byte[]) decode("{\"type\":\"fixed\",\"name\":\"f\",\"size\":2}",
                    bytes(9, 8)));
            // An unknown name is refused when the schema is parsed, not when decoded.
            failsWith(Parser.parse("\"Missing\""), Kind.CORRUPT, "Avro schema: unknown type \"Missing\"");
        }

        @Test
        void testARecordIsAnUnmodifiableMapInFieldOrder() {
            final var schema = "{\"type\":\"record\",\"name\":\"r\",\"fields\":[{\"name\":\"z\",\"type\":\"int\"},"
                    + "{\"name\":\"a\",\"type\":\"string\"},{\"name\":\"m\",\"type\":[\"null\",\"long\"]}]}";
            final var record = (Map<?, ?>) decode(schema, encode(sink -> {
                sink.writeLong(3);
                sink.writeString("x");
                sink.writeLong(0);
            }));
            assertEquals(List.of("z", "a", "m"), new ArrayList<>(record.keySet()));
            assertEquals(3, record.get("z"));
            assertEquals("x", record.get("a"));
            assertTrue(record.containsKey("m"));
            assertNull(record.get("m"));
            assertThrows(UnsupportedOperationException.class, () -> record.clear());
        }

        @Test
        void testArraysAndMapsHoldNullsAndKeepFileOrder() {
            final var list = (List<?>) decode("{\"type\":\"array\",\"items\":[\"null\",\"int\"]}", encode(sink -> {
                sink.writeLong(3);
                sink.writeLong(1);
                sink.writeLong(5);
                sink.writeLong(0);
                sink.writeLong(1);
                sink.writeLong(6);
                sink.writeLong(0);
            }));
            assertEquals(Arrays.asList(5, null, 6), list);
            assertThrows(UnsupportedOperationException.class, () -> list.clear());
            final var map = (Map<?, ?>) decode("{\"type\":\"map\",\"values\":[\"null\",\"string\"]}", encode(sink -> {
                sink.writeLong(2);
                sink.writeString("b");
                sink.writeLong(0);
                sink.writeString("a");
                sink.writeLong(1);
                sink.writeString("v");
                sink.writeLong(0);
            }));
            assertEquals(List.of("b", "a"), new ArrayList<>(map.keySet()));
            assertNull(map.get("b"));
            assertTrue(map.containsKey("b"));
            assertEquals("v", map.get("a"));
            assertThrows(UnsupportedOperationException.class, () -> map.clear());
        }

        @Test
        void testNegativeBlockCountsSkipTheirByteSize() {
            final var list = decode("{\"type\":\"array\",\"items\":\"long\"}", encode(sink -> {
                sink.writeLong(-2);
                sink.writeLong(2);
                sink.writeLong(7);
                sink.writeLong(8);
                sink.writeLong(1);
                sink.writeLong(9);
                sink.writeLong(0);
            }));
            assertEquals(List.of(7L, 8L, 9L), list);
            final var map = decode("{\"type\":\"map\",\"values\":\"int\"}", encode(sink -> {
                sink.writeLong(-1);
                sink.writeLong(3);
                sink.writeString("k");
                sink.writeLong(4);
                sink.writeLong(0);
            }));
            assertEquals(Map.of("k", 4), map);
        }
    }

    @Nested
    class LogicalTypes {

        @Test
        void testDatesAndTimestampsAreInstants() {
            assertEquals(Instant.parse("1970-01-03T00:00:00Z"),
                    decode(logical("int", "date"), encode(sink -> sink.writeLong(2))));
            assertEquals(Instant.parse("1969-12-31T00:00:00Z"),
                    decode(logical("int", "date"), encode(sink -> sink.writeLong(-1))));
            // A date annotates an int only, so on a long it is ignored.
            assertEquals(-1L, decode(logical("long", "date"), encode(sink -> sink.writeLong(-1))));
            final var millis = Instant.parse("2024-05-06T07:08:09.123Z");
            final var micros = Instant.parse("2024-05-06T07:08:09.123456Z");
            for (final var name : List.of("timestamp-millis", "local-timestamp-millis")) {
                assertEquals(millis, decode(logical("long", name), encode(sink -> sink.writeLong(millis
                        .toEpochMilli()))));
            }
            for (final var name : List.of("timestamp-micros", "local-timestamp-micros")) {
                assertEquals(micros, decode(logical("long", name),
                        encode(sink -> sink.writeLong(1_714_979_289_123_456L))));
            }
        }

        @Test
        void testTimesAreDurationsSinceMidnight() {
            assertEquals(Duration.ofMillis(45_296_789),
                    decode(logical("int", "time-millis"), encode(sink -> sink.writeLong(45_296_789))));
            assertEquals(Duration.ofNanos(45_296_789_012_000L),
                    decode(logical("long", "time-micros"), encode(sink -> sink.writeLong(45_296_789_012L))));
            corrupt(logical("int", "time-millis"), encode(sink -> sink.writeLong(-1)),
                    "Avro time-millis value -1 is outside a day");
            corrupt(logical("long", "time-micros"), encode(sink -> sink.writeLong(86_400_000_000L)),
                    "Avro time-micros value 86400000000 is outside a day");
        }

        @Test
        void testDecimalsCarryTheSchemaScale() {
            final var fixed = "{\"type\":\"fixed\",\"name\":\"f\",\"size\":2,\"logicalType\":\"decimal\","
                    + "\"precision\":4,\"scale\":2}";
            assertEquals(new Decimal(BigInteger.valueOf(-123), 2), decode(fixed, bytes(0xFF, 0x85)));
            final var plain = "{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":9}";
            assertEquals(new Decimal(BigInteger.valueOf(256), 0), decode(plain, encode(sink -> sink.writeBytes(bytes(1,
                    0)))));
            assertEquals(new Decimal(BigInteger.ZERO, 0), decode(plain, encode(sink -> sink.writeBytes(bytes()))));
            // A decimal on a physical type that is not bytes or fixed keeps the physical value.
            assertEquals(5L, decode("{\"type\":\"long\",\"logicalType\":\"decimal\",\"precision\":9}",
                    encode(sink -> sink.writeLong(5))));
        }

        @Test
        void testAUUIDReadsAsAUUIDAndAnUnknownLogicalTypeKeepsThePhysicalValue() {
            final var uuid = "123e4567-e89b-12d3-a456-426614174000";
            assertEquals(UUID.fromString(uuid), decode(logical("string", "uuid"), encode(sink -> sink.writeString(
                    uuid))));
            assertEquals(7L, decode(logical("long", "mystery"), encode(sink -> sink.writeLong(7))));
            assertNull(decode("[" + logical("int", "date") + ",\"null\"]", bytes(0x02)));
        }

        @Test
        void testADateOutsideTheRangeOfADateTimeIsCorrupt() {
            corrupt(logical("int", "date"), encode(sink -> sink.writeLong(200_000_000)),
                    "Avro date value 200000000 is outside the supported date range");
            corrupt(logical("long", "timestamp-millis"), encode(sink -> sink.writeLong(Long.MAX_VALUE)),
                    "Avro timestamp-millis value 9223372036854775807 is outside the supported date range");
            // Math.abs(Long.MIN_VALUE) is negative: the bound is checked on both sides. A date on a long is ignored,
            // so it reads as the long.
            assertEquals(Long.MIN_VALUE, decode(logical("long", "date"), encode(sink -> sink.writeLong(
                    Long.MIN_VALUE))));
            corrupt(logical("long", "timestamp-micros"), encode(sink -> sink.writeLong(Long.MIN_VALUE)),
                    "Avro timestamp-micros value -9223372036854775808 is outside the supported date range");
            assertEquals(Instant.ofEpochMilli(8_640_000_000_000_000L), decode(logical("long", "timestamp-millis"),
                    encode(sink -> sink.writeLong(8_640_000_000_000_000L))));
        }
    }
}

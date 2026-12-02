package org.libdbm.bigdata.format.avro;

import org.junit.jupiter.api.Test;
import org.libdbm.bigdata.core.Decimal;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.format.avro.internal.Sink;
import org.libdbm.bigdata.scan.ScanOptions;
import org.libdbm.bigdata.storage.Location;
import org.libdbm.bigdata.storage.MemoryStorage;

import java.math.BigInteger;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.libdbm.bigdata.sql.Results.failsWith;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * An Avro decimal past its declared precision: the reader refuses one a file holds, CORRUPT on bytes and on fixed
 * (the fixture {@code decimal_long.avro}, 12345.67 under DECIMAL(5,2)); the writer refuses to write one, so it never
 * writes a file its reader refuses.
 */
class PrecisionTests {

    private static final String BYTES = "[{\"name\":\"d\",\"type\":{\"type\":\"bytes\",\"logicalType\":\"decimal\","
            + "\"precision\":5,\"scale\":2}}]";

    private static final String FIXED = "[{\"name\":\"d\",\"type\":{\"type\":\"fixed\",\"name\":\"f\",\"size\":4,"
            + "\"logicalType\":\"decimal\",\"precision\":5,\"scale\":2}}]";

    private static final String MESSAGE = "A decimal value has more digits than its precision of 5";

    private static final AvroReader READER = new AvroReader(AvroOptions.defaults());

    /**
     * One record whose decimal is {@code value}'s four big-endian bytes, length-prefixed when {@code prefixed}.
     */
    private static byte[] file(final String fields, final int value, final boolean prefixed) {
        final var sink = new Sink();
        final var bytes = BigInteger.valueOf(value).toByteArray();
        final var four = new byte[4];
        Arrays.fill(four, (byte) (value < 0 ? 0xFF : 0));
        System.arraycopy(bytes, 0, four, 4 - bytes.length, bytes.length);
        if (prefixed) {
            sink.writeBytes(four);
        } else {
            sink.writeFixed(four);
        }
        return BlocksTests.file(fields, List.of(Map.entry(1L, sink.bytes())));
    }

    @Test
    void testADecimalPastItsPrecisionIsCorrupt() {
        failsWith(READER.read(file(BYTES, 1234567, true)), Kind.CORRUPT, MESSAGE);
        failsWith(READER.read(file(FIXED, 1234567, false)), Kind.CORRUPT, MESSAGE);
        final var storage = new MemoryStorage();
        final var location = Location.parse("mem://test/d.avro").value();
        ok(storage.publish(location, file(BYTES, 1234567, true)));
        failsWith(READER.read(storage, location, ScanOptions.defaults()), Kind.CORRUPT, MESSAGE);
    }

    /**
     * Bytes past what the precision needs, past sign extension, fail before the number is built.
     */
    @Test
    void testBytesWiderThanThePrecisionNeedsAreCorrupt() {
        final var narrow = FIXED.replace("\"precision\":5", "\"precision\":2");
        failsWith(READER.read(file(narrow, 1234567, false)), Kind.CORRUPT,
                "A DECIMAL(2) value of 3 bytes exceeds its precision");
    }

    @Test
    void testADecimalWithinItsPrecisionReads() {
        assertEquals(List.of(Map.of("d", new Decimal(BigInteger.valueOf(-99999), 2))),
                ok(READER.read(file(BYTES, -99999, true))));
    }

    /**
     * Sign-extension padding in a decimal's bytes is accepted, through the reader.
     */
    @Test
    void testAcceptsSignExtensionPadding() {
        for (final var entry : List.of(Map.entry(new byte[]{0, 0, 0, 0, 0, 0, 0x30, 0x39}, 12345L),
                Map.entry(new byte[]{(byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xCF, (byte) 0xC7}, -12345L))) {
            final var sink = new Sink();
            sink.writeBytes(entry.getKey());
            final var file = BlocksTests.file(BYTES, List.of(Map.entry(1L, sink.bytes())));
            assertEquals(List.of(Map.of("d", new Decimal(BigInteger.valueOf(entry.getValue()), 2))),
                    ok(READER.read(file)));
        }
    }

    @Test
    void testTheWriterRefusesADecimalPastItsPrecision() {
        final var schema = "{\"type\":\"record\",\"name\":\"r\",\"fields\":" + BYTES + "}";
        final var writer = new AvroWriter(AvroOptions.defaults());
        failsWith(writer.bytes(schema, List.of(Map.of("d", new Decimal(BigInteger.valueOf(1234567), 2)))),
                Kind.INVALID, "Decimal value 1234567 (unscaled) has more than 5 digits, the column's precision");
        failsWith(writer.bytes("{\"type\":\"record\",\"name\":\"r\",\"fields\":" + FIXED + "}",
                List.of(Map.of("d", BigInteger.valueOf(-100000)))), Kind.INVALID, "has more than 5 digits");
        ok(writer.bytes(schema, List.of(Map.of("d", BigInteger.valueOf(99999)))));
    }
}

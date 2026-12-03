package com.libdbm.bigdata.format.avro;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.avro.internal.Cursor;
import com.libdbm.bigdata.format.avro.internal.Decoder;
import com.libdbm.bigdata.format.avro.internal.Encoder;
import com.libdbm.bigdata.format.avro.internal.Parser;
import com.libdbm.bigdata.format.avro.internal.Sink;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Decoder errors: a logical type on a physical type it does not annotate is ignored and the physical value read, as
 * the Avro specification, fastavro and DuckDB have it; a logical type on its own physical type still applies; and an
 * unknown type name is refused when the schema is parsed, while a recursive record still resolves its own name.
 */
class DecoderErrorsTests {

    private static Object decode(final String schema, final byte... data) {
        return ok(Malformed.capture(() -> new Decoder(ok(Parser.parse(schema))).decode(new Cursor(data))));
    }

    @Test
    void testALogicalTypeOnTheWrongPhysicalTypeIsIgnored() {
        // The string "ab": its length 2, zigzag 4, then the bytes.
        assertEquals("ab", decode("{\"type\":\"string\",\"logicalType\":\"date\"}", (byte) 4, (byte) 0x61,
                (byte) 0x62));
        // zigzag(7) = 14: an int, not a timestamp.
        assertEquals(7, decode("{\"type\":\"int\",\"logicalType\":\"timestamp-micros\"}", (byte) 14));
        assertArrayEquals(new byte[]{1, 2}, (byte[]) decode(
                "{\"type\":\"fixed\",\"name\":\"f\",\"size\":2,\"logicalType\":\"date\"}", (byte) 1, (byte) 2));
    }

    @Test
    void testALogicalTypeOnItsOwnPhysicalTypeStillApplies() {
        // zigzag(2) = 4: two days after the epoch.
        assertEquals(Instant.parse("1970-01-03T00:00:00Z"), decode("{\"type\":\"int\",\"logicalType\":\"date\"}",
                (byte) 4));
    }

    @Test
    void testAnUnknownTypeNameIsRefused() {
        for (final var schema : List.of("\"strnig\"", "{\"type\":\"foo\",\"logicalType\":\"date\"}",
                "{\"type\":\"record\",\"name\":\"r\",\"fields\":[{\"name\":\"a\",\"type\":\"x\"}]}")) {
            failsWith(Parser.parse(schema), Kind.CORRUPT, "unknown type");
        }
    }

    @Test
    void testARecursiveRecordStillResolvesItsOwnName() {
        // next: branch 1 (n), whose next is branch 0 (null).
        final var inner = new HashMap<String, Object>();
        inner.put("next", null);
        assertEquals(Map.of("next", inner), decode("{\"type\":\"record\",\"name\":\"n\",\"fields\":["
                + "{\"name\":\"next\",\"type\":[\"null\",\"n\"]}]}", (byte) 2, (byte) 0));
    }

    @Test
    void testATableColumnWithAMismatchedLogicalTypeReadsItsValues() {
        final var schema = "{\"type\":\"record\",\"name\":\"r\",\"fields\":[{\"name\":\"s\",\"type\":"
                + "{\"type\":\"string\",\"logicalType\":\"date\"}}]}";
        final var records = new Sink();
        new Encoder(ok(Parser.parse(schema))).encode(records, Map.of("s", "x"));
        final var storage = new MemoryStorage();
        final var location = Location.parse("mem://test/t.avro").value();
        ok(storage.publish(location, BlocksTests.file("[{\"name\":\"s\",\"type\":"
                + "{\"type\":\"string\",\"logicalType\":\"date\"}}]", List.of(Map.entry(1L, records.bytes())))));
        final var table = ok(new AvroReader(AvroOptions.defaults()).read(storage, location, ScanOptions.defaults()));
        assertEquals(DataType.STRING, table.schema().field("s").orElseThrow().type());
        assertEquals(List.of("x"), table.column("s").value().orElseThrow().values());
    }
}

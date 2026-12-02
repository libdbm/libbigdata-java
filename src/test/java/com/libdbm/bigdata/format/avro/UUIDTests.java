package com.libdbm.bigdata.format.avro;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A UUID column in Avro: written as a {@code fixed} of 16 bytes with {@code logicalType: uuid}, and read back as
 * UUID; a {@code string} with {@code logicalType: uuid}, the form other writers use, reads as UUID too.
 */
class UUIDTests {

    private static final Location FILE = Location.parse("mem://test/uuid.avro").value();

    private static final UUID FIRST = UUID.fromString("f79c3e09-677c-4bbd-a479-3f349cb785e7");

    private static final List<UUID> VALUES = Arrays.asList(FIRST, null,
            UUID.fromString("80000000-0000-0000-0000-000000000001"));

    @Test
    void testAUUIDColumnIsAFixedOfSixteenBytesAndReadsBack() {
        final var storage = new MemoryStorage();
        final var table = ok(Table.of("t", List.of(ok(ListColumn.of("u", DataType.UUID, new ArrayList<Object>(VALUES),
                true))), new Schema(List.of(Field.of("u", DataType.UUID)))));
        ok(new AvroWriter(AvroOptions.defaults()).write(storage, FILE, table));
        final var text = ok(new AvroReader(AvroOptions.defaults()).text(storage, FILE));
        assertTrue(text.contains("\"type\":\"fixed\"") && text.contains("\"size\":16")
                && text.contains("\"logicalType\":\"uuid\""), text);
        final var read = ok(new AvroReader(AvroOptions.defaults()).read(storage, FILE, ScanOptions.defaults()));
        assertEquals(DataType.UUID, read.schema().fields().getFirst().type());
        assertEquals(VALUES, read.column(0).values());
        // The records read as UUIDs too.
        assertEquals(FIRST, ok(new AvroReader(AvroOptions.defaults()).read(storage, FILE)).getFirst().get("u"));
    }

    @Test
    void testAStringOfTheUUIDLogicalTypeReadsAsAUUID() {
        final var storage = new MemoryStorage();
        final var schema = "{\"type\":\"record\",\"name\":\"r\",\"fields\":[{\"name\":\"u\",\"type\":[\"null\","
                + "{\"type\":\"string\",\"logicalType\":\"uuid\"}]}]}";
        final var empty = new HashMap<String, Object>();
        empty.put("u", null);
        ok(new AvroWriter(AvroOptions.defaults()).write(storage, FILE, schema, List.of(Map.of("u",
                FIRST.toString().toUpperCase()), empty, Map.of("u", FIRST))));
        final var read = ok(new AvroReader(AvroOptions.defaults()).read(storage, FILE, ScanOptions.defaults()));
        assertEquals(DataType.UUID, read.schema().fields().getFirst().type());
        assertEquals(Arrays.asList(FIRST, null, FIRST), read.column(0).values());
        ok(new AvroWriter(AvroOptions.defaults()).write(storage, FILE, schema, List.of(Map.of("u", "nope"))));
        failsWith(new AvroReader(AvroOptions.defaults()).read(storage, FILE, ScanOptions.defaults()), Kind.CORRUPT,
                "Avro uuid value \"nope\" is not a UUID");
    }
}

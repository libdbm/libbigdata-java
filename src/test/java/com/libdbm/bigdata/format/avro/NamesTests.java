package com.libdbm.bigdata.format.avro;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Avro names: a named type defined twice is CORRUPT on read, as the Avro specification has it; and two columns of
 * one element shape round-trip, since a list's or map's element record is named within its column, so two columns of
 * the same element shape define two records.
 */
class NamesTests {

    private static final Field ITEM = Field.nested("element", DataType.STRUCT, List.of(Field.of("x",
            DataType.INT64)));

    static Field list(final String name) {
        return Field.nested(name, DataType.LIST, List.of(ITEM));
    }

    static Field map(final String name) {
        return Field.nested(name, DataType.MAP, List.of(Field.nested("key_value", DataType.STRUCT, List.of(
                Field.of("key", DataType.STRING, false), ITEM.withName("value"))).withNullable(false)));
    }

    /**
     * One row, over {@link #list} {@code a} and {@code b} and {@link #map} {@code m} and n.
     */
    static Table table() {
        final var schema = new Schema(List.of(list("a"), list("b"), map("m"), map("n")));
        return ok(Table.rows("t", List.of(row()), schema));
    }

    static Map<String, Object> row() {
        return Map.of("a", List.of(Map.of("x", 1L)), "b", List.of(Map.of("x", 2L), Map.of("x", 3L)), "m",
                Map.of("k", Map.of("x", 4L)), "n", Map.of("j", Map.of("x", 5L)));
    }

    @Test
    void testTwoColumnsOfOneElementShapeRoundTrip() {
        final var storage = new MemoryStorage();
        final var location = Location.parse("mem://test/t.avro").value();
        ok(new AvroWriter(AvroOptions.defaults()).write(storage, location, table()));
        final var back = ok(new AvroReader(AvroOptions.defaults()).read(storage, location, ScanOptions.defaults()));
        assertEquals(List.of(row()), back.rows());
    }

    @Test
    void testASchemaThatDefinesANameTwiceIsRefused() {
        final var item = "{\"type\":\"record\",\"name\":\"item\",\"fields\":[{\"name\":\"x\",\"type\":\"long\"}]}";
        final var fields = "[{\"name\":\"a\",\"type\":{\"type\":\"array\",\"items\":" + item + "}},"
                + "{\"name\":\"b\",\"type\":{\"type\":\"array\",\"items\":" + item + "}}]";
        final var storage = new MemoryStorage();
        final var location = Location.parse("mem://test/twice.avro").value();
        ok(storage.publish(location, BlocksTests.file(fields, List.of())));
        failsWith(new AvroReader(AvroOptions.defaults()).read(storage, location, ScanOptions.defaults()),
                Kind.CORRUPT, "twice");
    }
}

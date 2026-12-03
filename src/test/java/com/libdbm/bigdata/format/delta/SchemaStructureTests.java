package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.internal.Schemas;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.math.BigInteger;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.delta.ReaderTests.protocol;
import static com.libdbm.bigdata.format.delta.ReaderTests.read;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.ReaderTests.table;
import static com.libdbm.bigdata.format.delta.ReplayTests.ROOT;
import static com.libdbm.bigdata.format.delta.ReplayTests.commit;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * An append compares the committed and incoming schemas by structure
 * (names, types with decimal precision and scale, nesting, in order), not by JSON text, and decides nullability as
 * Delta Spark and delta-rs do: a nullable column takes non-nullable data, and a non-nullable column takes data
 * declared nullable unless it holds a null. Field metadata is not structure.
 */
@Timeout(60)
class SchemaStructureTests {

    private static final DeltaWriter WRITER = new DeltaWriter(DeltaOptions.defaults());

    /**
     * A table committed by hand as another engine writes it: the schema's keys in another order than this library's,
     * a comment on {@code id}, a non-nullable {@code id}, a decimal, and a struct, an array and a map.
     */
    private static MemoryStorage foreign() {
        final var storage = new MemoryStorage();
        final var text = "{\"fields\":[{\"metadata\":{\"comment\":\"the key\"},\"nullable\":false,\"type\":\"long\","
                + "\"name\":\"id\"},{\"nullable\":true,\"name\":\"price\",\"type\":\"decimal(10,2)\"},"
                + "{\"name\":\"info\",\"nullable\":true,\"type\":{\"fields\":[{\"type\":\"string\",\"name\":\"x\","
                + "\"nullable\":false}],\"type\":\"struct\"}},{\"name\":\"tags\",\"type\":{\"containsNull\":true,"
                + "\"elementType\":\"string\",\"type\":\"array\"},\"nullable\":true},{\"name\":\"attrs\",\"type\":"
                + "{\"valueContainsNull\":true,\"valueType\":\"long\",\"keyType\":\"string\",\"type\":\"map\"},"
                + "\"nullable\":true}],\"type\":\"struct\"}";
        final var metadata = "{\"metaData\":{\"id\":\"t\",\"format\":{\"provider\":\"parquet\",\"options\":{}},"
                + "\"schemaString\":" + quote(text) + ",\"partitionColumns\":[],\"configuration\":{}}}";
        commit(storage, 0, protocol(1, 2, null, null), metadata);
        return storage;
    }

    private static String quote(final String text) {
        return "\"" + text.replace("\"", "\\\"") + "\"";
    }

    /**
     * The schema of {@link #foreign}, as this library builds it, {@code id} and {@code x} of {@code nullable}.
     */
    private static Schema schema(final boolean nullable) {
        return new Schema(List.of(Field.of("id", DataType.INT64, nullable), Field.decimal("price", 10, 2),
                Field.nested("info", DataType.STRUCT, List.of(Field.of("x", DataType.STRING, nullable))),
                Field.nested("tags", DataType.LIST, List.of(Field.of("element", DataType.STRING))),
                Field.nested("attrs", DataType.MAP, List.of(new Field("key_value", DataType.STRUCT, false, Map.of(),
                        null, List.of(Field.of("key", DataType.STRING, false), Field.of("value", DataType.INT64)),
                        null, null, null)))));
    }

    /**
     * One row of {@link #schema}: {@code id} and {@code x} as given.
     */
    private static Map<String, Object> one(final Long id, final String x) {
        final var info = new HashMap<String, Object>();
        info.put("x", x);
        return row("id", id, "price", BigInteger.valueOf(150), "info", info, "tags", List.of("a"), "attrs",
                Map.of("k", 1L));
    }

    @Test
    void testAnAppendToAnotherEnginesKeyOrderSucceeds() {
        final var storage = foreign();
        assertEquals(1L, ok(WRITER.write(storage, ROOT, table(schema(false), List.of(one(1L, "p"))))));
        assertEquals(List.of(1L), read(storage, ScanOptions.defaults()).column("id").value().orElseThrow().values());
        // The comment, metadata, is kept: an append does not rewrite the schema.
        assertEquals(Map.of("comment", "the key"), ok(new DeltaReader(DeltaOptions.defaults()).schema(storage,
                ROOT)).field("id").orElseThrow().metadata());
    }

    @Test
    void testANullableColumnWithoutNullsAppendsToANonNullableOne() {
        final var storage = foreign();
        assertEquals(1L, ok(WRITER.write(storage, ROOT, table(schema(true), List.of(one(1L, "p"))))));
        // The table's schema keeps its non-nullable columns.
        final var schema = ok(new DeltaReader(DeltaOptions.defaults()).schema(storage, ROOT));
        assertFalse(schema.field("id").orElseThrow().nullable());
        assertFalse(schema.field("info").orElseThrow().children().getFirst().nullable());
        // And streamed.
        final var stream = Stream.<Result<Table, ErrorDetails>>of(Result.ok(table(schema(true),
                List.of(one(2L, "q")))));
        assertEquals(2L, ok(WRITER.write(storage, ROOT, schema(true), stream)));
    }

    @Test
    void testANonNullableColumnRefusesANull() {
        final var storage = foreign();
        final var message = "Delta NOT NULL constraint violated on " + ROOT + ": 1 row(s) hold a null in "
                + "non-nullable column \"";
        failsWith(WRITER.write(storage, ROOT, table(schema(true), List.of(one(1L, "p"), one(null, "q")))),
                Kind.INVALID, message + "id\": no data was committed");
        failsWith(WRITER.write(storage, ROOT, table(schema(true), List.of(one(1L, null)))), Kind.INVALID,
                message + "info.x\": no data was committed");
        final var stream = Stream.<Result<Table, ErrorDetails>>of(Result.ok(table(schema(true),
                List.of(one(null, "p")))));
        failsWith(WRITER.write(storage, ROOT, schema(true), stream), Kind.INVALID, message + "id\"");
        assertEquals(List.of(0L), ok(new DeltaLog(storage, ROOT).versions()));
        try (var entries = storage.list(ROOT, true)) {
            assertEquals(0, entries.filter(entry -> ok(entry).location().name().endsWith(".parquet")).count());
        }
    }

    @Test
    void testANonNullableColumnAppendsToANullableOne() {
        final var storage = new MemoryStorage();
        final var loose = new Schema(List.of(Field.of("id", DataType.INT64)));
        ok(WRITER.write(storage, ROOT, table(loose, List.of(row("id", 1L)))));
        final var strict = new Schema(List.of(Field.of("id", DataType.INT64, false)));
        assertEquals(1L, ok(WRITER.write(storage, ROOT, table(strict, List.of(row("id", 2L))))));
        assertTrue(ok(new DeltaReader(DeltaOptions.defaults()).schema(storage, ROOT)).field("id")
                .orElseThrow().nullable());
    }

    @Test
    void testAStreamedAppendConflictsWhenAColumnBecomesNonNullable() {
        final var storage = new MemoryStorage();
        final var loose = new Schema(List.of(Field.of("id", DataType.INT64)));
        ok(WRITER.write(storage, ROOT, table(loose, List.of(row("id", 1L)))));
        final var log = new DeltaLog(storage, ROOT);
        final var metadata = ok(log.snapshot(null, null)).metadata();
        final var strict = new Schema(List.of(Field.of("id", DataType.INT64, false)));
        // The first batch is checked against the nullable column; a commit then makes it non-nullable.
        final var batches = Stream.of(2L, 3L).map(id -> {
            if (id == 3L) {
                ok(log.commit(1, List.of(new DeltaLog.Metadata(metadata.id(), null, Schemas.toJSON(strict),
                        List.of(), Map.of(), 0L))));
            }
            return Result.<Table, ErrorDetails>ok(table(loose, List.of(row("id", id))));
        });
        failsWith(WRITER.write(storage, ROOT, loose, batches), Kind.CONFLICT, "Delta write aborted on " + ROOT
                + ": a concurrent commit changed the table's non-nullable columns since this write checked its rows "
                + "(retry the write)");
    }

    @Test
    void testAStructuralMismatchKeepsItsMessage() {
        final var base = new Schema(List.of(Field.of("id", DataType.INT64), Field.decimal("d", 10, 2)));
        final var others = List.of(
                new Schema(List.of(Field.of("id", DataType.STRING), Field.decimal("d", 10, 2))),
                new Schema(List.of(Field.of("id", DataType.INT64), Field.decimal("d", 12, 2))),
                new Schema(List.of(Field.of("id", DataType.INT64), Field.decimal("d", 10, 3))),
                new Schema(List.of(Field.decimal("d", 10, 2), Field.of("id", DataType.INT64))),
                new Schema(List.of(Field.of("ID", DataType.INT64), Field.decimal("d", 10, 2))),
                new Schema(List.of(Field.of("id", DataType.INT64))));
        for (final var other : others) {
            final var storage = new MemoryStorage();
            ok(WRITER.write(storage, ROOT, Table.empty("t", base)));
            final var incoming = Table.empty("t", other);
            final var error = failsWith(WRITER.write(storage, ROOT, incoming), Kind.SCHEMA);
            assertEquals("Delta append schema mismatch for " + ROOT + ":\n  committed: " + Schemas.toJSON(base)
                    + "\n  incoming:  " + Schemas.toJSON(other), error.message(), other.toString());
        }
    }

    @Test
    void testAnOverwriteCarriesMetadataAcrossKeyOrder() {
        final var previous = "{\"fields\":[{\"metadata\":{\"comment\":\"k\"},\"nullable\":false,\"type\":"
                + "\"long\",\"name\":\"id\"}],\"type\":\"struct\"}";
        final var incoming = Schemas.toJSON(new Schema(List.of(Field.of("id", DataType.INT64, false))));
        assertEquals(Map.of("comment", "k"), Schemas.fromJSON(Schemas.carry(previous, incoming)).field("id")
                .orElseThrow().metadata());
        // A change of nullability is a change of the column: its metadata stays behind.
        final var loose = Schemas.toJSON(new Schema(List.of(Field.of("id", DataType.INT64))));
        assertEquals(Map.of(), Schemas.fromJSON(Schemas.carry(previous, loose)).field("id").orElseThrow()
                .metadata());
    }

    @Test
    void testNestedStructureIsCompared() {
        final var list = new Schema(List.of(Field.nested("v", DataType.LIST, List.of(Field.of("element",
                DataType.INT64)))));
        final var other = new Schema(List.of(Field.nested("v", DataType.LIST, List.of(Field.of("element",
                DataType.INT32)))));
        final var struct = new Schema(List.of(Field.nested("v", DataType.STRUCT, Arrays.asList(Field.of("a",
                DataType.INT64), Field.of("b", DataType.INT64)))));
        final var swapped = new Schema(List.of(Field.nested("v", DataType.STRUCT, List.of(Field.of("b",
                DataType.INT64), Field.of("a", DataType.INT64)))));
        assertFalse(Schemas.sameStructure(Schemas.toJSON(list), Schemas.toJSON(other)));
        assertFalse(Schemas.sameStructure(Schemas.toJSON(struct), Schemas.toJSON(swapped)));
        assertTrue(Schemas.sameStructure(Schemas.toJSON(struct), Schemas.toJSON(struct)));
    }
}

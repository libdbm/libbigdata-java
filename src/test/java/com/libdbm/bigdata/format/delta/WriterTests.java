package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaLog.Metadata;
import com.libdbm.bigdata.format.delta.DeltaLog.Protocol;
import com.libdbm.bigdata.format.delta.DeltaLog.Remove;
import com.libdbm.bigdata.format.delta.DeltaLog.Vector;
import com.libdbm.bigdata.format.delta.internal.Schemas;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.reflect.Method;
import java.math.BigInteger;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.ids;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.FixtureTests.read;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.ReaderTests.table;
import static com.libdbm.bigdata.format.delta.ReplayTests.fixtures;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link DeltaWriter#write(com.libdbm.bigdata.storage.Storage, Location, Table)}, the whole-table writer:
 * write and read, append schema validation, an overwrite with a new schema, a write surviving NaN and infinities, a
 * nested table written here reading back, the add's statistics (the decimal bound a number), and secure identifiers;
 * a write to a table declaring a column mapping its protocol cannot hold UNSUPPORTED, every core type round-trips, the options checked first, an
 * unsupported protocol, an overwrite's tombstones and metadata, the checkpoint every tenth version, the staged file
 * removed or kept by the commit's outcome, and the table properties the commit checks.
 */
@Timeout(60)
class WriterTests {

    private static final DeltaWriter WRITER = new DeltaWriter(DeltaOptions.defaults());

    private static final DeltaWriter OVERWRITE = new DeltaWriter(DeltaOptions.builder()
            .mode(DeltaWriteMode.OVERWRITE).build());

    private static final Schema ID_NAME = new Schema(List.of(Field.of("id", DataType.INT64, false),
            Field.of("name", DataType.STRING, false)));

    @TempDir
    Path directory;

    /**
     * A table of an {@code id} and a {@code name} {@code n<id>} per id.
     */
    static Table ids(final long... values) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (final var value : values) {
            rows.add(row("id", value, "name", "n" + value));
        }
        return table(ID_NAME, rows);
    }

    /**
     * One column {@code id} of {@code values}.
     */
    static Table only(final long... values) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (final var value : values) {
            rows.add(row("id", value));
        }
        return table(new Schema(List.of(Field.of("id", DataType.INT64, false))), rows);
    }

    /**
     * The actions of commit {@code version}, decoded.
     */
    static List<Map<?, ?>> actions(final Path table, final long version) throws IOException {
        final var file = table.resolve("_delta_log/" + String.format("%020d", version) + ".json");
        final var out = new ArrayList<Map<?, ?>>();
        for (final var line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
            out.add((Map<?, ?>) ok(JSON.parse(line, true)));
        }
        return out;
    }

    /**
     * The decoded {@code stats} of the first {@code add} of version 0.
     */
    static Map<?, ?> stats(final Path table) throws IOException {
        for (final var action : actions(table, 0)) {
            if (action.get("add") instanceof Map<?, ?> add) {
                return (Map<?, ?>) ok(JSON.parse((String) add.get("stats"), true));
            }
        }
        throw new AssertionError("no add action");
    }

    private Path path() {
        return directory.resolve("tbl");
    }

    private Long write(final DeltaWriter writer, final Table table) {
        return ok(writer.write(LOCAL, location(path()), table));
    }

    private List<Path> parts() throws IOException {
        try (var files = Files.list(path())) {
            return files.filter(file -> file.getFileName().toString().endsWith(".parquet")).toList();
        }
    }

    private DeltaLog log() {
        return new DeltaLog(LOCAL, location(path()));
    }

    @Test
    void testARowLevelChangeIsDeltaMutationsAlone() {
        // Row-level changes are DeltaMutations': the writer writes, and changes the schema and properties.
        final var names = Arrays.stream(DeltaWriter.class.getMethods())
                .filter(method -> method.getDeclaringClass() == DeltaWriter.class).map(Method::getName).distinct()
                .toList();
        assertTrue(names.contains("write"), names.toString());
        assertTrue(names.stream().noneMatch(List.of("delete", "update", "merge")::contains), names.toString());
        assertTrue(Arrays.stream(DeltaMutations.class.getMethods()).map(Method::getName).toList()
                .containsAll(List.of("delete", "update", "merge")));
    }

    @Nested
    class DeltaWriteRead {

        @Test
        void testCreateThenReadRoundTrips() {
            assertEquals(0L, write(WRITER, ids(1, 2, 3)));
            final var table = read(path(), null);
            assertEquals(3, table.size());
            assertEquals(List.of(1L, 2L, 3L), table.column("id").value().orElseThrow().values());
            assertEquals(List.of("n1", "n2", "n3"), table.column("name").value().orElseThrow().values());
            assertEquals(DataType.INT64, table.column("id").value().orElseThrow().type());
        }

        @Test
        void testAppendAccumulatesFilesTimeTravelSeesEachVersion() {
            assertEquals(0L, write(WRITER, ids(1, 2)));
            assertEquals(1L, write(WRITER, ids(3, 4)));
            final var latest = read(path(), null);
            assertEquals(4, latest.size());
            assertEquals(List.of(1L, 2L, 3L, 4L), FixtureTests.ids(latest));
            final var first = read(path(), 0L);
            assertEquals(2, first.size());
            assertEquals(List.of(1L, 2L), first.column("id").value().orElseThrow().values());
        }

        @Test
        void testOverwriteReplacesAllData() {
            write(WRITER, ids(1, 2, 3));
            write(OVERWRITE, ids(9));
            assertEquals(List.of(9L), read(path(), null).column("id").value().orElseThrow().values());
        }
    }

    @Nested
    class AppendSchemaValidation {

        @Test
        void testAMatchingSchemaAppendSucceeds() {
            write(WRITER, ids(0, 1));
            write(WRITER, ids(2, 3));
            assertEquals(4, read(path(), null).size());
        }

        @Test
        void testAMismatchedSchemaAppendThrows() {
            write(WRITER, ids(0, 1));
            final var wide = table(new Schema(List.of(Field.of("id", DataType.INT64, false),
                    Field.of("extra", DataType.INT64, false))), List.of(row("id", 2L, "extra", 2L)));
            failsWith(WRITER.write(LOCAL, location(path()), wide), Kind.SCHEMA);
            assertEquals(2, read(path(), null).size());
        }

        @Test
        void testAnAppendRevalidatesSchemaAgainstTheLatestSnapshotAtCommitTime() throws IOException {
            write(WRITER, ids(0, 1));
            // An external writer evolves the schema in a metadata-only commit at version 1; the append claims
            // version 2, so it must revalidate against that latest snapshot.
            final var wide = new Schema(List.of(Field.of("id", DataType.INT64, false),
                    Field.of("extra", DataType.INT64, false)));
            ok(log().commit(1, List.of(new Metadata("external", null, Schemas.toJSON(wide), List.of(), Map.of(),
                    0L))));
            final var error = failsWith(WRITER.write(LOCAL, location(path()), ids(2, 3)), Kind.SCHEMA);
            assertEquals("Delta append schema mismatch for " + location(path()) + ":\n  committed: "
                    + Schemas.toJSON(wide) + "\n  incoming:  " + Schemas.toJSON(ID_NAME), error.message());
            // The rejected append leaves no orphaned data file: only version 0's remains.
            assertEquals(1, parts().size());
        }
    }

    @Nested
    class DeltaOverwriteWithANewSchema {

        @Test
        void testOverwriteReplacesTheSchemaAndReadsBackCorrectly() {
            write(WRITER, only(1, 2));
            final var names = table(new Schema(List.of(Field.of("name", DataType.STRING, false))),
                    List.of(row("name", "x"), row("name", "y")));
            write(OVERWRITE, names);
            final var table = read(path(), null);
            assertEquals(List.of("name"), table.schema().names());
            assertEquals(List.of("x", "y"), table.column("name").value().orElseThrow().values());
        }
    }

    @Nested
    class DeltaWriteSurvivesNaNInf {

        @Test
        void testWriteDoesNotThrowAndTheColumnRoundTrips() {
            final var column = ok(FloatColumn.of("f", DataType.FLOAT64, Arrays.asList(1.0, Double.NaN, 3.0)));
            write(WRITER, ok(Table.of("t", List.of(column), new Schema(List.of(Field.of("f", DataType.FLOAT64))))));
            final var back = read(path(), null).column("f").value().orElseThrow().values();
            assertEquals(1.0, back.getFirst());
            assertTrue(((Double) back.get(1)).isNaN());
            assertEquals(3.0, back.get(2));
        }
    }

    @Nested
    class DeltaFixtures {

        private static List<Map<String, Object>> sorted(final Table table) {
            final var rows = new ArrayList<>(table.rows());
            rows.sort((first, second) -> Long.compare((Long) first.get("id"), (Long) second.get("id")));
            return rows;
        }

        @Test
        void testANestedTableWrittenHereReadsBack() throws IOException, URISyntaxException {
            final var source = read(fixtures().resolve("rs_nested"), null);
            write(WRITER, source);
            assertEquals(sorted(source), sorted(read(path(), null)));
            // Nested columns carry no statistics: Spark keeps a struct's per leaf and none for an array or map.
            assertEquals(Map.of("id", 0L), stats(path()).get("nullCount"));
        }
    }

    @Nested
    class PartitionValueSerialization {

        @Test
        void testAddStatsSerializeDateTimestampDecimalAsTypedStrings() throws IOException {
            final var schema = new Schema(List.of(Field.of("d", DataType.DATE, false),
                    Field.of("ts", DataType.TIMESTAMP, false), Field.decimal("amt", 10, 2).withNullable(false)));
            write(WRITER, table(schema, List.of(
                    row("d", Instant.parse("2024-01-15T00:00:00Z"), "ts", Instant.parse("2024-01-15T10:30:00Z"),
                            "amt", BigInteger.valueOf(12345)),
                    row("d", Instant.parse("2024-02-20T00:00:00Z"), "ts", Instant.parse("2024-02-20T08:05:00Z"),
                            "amt", BigInteger.valueOf(99)))));
            final var stats = stats(path());
            final var min = (Map<?, ?>) stats.get("minValues");
            final var max = (Map<?, ?>) stats.get("maxValues");
            assertEquals("2024-01-15", min.get("d"));
            assertEquals("2024-02-20", max.get("d"));
            assertTrue(((String) min.get("ts")).startsWith("2024-01-15T10:30"));
            assertTrue(((String) max.get("ts")).startsWith("2024-02-20T08:05"));
            // A JSON number, read back as the double it names.
            assertEquals(0.99, min.get("amt"));
            assertEquals(123.45, max.get("amt"));
            final var text = Files.readString(path().resolve("_delta_log/" + "0".repeat(20) + ".json"));
            assertTrue(text.contains("\\\"amt\\\":0.99}") && text.contains("\\\"amt\\\":123.45}"), text);
        }

        @Test
        void testAddStatsUseCodePointOrderAndOmitInfinity() throws IOException {
            final var schema = new Schema(List.of(Field.of("s", DataType.STRING, false),
                    Field.of("x", DataType.FLOAT64, false)));
            write(WRITER, table(schema, List.of(row("s", "！", "x", 1.0),
                    row("s", "😀", "x", Double.POSITIVE_INFINITY))));
            final var stats = stats(path());
            assertEquals("😀", ((Map<?, ?>) stats.get("maxValues")).get("s"));
            assertEquals(1.0, ((Map<?, ?>) stats.get("minValues")).get("x"));
            // JSON has no infinity, so the bound is left out.
            assertFalse(((Map<?, ?>) stats.get("maxValues")).containsKey("x"));
        }
    }

    @Nested
    class SecureIdentifiers {

        private static String part(final Path table) throws IOException {
            try (var files = Files.list(table)) {
                final var name = files.map(file -> file.getFileName().toString())
                        .filter(file -> file.endsWith(".parquet")).findFirst().orElseThrow();
                assertTrue(name.matches("part-00000-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
                        + "\\.parquet"), name);
                return name;
            }
        }

        @Test
        void testTwoVersion0DeltaWritesGetDistinctPartFileUUIDs() throws IOException {
            ok(WRITER.write(LOCAL, location(directory.resolve("a")), ids(1)));
            ok(WRITER.write(LOCAL, location(directory.resolve("b")), ids(1)));
            assertNotEquals(part(directory.resolve("a")), part(directory.resolve("b")));
        }
    }

    @Nested
    class Added {

        @Test
        void testEveryCoreTypeRoundTrips() {
            final var schema = new Schema(List.of(Field.of("i8", DataType.INT8), Field.of("i16", DataType.INT16),
                    Field.of("i32", DataType.INT32), Field.of("i64", DataType.INT64),
                    Field.of("f32", DataType.FLOAT32), Field.of("f64", DataType.FLOAT64),
                    Field.of("b", DataType.BOOLEAN), Field.of("s", DataType.STRING), Field.of("bin", DataType.BINARY),
                    Field.of("d", DataType.DATE), Field.of("ts", DataType.TIMESTAMP), Field.of("t", DataType.TIME),
                    Field.decimal("dec", 20, 3),
                    Field.nested("st", DataType.STRUCT, List.of(Field.of("x", DataType.INT64),
                            Field.of("y", DataType.STRING))),
                    Field.nested("l", DataType.LIST, List.of(Field.of("element", DataType.INT64))),
                    Field.nested("m", DataType.MAP, List.of(Field.nested("key_value", DataType.STRUCT,
                            List.of(Field.of("key", DataType.STRING, false), Field.of("value", DataType.FLOAT64)))))));
            final var full = new LinkedHashMap<String, Object>();
            full.put("i8", -8L);
            full.put("i16", 1600L);
            full.put("i32", -320000L);
            full.put("i64", 9007199254740993L);
            full.put("f32", 1.5);
            full.put("f64", -0.25);
            full.put("b", true);
            full.put("s", "😀 text");
            full.put("bin", new byte[]{0, 1, (byte) 255});
            full.put("d", Instant.parse("1969-12-31T00:00:00Z"));
            full.put("ts", Instant.parse("2024-01-15T10:30:00.000007Z"));
            full.put("t", Duration.ofHours(13).plusNanos(5_000));
            full.put("dec", new Decimal(new BigInteger("-12345678901234567"), 3));
            final var struct = new HashMap<String, Object>();
            struct.put("x", 7L);
            struct.put("y", null);
            full.put("st", struct);
            full.put("l", Arrays.asList(1L, null, 3L));
            full.put("m", Map.of("k", 2.5));
            final var empty = new LinkedHashMap<String, Object>();
            schema.names().forEach(name -> empty.put(name, null));
            write(WRITER, table(schema, List.of(full, empty)));
            final var back = read(path(), null);
            assertEquals(schema.fields().stream().map(field -> field.name() + ":" + field.type()).toList(),
                    back.schema().fields().stream().map(field -> field.name() + ":" + field.type()).toList());
            final var rows = back.rows();
            for (final var name : schema.names()) {
                if (full.get(name) instanceof byte[] bytes) {
                    assertArrayEquals(bytes, (byte[]) rows.getFirst().get(name), name);
                } else {
                    assertEquals(full.get(name), rows.getFirst().get(name), name);
                }
                assertNull(rows.get(1).get(name), name);
            }
            assertEquals(Field.decimal("dec", 20, 3), back.schema().field("dec").orElseThrow());
        }

        @Test
        void testOptionsAreCheckedBeforeStorageIsTouched() {
            final var storage = new MemoryStorage();
            final var root = Location.parse("mem://test/table").value();
            failsWith(new DeltaWriter(DeltaOptions.builder().retries(0).build()).write(storage, root, ids(1)),
                    Kind.INVALID, "DeltaOptions.retries must be at least 1 (got 0)");
            assertFalse(ok(new DeltaLog(storage, root).exists()));
        }

        @Test
        void testAColumnMappingItsProtocolCannotHoldIsUnsupported() throws IOException {
            final var physical = new Schema(List.of(Field.of("id", DataType.INT64, false)
                    .withMetadata(Map.of(Schemas.PHYSICAL, "col-1"))));
            final Map<String, Protocol> forms = new LinkedHashMap<>();
            // The legacy form Databricks and Spark 3.x write, whose writer version implies features this library
            // cannot honour; a mode the protocol does not declare; and the table-features form without the feature.
            // The table-features form listing it is written (MappingTests).
            forms.put("unsupported minWriterVersion 5", new Protocol(2, 5, null, null));
            forms.put("it declares delta.columnMapping.mode=name, which its protocol (1,2) cannot hold",
                    new Protocol(1, 2, null, null));
            forms.put("it declares delta.columnMapping.mode=name, which its protocol (3,7) cannot hold",
                    new Protocol(3, 7, List.of("columnMapping"), List.of()));
            var index = 0;
            for (final var form : forms.entrySet()) {
                final var root = location(directory.resolve("mapped" + index++));
                final var log = new DeltaLog(LOCAL, root);
                ok(log.commit(0, List.of(form.getValue(), new Metadata("t", null, Schemas.toJSON(physical),
                        List.of(), Map.of(Schemas.MODE, "name"), null))));
                for (final var writer : List.of(WRITER, OVERWRITE)) {
                    failsWith(writer.write(LOCAL, root, only(1)), Kind.UNSUPPORTED, "Cannot mutate Delta table "
                            + root + ": " + form.getKey());
                }
                assertEquals(List.of(0L), ok(log.versions()));
                try (var files = Files.list(Path.of(root.toString()))) {
                    assertEquals(List.of("_delta_log"), files.map(file -> file.getFileName().toString()).toList());
                }
            }
        }

        @Test
        void testAnAppendWithoutTheCommittedPartitioningIsASchemaError() throws IOException {
            write(WRITER, ids(1));
            final var metadata = ok(log().snapshot(null, null)).metadata();
            ok(log().commit(1, List.of(new Metadata(metadata.id(), null, metadata.schema(), List.of("name"),
                    Map.of(), 0L))));
            failsWith(WRITER.write(LOCAL, location(path()), ids(2)), Kind.SCHEMA, "Delta append partitioning "
                    + "mismatch for " + location(path()) + ": committed partitionColumns [name] vs incoming [] (use "
                    + "overwrite to change partitioning)");
            assertEquals(1, parts().size());
        }

        @Test
        void testAnUnsupportedProtocolIsRefusedAndItsStagedFileRemoved() throws IOException {
            write(WRITER, ids(1));
            ok(log().commit(1, List.of(new Protocol(1, 3, null, null))));
            failsWith(WRITER.write(LOCAL, location(path()), ids(2)), Kind.UNSUPPORTED, "Cannot mutate Delta table "
                    + location(path()) + ": unsupported minWriterVersion 3");
            assertEquals(1, parts().size());
        }

        @Test
        void testAnOverwriteTombstonesEachFileWithItsVector() throws IOException {
            write(WRITER, ids(1, 2));
            final var live = ok(log().snapshot(null, null)).files().getFirst();
            // Version 1 gives the file a deletion vector, which nothing here loads.
            final var vector = new Vector("u", "ab^-aqEH.-t@S}K{vb[*k^", null, 34, 1);
            ok(log().commit(1, List.of(new Remove(live.path(), 0L, true, null), live.with(vector))));
            write(OVERWRITE, ids(9));
            final var removes = actions(path(), 2).stream().filter(action -> action.containsKey("remove"))
                    .map(action -> (Map<?, ?>) action.get("remove")).toList();
            assertEquals(1, removes.size());
            assertEquals(live.path(), removes.getFirst().get("path"));
            assertInstanceOf(Map.class, removes.getFirst().get("deletionVector"));
            final var files = ok(log().snapshot(null, null)).files();
            assertEquals(1, files.size());
            assertEquals(List.of(9L), read(path(), null).column("id").value().orElseThrow().values());
        }

        @Test
        void testAnOverwriteKeepsTheTablesIdentity() throws IOException {
            write(WRITER, ids(1));
            final var created = ok(log().snapshot(null, null)).metadata();
            // The same schema replaces no metadata.
            write(OVERWRITE, ids(2));
            assertTrue(actions(path(), 1).stream().noneMatch(action -> action.containsKey("metaData")));
            // A new schema replaces it, keeping the id, name, configuration and creation time.
            write(OVERWRITE, only(3));
            final var replaced = ok(log().snapshot(null, null)).metadata();
            assertEquals(created.id(), replaced.id());
            assertEquals(created.name(), replaced.name());
            assertEquals(created.configuration(), replaced.configuration());
            assertEquals(created.created(), replaced.created());
            assertEquals(Schemas.toJSON(new Schema(List.of(Field.of("id", DataType.INT64, false)))),
                    replaced.schema());
        }

        @Test
        void testTheTableIsCreatedAtProtocol12() throws IOException {
            write(WRITER, ids(1));
            assertEquals(Optional.of(new Protocol(1, 2, null, null)), ok(log().snapshot(null, null)).protocol());
            final var add = (Map<?, ?>) actions(path(), 0).get(3).get("add");
            assertEquals(Files.size(path().resolve((String) add.get("path"))), add.get("size"));
            assertEquals(true, add.get("dataChange"));
        }

        @Test
        void testEveryTenthVersionIsCheckpointed() {
            for (var i = 0; i <= 10; i++) {
                write(WRITER, ids(i));
            }
            assertTrue(Files.exists(path().resolve("_delta_log/" + String.format("%020d", 10)
                    + ".checkpoint.parquet")));
            assertFalse(Files.exists(path().resolve("_delta_log/" + String.format("%020d", 0)
                    + ".checkpoint.parquet")));
            assertEquals(11, read(path(), null).size());
        }

        @Test
        void testAFailedCommitRemovesItsStagedFileAndAnIndeterminateOneKeepsIt() {
            final var root = Location.parse("mem://test/table").value();
            for (final var kind : List.of(Kind.IO, Kind.INDETERMINATE)) {
                final Fault fault = (operation, location) -> operation == Fault.Operation.PUBLISH
                        ? Optional.of(new Fault.Injection(new ErrorDetails(kind, "injected"), false))
                        : Optional.empty();
                final var storage = new MemoryStorage(fault);
                failsWith(WRITER.write(storage, root, ids(1)), kind);
                try (var entries = storage.list(root)) {
                    final var parts = entries.map(Result::value).filter(entry -> entry.location().name()
                            .endsWith(".parquet")).count();
                    assertEquals(kind == Kind.INDETERMINATE ? 1 : 0, parts, kind.name());
                }
            }
        }

        @Test
        void testAFailureAfterStagingBeforeTheCommitRemovesTheStagedFile() {
            final var root = Location.parse("mem://test/table").value();
            final Fault fault = (operation, location) -> operation == Fault.Operation.STAT
                    && location.name().endsWith(".parquet")
                            ? Optional.of(new Fault.Injection(new ErrorDetails(Kind.IO, "injected"), false))
                            : Optional.empty();
            final var storage = new MemoryStorage(fault);
            failsWith(WRITER.write(storage, root, ids(1)), Kind.IO, "injected");
            try (var entries = storage.list(root)) {
                assertEquals(List.of(), entries.map(Result::value).toList());
            }
        }

        @Test
        void testATableDeclaringInvariantsNeedsAnEvaluator() throws IOException {
            write(WRITER, only(1));
            final var schema = new Schema(List.of(Field.of("id", DataType.INT64, false)
                    .withMetadata(Map.of("delta.invariants", "{\"expression\":{\"expression\":\"id > 0\"}}"))));
            ok(log().commit(1, List.of(new Metadata("t", null, Schemas.toJSON(schema), List.of(), Map.of(), 0L))));
            failsWith(WRITER.write(LOCAL, location(path()), only(2)), Kind.UNSUPPORTED, "column(s) id declare "
                    + "delta.invariants");
            final var counting = new DeltaWriter(DeltaOptions.builder()
                    .invariants((table, predicate) -> Result.ok(predicate.equals("id > 0")
                            ? table.column("id").value().orElseThrow().values().stream().filter(id -> (Long) id <= 0)
                                    .count()
                            : -1L))
                    .build());
            failsWith(counting.write(LOCAL, location(path()), only(5, 0, -1)), Kind.INVALID, "Delta invariant "
                    + "violated on " + location(path()) + ": 2 row(s) fail \"id > 0\" (declared by column \"id\"): no "
                    + "data was committed");
            assertEquals(2L, ok(counting.write(LOCAL, location(path()), only(5))));
            assertEquals(List.of(1L, 5L), FixtureTests.ids(read(path(), null)));
            assertEquals(2, parts().size());
        }

        @Test
        void testAnAppendOnlyTableRefusesAnOverwrite() {
            write(WRITER, only(1));
            final var metadata = ok(log().snapshot(null, null)).metadata();
            ok(log().commit(1, List.of(new Metadata(metadata.id(), null, metadata.schema(), List.of(),
                    Map.of("delta.appendOnly", "true"), 0L))));
            failsWith(OVERWRITE.write(LOCAL, location(path()), only(2)), Kind.DENIED, "delta.appendOnly=true");
            assertEquals(2L, write(WRITER, only(3)));
        }
    }
}

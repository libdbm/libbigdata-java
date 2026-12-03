package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.iceberg.internal.Backends;
import com.libdbm.bigdata.format.iceberg.internal.Manifests;
import com.libdbm.bigdata.format.iceberg.internal.Paths;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Manifest;
import com.libdbm.bigdata.format.iceberg.internal.Schemas;
import com.libdbm.bigdata.format.parquet.internal.reader.Footer;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.TimestampType;
import com.libdbm.bigdata.format.parquet.internal.thrift.TimeUnit;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;

import static com.libdbm.bigdata.format.iceberg.Handmade.table;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link IcebergWriter}'s whole-table write: create, append and overwrite. A write/read round-trip, snapshot ids and
 * schema changes across writes, failing closed on corrupt metadata, schema requiredness decided by the rows, a
 * dangling {@code current-schema-id} refused, and metadata over the size ceiling never published. Also: the metadata a
 * create, an append and an overwrite publish; the format versions written, nullability and timestamp types on append;
 * the append CONFLICT.
 */
@Timeout(60)
class WriterTests {

    private static final IcebergOptions DEFAULTS = IcebergOptions.defaults();
    private static final IcebergOptions OVERWRITE = DEFAULTS.toBuilder().mode(IcebergWriteMode.OVERWRITE).build();
    private static final IcebergWriter WRITER = new IcebergWriter(DEFAULTS);
    private static final ScanOptions WHOLE = ScanOptions.defaults();

    private static final Field ID = Field.of("id", DataType.INT64, false);
    private static final Field NAME = Field.of("name", DataType.STRING, false);

    /**
     * Required {@code id} and {@code name}, each name {@code n<id>} unless given.
     */
    static Table rows(final List<Long> ids, final List<String> names) {
        return table(List.of(ID, NAME), List.of(ids, names != null ? names : ids.stream().map(id -> "n" + id)
                .toList()));
    }

    static Table rows(final List<Long> ids) {
        return rows(ids, null);
    }

    /**
     * Each row's {@code id} to its {@code name}.
     */
    static Map<Object, Object> read(final Storage storage, final Location root) {
        final var out = new LinkedHashMap<Object, Object>();
        for (final var row : ok(new IcebergReader(DEFAULTS).read(storage, root, WHOLE)).rows()) {
            out.put(row.get("id"), row.get("name"));
        }
        return out;
    }

    /**
     * The current metadata's JSON.
     */
    static IcebergMetadata current(final Storage storage, final Location root) {
        return ok(IcebergCatalog.filesystem().current(storage, root, false)).orElseThrow();
    }

    /**
     * Publishes the current metadata, as {@code edit} changes a mutable copy of it, as the next version.
     */
    @SuppressWarnings("unchecked")
    static void edit(final Storage storage, final Location root, final Consumer<Map<String, Object>> edit) {
        final var metadata = current(storage, root);
        final var json = (Map<String, Object>) ok(JSON.parse(JSON.write(metadata.json()), true));
        edit.accept(json);
        final var next = ok(ok(root.child("metadata")).child(Backends.name(metadata.version() + 1)));
        ok(storage.publish(next, JSON.write(json).getBytes(StandardCharsets.UTF_8)));
    }

    /**
     * The names of the files under {@code root}'s {@code directory}.
     */
    static List<String> files(final Storage storage, final Location root, final String directory) {
        try (var entries = storage.list(ok(root.child(directory)), false)) {
            return entries.map(entry -> ok(entry).location().name()).sorted().toList();
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> schema(final IcebergMetadata metadata, final int index) {
        return (Map<String, Object>) ((List<Object>) metadata.json().get("schemas")).get(index);
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> list(final IcebergMetadata metadata, final String key) {
        return (List<Map<String, Object>>) metadata.json().get(key);
    }

    /**
     * The manifest-list records of the current snapshot.
     */
    private static List<Manifest> manifests(final Storage storage, final Location root) {
        final var snapshots = list(current(storage, root), "snapshots");
        final var path = Paths.confined(storage, root, (String) snapshots.getLast().get("manifest-list"), false);
        try (var records = Manifests.list(storage, path, AvroOptions.defaults())) {
            return records.toList();
        }
    }

    /**
     * A write/read round-trip, on local storage under the default (locked) backend.
     */
    @Nested
    class RoundTrip {

        private final LocalStorage storage = new LocalStorage();
        private Location root;

        @BeforeEach
        void setup(@TempDir final Path directory) {
            root = Location.file(directory.resolve("t").toString());
        }

        @Test
        void testCreateThenRead() {
            assertEquals(0L, ok(WRITER.write(storage, root, rows(List.of(1L, 2L, 3L)))));
            assertEquals(Map.of(1L, "n1", 2L, "n2", 3L, "n3"), read(storage, root));
        }

        @Test
        void testAppendAccumulatesAcrossSnapshots() {
            ok(WRITER.write(storage, root, rows(List.of(1L, 2L, 3L))));
            assertEquals(1L, ok(WRITER.write(storage, root, rows(List.of(4L, 5L)))));
            assertEquals(Map.of(1L, "n1", 2L, "n2", 3L, "n3", 4L, "n4", 5L, "n5"), read(storage, root));
        }

        @Test
        void testOverwriteReplacesVisibleData() {
            ok(WRITER.write(storage, root, rows(List.of(1L, 2L, 3L))));
            ok(new IcebergWriter(OVERWRITE).write(storage, root, rows(List.of(9L), List.of("z"))));
            assertEquals(Map.of(9L, "z"), read(storage, root));
        }
    }

    /**
     * Snapshot ids across snapshots, and the schema an append and an overwrite may take.
     */
    @Nested
    class Concurrency {

        private final MemoryStorage storage = new MemoryStorage();
        private final Location root = ok(Location.parse("mem://test/t"));

        @Test
        void testSnapshotIdsArePositiveAndDistinctAcrossSnapshots() {
            for (final var id : List.of(0L, 1L, 2L)) {
                ok(WRITER.write(storage, root, rows(List.of(id))));
            }
            final var ids = list(current(storage, root), "snapshots").stream().map(s -> (Long) s.get("snapshot-id"))
                    .toList();
            assertEquals(3, ids.size());
            assertEquals(3, new HashSet<>(ids).size());
            assertTrue(ids.stream().allMatch(id -> id > 0));
        }

        @Test
        void testAppendWithAMismatchedSchemaIsRejectedLeavingTheTableUnchanged() {
            ok(WRITER.write(storage, root, rows(List.of(1L, 2L, 3L))));
            final var before = files(storage, root, "data");
            final var wrong = table(List.of(ID, Field.of("extra", DataType.INT64, false)),
                    List.of(List.of(9L), List.of(9L)));
            failsWith(WRITER.write(storage, root, wrong), Kind.SCHEMA, "Iceberg append schema mismatch on " + root
                    + ": the incoming schema differs from the existing table schema (only identical-schema appends "
                    + "are supported; use overwrite to replace the schema)");
            assertEquals(Map.of(1L, "n1", 2L, "n2", 3L, "n3"), read(storage, root));
            assertEquals(before, files(storage, root, "data"));
        }

        @Test
        void testOverwriteMayChangeTheSchema() {
            ok(WRITER.write(storage, root, rows(List.of(1L, 2L, 3L))));
            ok(new IcebergWriter(OVERWRITE).write(storage, root, table(List.of(ID), List.of(List.of(7L)))));
            assertEquals(List.of(Map.of("id", 7L)), ok(new IcebergReader(DEFAULTS).read(storage, root, WHOLE))
                    .rows());
        }
    }

    /**
     * A write fails closed on corrupt metadata.
     */
    @Nested
    class CorruptMetadata {

        @Test
        void testAppendWithAMissingManifestListThrowsDataPreserved() {
            final var storage = new MemoryStorage();
            final var root = ok(Location.parse("mem://test/ice"));
            ok(WRITER.write(storage, root, table(List.of(ID), List.of(List.of(1L, 2L)))));
            final var list = files(storage, root, "metadata").stream().filter(name -> name.startsWith("snap-"))
                    .findFirst().orElseThrow();
            ok(storage.delete(ok(ok(root.child("metadata")).child(list))));
            final var before = files(storage, root, "data");
            failsWith(WRITER.write(storage, root, table(List.of(ID), List.of(List.of(3L)))), Kind.CORRUPT,
                    "references manifest list");
            // Nothing was committed, and the append's staged files are gone.
            assertEquals(0L, current(storage, root).version());
            assertEquals(before, files(storage, root, "data"));
        }
    }

    /**
     * Schema requiredness: an append declaring a required column nullable fits by structure, and is refused when a
     * row holds a NULL there.
     */
    @Nested
    class SchemaRequiredness {

        @Test
        void testAppendingANullableColumnToARequiredColumnIsRejected() {
            final var storage = new MemoryStorage();
            final var root = ok(Location.parse("mem://test/t"));
            ok(WRITER.write(storage, root, table(List.of(ID), List.of(List.of(1L, 2L)))));
            final var loose = Field.of("id", DataType.INT64, true);
            final var nulls = new ArrayList<Long>();
            nulls.add(3L);
            nulls.add(null);
            failsWith(WRITER.write(storage, root, table(List.of(loose), List.of(nulls))), Kind.INVALID,
                    "Iceberg NOT NULL constraint violated on " + root + ": 1 row(s) hold a null in required column "
                            + "\"id\": no data was committed");
            assertEquals(1, files(storage, root, "data").size());
            assertEquals(1L, ok(WRITER.write(storage, root, table(List.of(loose), List.of(List.of(3L))))));
            final var schema = ok(new IcebergReader(DEFAULTS).schema(storage, root));
            assertFalse(schema.field("id").orElseThrow().nullable());
        }
    }

    /**
     * A dangling {@code current-schema-id} is refused, and metadata over the size ceiling is never published.
     */
    @Nested
    class Refusals {

        private final MemoryStorage storage = new MemoryStorage();
        private final Location root = ok(Location.parse("mem://test/iceberg"));

        @Test
        void testTheIcebergWriterRefusesADanglingCurrentSchemaId() {
            ok(WRITER.write(storage, root, rows(List.of(1L, 2L))));
            edit(storage, root, json -> json.put("current-schema-id", 99L));
            failsWith(WRITER.write(storage, root, rows(List.of(3L))), Kind.CORRUPT, "current-schema-id 99");
        }

        @Test
        void testACommitWhoseMetadataExceedsTheCeilingFailsLoud() {
            final var writer = new IcebergWriter(DEFAULTS.toBuilder().ceiling(100).build());
            failsWith(writer.write(storage, root, table(List.of(Field.of("a", DataType.INT64, false)),
                    List.of(List.of(1L, 2L, 3L)))), Kind.LIMIT, "over the 100-byte cap; run expireSnapshots");
            // Nothing was published, and the staged files are gone.
            assertEquals(List.of(), files(storage, root, "metadata"));
            assertEquals(List.of(), files(storage, root, "data"));
        }

        @Test
        void testUnderTheCeilingTheTableStaysReadable() {
            ok(WRITER.write(storage, root, table(List.of(Field.of("a", DataType.INT64, false)),
                    List.of(List.of(1L, 2L, 3L)))));
            assertEquals(3, ok(new IcebergReader(DEFAULTS).read(storage, root, WHOLE)).size());
        }
    }

    /**
     * The metadata each write publishes.
     */
    @Nested
    class Published {

        private final MemoryStorage storage = new MemoryStorage();
        private final Location root = ok(Location.parse("mem://test/t"));

        @Test
        void testACreatePublishesVersionTwoMetadata() {
            ok(WRITER.write(storage, root, rows(List.of(1L))));
            final var metadata = current(storage, root);
            final var json = metadata.json();
            assertEquals(0L, metadata.version());
            assertEquals(2L, json.get("format-version"));
            assertEquals(Paths.reference(root), json.get("location"));
            assertEquals(36, ((String) json.get("table-uuid")).length());
            assertEquals(0L, json.get("current-schema-id"));
            assertEquals(2L, json.get("last-column-id"));
            assertEquals(0L, schema(metadata, 0).get("schema-id"));
            assertEquals(List.of(1L, 2L), ((List<?>) schema(metadata, 0).get("fields")).stream()
                    .map(field -> ((Map<?, ?>) field).get("id")).toList());
            assertEquals(List.of(Map.of("spec-id", 0L, "fields", List.of())), json.get("partition-specs"));
            assertEquals(0L, json.get("default-spec-id"));
            assertEquals(999L, json.get("last-partition-id"));
            assertEquals(1L, json.get("last-sequence-number"));
            final var snapshot = list(metadata, "snapshots").getFirst();
            // The summary, with the totals a planner reads.
            assertEquals(Map.of("operation", "append", "added-data-files", "1", "added-records", "1",
                    "total-records", "1", "total-data-files", "1"),
                    snapshot.get("summary"));
            assertFalse(snapshot.containsKey("parent-snapshot-id"));
            assertEquals(Map.of("main", Map.of("snapshot-id", snapshot.get("snapshot-id"), "type", "branch")),
                    json.get("refs"));
            assertEquals(1, list(metadata, "snapshot-log").size());
            assertFalse(json.containsKey("metadata-log"));
            assertEquals("[{\"field-id\":1,\"names\":[\"id\"]},{\"field-id\":2,\"names\":[\"name\"]}]",
                    ((Map<?, ?>) json.get("properties")).get("schema.name-mapping.default"));
            final var data = files(storage, root, "data");
            assertEquals(1, data.size());
            assertTrue(data.getFirst().matches("00000-0-[0-9a-f-]{36}\\.parquet"), data.getFirst());
        }

        @Test
        void testAnAppendEvolvesThePreviousMetadata() {
            ok(WRITER.write(storage, root, rows(List.of(1L))));
            final var first = current(storage, root);
            edit(storage, root, json -> json.put("properties", Map.of("owner", "me")));
            ok(WRITER.write(storage, root, rows(List.of(2L))));
            final var metadata = current(storage, root);
            final var json = metadata.json();
            assertEquals(first.json().get("table-uuid"), json.get("table-uuid"));
            assertEquals(1, ((List<?>) json.get("schemas")).size());
            assertEquals("me", ((Map<?, ?>) json.get("properties")).get("owner"));
            final var snapshots = list(metadata, "snapshots");
            assertEquals(2, snapshots.size());
            assertEquals(snapshots.getFirst().get("snapshot-id"), snapshots.getLast().get("parent-snapshot-id"));
            assertEquals(2L, snapshots.getLast().get("sequence-number"));
            assertEquals(2, list(metadata, "snapshot-log").size());
            // The edit's version 1 is the file the append built on.
            assertEquals(List.of(1L), list(metadata, "metadata-log").stream().map(entry -> (String) entry
                    .get("metadata-file")).map(file -> file.endsWith("/v1.metadata.json") ? 1L : 0L).toList());
            // The new manifest first, then the prior one unchanged.
            final var manifests = manifests(storage, root);
            assertEquals(2, manifests.size());
            assertEquals(snapshots.getLast().get("snapshot-id"), manifests.getFirst().snapshot());
            assertEquals(2L, manifests.getFirst().sequence());
            assertEquals(1L, manifests.getLast().sequence());
        }

        @Test
        void testTheMetadataLogKeepsTheNewestPreviousVersionsMax() {
            ok(WRITER.write(storage, root, rows(List.of(1L))));
            edit(storage, root, json -> json.put("properties", Map.of("write.metadata.previous-versions-max", "2")));
            for (final var id : List.of(2L, 3L, 4L)) {
                ok(WRITER.write(storage, root, rows(List.of(id))));
            }
            final var log = list(current(storage, root), "metadata-log");
            assertEquals(2, log.size());
            assertTrue(((String) log.getLast().get("metadata-file")).endsWith("/v3.metadata.json"));
        }

        @Test
        void testAnOverwriteAddsASchemaAndKeepsTheSnapshots() {
            ok(WRITER.write(storage, root, rows(List.of(1L))));
            final var wide = table(List.of(ID, Field.of("name", DataType.INT64, false)),
                    List.of(List.of(2L), List.of(5L)));
            ok(new IcebergWriter(OVERWRITE).write(storage, root, wide));
            final var metadata = current(storage, root);
            assertEquals(1L, metadata.json().get("current-schema-id"));
            assertEquals(2, ((List<?>) metadata.json().get("schemas")).size());
            // id keeps its id; name, of another type, is a new column above last-column-id.
            assertEquals(Map.of("id", 1, "name", 3), Schemas.ids(schema(metadata, 1)));
            assertEquals(3L, metadata.json().get("last-column-id"));
            assertEquals(2, list(metadata, "snapshots").size());
            // The overwrite's totals are its own file's alone.
            assertEquals(Map.of("operation", "overwrite", "added-data-files", "1", "added-records", "1",
                    "total-records", "1", "total-data-files", "1"),
                    list(metadata, "snapshots").getLast().get("summary"));
            assertEquals(1, manifests(storage, root).size());
            assertEquals(1L, list(metadata, "snapshots").getLast().get("schema-id"));
        }
    }

    /**
     * The format versions written, nullability and timestamp types on append, and the append's CONFLICT.
     */
    @Nested
    class Decisions {

        private final MemoryStorage storage = new MemoryStorage();
        private final Location root = ok(Location.parse("mem://test/t"));

        @Test
        void testAWriteToAVersionOneOrThreeTableIsUnsupported() {
            ok(WRITER.write(storage, root, rows(List.of(1L))));
            edit(storage, root, json -> json.put("format-version", 1L));
            failsWith(WRITER.write(storage, root, rows(List.of(2L))), Kind.UNSUPPORTED,
                    "Iceberg format-version 1 is not written (only 2 is) in " + root);
            edit(storage, root, json -> json.put("format-version", 3L));
            failsWith(new IcebergWriter(OVERWRITE).write(storage, root, rows(List.of(2L))), Kind.UNSUPPORTED,
                    "Iceberg format-version 3 is not written (only 2 is) in " + root);
            edit(storage, root, json -> json.put("format-version", 4L));
            failsWith(WRITER.write(storage, root, rows(List.of(2L))), Kind.UNSUPPORTED,
                    "Iceberg format-version 4 is not supported (1, 2 and 3 are) in " + root);
            assertEquals(1, files(storage, root, "data").size());
        }

        /**
         * A DELETE on a version 3 table is refused, through SQL.
         */
        @Test
        void testDELETEOnAV3TableIsRefused(@TempDir final Path directory) {
            final var local = new LocalStorage();
            final var table = Location.file(directory.resolve("t").toString());
            ok(WRITER.write(local, table, rows(List.of(1L, 2L))));
            edit(local, table, json -> json.put("format-version", 3L));
            try (var engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).external(true).build()))) {
                failsWith(engine.execute("DELETE FROM '" + table.path() + "' WHERE id = 1"), Kind.UNSUPPORTED);
            }
        }

        @Test
        void testANullInARequiredNestedFieldIsInvalid() {
            final var info = Field.nested("info", DataType.STRUCT, List.of(Field.of("x", DataType.STRING, false)));
            ok(WRITER.write(storage, root, table(List.of(ID, info), List.of(List.of(1L), List.of(Map.of("x",
                    "a"))))));
            final var hole = new LinkedHashMap<String, Object>();
            hole.put("x", null);
            final var loose = Field.nested("info", DataType.STRUCT, List.of(Field.of("x", DataType.STRING)));
            failsWith(WRITER.write(storage, root, table(List.of(ID, loose), List.of(List.of(2L), List.of(hole)))),
                    Kind.INVALID, "1 row(s) hold a null in required column \"info.x\"");
            assertEquals(1L, ok(WRITER.write(storage, root, table(List.of(ID, loose), List.of(List.of(2L),
                    List.of(Map.of("x", "b")))))));
        }

        @Test
        void testANonNullableColumnAppendsToANullableOne() {
            final var loose = Field.of("id", DataType.INT64, true);
            ok(WRITER.write(storage, root, table(List.of(loose), List.of(List.of(1L)))));
            assertEquals(1L, ok(WRITER.write(storage, root, table(List.of(ID), List.of(List.of(2L))))));
            assertTrue(ok(new IcebergReader(DEFAULTS).schema(storage, root)).field("id").orElseThrow().nullable());
        }

        @Test
        void testSameTakesTimestampDataForEitherDeclaredType() {
            final var incoming = new Schema(List.of(Field.of("ts", DataType.TIMESTAMP)));
            for (final var type : List.of("timestamp", "timestamptz")) {
                final var committed = Map.of("type", "struct", "schema-id", 0L, "fields", List.of(Map.of("id", 1L,
                        "name", "ts", "required", false, "type", type)));
                assertTrue(Schemas.same(committed, Set.of(), incoming), type);
            }
            final var text = Map.of("type", "struct", "schema-id", 0L, "fields", List.of(Map.of("id", 1L, "name",
                    "ts", "required", false, "type", "string")));
            assertFalse(Schemas.same(text, Set.of(), incoming));
        }

        @Test
        void testAnAppendToATimestampColumnIsWrittenAsDeclared() {
            final var at = Field.of("at", DataType.TIMESTAMP);
            final var first = Instant.parse("2024-01-02T03:04:05.123456Z");
            final var second = Instant.parse("1969-12-31T23:59:59.999999Z");
            ok(WRITER.write(storage, root, table(List.of(ID, at), List.of(List.of(1L), List.of(first)))));
            edit(storage, root, json -> {
                @SuppressWarnings("unchecked")
                final var fields = (List<Map<String, Object>>) ((Map<String, Object>) ((List<?>) json
                        .get("schemas")).getFirst()).get("fields");
                fields.getLast().put("type", "timestamp");
            });
            final var before = new HashSet<>(files(storage, root, "data"));
            assertEquals(2L, ok(WRITER.write(storage, root, table(List.of(ID, at), List.of(List.of(2L),
                    List.of(second))))));
            // The table still declares timestamp, and the new file is written as it declares.
            final var fields = (List<?>) schema(current(storage, root), 0).get("fields");
            assertEquals("timestamp", ((Map<?, ?>) fields.getLast()).get("type"));
            final var added = files(storage, root, "data").stream().filter(name -> !before.contains(name))
                    .findFirst().orElseThrow();
            final var footer = ok(Footer.read(storage, ok(ok(root.child("data")).child(added))));
            assertEquals(new TimestampType(false, TimeUnit.MICROS), footer.schema().getLast().logical());
            // The value is the UTC wall-clock time, read back at UTC.
            final var read = ok(new IcebergReader(DEFAULTS).read(storage, root, WHOLE));
            final var values = new LinkedHashMap<Object, Object>();
            read.rows().forEach(row -> values.put(row.get("id"), row.get("at")));
            assertEquals(Map.of(1L, first, 2L, second), values);
        }

        @Test
        void testAnAppendWhoseSchemaChangedConcurrentlyConflicts() {
            ok(WRITER.write(storage, root, rows(List.of(1L))));
            final var inner = IcebergBackend.filesystem();
            // A writer replacing the schema lands between the append's check and its commit.
            final IcebergBackend racing = new IcebergBackend() {
                @Override
                public Result<Optional<IcebergMetadata>, ErrorDetails> current(final Storage storage,
                        final Location root, final boolean oversized) {
                    return inner.current(storage, root, oversized);
                }

                @Override
                public Result<Long, ErrorDetails> commit(final Storage storage, final Location root,
                        final IcebergBackend.Build build, final boolean oversized) {
                    ok(new IcebergWriter(OVERWRITE).write(storage, root, table(List.of(ID), List.of(List.of(7L)))));
                    return inner.commit(storage, root, build, oversized);
                }
            };
            final var before = files(storage, root, "data");
            failsWith(new IcebergWriter(DEFAULTS.toBuilder().backend(racing).build()).write(storage, root,
                    rows(List.of(2L))), Kind.CONFLICT,
                    "Iceberg append schema mismatch on " + root + ": the table "
                            + "schema changed concurrently; retry the write against the new schema");
            // The racing overwrite's file is the only new one; the append's staged files are gone.
            assertEquals(before.size() + 1, files(storage, root, "data").size());
            assertEquals(List.of(Map.of("id", 7L)), ok(new IcebergReader(DEFAULTS).read(storage, root, WHOLE))
                    .rows());
            assertNotEquals(0, files(storage, root, "metadata").size());
        }
    }
}

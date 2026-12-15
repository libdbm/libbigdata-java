package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Mount;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.iceberg.WriterTests.current;
import static com.libdbm.bigdata.format.iceberg.WriterTests.edit;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * {@code ALTER TABLE} on an Iceberg table: {@code ADD}, {@code DROP} and {@code RENAME COLUMN} as metadata-only commits
 * through the table's backend, and its table properties, ported from Dart's {@code iceberg_alter_test.dart}.
 */
class AlterTests {

    private static final LocalStorage LOCAL = new LocalStorage();
    private static final Schema COLUMNS = new Schema(List.of(Field.of("i", DataType.INT64), Field.of("s",
            DataType.STRING)));

    @TempDir
    Path directory;

    private SQLEngine engine;
    private Path root;

    @BeforeEach
    void setup() {
        root = directory.resolve("ice");
        engine = open(EngineOptions.builder());
        ok(new IcebergWriter(IcebergOptions.defaults()).write(LOCAL, location(root), rows(List.of(row("i", 1L, "s",
                "a"), row("i", 2L, "s", "b")))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private SQLEngine open(final EngineOptions.Builder builder) {
        return ok(SQLEngine.open(builder.readOnly(false).mounts(List.of(new Mount(LOCAL, Location.file(directory
                .toString())))).build()));
    }

    private static Location location(final Path path) {
        return Location.file(path.toString());
    }

    private static Table rows(final List<Map<String, Object>> rows) {
        return ok(Table.rows("t", rows, COLUMNS));
    }

    private static Map<String, Object> row(final Object... pairs) {
        final var row = new HashMap<String, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            row.put((String) pairs[i], pairs[i + 1]);
        }
        return row;
    }

    private Table sql(final String text) {
        return ok(engine.execute(text));
    }

    /**
     * The current metadata of the table at {@code path}.
     */
    private static Map<String, Object> metadata(final Path path) {
        return current(LOCAL, location(path)).json();
    }

    /**
     * The current schema of {@code metadata}.
     */
    private static Map<?, ?> schema(final Map<String, Object> metadata) {
        return ((List<?>) metadata.get("schemas")).stream().map(schema -> (Map<?, ?>) schema).filter(schema -> schema
                .get("schema-id").equals(metadata.get("current-schema-id"))).findFirst().orElseThrow();
    }

    /**
     * The (id, name, required) of each field of {@code metadata}'s current schema.
     */
    private static List<List<Object>> fields(final Map<String, Object> metadata) {
        return ((List<?>) schema(metadata).get("fields")).stream().map(field -> (Map<?, ?>) field).map(field -> List
                .<Object>of(field.get("id"), field.get("name"), field.get("required"))).toList();
    }

    /**
     * The metadata files of the table.
     */
    private long files() throws IOException {
        try (Stream<Path> listed = Files.list(root.resolve("metadata"))) {
            return listed.filter(file -> file.toString().endsWith(".metadata.json")).count();
        }
    }

    /**
     * A backend that runs {@code before} once, before the first commit it is asked for, then commits as the file
     * system backend does: a commit another writer won while this one was being made.
     */
    private static IcebergBackend interloper(final Runnable before) {
        final var done = new AtomicBoolean();
        final var inner = IcebergBackend.filesystem();
        return new IcebergBackend() {
            @Override
            public Result<Optional<IcebergMetadata>, ErrorDetails> current(final Storage storage,
                    final Location root, final boolean oversized) {
                return inner.current(storage, root, oversized);
            }

            @Override
            public Result<Long, ErrorDetails> commit(final Storage storage, final Location root,
                    final IcebergBackend.Build build, final boolean oversized) {
                if (!done.getAndSet(true)) {
                    before.run();
                }
                return inner.commit(storage, root, build, oversized);
            }
        };
    }

    private IcebergWriter writer(final IcebergBackend backend) {
        return new IcebergWriter(IcebergOptions.builder().backend(backend).build());
    }

    @Nested
    class Columns {

        @Test
        void testAddIsOneMetadataOnlyCommit() throws IOException {
            final var before = metadata(root);
            final var count = files();
            assertEquals(List.of("version"), sql("ALTER TABLE 'ice' ADD COLUMN c INTEGER").schema().names());
            final var after = metadata(root);
            assertEquals(count + 1, files());
            assertEquals(before.get("snapshots"), after.get("snapshots"));
            assertEquals(before.get("current-snapshot-id"), after.get("current-snapshot-id"));
            assertEquals(((List<?>) before.get("schemas")).size() + 1, ((List<?>) after.get("schemas")).size());
            assertEquals((Long) before.get("current-schema-id") + 1, after.get("current-schema-id"));
            assertEquals(((List<?>) before.getOrDefault("metadata-log", List.of())).size() + 1,
                    ((List<?>) after.get("metadata-log")).size());
            assertEquals(List.of(List.of(1L, "i", false), List.of(2L, "s", false), List.of(3L, "c", false)),
                    fields(after));
            assertEquals("int", ((Map<?, ?>) ((List<?>) schema(after).get("fields")).getLast()).get("type"));
            assertEquals(3L, after.get("last-column-id"));
            assertEquals(List.of(row("i", 1L, "s", "a", "c", null), row("i", 2L, "s", "b", "c", null)),
                    sql("SELECT * FROM 'ice' ORDER BY i").rows());
            sql("INSERT INTO 'ice' VALUES (3, 'c', 30)");
            assertEquals(List.of(row("i", 1L, "c", null), row("i", 2L, "c", null), row("i", 3L, "c", 30L)),
                    sql("SELECT i, c FROM 'ice' ORDER BY i").rows());
            failsWith(engine.execute("ALTER TABLE 'ice' ADD COLUMN C VARCHAR"), Kind.INVALID, "it has a column c");
            assertEquals(List.of(Map.of("version", -1L)), sql("ALTER TABLE 'ice' ADD COLUMN IF NOT EXISTS C VARCHAR")
                    .rows());
        }

        @Test
        void testDropNeverReusesTheIdAndAReAddIsNew() {
            sql("ALTER TABLE 'ice' DROP COLUMN s");
            var after = metadata(root);
            assertEquals(List.of(List.of(1L, "i", false)), fields(after));
            assertEquals(2L, after.get("last-column-id"));
            assertEquals(List.of("i"), sql("SELECT * FROM 'ice'").schema().names());
            sql("ALTER TABLE 'ice' ADD COLUMN s VARCHAR");
            after = metadata(root);
            assertEquals(List.of(List.of(1L, "i", false), List.of(3L, "s", false)), fields(after));
            assertEquals(List.of(row("i", 1L, "s", null), row("i", 2L, "s", null)),
                    sql("SELECT i, s FROM 'ice' ORDER BY i").rows());
            assertEquals(List.of(Map.of("version", -1L)), sql("ALTER TABLE 'ice' DROP COLUMN IF EXISTS absent")
                    .rows());
        }

        @Test
        void testRenameKeepsTheIdAndTheOldNameInTheNameMapping() {
            sql("ALTER TABLE 'ice' RENAME COLUMN s TO t");
            final var after = metadata(root);
            assertEquals(List.of(List.of(1L, "i", false), List.of(2L, "t", false)), fields(after));
            final var mapping = (List<?>) ok(JSON.parse((String) ((Map<?, ?>) after.get("properties")).get(
                    "schema.name-mapping.default")));
            final var entry = mapping.stream().map(item -> (Map<?, ?>) item).filter(item -> item.get("field-id")
                    .equals(2L)).findFirst().orElseThrow();
            assertEquals(Set.of("s", "t"), Set.copyOf((List<?>) entry.get("names")));
            sql("INSERT INTO 'ice' VALUES (3, 'c')");
            sql("DELETE FROM 'ice' WHERE i = 1");
            assertEquals(List.of(row("i", 2L, "t", "b"), row("i", 3L, "t", "c")), sql("SELECT * FROM 'ice' ORDER BY i")
                    .rows());
            failsWith(engine.execute("ALTER TABLE 'ice' RENAME COLUMN t TO I"), Kind.INVALID, "it has a column i");
            failsWith(engine.execute("ALTER TABLE 'ice' RENAME COLUMN absent TO x"), Kind.INVALID, "absent");
        }

        @Test
        void testTheDropRefusals() throws IOException {
            final var parted = directory.resolve("parted");
            ok(new IcebergWriter(IcebergOptions.builder().partitions(List.of("p")).build()).write(LOCAL, location(
                    parted),
                    ok(Table.rows("t", List.of(row("i", 1L, "s", "a", "p", "x")), new Schema(List.of(Field.of(
                            "i", DataType.INT64), Field.of("s", DataType.STRING), Field.of("p", DataType.STRING)))))));
            failsWith(engine.execute("ALTER TABLE 'parted' DROP COLUMN p"), Kind.INVALID, "partition");
            edit(LOCAL, location(root), metadata -> {
                final var schemas = (List<?>) metadata.get("schemas");
                for (final var schema : schemas) {
                    @SuppressWarnings("unchecked")
                    final var object = (Map<String, Object>) schema;
                    object.put("identifier-field-ids", List.of(1L));
                }
                metadata.put("sort-orders", List.of(Map.of("order-id", 1L, "fields", List.of(Map.of("source-id", 2L,
                        "transform", "identity", "direction", "asc", "null-order", "nulls-first")))));
                metadata.put("default-sort-order-id", 1L);
            });
            final var count = files();
            failsWith(engine.execute("ALTER TABLE 'ice' DROP COLUMN i"), Kind.INVALID, "identifier");
            failsWith(engine.execute("ALTER TABLE 'ice' DROP COLUMN s"), Kind.INVALID, "sort");
            failsWith(engine.execute("ALTER TABLE 'ice' DROP COLUMN absent"), Kind.INVALID, "absent");
            assertEquals(count, files());
            final var single = directory.resolve("single");
            ok(new IcebergWriter(IcebergOptions.defaults()).write(LOCAL, location(single), ok(Table.rows("t", List.of(
                    row("i", 1L)), new Schema(List.of(Field.of("i", DataType.INT64)))))));
            failsWith(engine.execute("ALTER TABLE 'single' DROP COLUMN i"), Kind.INVALID, "last");
        }

        @Test
        void testARequiredAddAndRenameToAreUnsupported() {
            failsWith(new IcebergWriter(IcebergOptions.defaults()).addColumn(LOCAL, location(root), Field.of("c",
                    DataType.INT32, false), false), Kind.UNSUPPORTED, "required");
            failsWith(engine.execute("ALTER TABLE 'ice' RENAME TO other"), Kind.UNSUPPORTED, "path");
            failsWith(new IcebergWriter(IcebergOptions.defaults()).addColumn(LOCAL, location(directory.resolve(
                    "nowhere")), Field.of("c", DataType.INT32), false), Kind.MISSING);
        }

        @Test
        void testAFormatOneTableAlsoWritesItsSchemaField() {
            edit(LOCAL, location(root), metadata -> {
                metadata.put("format-version", 1L);
                metadata.put("schema", schema(metadata));
            });
            sql("ALTER TABLE 'ice' ADD COLUMN c INTEGER");
            final var after = metadata(root);
            assertEquals(1L, after.get("format-version"));
            assertEquals(schema(after), after.get("schema"));
            assertEquals(3, ((List<?>) ((Map<?, ?>) after.get("schema")).get("fields")).size());
        }

        @Test
        void testAFormatOneTableWithItsLoneSchemaIsChanged() {
            edit(LOCAL, location(root), metadata -> {
                metadata.put("format-version", 1L);
                metadata.put("schema", schema(metadata));
                metadata.remove("schemas");
                metadata.remove("current-schema-id");
            });
            sql("ALTER TABLE 'ice' ADD COLUMN c INTEGER");
            final var after = metadata(root);
            assertEquals(List.of(0L, 1L), ((List<?>) after.get("schemas")).stream().map(schema -> ((Map<?, ?>) schema)
                    .get("schema-id")).toList());
            assertEquals(List.of("i", "s", "c"), sql("SELECT * FROM 'ice'").schema().names());
        }
    }

    @Nested
    class Concurrency {

        @Test
        void testAConcurrentSchemaChangeConflicts() {
            final var changed = interloper(() -> ok(writer(IcebergBackend.filesystem()).addColumn(LOCAL,
                    location(root), Field.of("d", DataType.INT32), false)));
            failsWith(writer(changed).addColumn(LOCAL, location(root), Field.of("c", DataType.INT32), false),
                    Kind.CONFLICT, "a concurrent commit changed its schema or partition spec");
            assertEquals(List.of(3L, "d", false), fields(metadata(root)).getLast());
        }

        @Test
        void testAConcurrentAppendKeepsTheChange() {
            final var appended = interloper(() -> ok(writer(IcebergBackend.filesystem()).write(LOCAL,
                    location(root), rows(List.of(row("i", 3L, "s", "c"))))));
            ok(writer(appended).addColumn(LOCAL, location(root), Field.of("c", DataType.INT32), false));
            assertEquals(List.of(row("i", 1L, "c", null), row("i", 2L, "c", null), row("i", 3L, "c", null)),
                    sql("SELECT i, c FROM 'ice' ORDER BY i").rows());
        }

        @Test
        void testADMLThatReadTheOldSchemaConflicts() {
            final var backend = interloper(() -> ok(writer(IcebergBackend.filesystem()).addColumn(LOCAL,
                    location(root), Field.of("c", DataType.INT32), false)));
            try (var writer = open(EngineOptions.builder().context(Context.of(backend)))) {
                failsWith(writer.execute("DELETE FROM 'ice' WHERE i = 1"), Kind.CONFLICT);
            }
            assertEquals(List.of(Map.of("n", 2L)), sql("SELECT count(*) AS n FROM 'ice'").rows());
        }
    }

    @Nested
    class Properties {

        private static Map<?, ?> properties(final Map<String, Object> metadata) {
            return (Map<?, ?>) metadata.get("properties");
        }

        @Test
        void testSetAndUnsetChangeThePropertiesInOneCommit() throws IOException {
            final var before = metadata(root);
            final var count = files();
            sql("ALTER TABLE 'ice' SET TBLPROPERTIES ('write.delete.mode' = 'merge-on-read', "
                    + "'write.update.mode' = 'copy-on-write', 'write.merge.mode' = 'merge-on-read', "
                    + "'commit.manifest-merge.enabled' = 'false', 'commit.manifest.min-count-to-merge' = '4', "
                    + "'commit.manifest.target-size-bytes' = '1048576', 'owner' = 'Team A')");
            var after = metadata(root);
            assertEquals(count + 1, files());
            assertEquals(before.get("snapshots"), after.get("snapshots"));
            assertEquals(before.get("current-schema-id"), after.get("current-schema-id"));
            assertEquals(((List<?>) before.getOrDefault("metadata-log", List.of())).size() + 1,
                    ((List<?>) after.get("metadata-log")).size());
            final var expected = new HashMap<Object, Object>(properties(before));
            expected.putAll(Map.of("write.delete.mode", "merge-on-read", "write.update.mode", "copy-on-write",
                    "write.merge.mode", "merge-on-read", "commit.manifest-merge.enabled", "false",
                    "commit.manifest.min-count-to-merge", "4", "commit.manifest.target-size-bytes", "1048576",
                    "owner", "Team A"));
            assertEquals(expected, properties(after));
            // A delete now writes position deletes, as the mode asks.
            sql("DELETE FROM 'ice' WHERE i = 1");
            after = metadata(root);
            final var summary = (Map<?, ?>) ((Map<?, ?>) ((List<?>) after.get("snapshots")).getLast()).get("summary");
            assertEquals("1", summary.get("added-position-deletes"));
            sql("ALTER TABLE 'ice' UNSET TBLPROPERTIES ('owner', 'write.delete.mode')");
            after = metadata(root);
            assertEquals(false, properties(after).containsKey("owner"));
            assertEquals(false, properties(after).containsKey("write.delete.mode"));
            assertEquals(List.of(Map.of("version", -1L)), sql("ALTER TABLE 'ice' UNSET TBLPROPERTIES IF EXISTS "
                    + "('absent')").rows());
            // A value the table has commits nothing.
            sql("ALTER TABLE 'ice' SET TBLPROPERTIES ('owner' = 'Team B')");
            assertEquals(List.of(Map.of("version", -1L)), sql("ALTER TABLE 'ice' SET TBLPROPERTIES ('owner' = "
                    + "'Team B')").rows());
        }

        @Test
        void testEachRefusal() throws IOException {
            final var count = files();
            for (final var refused : List.of(List.of("SET TBLPROPERTIES ('write.delete.mode' = 'merge')",
                    "merge-on-read"), List.of("SET TBLPROPERTIES ('write.merge.mode' = 'cow')", "copy-on-write"),
                    List.of("SET TBLPROPERTIES ('commit.manifest-merge.enabled' = 'yes')", "true or false"),
                    List.of("SET TBLPROPERTIES ('commit.manifest.min-count-to-merge' = '0')", "positive"),
                    List.of("SET TBLPROPERTIES ('commit.manifest.target-size-bytes' = 'big')", "positive"),
                    List.of("SET TBLPROPERTIES ('schema.name-mapping.default' = '[]')",
                            "schema.name-mapping.default"),
                    List.of("SET TBLPROPERTIES ('format-version' = '3')", "format-version"),
                    List.of("UNSET TBLPROPERTIES ('schema.name-mapping.default')", "schema.name-mapping.default"),
                    List.of("UNSET TBLPROPERTIES ('absent')", "absent"))) {
                failsWith(engine.execute("ALTER TABLE 'ice' " + refused.getFirst()), Kind.INVALID, refused.getLast());
            }
            assertEquals(count, files());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"local", "memory"})
    void testEachChangeOnAMountedStorage(final String kind) {
        final Storage storage = kind.equals("local") ? LOCAL : new MemoryStorage();
        final var base = kind.equals("local") ? location(directory.resolve("mounted")) : Location.parse(
                "mem://bucket/mounted").value();
        ok(new IcebergWriter(IcebergOptions.defaults()).write(storage, ok(base.child("alter")), rows(List.of(row("i",
                1L, "s", "a")))));
        try (var mounted = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).mounts(List.of(new Mount(storage,
                base))).build()))) {
            final var path = "'" + ok(base.child("alter")) + "'";
            for (final var change : List.of("ADD COLUMN c INTEGER", "RENAME COLUMN s TO t", "DROP COLUMN c")) {
                ok(mounted.execute("ALTER TABLE " + path + " " + change));
            }
            ok(mounted.execute("INSERT INTO " + path + " VALUES (2, 'b')"));
            assertEquals(List.of(row("i", 1L, "t", "a"), row("i", 2L, "t", "b")), ok(mounted.execute("SELECT * FROM "
                    + path + " ORDER BY i")).rows());
        }
    }
}

package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.internal.Features;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Mount;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.MappingTests.named;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code ALTER TABLE} on a Delta table: {@code ADD COLUMN} as one commit of a {@code metaData} action, its table
 * properties, turning column mapping on, and {@code DROP} and {@code RENAME COLUMN}, ported from Dart's
 * {@code delta_alter_test.dart}. Dart's commits name their operation in {@code commitInfo}; this library's write none.
 */
class AlterTests {

    private static final Schema SCHEMA = new Schema(List.of(Field.of("i", DataType.INT64), Field.of("s",
            DataType.STRING)));

    @TempDir
    Path directory;

    private SQLEngine engine;
    private Path root;

    @BeforeEach
    void setup() {
        root = directory.resolve("lake");
        engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).mounts(List.of(new Mount(LOCAL,
                Location.file(directory.toString())))).build()));
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(root), ok(Table.rows("t", List.of(row("i",
                1L, "s", "a"), row("i", 2L, "s", "b")), SCHEMA))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private static Location location(final Path path) {
        return Location.file(path.toString());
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
     * The commit files of the table at {@code path}, in order.
     */
    private static List<Path> commits(final Path path) throws IOException {
        try (Stream<Path> files = Files.list(path.resolve("_delta_log"))) {
            return files.filter(file -> file.toString().endsWith(".json")).sorted().toList();
        }
    }

    /**
     * The actions of the latest commit of the table at {@code path}, one object a line.
     */
    private static List<Map<?, ?>> last(final Path path) throws IOException {
        final var actions = new ArrayList<Map<?, ?>>();
        for (final var line : Files.readAllLines(commits(path).getLast())) {
            actions.add((Map<?, ?>) ok(JSON.parse(line)));
        }
        return actions;
    }

    /**
     * The data files under the table.
     */
    private long files() throws IOException {
        try (Stream<Path> walked = Files.walk(root)) {
            return walked.filter(file -> file.toString().endsWith(".parquet")).count();
        }
    }

    /**
     * The {@code metaData} action among {@code actions}.
     */
    private static Map<?, ?> metadata(final List<Map<?, ?>> actions) {
        return (Map<?, ?>) actions.stream().filter(action -> action.containsKey("metaData")).findFirst().orElseThrow()
                .get("metaData");
    }

    /**
     * The fields of the {@code schemaString} of {@code actions}' {@code metaData}.
     */
    private static List<?> fields(final List<Map<?, ?>> actions) {
        return (List<?>) ((Map<?, ?>) ok(JSON.parse((String) metadata(actions).get("schemaString")))).get("fields");
    }

    private static List<Object> keys(final List<Map<?, ?>> actions) {
        return actions.stream().map(action -> (Object) action.keySet().iterator().next()).toList();
    }

    /**
     * A coordinator that runs {@code before} once, before the first commit it is asked for, then commits as the
     * file system coordinator does: a commit another writer won while this one was being made.
     */
    private static DeltaCoordinator interloper(final Runnable before) {
        final var done = new AtomicBoolean();
        return (log, build, label) -> {
            if (!done.getAndSet(true)) {
                before.run();
            }
            return DeltaCoordinator.filesystem(2).commit(log, build, label);
        };
    }

    @Nested
    class Add {

        @Test
        void testAddColumnIsOneMetadataCommit() throws IOException {
            final var before = files();
            assertEquals(List.of(Map.of("version", 1L)), sql("ALTER TABLE 'lake' ADD COLUMN c INTEGER").rows());
            final var actions = last(root);
            assertEquals(List.of("commitInfo", "metaData"), keys(actions));
            assertEquals(Map.of("name", "c", "type", "integer", "nullable", true, "metadata", Map.of()),
                    fields(actions).getLast());
            assertEquals(before, files());
            final var table = sql("SELECT * FROM 'lake' ORDER BY i");
            assertEquals(List.of("i", "s", "c"), table.schema().names());
            assertEquals(List.of(row("i", 1L, "s", "a", "c", null), row("i", 2L, "s", "b", "c", null)), table.rows());
            // The column takes rows: an append and an update after the change.
            sql("INSERT INTO 'lake' VALUES (3, 'c', 30)");
            sql("UPDATE 'lake' SET c = i WHERE i = 1");
            // A row gives an INTEGER value as a Long, as it gives every integer.
            assertEquals(List.of(row("i", 1L, "c", 1L), row("i", 2L, "c", null), row("i", 3L, "c", 30L)),
                    sql("SELECT i, c FROM 'lake' ORDER BY i").rows());
        }

        @Test
        void testATakenNameIsInvalidAndIfNotExistsCommitsNothing() throws IOException {
            failsWith(engine.execute("ALTER TABLE 'lake' ADD COLUMN S VARCHAR"), Kind.INVALID, "lake: it has a "
                    + "column s");
            final var count = commits(root).size();
            assertEquals(List.of(Map.of("version", -1L)), sql("ALTER TABLE 'lake' ADD COLUMN IF NOT EXISTS S VARCHAR")
                    .rows());
            assertEquals(count, commits(root).size());
        }

        @Test
        void testOnANameModeTableTheFieldIsMapped() throws IOException, URISyntaxException {
            final var path = named(directory.resolve("mapped"));
            assertEquals(List.of(Map.of("version", 5L)), sql("ALTER TABLE 'mapped' ADD COLUMN extra VARCHAR").rows());
            final var actions = last(path);
            final var field = (Map<?, ?>) fields(actions).getLast();
            assertEquals("extra", field.get("name"));
            final var metadata = (Map<?, ?>) field.get("metadata");
            assertEquals(8L, ((Number) metadata.get("delta.columnMapping.id")).longValue());
            assertTrue(((String) metadata.get("delta.columnMapping.physicalName")).matches(
                    "^col-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"), metadata.toString());
            assertEquals("8", ((Map<?, ?>) metadata(actions).get("configuration")).get(
                    "delta.columnMapping.maxColumnId"));
            // An append by physical name, then the rows by the new name.
            sql("INSERT INTO 'mapped' VALUES (9, 'n9', {'ex': 90, 'y': 'v9'}, TIMESTAMP '2024-01-09 00:00:00', "
                    + "'c', 'more')");
            assertEquals(List.of(row("id", 1L, "extra", null), row("id", 9L, "extra", "more")),
                    sql("SELECT id, extra FROM 'mapped' WHERE id IN (1, 9) ORDER BY id").rows());
        }

        @Test
        void testANestedFieldOfANameModeTableIsMappedToo() throws IOException, URISyntaxException {
            final var path = named(directory.resolve("mapped"));
            ok(new DeltaWriter(DeltaOptions.defaults()).addColumn(LOCAL, location(path), Field.nested("point",
                    DataType.STRUCT, List.of(Field.of("x", DataType.INT64), Field.of("y", DataType.INT64))), false));
            final var actions = last(path);
            final var field = (Map<?, ?>) fields(actions).getLast();
            assertEquals(8L, ((Number) ((Map<?, ?>) field.get("metadata")).get("delta.columnMapping.id")).longValue());
            final var children = (List<?>) ((Map<?, ?>) field.get("type")).get("fields");
            assertEquals(List.of(9L, 10L), children.stream().map(child -> ((Number) ((Map<?, ?>) ((Map<?, ?>) child)
                    .get("metadata")).get("delta.columnMapping.id")).longValue()).toList());
            assertEquals("10", ((Map<?, ?>) metadata(actions).get("configuration")).get(
                    "delta.columnMapping.maxColumnId"));
            assertEquals(List.of(row("id", 1L, "x", null)), sql("SELECT id, point.x AS x FROM 'mapped' WHERE id = 1")
                    .rows());
        }

        @Test
        void testAConcurrentAppendCommitsAndAMetadataChangeConflicts() {
            final var appended = interloper(() -> ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL,
                    location(root), ok(Table.rows("t", List.of(row("i", 5L, "s", "e")), SCHEMA)))));
            assertEquals(2L, ok(new DeltaWriter(DeltaOptions.builder().coordinator(appended).build()).addColumn(
                    LOCAL, location(root), Field.of("c", DataType.INT32), false)));
            assertEquals(List.of(row("i", 1L, "c", null), row("i", 2L, "c", null), row("i", 5L, "c", null)),
                    sql("SELECT i, c FROM 'lake' ORDER BY i").rows());
            final var changed = interloper(() -> ok(new DeltaWriter(DeltaOptions.defaults()).addColumn(LOCAL,
                    location(root), Field.of("e", DataType.INT32), false)));
            failsWith(new DeltaWriter(DeltaOptions.builder().coordinator(changed).build()).addColumn(LOCAL,
                    location(root), Field.of("d", DataType.INT32), false), Kind.CONFLICT,
                    "Delta ADD COLUMNS "
                            + "aborted: a concurrent commit changed the protocol or metadata since this change read "
                            + "the table (run it again)");
            assertEquals(List.of("i", "s", "c", "e"), sql("SELECT * FROM 'lake'").schema().names());
        }

        @Test
        void testTheOtherTargetsAndForms() {
            failsWith(engine.execute("ALTER TABLE 'nowhere' ADD COLUMN c INT"), Kind.MISSING, "ALTER TABLE target "
                    + "is not a Delta or Iceberg table: nowhere");
            failsWith(engine.execute("ALTER TABLE 'lake' RENAME TO other"), Kind.UNSUPPORTED, "ALTER TABLE lake "
                    + "RENAME TO: a table addressed by its path keeps it; storage has no rename, and other engines "
                    + "find the table by its path");
            try (var reader = ok(SQLEngine.open(EngineOptions.builder().mounts(List.of(new Mount(LOCAL,
                    Location.file(directory.toString())))).build()))) {
                failsWith(reader.execute("ALTER TABLE 'lake' ADD c INT"), Kind.DENIED);
            }
            failsWith(engine.execute("ALTER TABLE '../lake' ADD c INT"), Kind.DENIED);
            failsWith(new DeltaWriter(DeltaOptions.defaults()).addColumn(LOCAL, location(directory.resolve(
                    "nowhere")), Field.of("c", DataType.INT32), false), Kind.MISSING);
            assertFalse(Files.exists(directory.resolve("nowhere")));
        }
    }
    private DeltaLog.Snapshot snapshot(final Path path) {
        return ok(new DeltaLog(LOCAL, location(path)).snapshot(null, null));
    }

    private DeltaLog.Protocol protocol(final Path path) {
        return snapshot(path).protocol().orElseThrow();
    }

    @Nested
    class Properties {

        @Test
        void testSetAndUnsetChangeTheConfigurationInOneCommit() throws IOException {
            final var count = commits(root).size();
            assertEquals(List.of(Map.of("version", 1L)), sql("ALTER TABLE 'lake' SET TBLPROPERTIES ("
                    + "'delta.appendOnly' = 'true', 'delta.logRetentionDuration' = 'interval 60 days', "
                    + "'delta.deletedFileRetentionDuration' = 'interval 2 weeks', "
                    + "'delta.isolationLevel' = 'WriteSerializable', 'delta.enableExpiredLogCleanup' = 'false', "
                    + "'owner' = 'Team A')").rows());
            assertEquals(count + 1, commits(root).size());
            // A table written at (1, 2) has appendOnly already: only the metadata changes.
            assertEquals(List.of("commitInfo", "metaData"), keys(last(root)));
            assertEquals(Map.of("delta.appendOnly", "true", "delta.logRetentionDuration", "interval 60 days",
                    "delta.deletedFileRetentionDuration", "interval 2 weeks", "delta.isolationLevel",
                    "WriteSerializable", "delta.enableExpiredLogCleanup", "false", "owner", "Team A"),
                    snapshot(root).metadata().configuration());
            // The table keeps to what it now declares.
            failsWith(engine.execute("DELETE FROM 'lake' WHERE i = 1"), Kind.DENIED, "appendOnly");
            sql("ALTER TABLE 'lake' UNSET TBLPROPERTIES ('delta.appendOnly', 'owner')");
            final var configuration = snapshot(root).metadata().configuration();
            assertFalse(configuration.containsKey("delta.appendOnly"));
            assertFalse(configuration.containsKey("owner"));
            sql("DELETE FROM 'lake' WHERE i = 1");
            assertEquals(List.of(Map.of("version", -1L)), sql("ALTER TABLE 'lake' UNSET TBLPROPERTIES IF EXISTS "
                    + "('absent')").rows());
        }

        @Test
        void testDeletionVectorsAndFeaturesUpgradeTheProtocol() throws IOException {
            sql("ALTER TABLE 'lake' SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')");
            assertEquals(List.of("commitInfo", "protocol", "metaData"), keys(last(root)));
            var protocol = protocol(root);
            assertEquals(List.of(3, 7), List.of(protocol.reader(), protocol.writer()));
            assertEquals(List.of("deletionVectors"), protocol.readerFeatures());
            assertEquals(Set.of("appendOnly", "invariants", "deletionVectors"), Set.copyOf(protocol
                    .writerFeatures()));
            // A delete now marks the row in a deletion vector.
            sql("DELETE FROM 'lake' WHERE i = 1");
            final var vectors = last(root).stream().filter(action -> action.get("add") instanceof Map<?, ?>)
                    .map(action -> ((Map<?, ?>) action.get("add")).get("deletionVector")).toList();
            assertEquals(1, vectors.size());
            assertTrue(vectors.getFirst() != null, last(root).toString());
            sql("ALTER TABLE 'lake' SET TBLPROPERTIES ('delta.feature.columnMapping' = 'supported')");
            protocol = protocol(root);
            assertTrue(protocol.readerFeatures().contains("columnMapping"));
            assertTrue(protocol.writerFeatures().contains("columnMapping"));
            assertFalse(snapshot(root).metadata().configuration().containsKey("delta.feature.columnMapping"));
        }

        @Test
        void testAWriterFeatureIsNoReaderFeature() {
            sql("ALTER TABLE 'lake' SET TBLPROPERTIES ('delta.feature.domainMetadata' = 'supported')");
            final var protocol = protocol(root);
            assertEquals(List.of(3, 7), List.of(protocol.reader(), protocol.writer()));
            assertEquals(List.of(), protocol.readerFeatures());
            assertEquals(Set.of("appendOnly", "invariants", "domainMetadata"), Set.copyOf(protocol.writerFeatures()));
        }

        @Test
        void testADeltaKeyComparesRegardlessOfCase() {
            sql("ALTER TABLE 'lake' SET TBLPROPERTIES ('DELTA.ISOLATIONLEVEL' = 'serializable', "
                    + "'DELTA.APPENDONLY' = 'TRUE', 'Owner' = 'a')");
            assertEquals(Map.of("delta.isolationLevel", "Serializable", "delta.appendOnly", "true", "Owner", "a"),
                    snapshot(root).metadata().configuration());
            sql("ALTER TABLE 'lake' UNSET TBLPROPERTIES ('DELTA.APPENDONLY', 'Owner')");
            assertEquals(Map.of("delta.isolationLevel", "Serializable"), snapshot(root).metadata().configuration());
            // A key outside delta. is the key as written.
            failsWith(engine.execute("ALTER TABLE 'lake' UNSET TBLPROPERTIES ('DELTA.ISOLATIONLEVEL', 'OWNER')"),
                    Kind.INVALID, "OWNER");
        }

        @Test
        void testTheProtocolVersionsUpgradeAndDoNotDowngrade() throws IOException {
            // A table at writer version 1 goes to 2 alone; a version the table is at changes nothing.
            MappingTests.patch(root, 0, "\"minWriterVersion\":2", "\"minWriterVersion\":1");
            sql("ALTER TABLE 'lake' SET TBLPROPERTIES ('delta.minWriterVersion' = '2')");
            assertEquals(new DeltaLog.Protocol(1, 2, null, null), protocol(root));
            assertEquals(List.of(Map.of("version", -1L)), sql("ALTER TABLE 'lake' SET TBLPROPERTIES "
                    + "('delta.minReaderVersion' = '1', 'delta.minWriterVersion' = '2')").rows());
            sql("ALTER TABLE 'lake' SET TBLPROPERTIES ('delta.minReaderVersion' = '3', "
                    + "'delta.minWriterVersion' = '7')");
            final var protocol = protocol(root);
            assertEquals(List.of(3, 7), List.of(protocol.reader(), protocol.writer()));
            assertEquals(List.of(), protocol.readerFeatures());
            assertEquals(Set.of("appendOnly", "invariants"), Set.copyOf(protocol.writerFeatures()));
            assertFalse(snapshot(root).metadata().configuration().containsKey("delta.minWriterVersion"));
            failsWith(engine.execute("ALTER TABLE 'lake' SET TBLPROPERTIES ('delta.minWriterVersion' = '2')"),
                    Kind.UNSUPPORTED, "downgrade");
        }

        @Test
        void testEachRefusal() throws IOException {
            final var count = commits(root).size();
            for (final var refused : List.of(
                    List.of("SET TBLPROPERTIES ('delta.appendOnly' = 'yes')", Kind.INVALID, "true or false"),
                    List.of("SET TBLPROPERTIES ('delta.enableDeletionVectors' = '1')", Kind.INVALID, "true or false"),
                    List.of("SET TBLPROPERTIES ('delta.logRetentionDuration' = '30 days')", Kind.INVALID, "interval"),
                    List.of("SET TBLPROPERTIES ('delta.deletedFileRetentionDuration' = 'interval 1 fortnight')",
                            Kind.INVALID, "interval"),
                    List.of("SET TBLPROPERTIES ('delta.isolationLevel' = 'SnapshotIsolation')", Kind.INVALID,
                            "Serializable"),
                    List.of("SET TBLPROPERTIES ('delta.minWriterVersion' = 'seven')", Kind.INVALID, "number"),
                    List.of("SET TBLPROPERTIES ('delta.minWriterVersion' = '4')", Kind.UNSUPPORTED,
                            "changeDataFeed"),
                    List.of("SET TBLPROPERTIES ('delta.minReaderVersion' = '4')", Kind.UNSUPPORTED, "4"),
                    List.of("SET TBLPROPERTIES ('delta.feature.changeDataFeed' = 'supported')", Kind.UNSUPPORTED,
                            "changeDataFeed"),
                    List.of("SET TBLPROPERTIES ('delta.feature.deletionVectors' = 'enabled')", Kind.INVALID,
                            "supported"),
                    List.of("SET TBLPROPERTIES ('delta.columnMapping.mode' = 'id')", Kind.UNSUPPORTED,
                            "columnMapping"),
                    List.of("SET TBLPROPERTIES ('delta.checkpointInterval' = '5')", Kind.INVALID,
                            "delta.checkpointInterval"),
                    List.of("UNSET TBLPROPERTIES ('delta.minReaderVersion')", Kind.INVALID, "protocol"),
                    List.of("UNSET TBLPROPERTIES ('delta.feature.deletionVectors')", Kind.INVALID, "protocol"),
                    List.of("UNSET TBLPROPERTIES ('delta.columnMapping.mode')", Kind.UNSUPPORTED, "reads its "
                            + "columns"),
                    List.of("UNSET TBLPROPERTIES ('absent')", Kind.INVALID, "absent"))) {
                failsWith(engine.execute("ALTER TABLE 'lake' " + refused.getFirst()), (Kind) refused.get(1),
                        (String) refused.get(2));
            }
            assertEquals(count, commits(root).size());
        }
    }

    @Nested
    class Mapping {

        /**
         * A table with a struct and a list of structs, at {@code nested}.
         */
        private Path nested() {
            final var path = directory.resolve("nested");
            ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(path), sql("SELECT 1::BIGINT AS i, "
                    + "{'ex': 10, 'y': 'a'} AS info, [{'z': 1}] AS items")));
            return path;
        }

        @Test
        void testTurningMappingOnIdentifiesEveryField() throws IOException {
            final var path = nested();
            assertEquals(List.of(Map.of("version", 1L)), sql("ALTER TABLE 'nested' SET TBLPROPERTIES "
                    + "('delta.columnMapping.mode' = 'name')").rows());
            assertEquals(List.of("commitInfo", "protocol", "metaData"), keys(last(path)));
            final var protocol = protocol(path);
            assertEquals(List.of(3, 7), List.of(protocol.reader(), protocol.writer()));
            assertEquals(List.of("columnMapping"), protocol.readerFeatures());
            assertEquals(Set.of("appendOnly", "invariants", "columnMapping"), Set.copyOf(protocol.writerFeatures()));
            final var configuration = snapshot(path).metadata().configuration();
            assertEquals("name", configuration.get("delta.columnMapping.mode"));
            assertEquals("6", configuration.get("delta.columnMapping.maxColumnId"));
            // Each field, at every depth, is its own physical name.
            final var given = new LinkedHashMap<String, Long>();
            visit(ok(JSON.parse(snapshot(path).metadata().schema())), given);
            assertEquals(Map.of("i", 1L, "info", 2L, "ex", 3L, "y", 4L, "items", 5L, "z", 6L), given);
            // The file written before reads, and an append after it.
            sql("INSERT INTO 'nested' VALUES (2, {'ex': 20, 'y': 'b'}, [{'z': 2}])");
            assertEquals(List.of(row("i", 1L, "ex", 10L, "z", 1L), row("i", 2L, "ex", 20L, "z", 2L)),
                    sql("SELECT i, info.ex AS ex, items[1].z AS z FROM 'nested' ORDER BY i").rows());
            // Turning it on again changes nothing.
            assertEquals(List.of(Map.of("version", -1L)), sql("ALTER TABLE 'nested' SET TBLPROPERTIES "
                    + "('delta.columnMapping.mode' = 'name')").rows());
        }

        /**
         * Records each field's column id in {@code given} by name, at every depth, checking its physical name is its
         * name.
         */
        private static void visit(final Object type, final Map<String, Long> given) {
            if (!(type instanceof Map<?, ?> map)) {
                return;
            }
            if (map.get("fields") instanceof List<?> fields) {
                for (final var field : fields) {
                    final var object = (Map<?, ?>) field;
                    final var metadata = (Map<?, ?>) object.get("metadata");
                    assertEquals(object.get("name"), metadata.get("delta.columnMapping.physicalName"));
                    given.put((String) object.get("name"), ((Number) metadata.get("delta.columnMapping.id"))
                            .longValue());
                    visit(object.get("type"), given);
                }
            }
            for (final var key : List.of("elementType", "keyType", "valueType")) {
                visit(map.get(key), given);
            }
        }

        @Test
        void testNoneAgainAndIdModeAreUnsupported() {
            assertEquals(List.of(Map.of("version", -1L)), sql("ALTER TABLE 'lake' SET TBLPROPERTIES "
                    + "('delta.columnMapping.mode' = 'none')").rows());
            assertFalse(Features.holds(protocol(root), "columnMapping"));
            sql("ALTER TABLE 'lake' SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name')");
            failsWith(engine.execute("ALTER TABLE 'lake' SET TBLPROPERTIES ('delta.columnMapping.mode' = 'none')"),
                    Kind.UNSUPPORTED, "none");
            failsWith(engine.execute("ALTER TABLE 'lake' SET TBLPROPERTIES ('delta.columnMapping.mode' = 'id')"),
                    Kind.UNSUPPORTED, "id");
            failsWith(engine.execute("ALTER TABLE 'lake' SET TBLPROPERTIES ('delta.columnMapping.mode' = 'names')"),
                    Kind.INVALID, "names");
        }

        @Test
        void testNoOtherAlterTurnsMappingOn() {
            final var before = protocol(root);
            for (final var clause : List.of("ADD COLUMN c INTEGER", "ADD COLUMN IF NOT EXISTS c INTEGER",
                    "SET TBLPROPERTIES ('owner' = 'a', 'delta.appendOnly' = 'false')",
                    "SET TBLPROPERTIES ('delta.isolationLevel' = 'Serializable')",
                    "SET TBLPROPERTIES ('delta.logRetentionDuration' = 'interval 9 days')",
                    "UNSET TBLPROPERTIES ('owner')", "UNSET TBLPROPERTIES IF EXISTS ('absent')")) {
                sql("ALTER TABLE 'lake' " + clause);
                assertEquals(before, protocol(root), clause);
                assertTrue(snapshot(root).metadata().configuration().keySet().stream().noneMatch(key -> key
                        .startsWith("delta.columnMapping")), clause);
            }
        }
    }
    @Nested
    class Columns {

        /**
         * The table {@code name}, in name mode: the table written in setup, or a new one with i, s and the partition
         * column p.
         */
        private Path mapped(final String name) {
            final var path = directory.resolve(name);
            if (!name.equals("lake")) {
                ok(new DeltaWriter(DeltaOptions.builder().partitions(List.of("p")).build()).write(LOCAL,
                        location(path), sql("SELECT * FROM (VALUES (1::BIGINT, 'a', 'x'), (2, 'b', 'y')) v(i, s, p)")));
            }
            sql("ALTER TABLE '" + name + "' SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name')");
            return path;
        }

        /**
         * Rewrites the latest commit's {@code metaData} of the table at {@code path} through {@code change}, as
         * another engine might have written it.
         */
        private static void patch(final Path path, final Consumer<Map<Object, Object>> change) throws IOException {
            final var file = commits(path).getLast();
            final var lines = new ArrayList<String>();
            for (final var line : Files.readAllLines(file)) {
                if (((Map<?, ?>) ok(JSON.parse(line))).get("metaData") instanceof Map<?, ?> metadata) {
                    final var copy = new LinkedHashMap<Object, Object>(metadata);
                    change.accept(copy);
                    lines.add(JSON.write(Map.of("metaData", copy)));
                } else {
                    lines.add(line);
                }
            }
            Files.writeString(file, String.join("\n", lines));
        }

        /**
         * {@code metadata} with {@code key} = {@code value} in its configuration.
         */
        private static void configure(final Map<Object, Object> metadata, final String key, final String value) {
            final var configuration = new LinkedHashMap<Object, Object>((Map<?, ?>) metadata.get("configuration"));
            configuration.put(key, value);
            metadata.put("configuration", configuration);
        }

        @Test
        void testWithoutMappingTheyAreUnsupported() {
            for (final var clause : List.of("DROP COLUMN s", "RENAME COLUMN s TO t")) {
                failsWith(engine.execute("ALTER TABLE 'lake' " + clause), Kind.UNSUPPORTED,
                        "delta.columnMapping.mode");
            }
        }

        @Test
        void testRenameKeepsThePhysicalNameAndReadsBack() throws IOException {
            mapped("lake");
            sql("ALTER TABLE 'lake' RENAME COLUMN s TO t");
            final var actions = last(root);
            assertEquals(List.of("commitInfo", "metaData"), keys(actions));
            final var field = (Map<?, ?>) fields(actions).getLast();
            assertEquals("t", field.get("name"));
            assertEquals("s", ((Map<?, ?>) field.get("metadata")).get("delta.columnMapping.physicalName"));
            sql("INSERT INTO 'lake' VALUES (3, 'c')");
            sql("UPDATE 'lake' SET t = 'B' WHERE i = 2");
            sql("DELETE FROM 'lake' WHERE i = 1");
            final var table = sql("SELECT * FROM 'lake' ORDER BY i");
            assertEquals(List.of("i", "t"), table.schema().names());
            assertEquals(List.of(row("i", 2L, "t", "B"), row("i", 3L, "t", "c")), table.rows());
            failsWith(engine.execute("ALTER TABLE 'lake' RENAME COLUMN t TO I"), Kind.INVALID, "it has a column i");
            failsWith(engine.execute("ALTER TABLE 'lake' RENAME COLUMN absent TO x"), Kind.INVALID, "absent");
        }

        @Test
        void testRenamingAPartitionColumnRenamesItInPartitionColumns() throws IOException {
            final var path = mapped("parted");
            sql("ALTER TABLE 'parted' RENAME COLUMN p TO q");
            assertEquals(List.of("q"), metadata(last(path)).get("partitionColumns"));
            sql("INSERT INTO 'parted' VALUES (3, 'c', 'x')");
            assertEquals(List.of(row("i", 1L, "q", "x"), row("i", 3L, "q", "x")),
                    sql("SELECT i, q FROM 'parted' WHERE q = 'x' ORDER BY i").rows());
        }

        @Test
        void testRenamingAColumnRenamesItsStatsColumnsEntry() throws IOException {
            mapped("lake");
            patch(root, metadata -> configure(metadata, "delta.dataSkippingStatsColumns", "i, `s`"));
            sql("ALTER TABLE 'lake' RENAME COLUMN S TO t");
            assertEquals("i,`t`", snapshot(root).metadata().configuration().get("delta.dataSkippingStatsColumns"));
        }

        @Test
        void testADropLeavesTheDataAndAReAddDoesNotBringItBack() throws IOException {
            mapped("lake");
            final var before = files();
            sql("ALTER TABLE 'lake' DROP COLUMN s");
            assertEquals(before, files());
            assertEquals(List.of("i"), sql("SELECT * FROM 'lake'").schema().names());
            sql("ALTER TABLE 'lake' ADD COLUMN s VARCHAR");
            assertEquals(List.of(row("i", 1L, "s", null), row("i", 2L, "s", null)),
                    sql("SELECT i, s FROM 'lake' ORDER BY i").rows());
            assertEquals(List.of(Map.of("version", -1L)), sql("ALTER TABLE 'lake' DROP COLUMN IF EXISTS absent")
                    .rows());
        }

        @Test
        void testTheDropRefusals() throws IOException {
            final var path = mapped("parted");
            patch(path, metadata -> {
                final var schema = new LinkedHashMap<Object, Object>((Map<?, ?>) ok(JSON.parse((String) metadata.get(
                        "schemaString"))));
                final var fields = new ArrayList<Object>((List<?>) schema.get("fields"));
                final var first = new LinkedHashMap<Object, Object>((Map<?, ?>) fields.getFirst());
                final var own = new LinkedHashMap<Object, Object>((Map<?, ?>) first.get("metadata"));
                own.put("delta.invariants", JSON.write(Map.of("expression", Map.of("expression", "i > 0"))));
                first.put("metadata", own);
                fields.set(0, first);
                schema.put("fields", fields);
                metadata.put("schemaString", JSON.write(schema));
                // An entry compares regardless of case.
                configure(metadata, "delta.dataSkippingStatsColumns", "i, `S`");
            });
            final var count = commits(path).size();
            for (final var refused : List.of(List.of("p", "partition"), List.of("i", "delta.invariants"),
                    List.of("s", "delta.dataSkippingStatsColumns"), List.of("absent", "absent"))) {
                failsWith(engine.execute("ALTER TABLE 'parted' DROP COLUMN " + refused.getFirst()), Kind.INVALID,
                        refused.getLast());
            }
            failsWith(engine.execute("ALTER TABLE 'parted' RENAME COLUMN i TO j"), Kind.INVALID, "delta.invariants");
            assertEquals(count, commits(path).size());
            mapped("lake");
            sql("ALTER TABLE 'lake' DROP COLUMN s");
            failsWith(engine.execute("ALTER TABLE 'lake' DROP COLUMN i"), Kind.INVALID, "last");
        }

        @Test
        void testAStatsColumnsEntryOfANestedFieldNamesItsColumn() throws IOException, URISyntaxException {
            final var path = named(directory.resolve("mapped"));
            // A commit of a metaData action to patch.
            sql("ALTER TABLE 'mapped' SET TBLPROPERTIES ('owner' = 'a')");
            patch(path, metadata -> configure(metadata, "delta.dataSkippingStatsColumns", "id, `info`.ex"));
            failsWith(engine.execute("ALTER TABLE 'mapped' DROP COLUMN info"), Kind.INVALID,
                    "delta.dataSkippingStatsColumns names it");
            sql("ALTER TABLE 'mapped' RENAME COLUMN info TO detail");
            assertEquals("id,`detail`.ex", snapshot(path).metadata().configuration().get(
                    "delta.dataSkippingStatsColumns"));
        }

        @Test
        void testASparkMappedTableUpdatesAfterADropAndARename() throws IOException, URISyntaxException {
            named(directory.resolve("mapped"));
            final var before = sql("SELECT id, info.ex AS ex FROM 'mapped' ORDER BY id").rows();
            sql("ALTER TABLE 'mapped' DROP COLUMN label");
            sql("ALTER TABLE 'mapped' RENAME COLUMN info TO detail");
            sql("UPDATE 'mapped' SET id = id + 100 WHERE id = 1");
            final var table = sql("SELECT * FROM 'mapped'");
            assertEquals(List.of("id", "detail", "at", "part"), table.schema().names());
            final var after = sql("SELECT id, detail.ex AS ex FROM 'mapped' ORDER BY id").rows();
            assertEquals(before.size(), after.size());
            final var moved = after.stream().filter(row -> row.get("id").equals(101L)).findFirst().orElseThrow();
            assertEquals(before.getFirst().get("ex"), moved.get("ex"));
        }
    }
}

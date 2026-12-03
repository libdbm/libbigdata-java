package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.internal.Schemas;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static com.libdbm.bigdata.format.delta.ReplayTests.fixtures;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The cross-engine fixtures read as a reference reader reads them: the Parquet checkpoints, the Delta fixtures, and
 * every fixture at every version against the reference rows ({@code rows.txt}).
 */
class FixtureTests {

    static final LocalStorage LOCAL = new LocalStorage();
    private static final List<Long> LIVE = List.of(0L, 1L, 2L, 4L, 5L, 6L, 7L, 8L, 9L, 10L, 11L, 12L, 13L, 14L, 15L,
            16L, 17L, 100L, 101L, 102L, 103L);

    /**
     * A copy of the fixture {@code name} at {@code target}, so a test may damage it.
     */
    static Path copy(final String name, final Path target) throws IOException, URISyntaxException {
        final var source = fixtures().resolve(name);
        try (var paths = Files.walk(source)) {
            for (final var path : paths.toList()) {
                final var copy = target.resolve(source.relativize(path).toString());
                if (Files.isDirectory(path)) {
                    Files.createDirectories(copy);
                } else {
                    Files.copy(path, copy);
                }
            }
        }
        return target;
    }

    static Location location(final Path path) {
        return Location.file(path.toString());
    }

    /**
     * The table at {@code path}, at {@code version} (null for the latest).
     */
    static Table read(final Path path, final Long version) {
        return ok(new DeltaReader(DeltaOptions.builder().version(version).build()).read(LOCAL, location(path),
                ScanOptions.defaults()));
    }

    /**
     * The {@code id} column of {@code table}, sorted.
     */
    static List<Long> ids(final Table table) {
        return table.column("id").value().orElseThrow().values().stream().map(value -> (Long) value).sorted().toList();
    }

    /**
     * A value as the reference {@code rows.txt} shows it.
     */
    static String show(final Object value) {
        return switch (value) {
            case null -> "null";
            case String text -> "\"" + text + "\"";
            case Instant at -> "t" + Conversions.micros(at);
            case Map<?, ?> map -> map.entrySet().stream().map(entry -> show(entry.getKey()) + ":"
                    + show(entry.getValue())).collect(Collectors.joining(",", "{", "}"));
            case List<?> list -> list.stream().map(FixtureTests::show).collect(Collectors.joining(",", "[", "]"));
            default -> String.valueOf(value);
        };
    }

    /**
     * {@code table}'s schema and rows as lines of {@code rows.txt}.
     */
    static List<String> show(final String name, final long version, final Table table) {
        final var schema = table.schema().fields().stream().map(field -> field.name() + ":" + field.type().label()
                + ":" + field.nullable()).collect(Collectors.joining(","));
        final var rows = table.rows().stream().map(row -> row.values().stream().map(FixtureTests::show)
                .collect(Collectors.joining(";"))).sorted().collect(Collectors.joining("/"));
        return List.of(name + "|" + version + "|schema|" + schema, name + "|" + version + "|rows|" + rows);
    }

    @Nested
    class ParquetCheckpoints {

        @TempDir
        Path dir;

        Path table;

        @BeforeEach
        void setup() throws IOException, URISyntaxException {
            // A delta-rs table: commits 0..11 with a delete at 9 and a standard _last_checkpoint and
            // 9.checkpoint.parquet. Copied so tests may damage it.
            table = copy("rs_checkpoint", dir.resolve("t"));
        }

        /**
         * Deletes the JSON commits {@code from} to {@code to}, as an engine's log retention does.
         */
        private void clean(final Path path, final int from, final int to) throws IOException {
            for (var version = from; version <= to; version++) {
                Files.delete(path.resolve("_delta_log").resolve("%020d.json".formatted(version)));
            }
        }

        @Test
        void testATableWithAParquetCheckpointReadsCorrectly() {
            assertEquals(LIVE, ids(read(table, null)));
        }

        @Test
        void testTheReadStartsAtTheCheckpointNotVersion0() throws IOException {
            // A commit before the checkpoint is never replayed, so garbage there must not matter.
            Files.writeString(table.resolve("_delta_log/00000000000000000002.json"), "not json\n");
            assertEquals(LIVE, ids(read(table, null)));
            assertEquals(LIVE.stream().filter(id -> id < 102).toList(), ids(read(table, 10L)));
        }

        @Test
        void testACleanedUpLogReadsFromTheCheckpoint() throws IOException {
            clean(table, 0, 9);
            assertEquals(LIVE, ids(read(table, null)));
        }

        @Test
        void testA2PartCheckpointReadsWithEarlierCommitsCleanedUp() throws IOException, URISyntaxException {
            final var multipart = copy("rs_multipart", dir.resolve("multipart"));
            clean(multipart, 0, 9);
            assertEquals(LIVE, ids(read(multipart, null)));
        }

        @Test
        void testCheckpointsAreFoundByListingNotOnlyLastCheckpoint() throws IOException, URISyntaxException {
            // delta-rs: commits 0..9 append ids 2v and 2v+1, checkpoints at 7 and 9, then commits 0..6 deleted by
            // log cleanup.
            final var cleaned = copy("rs_cleaned", dir.resolve("cleaned"));
            assertEquals(20, read(cleaned, null).size());
            // Before the checkpoint _last_checkpoint names.
            assertEquals(16, read(cleaned, 7L).size());
            assertEquals(18, read(cleaned, 8L).size());
            Files.delete(cleaned.resolve("_delta_log/_last_checkpoint"));
            assertEquals(20, read(cleaned, null).size());
            assertEquals(16, read(cleaned, 7L).size());
        }

        @Test
        void testAGapAfterTheCheckpointStillThrows() throws IOException {
            clean(table, 10, 10);
            failsWith(new DeltaReader(DeltaOptions.defaults()).read(LOCAL, location(table), ScanOptions.defaults()),
                    Kind.CORRUPT, "version 10 is missing");
        }

        @Test
        void testAV2CheckpointWhoseSidecarIsMissingIsRejectedNotMisread() {
            final var checkpoint = table.resolve("_delta_log/00000000000000000009.checkpoint.parquet");
            final var schema = ok(Schema.of(List.of(Field.nested("sidecar", DataType.STRUCT,
                    List.of(Field.of("path", DataType.STRING))))));
            final var rows = ok(Table.rows("checkpoint", List.of(Map.of("sidecar", Map.of("path", "abc.parquet"))),
                    schema));
            ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, location(checkpoint), rows));
            // V2 checkpoints are read: the sidecar it names is missing.
            failsWith(new DeltaReader(DeltaOptions.defaults()).read(LOCAL, location(table), ScanOptions.defaults()),
                    Kind.CORRUPT, "names the sidecar abc.parquet, which is missing");
        }
    }

    @Nested
    class DeltaFixtures {

        // delta-rs: struct, array and map columns, with nulls at each level.
        private static final String NESTED = "rs_nested";

        @Test
        void testReadsThisLibrarysOwnDeletionVectorTable() throws URISyntaxException {
            final var table = read(fixtures().resolve("libbigdata_written"), null);
            assertEquals(List.of(1L, 3L, 5L, 7L, 9L, 100L, 101L, 102L, 103L, 104L), ids(table));
            assertEquals(DataType.INT64, table.column("id").value().orElseThrow().type());
            assertTrue(table.column("name").value().orElseThrow().values().contains("n100"));
        }

        @Test
        void testReadsADeltaRsTableWithStructArrayAndMapColumns() throws URISyntaxException {
            final var table = read(fixtures().resolve(NESTED), null);
            assertEquals(DataType.STRUCT, table.schema().field("info").orElseThrow().type());
            assertEquals(DataType.LIST, table.schema().field("tags").orElseThrow().type());
            assertEquals(DataType.MAP, table.schema().field("props").orElseThrow().type());
            final var rows = new ArrayList<>(table.rows());
            rows.sort((first, second) -> Long.compare((Long) first.get("id"), (Long) second.get("id")));
            final var second = new LinkedHashMap<String, Object>();
            second.put("id", 2L);
            second.put("info", null);
            second.put("tags", List.of());
            second.put("props", null);
            // A nested INT32 is held as a Long, core's form of a nested integer.
            final var info = new HashMap<String, Object>();
            info.put("a", 3L);
            info.put("b", null);
            final var third = new LinkedHashMap<String, Object>();
            third.put("id", 3L);
            third.put("info", info);
            third.put("tags", null);
            third.put("props", Map.of());
            assertEquals(List.of(Map.of("id", 1L, "info", Map.of("a", 1L, "b", "x"), "tags", List.of(1L, 2L),
                    "props", Map.of("k1", 1.5)), second, third), rows);
        }

        @Test
        void testNestedTypesRoundTripThroughTheDeltaSchema() throws IOException, URISyntaxException {
            final var nested = fixtures().resolve(NESTED);
            final var schema = ok(new DeltaReader(DeltaOptions.defaults()).schema(LOCAL, location(nested)));
            final var text = Schemas.toJSON(schema);
            String logged = null;
            for (final var line : Files.readAllLines(nested.resolve("_delta_log/00000000000000000000.json"),
                    StandardCharsets.UTF_8)) {
                if (ok(JSON.parse(line, true)) instanceof Map<?, ?> action
                        && action.get("metaData") instanceof Map<?, ?> metadata) {
                    logged = (String) metadata.get("schemaString");
                    break;
                }
            }
            assertTrue(Schemas.sameStructure(text, logged), text);
            assertEquals(text, Schemas.toJSON(Schemas.fromJSON(text)));
        }

        @Test
        void testTimeTravelOnTheFixtureSeesPreDeleteRows() throws URISyntaxException {
            assertEquals(List.of(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L),
                    ids(read(fixtures().resolve("libbigdata_written"), 0L)));
        }

        // Externally-authored deletion-vector tables (Spark and delta-spark): both delete id >= 5 from ids 0..9.
        @ParameterizedTest
        @ValueSource(strings = {"spark_written", "spark4_written"})
        void testReadsAEngineDeletionVectorTable(final String engine) throws URISyntaxException {
            assertEquals(List.of(0L, 1L, 2L, 3L, 4L), ids(read(fixtures().resolve(engine), null)));
        }
    }

    @Nested
    class Oracle {

        @Test
        void testEveryFixtureReadsAtEveryVersion() throws IOException, URISyntaxException {
            final var expected = Files.readAllLines(fixtures().resolve("rows.txt")).stream()
                    .filter(line -> !line.startsWith("#")).toList();
            final var actual = new ArrayList<String>();
            for (final var name : List.of("libbigdata_written", "spark_written", "spark4_written", "spark4_row_groups",
                    "rs_checkpoint", "rs_multipart", "rs_cleaned", "rs_nested")) {
                final var path = fixtures().resolve(name);
                for (final var version : ok(new DeltaLog(LOCAL, location(path)).versions())) {
                    actual.addAll(show(name, version, read(path, version)));
                }
            }
            assertEquals(80, actual.size());
            assertEquals(expected, actual);
        }
    }
}

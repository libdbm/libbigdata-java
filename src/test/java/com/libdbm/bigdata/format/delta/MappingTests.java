package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.internal.Conflicts;
import com.libdbm.bigdata.format.delta.internal.Pin;
import com.libdbm.bigdata.format.delta.internal.Schemas;
import com.libdbm.bigdata.format.delta.internal.Stager;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.Mutations;
import com.libdbm.bigdata.scan.Reads;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.StorageTransactionLog;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.InputStream;
import java.net.URISyntaxException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TimeZone;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.delta.ReaderTests.READER;
import static com.libdbm.bigdata.format.delta.ReaderTests.add;
import static com.libdbm.bigdata.format.delta.ReaderTests.metadata;
import static com.libdbm.bigdata.format.delta.ReaderTests.parquet;
import static com.libdbm.bigdata.format.delta.ReaderTests.protocol;
import static com.libdbm.bigdata.format.delta.ReaderTests.read;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.ReaderTests.schema;
import static com.libdbm.bigdata.format.delta.ReaderTests.table;
import static com.libdbm.bigdata.format.delta.ReplayTests.ROOT;
import static com.libdbm.bigdata.format.delta.ReplayTests.commit;
import static com.libdbm.bigdata.format.delta.ReplayTests.fixtures;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The {@code columnMapping} (name mode) and {@code timestampNtz} reads. Over tables built at test time (Parquet files
 * with physical names written by the Parquet
 * writer, logs by hand), each column-mapped case under reader version 2 (the legacy form, the mode named by the table
 * property alone) and under (3, 7) listing {@code columnMapping}: a whole, projected and filtered read, a renamed
 * column, partition values keyed by physical name, a struct's physical child names; reader version 2 without a mode;
 * id mode; {@code timestamp_ntz} values, a partition value of one, and the feature missing.
 */
class MappingTests {

    private static final String LEGACY = "legacy";

    private static final String FEATURES = "features";
    /**
     * The data files' schema: the physical names, without the partition column.
     */
    private static final Schema PHYSICAL = schema(Field.of("col-a1", DataType.INT64),
            Field.of("col-b2", DataType.STRING), Field.nested("col-i6", DataType.STRUCT, List.of(
                    Field.of("col-x4", DataType.INT64), Field.of("col-y5", DataType.STRING))));
    private static final Map<String, String> NAME = Map.of(Schemas.MODE, "name", "delta.columnMapping.maxColumnId",
            "6");

    /**
     * The protocol of the form {@code form}: reader version 2, or (3, 7) listing {@code columnMapping}.
     */
    private static String form(final String form) {
        return form.equals(LEGACY) ? protocol(2, 5, null, null)
                : protocol(3, 7, List.of("columnMapping"), List.of("columnMapping"));
    }

    private static Field mapped(final Field field, final int id, final String physical) {
        return field.withMetadata(Map.of("delta.columnMapping.id", id, Schemas.PHYSICAL, physical));
    }

    /**
     * The logical schema: id, name, part (the partition column) and info, a struct of x and y.
     */
    private static Schema logical(final String name) {
        return schema(mapped(Field.of("id", DataType.INT64), 1, "col-a1"),
                mapped(Field.of(name, DataType.STRING), 2, "col-b2"),
                mapped(Field.of("part", DataType.STRING), 3, "col-p3"),
                mapped(Field.nested("info", DataType.STRUCT, List.of(mapped(Field.of("x", DataType.INT64), 4,
                        "col-x4"), mapped(Field.of("y", DataType.STRING), 5, "col-y5"))), 6, "col-i6"));
    }

    /**
     * A column-mapped table of {@code form}: ids 1 and 2 in part a, 3 in part b.
     */
    private static MemoryStorage mapped(final String form) {
        final var storage = new MemoryStorage();
        parquet(storage, "col-p3=a/one.parquet", table(PHYSICAL, List.of(
                row("col-a1", 1L, "col-b2", "n1", "col-i6", Map.of("col-x4", 10L, "col-y5", "p")),
                row("col-a1", 2L, "col-b2", "n2", "col-i6", Map.of("col-x4", 20L, "col-y5", "q")))));
        parquet(storage, "col-p3=b/two.parquet", table(PHYSICAL, List.of(
                row("col-a1", 3L, "col-b2", "n3", "col-i6", Map.of("col-x4", 30L, "col-y5", "r")))));
        commit(storage, 0, form(form), metadata(logical("name"), List.of("part"), NAME),
                add("col-p3=a/one.parquet", Map.of("col-p3", "a"), null),
                add("col-p3=b/two.parquet", Map.of("col-p3", "b"), null));
        return storage;
    }

    /**
     * A copy of the {@code spark_mapped} fixture at {@code target} without its {@code timestamp_ntz} type and
     * feature, which this library does not write: {@code at} is a plain timestamp.
     */
    static Path named(final Path target) throws IOException, URISyntaxException {
        final var path = FixtureTests.copy("spark_mapped", target);
        for (final var version : List.of(0, 2, 3)) {
            patch(path, version, "\\\"type\\\":\\\"timestamp_ntz\\\"", "\\\"type\\\":\\\"timestamp\\\"");
        }
        patch(path, 0, "\"readerFeatures\":[\"timestampNtz\",\"columnMapping\"]",
                "\"readerFeatures\":[\"columnMapping\"]");
        patch(path, 0, "\"writerFeatures\":[\"timestampNtz\",\"columnMapping\",",
                "\"writerFeatures\":[\"columnMapping\",");
        return path;
    }

    /**
     * Commit {@code version} of the table at {@code path} with every {@code from} replaced by {@code to}.
     */
    static void patch(final Path path, final int version, final String from, final String to)
            throws IOException {
        final var file = path.resolve("_delta_log").resolve(String.format("%020d.json", version));
        final var text = Files.readString(file);
        assertTrue(text.contains(from), from);
        Files.writeString(file, text.replace(from, to));
    }

    /**
     * Rows of the fixture's schema for {@code ids}: part b for an even id, c for an odd one.
     */
    static Table more(final List<Long> ids) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (final var i : ids) {
            rows.add(Map.of("id", i, "label", "n" + i, "info", Map.of("ex", i * 10, "y", "v" + i), "at",
                    Instant.parse(String.format("2024-01-%02dT00:00:00Z", i)), "part", i % 2 == 0 ? "b" : "c"));
        }
        return ok(Table.rows("t", rows, new Schema(List.of(Field.of("id", DataType.INT64),
                Field.of("label", DataType.STRING), Field.nested("info", DataType.STRUCT, List.of(
                        Field.of("ex", DataType.INT64), Field.of("y", DataType.STRING))),
                Field.of("at", DataType.TIMESTAMP), Field.of("part", DataType.STRING)))));
    }

    private static List<Map<String, Object>> sorted(final Table table) {
        final var rows = new ArrayList<>(table.rows());
        rows.sort(Comparator.comparing(row -> (Long) row.get("id")));
        return rows;
    }

    @Nested
    class ColumnMapping {

        @ParameterizedTest
        @ValueSource(strings = {LEGACY, FEATURES})
        void testAWholeReadHasTheLogicalNames(final String form) {
            final var table = read(mapped(form), ScanOptions.defaults());
            assertEquals(List.of("id", "name", "part", "info"), table.schema().names());
            assertEquals(List.of("x", "y"), table.schema().field("info").orElseThrow().children().stream()
                    .map(Field::name).toList());
            assertEquals(List.of(row("id", 1L, "name", "n1", "part", "a", "info", Map.of("x", 10L, "y", "p")),
                    row("id", 2L, "name", "n2", "part", "a", "info", Map.of("x", 20L, "y", "q")),
                    row("id", 3L, "name", "n3", "part", "b", "info", Map.of("x", 30L, "y", "r"))), sorted(table));
            assertEquals(table.schema().names(), ok(READER.schema(mapped(form), ROOT)).names());
        }

        @ParameterizedTest
        @ValueSource(strings = {LEGACY, FEATURES})
        void testAProjectedRead(final String form) {
            final var table = read(mapped(form), ScanOptions.builder().projection(List.of("name", "id")).build());
            assertEquals(List.of("id", "name"), table.schema().names());
            assertEquals(List.of(row("id", 1L, "name", "n1"), row("id", 2L, "name", "n2"), row("id", 3L,
                    "name", "n3")), sorted(table));
            final var parts = read(mapped(form), ScanOptions.builder().projection(List.of("part")).build());
            assertEquals(List.of("a", "a", "b"), parts.column("part").value().orElseThrow().values().stream().sorted()
                    .toList());
        }

        @ParameterizedTest
        @ValueSource(strings = {LEGACY, FEATURES})
        void testAFilteredRead(final String form) {
            // A filter names logical columns; the data files hold physical ones.
            final var filter = RowFilter.and(List.of(RowFilter.compare("id", FilterOp.GE, 2L),
                    RowFilter.compare("part", FilterOp.EQ, "b")));
            final var table = read(mapped(form), ScanOptions.builder().filter(filter).build());
            assertTrue(table.column("id").value().orElseThrow().values().contains(3L));
            final var projected = read(mapped(form), ScanOptions.builder().filter(filter)
                    .projection(List.of("name")).build());
            assertTrue(projected.column("name").value().orElseThrow().values().contains("n3"));
        }

        @ParameterizedTest
        @ValueSource(strings = {LEGACY, FEATURES})
        void testARenamedColumn(final String form) {
            final var storage = mapped(form);
            // A rename changes the logical name alone: the data files keep the physical one.
            commit(storage, 1, metadata(logical("label"), List.of("part"), NAME));
            final var renamed = read(storage, ScanOptions.defaults());
            assertEquals(List.of("id", "label", "part", "info"), renamed.schema().names());
            assertEquals(List.of("n1", "n2", "n3"), sorted(renamed).stream().map(row -> row.get("label")).toList());
            final var before = ok(new DeltaReader(DeltaOptions.builder().version(0L).build()).read(storage, ROOT,
                    ScanOptions.defaults()));
            assertEquals(List.of("n1", "n2", "n3"), sorted(before).stream().map(row -> row.get("name")).toList());
            failsWith(READER.read(storage, ROOT, ScanOptions.builder().projection(List.of("name")).build()),
                    Kind.INVALID, "Unknown column(s) name");
        }

        @ParameterizedTest
        @ValueSource(strings = {LEGACY, FEATURES})
        void testAPartitionedColumnMappedTableReadsItsPartitionValuesByPhysicalName(final String form) {
            final var table = read(mapped(form), ScanOptions.defaults());
            assertEquals(List.of("a", "a", "b"), sorted(table).stream().map(row -> row.get("part")).toList());
        }

        @ParameterizedTest
        @ValueSource(strings = {LEGACY, FEATURES})
        void testIdModeIsUnsupported(final String form) {
            final var storage = new MemoryStorage();
            commit(storage, 0, form(form), metadata(logical("name"), List.of("part"), Map.of(Schemas.MODE, "id")),
                    add("gone.parquet"));
            failsWith(READER.read(storage, ROOT, ScanOptions.defaults()), Kind.UNSUPPORTED,
                    "Cannot read Delta table " + ROOT + ": unsupported column mapping mode \"id\"");
            failsWith(READER.schema(storage, ROOT), Kind.UNSUPPORTED, "column mapping mode");
        }

        @ParameterizedTest
        @ValueSource(strings = {LEGACY, FEATURES})
        void testAProjectedReadOfFlatFilesReadsThePhysicalColumns(final String form) {
            // Files without nested columns are read projected: the projection must name the physical columns.
            final var storage = new MemoryStorage();
            final var flat = schema(Field.of("col-a1", DataType.INT64), Field.of("col-b2", DataType.STRING));
            parquet(storage, "a.parquet", table(flat, List.of(row("col-a1", 1L, "col-b2", "n1"))));
            final var schema = schema(mapped(Field.of("id", DataType.INT64), 1, "col-a1"),
                    mapped(Field.of("name", DataType.STRING), 2, "col-b2"));
            commit(storage, 0, form(form), metadata(schema, List.of(), NAME), add("a.parquet"));
            assertEquals(List.of(row("name", "n1")), read(storage, ScanOptions.builder().projection(List.of("name"))
                    .build()).rows());
        }

        @Test
        void testReaderVersion2WithoutAModeReadsAsVersion1() {
            final var plain = schema(Field.of("id", DataType.INT64), Field.of("other", DataType.INT64));
            for (final var configuration : List.of(Map.<String, String>of(), Map.of(Schemas.MODE, "none"))) {
                final var storage = new MemoryStorage();
                parquet(storage, "a.parquet", table(plain, List.of(row("id", 1L, "other", 2L))));
                // The fields' physical names (each the other's name) are ignored without name mode.
                commit(storage, 0, protocol(2, 5, null, null), metadata(schema(mapped(Field.of("id",
                        DataType.INT64), 1, "other"), mapped(Field.of("other", DataType.INT64), 2, "id")), List.of(),
                        configuration), add("a.parquet"));
                assertEquals(List.of(row("id", 1L, "other", 2L)), read(storage, ScanOptions.defaults()).rows());
            }
        }

        /**
         * An older version takes the names it had, over the {@code spark_mapped}
         * fixture (Spark 4.1.1: commit 2 renames {@code name} to {@code label}, commit 3 {@code info.x} to
         * {@code ex}).
         */
        @Test
        void testAnOlderVersionTakesTheNamesItHad() throws URISyntaxException {
            final var table = FixtureTests.read(fixtures().resolve("spark_mapped"), 1L);
            assertEquals(List.of("id", "name", "info", "at", "part"), table.schema().names());
            assertEquals(List.of("x", "y"), List.copyOf(((Map<?, ?>) table.rows().getFirst().get("info")).keySet()));
            final var names = new ArrayList<>(table.column("name").value().orElseThrow().values().stream()
                    .map(String.class::cast).toList());
            names.sort(Comparator.naturalOrder());
            assertEquals(List.of("n1", "n2", "n3"), names);
        }

        /**
         * SQL reads {@code spark_mapped} by the logical names.
         */
        @Test
        void testSQLReadsItByTheLogicalNames() throws URISyntaxException {
            final var path = fixtures().resolve("spark_mapped");
            try (var engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()))) {
                assertEquals(List.of(Map.of("id", 3L, "label", "n3"), Map.of("id", 4L, "label", "n4")),
                        ok(engine.execute("SELECT id, label FROM '" + path + "' WHERE part = 'b' ORDER BY id"))
                                .rows());
            }
        }
    }

    /**
     * Writes to a copy of {@code spark_mapped} (Spark 4.1.1, delta-spark 4.1.0: {@code id}, {@code name}, a struct
     * {@code info} of {@code x} and {@code y}, a {@code timestamp_ntz} {@code at} and the partition column
     * {@code part}, in name mode; commit 1 inserts ids 1 to 3, commit 2 renames {@code name} to {@code label}, commit
     * 3 renames {@code info.x} to {@code ex}, commit 4 inserts id 4), each by physical name, as Spark writes them.
     * Ported from Dart 4.0.0's {@code delta_mapping_test.dart}.
     */
    @Nested
    class Writes {

        // The physical names Spark gave the fixture's columns.
        private static final String ID = "col-ea911345-19b3-4a18-8838-3b0bb5cd1f08";
        private static final String LABEL = "col-abd29f9c-3067-4268-8c97-f0cefa21d0b1";
        private static final String INFO = "col-9bbde16b-b1b9-4a44-8a45-557da518d561";
        private static final String EX = "col-d545a19b-3aa9-492a-87bd-18d814462417";
        private static final String Y = "col-45f263bf-2aae-431c-860d-aeeed25c5be9";
        private static final String AT = "col-0e727af7-d6dc-4a93-b830-d5225f6e2f34";
        private static final String PART = "col-1c1b40f5-07a8-4c82-baa8-dff45fd80998";

        @TempDir
        private Path directory;

        /**
         * A copy of the fixture.
         */
        private Path copy() throws IOException, URISyntaxException {
            return FixtureTests.copy("spark_mapped", directory.resolve("spark_mapped"));
        }

        /**
         * A {@link #copy} without its {@code timestamp_ntz} type and feature ({@link MappingTests#named}).
         */
        private Path named() throws IOException, URISyntaxException {
            return MappingTests.named(directory.resolve("spark_mapped"));
        }

        /**
         * The {@code add} actions of commit {@code version} of the table at {@code path}.
         */
        private static List<Map<?, ?>> adds(final Path path, final long version) throws IOException {
            final var adds = new ArrayList<Map<?, ?>>();
            for (final var line : Files.readAllLines(path.resolve("_delta_log").resolve(
                    String.format("%020d.json", version)))) {
                if (ok(JSON.parse(line)) instanceof Map<?, ?> action && action.get("add") instanceof Map<?, ?> add) {
                    adds.add(add);
                }
            }
            return adds;
        }

        private static DeltaOptions partitioned(final DeltaWriteMode mode) {
            return DeltaOptions.builder().partitions(List.of("part")).mode(mode).build();
        }

        private static Table read(final Path path) {
            return ok(new DeltaReader(DeltaOptions.defaults()).read(FixtureTests.LOCAL, FixtureTests.location(path),
                    ScanOptions.defaults()));
        }

        /**
         * The data file of {@code add} under {@code path}: its schema.
         */
        private static Schema file(final Path path, final Map<?, ?> add) {
            return ok(new ParquetReader(ParquetOptions.defaults()).schema(FixtureTests.LOCAL, FixtureTests.location(
                    path.resolve(URLDecoder.decode((String) add.get("path"), StandardCharsets.UTF_8))),
                    ScanOptions.defaults()));
        }

        @Test
        void testAnAppendWritesByPhysicalName() throws IOException, URISyntaxException {
            final var path = named();
            final var version = ok(new DeltaWriter(partitioned(DeltaWriteMode.APPEND)).write(FixtureTests.LOCAL,
                    FixtureTests.location(path), more(List.of(5L, 6L))));
            final var rows = sorted(read(path));
            assertEquals(List.of(1L, 2L, 3L, 4L, 5L, 6L), rows.stream().map(row -> row.get("id")).toList());
            assertEquals(Map.of("id", 6L, "label", "n6", "info", Map.of("ex", 60L, "y", "v6"), "at",
                    Instant.parse("2024-01-06T00:00:00Z"), "part", "b"), rows.getLast());
            final var added = adds(path, version);
            assertEquals(2, added.size());
            for (final var add : added) {
                // The partition values and the stats are keyed by physical name.
                assertEquals(List.of(PART), List.copyOf(((Map<?, ?>) add.get("partitionValues")).keySet()));
                final var stats = (Map<?, ?>) ok(JSON.parse((String) add.get("stats")));
                // This library writes no stats for a struct column.
                assertEquals(Set.of(ID, LABEL, AT), ((Map<?, ?>) stats.get("minValues")).keySet());
                assertEquals(Set.of(ID, LABEL, AT), ((Map<?, ?>) stats.get("nullCount")).keySet());
                // The file's columns are the physical names, each with its column id as its field id; the partition
                // column is not in it.
                final var schema = file(path, add);
                assertEquals(List.of(ID, LABEL, INFO, AT), schema.names());
                assertEquals(List.of(1, 2, 3, 6), schema.fields().stream().map(Field::id).toList());
                assertEquals(List.of(EX, Y), schema.field(INFO).orElseThrow().children().stream().map(Field::name)
                        .toList());
                assertEquals(List.of(4, 5), schema.field(INFO).orElseThrow().children().stream().map(Field::id)
                        .toList());
            }
        }

        @Test
        void testAStreamedAppendWritesByPhysicalName() throws IOException, URISyntaxException {
            final var path = named();
            final var table = more(List.of(5L, 6L));
            final var version = ok(new DeltaWriter(partitioned(DeltaWriteMode.APPEND)).write(FixtureTests.LOCAL,
                    FixtureTests.location(path), table.schema(), Stream.of(Result.ok(table))));
            assertEquals(6, read(path).size());
            for (final var add : adds(path, version)) {
                assertEquals(List.of(PART), List.copyOf(((Map<?, ?>) add.get("partitionValues")).keySet()));
                assertEquals(List.of(ID, LABEL, INFO, AT), file(path, add).names());
            }
        }

        @Test
        void testAnOverwriteWritesByPhysicalName() throws IOException, URISyntaxException {
            final var path = named();
            final var version = ok(new DeltaWriter(partitioned(DeltaWriteMode.OVERWRITE)).write(FixtureTests.LOCAL,
                    FixtureTests.location(path), more(List.of(7L))));
            assertEquals(List.of(Map.of("id", 7L, "label", "n7", "info", Map.of("ex", 70L, "y", "v7"), "at",
                    Instant.parse("2024-01-07T00:00:00Z"), "part", "c")), read(path).rows());
            // The schema is unchanged, so the mapping is kept.
            final var log = Files.readString(path.resolve("_delta_log").resolve(String.format("%020d.json",
                    version)));
            assertTrue(!log.contains("metaData"), log);
            assertEquals(Map.of(PART, "c"), adds(path, version).getFirst().get("partitionValues"));
            assertEquals(List.of(ID, LABEL, INFO, AT), file(path, adds(path, version).getFirst()).names());
            // An overwrite that changes the schema would need new physical names, whole or streamed.
            final var other = ok(Table.rows("t", List.of(Map.of("other", 1L))));
            final var writer = new DeltaWriter(DeltaOptions.builder().mode(DeltaWriteMode.OVERWRITE).build());
            final var root = FixtureTests.location(path);
            failsWith(writer.write(FixtureTests.LOCAL, root, other), Kind.UNSUPPORTED, "maps its columns by name");
            failsWith(writer.write(FixtureTests.LOCAL, root, other.schema(), Stream.of(Result.ok(other))),
                    Kind.UNSUPPORTED, "maps its columns by name");
            assertEquals(1, read(path).size());
        }

        /**
         * Every live {@code add} of the table at {@code path}, replayed from its log.
         */
        private static List<Map<?, ?>> live(final Path path) throws IOException {
            final var added = new LinkedHashMap<Object, Map<?, ?>>();
            final List<Path> logs;
            try (var files = Files.list(path.resolve("_delta_log"))) {
                logs = files.filter(file -> file.toString().endsWith(".json")).sorted().toList();
            }
            for (final var log : logs) {
                for (final var line : Files.readAllLines(log)) {
                    final var action = (Map<?, ?>) ok(JSON.parse(line));
                    if (action.get("add") instanceof Map<?, ?> add) {
                        added.put(add.get("path"), add);
                    } else if (action.get("remove") instanceof Map<?, ?> remove) {
                        added.remove(remove.get("path"));
                    }
                }
            }
            return List.copyOf(added.values());
        }

        /**
         * Each live file of the table at {@code path} names its partition values, stats and columns by physical
         * name.
         */
        private static void physical(final Path path) throws IOException {
            for (final var add : live(path)) {
                assertEquals(List.of(PART), List.copyOf(((Map<?, ?>) add.get("partitionValues")).keySet()));
                final var keys = ((Map<?, ?>) ((Map<?, ?>) ok(JSON.parse((String) add.get("stats"))))
                        .get("minValues")).keySet();
                // Spark's own files have stats of the struct too.
                assertTrue(Set.of(ID, LABEL, INFO, AT).containsAll(keys) && keys.contains(ID), keys.toString());
                assertEquals(List.of(ID, LABEL, INFO, AT), file(path, add).names());
            }
        }

        /**
         * Each row's id, label and part, by id.
         */
        private static List<Map<String, Object>> labels(final Path path) {
            return sorted(read(path)).stream().map(row -> Map.of("id", row.get("id"), "label", row.get("label"),
                    "part", row.get("part"))).toList();
        }

        private static Map<String, Object> labelled(final long id, final String label, final String part) {
            return Map.of("id", id, "label", label, "part", part);
        }

        private static SQLEngine engine() {
            return ok(SQLEngine.open(EngineOptions.builder().readOnly(false).external(true).build()));
        }

        /**
         * A predicate matching the rows whose id is {@code id}.
         */
        private static Mutations.Where on(final long id) {
            return rows -> BoolColumn.of("w", rows.column("id").value().orElseThrow().values().stream()
                    .map(value -> value.equals(id)).toList());
        }

        @Test
        void testUpdateDeleteAndMergeWriteByPhysicalName() throws IOException, URISyntaxException {
            final var path = named();
            try (var engine = engine()) {
                ok(engine.execute("UPDATE '" + path + "' SET label = 'x', info = {'ex': 1, 'y': 'u'} WHERE id = 2"));
                assertEquals(List.of(labelled(1, "n1", "a"), labelled(2, "x", "a"), labelled(3, "n3", "b"),
                        labelled(4, "n4", "b")), labels(path));
                assertEquals(List.of(Map.of("ex", 1L)), ok(engine.execute("SELECT info.ex AS ex FROM '" + path
                        + "' WHERE id = 2")).rows());
                physical(path);
                // Decided by the files' partition values alone.
                ok(engine.execute("DELETE FROM '" + path + "' WHERE part = 'b'"));
                assertEquals(List.of(labelled(1, "n1", "a"), labelled(2, "x", "a")), labels(path));
                ok(engine.execute("MERGE INTO '" + path + "' AS t USING (SELECT 1 AS id, 'm' AS label UNION ALL "
                        + "SELECT 9, 'k') AS s ON t.id = s.id WHEN MATCHED THEN UPDATE SET label = s.label WHEN NOT "
                        + "MATCHED THEN INSERT VALUES (s.id, s.label, NULL, NULL, 'c')"));
                assertEquals(List.of(labelled(1, "m", "a"), labelled(2, "x", "a"), labelled(9, "k", "c")),
                        labels(path));
                physical(path);
            }
        }

        @Test
        void testANestedMemberDecidesADelete() throws IOException, URISyntaxException {
            final var path = named();
            try (var engine = engine()) {
                final var y = ok(engine.execute("SELECT info.y AS y FROM '" + path + "' WHERE id = 3")).rows()
                        .getFirst().get("y");
                ok(engine.execute("DELETE FROM '" + path + "' WHERE info.y = '" + y + "'"));
            }
            assertEquals(List.of(1L, 2L, 4L), labels(path).stream().map(row -> row.get("id")).toList());
            physical(path);
        }

        /**
         * Removes the data files of the table at {@code path} whose stats rule id 4 out: a statement that read one
         * would fail.
         */
        private static void unread(final Path path) throws IOException {
            for (final var add : live(path)) {
                final var stats = (Map<?, ?>) ok(JSON.parse((String) add.get("stats")));
                if ((Long) ((Map<?, ?>) stats.get("maxValues")).get(ID) < 4L) {
                    Files.delete(path.resolve(URLDecoder.decode((String) add.get("path"), StandardCharsets.UTF_8)));
                }
            }
        }

        @Test
        void testADeletePrunesByThePhysicalStats() throws IOException, URISyntaxException {
            final var path = named();
            unread(path);
            try (var engine = engine()) {
                ok(engine.execute("DELETE FROM '" + path + "' WHERE id = 4"));
            }
            final var adds = live(path);
            assertTrue(adds.stream().noneMatch(add -> ((Map<?, ?>) ok(JSON.parse((String) add.get("stats"))))
                    .get("maxValues") instanceof Map<?, ?> max && Long.valueOf(4L).equals(max.get(ID))));
        }

        @Test
        void testAMergePrunesByThePhysicalStats() throws IOException, URISyntaxException {
            final var path = named();
            unread(path);
            try (var engine = engine()) {
                ok(engine.execute("MERGE INTO '" + path + "' AS t USING (SELECT 4 AS id, 'm' AS label) AS s ON t.id "
                        + "= s.id WHEN MATCHED THEN UPDATE SET label = s.label"));
            }
            final var updated = live(path).stream().filter(add -> ((Map<?, ?>) ((Map<?, ?>) ok(JSON.parse((String) add
                    .get("stats")))).get("maxValues")).get(ID).equals(4L)).toList();
            assertEquals(1, updated.size());
            assertEquals(List.of(ID, LABEL, INFO, AT), file(path, updated.getFirst()).names());
        }

        @Test
        void testADeleteThatTurnsOnVectorsKeepsColumnMapping() throws IOException, URISyntaxException {
            final var path = named();
            VectorRuleTests.vectors(path);
            final var mutations = new DeltaMutations(FixtureTests.LOCAL, FixtureTests.location(path),
                    DeltaOptions.defaults());
            ok(mutations.delete(on(1), null));
            final var protocol = Files.readAllLines(path.resolve("_delta_log").resolve(String.format("%020d.json",
                    6))).stream().map(line -> (Map<?, ?>) ok(JSON.parse(line))).filter(action -> action
                            .containsKey("protocol"))
                    .map(action -> (Map<?, ?>) action.get("protocol")).toList();
            assertEquals(1, protocol.size());
            assertTrue(((List<?>) protocol.getFirst().get("readerFeatures")).containsAll(List.of("columnMapping",
                    "deletionVectors")), protocol.toString());
            assertTrue(((List<?>) protocol.getFirst().get("writerFeatures")).containsAll(List.of("columnMapping",
                    "deletionVectors")), protocol.toString());
            assertEquals(1, live(path).stream().filter(add -> add.get("deletionVector") != null).count());
            ok(mutations.update(on(3), Map.of("label", UpdateTests.text("label", "z")), null));
            assertEquals(List.of(labelled(2, "n2", "a"), labelled(3, "z", "b"), labelled(4, "n4", "b")),
                    labels(path));
            physical(path);
        }

        /**
         * The UPDATE of id 4's label, staged under {@code pin}, reading {@code id} under {@code filter}.
         */
        private static void staged(final Pin pin, final Location root, final RowFilter filter) {
            ok(Stager.mutations(FixtureTests.LOCAL, root, DeltaOptions.defaults(), pin).update(on(4), Map.of("label",
                    UpdateTests.text("label", "u")), new Reads(Set.of("id"), filter)));
        }

        private static Optional<String> conflict(final Pin pin, final Location root) {
            return ok(Conflicts.check(new DeltaLog(FixtureTests.LOCAL, root), pin.pinned(), pin.actions(), pin
                    .footprints()));
        }

        private static Pin pin(final Location root) {
            return new Pin(FixtureTests.LOCAL, root, ok(new DeltaLog(FixtureTests.LOCAL, root).snapshot(null, null)));
        }

        @Test
        void testTheRowCheckReadsAWinningAddByPhysicalName() throws IOException, URISyntaxException {
            // An append of a row the UPDATE matches conflicts, read by its physical names; one it does not match
            // does not.
            for (final var appended : List.of(4L, 9L)) {
                final var path = named();
                final var root = FixtureTests.location(path);
                final var pin = pin(root);
                staged(pin, root, null);
                ok(new DeltaWriter(partitioned(DeltaWriteMode.APPEND)).write(FixtureTests.LOCAL, root, more(List.of(
                        appended))));
                assertEquals(appended == 4L ? Optional.of("added a row this mutation would have read")
                        : Optional.empty(), conflict(pin, root), "" + appended);
                try (var files = Files.walk(path)) {
                    for (final var file : files.sorted(Comparator.reverseOrder()).toList()) {
                        Files.delete(file);
                    }
                }
            }
        }

        @Test
        void testTheRowCheckPrunesAWinningAddByItsPhysicalStats() throws IOException, URISyntaxException {
            final var path = named();
            final var root = FixtureTests.location(path);
            final var pin = pin(root);
            staged(pin, root, RowFilter.compare("id", FilterOp.EQ, 4L));
            final var version = ok(new DeltaWriter(partitioned(DeltaWriteMode.APPEND)).write(FixtureTests.LOCAL, root,
                    more(List.of(9L))));
            // Its stats rule it out, so the check does not read it.
            Files.delete(path.resolve(URLDecoder.decode((String) adds(path, version).getFirst().get("path"),
                    StandardCharsets.UTF_8)));
            assertEquals(Optional.empty(), conflict(pin, root));
        }

        @Test
        void testAnAppendItsStatsRuleOutDoesNotRunAMutationAgain() throws IOException, URISyntaxException {
            final var path = named();
            final var calls = new AtomicInteger();
            final DeltaCoordinator coordinator = (log, build, label) -> {
                if (calls.getAndIncrement() == 0) {
                    ok(new DeltaWriter(partitioned(DeltaWriteMode.APPEND)).write(FixtureTests.LOCAL, FixtureTests
                            .location(path), more(List.of(9L))));
                    log.refresh();
                }
                return DeltaCoordinator.filesystem(16).commit(log, build, label);
            };
            ok(new DeltaMutations(FixtureTests.LOCAL, FixtureTests.location(path), DeltaOptions.builder().coordinator(
                    coordinator).build()).update(on(4), Map.of("label", UpdateTests.text("label", "u")), new Reads(Set
                            .of("id"), RowFilter.compare("id", FilterOp.EQ, 4L))));
            assertEquals(1, calls.get());
            assertEquals(List.of(labelled(1, "n1", "a"), labelled(2, "n2", "a"), labelled(3, "n3", "b"),
                    labelled(4, "u", "b"), labelled(9, "n9", "c")), labels(path));
        }

        @Test
        void testASessionTransactionCommitsToIt() throws IOException, URISyntaxException {
            final var path = named();
            final var log = new StorageTransactionLog(new MemoryStorage(),
                    ok(Location.parse("mem://log/transactions")));
            try (var engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).external(true).transactions(log)
                    .build())); var session = engine.session()) {
                ok(session.execute("BEGIN"));
                ok(session.execute("INSERT INTO '" + path + "' VALUES (7, 'n7', {'ex': 70, 'y': 'v7'}, "
                        + "TIMESTAMP '2024-01-07', 'c')"));
                ok(session.execute("UPDATE '" + path + "' SET label = 'x' WHERE id = 1"));
                ok(session.execute("DELETE FROM '" + path + "' WHERE part = 'b'"));
                ok(session.execute("COMMIT"));
            }
            assertEquals(List.of(labelled(1, "x", "a"), labelled(2, "n2", "a"), labelled(7, "n7", "c")),
                    labels(path));
            physical(path);
        }

        @Test
        void testItReadsBackPastACheckpoint() throws IOException, URISyntaxException {
            final var path = named();
            // Versions 5 to 11: a checkpoint at 10.
            for (var id = 5L; id <= 11L; id++) {
                ok(new DeltaWriter(partitioned(DeltaWriteMode.APPEND)).write(FixtureTests.LOCAL, FixtureTests
                        .location(path), more(List.of(id))));
            }
            final var log = path.resolve("_delta_log");
            assertTrue(Files.exists(log.resolve(String.format("%020d.checkpoint.parquet", 10))));
            // Without the commits before it, the checkpoint alone holds the table's state.
            for (var version = 0; version < 10; version++) {
                Files.delete(log.resolve(String.format("%020d.json", version)));
            }
            final var at = sorted(FixtureTests.read(path, 10L));
            assertEquals(LongStream.rangeClosed(1, 10).boxed().toList(), at.stream().map(row -> row.get("id"))
                    .toList());
            assertEquals(Map.of("id", 3L, "label", "n3", "part", "b", "ex", 30L), Map.of("id", at.get(2).get("id"),
                    "label", at.get(2).get("label"), "part", at.get(2).get("part"), "ex", ((Map<?, ?>) at.get(2)
                            .get("info")).get("ex")));
            final var latest = sorted(read(path));
            assertEquals(Map.of("id", 11L, "label", "n11", "info", Map.of("ex", 110L, "y", "v11"), "at", Instant.parse(
                    "2024-01-11T00:00:00Z"), "part", "c"), latest.getLast());
            assertEquals(11, latest.size());
        }

        @Test
        void testIdModeIsStillRefused() throws IOException, URISyntaxException {
            final var path = named();
            patch(path, 3, "\"delta.columnMapping.mode\":\"name\"", "\"delta.columnMapping.mode\":\"id\"");
            failsWith(new DeltaWriter(partitioned(DeltaWriteMode.APPEND)).write(FixtureTests.LOCAL,
                    FixtureTests.location(path), more(List.of(5L))), Kind.UNSUPPORTED, "\"id\"");
        }

        @Test
        void testNameModeWithoutTheFeatureIsRefused() throws IOException, URISyntaxException {
            final var path = named();
            patch(path, 0, "\"writerFeatures\":[\"columnMapping\",", "\"writerFeatures\":[");
            failsWith(new DeltaWriter(partitioned(DeltaWriteMode.APPEND)).write(FixtureTests.LOCAL,
                    FixtureTests.location(path), more(List.of(5L))), Kind.UNSUPPORTED, "delta.columnMapping.mode=name");
            assertEquals(4, read(path).size());
        }

        @Test
        void testTheTimestampNtzFixtureTakesAnAppend() throws IOException, URISyntaxException {
            final var path = copy();
            ok(new DeltaWriter(partitioned(DeltaWriteMode.APPEND)).write(FixtureTests.LOCAL,
                    FixtureTests.location(path), more(List.of(5L))));
            final var table = read(path);
            assertEquals(5, table.size());
            assertEquals(Instant.parse("2024-01-05T00:00:00Z"), table.rows().stream().filter(row -> row.get("id")
                    .equals(5L)).findFirst().orElseThrow().get("at"));
        }

        @Test
        void testSQLInsertsAndCopiesIntoIt() throws IOException, URISyntaxException {
            final var path = named();
            try (var engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).external(true).build()))) {
                ok(engine.execute("INSERT INTO '" + path + "' VALUES (7, 'n7', {'ex': 70, 'y': 'v7'}, "
                        + "TIMESTAMP '2024-01-07', 'c')"));
                final var csv = directory.resolve("more.csv");
                Files.writeString(csv, "id,label,part\n8,n8,b\n");
                ok(engine.execute("COPY '" + path + "' (id, label, part) FROM '" + csv + "'"));
                assertEquals(List.of(Map.of("id", 7L, "label", "n7", "ex", 70L), Map.of("id", 8L, "label", "n8")),
                        ok(engine.execute("SELECT id, label, info.ex AS ex FROM '" + path + "' WHERE id > 6 ORDER "
                                + "BY id")).rows().stream().map(row -> {
                                    final var copy = new LinkedHashMap<String, Object>(row);
                                    copy.values().removeIf(Objects::isNull);
                                    return (Map<String, Object>) copy;
                                }).toList());
            }
            final var added = adds(path, 5);
            assertEquals(List.of(ID, LABEL, INFO, AT), file(path, added.getFirst()).names());
            assertEquals(List.of(ID, LABEL, INFO, AT), file(path, adds(path, 6).getFirst()).names());
        }
    }

    @Nested
    class TimestampNtz {

        private static final String NTZ = protocol(3, 7, List.of("timestampNtz"), List.of("timestampNtz"));

        /**
         * The schema of {@code streaming_v2.parquet}, its {@code ts} (not adjusted to UTC) as Delta logs it.
         */
        private static String ntz() {
            final var schema = schema(Field.of("id", DataType.INT64), Field.of("n", DataType.INT64),
                    Field.of("ts", DataType.TIMESTAMP), Field.of("s", DataType.STRING), Field.decimal("d", 21, 1),
                    Field.of("k", DataType.INT32));
            return metadata(schema).replace("\\\"timestamp\\\"", "\\\"timestamp_ntz\\\"");
        }

        /**
         * A table holding the Parquet fixture {@code streaming_v2.parquet}, whose {@code ts} is not UTC.
         */
        private static MemoryStorage fixture(final String protocol) throws IOException {
            final var storage = new MemoryStorage();
            try (InputStream input = Objects.requireNonNull(MappingTests.class.getResourceAsStream(
                    "/com/libdbm/bigdata/format/parquet/streaming_v2.parquet"))) {
                ok(storage.publish(ROOT.child("a.parquet").value(), input.readAllBytes()));
            }
            commit(storage, 0, protocol, ntz(), add("a.parquet"));
            return storage;
        }

        /**
         * An append to a {@code timestamp_ntz} table, a copy of delta-rs's {@code rs_ntz}, writes its rows'
         * {@code ts} as the table declares it, not adjusted to UTC, though the rows do not mark it; the table reads
         * back with them, its {@code ts} marked {@link ParquetWriter#LOCAL}.
         */
        @Test
        void testAnAppendKeepsTheColumnLocal(@TempDir final Path directory) throws IOException, URISyntaxException {
            final var root = FixtureTests.location(FixtureTests.copy("rs_ntz", directory.resolve("t")));
            final var before = ok(new DeltaReader(DeltaOptions.defaults()).read(FixtureTests.LOCAL, root,
                    ScanOptions.defaults()));
            final var at = Instant.parse("2024-01-01T00:00:00Z");
            ok(new DeltaWriter(DeltaOptions.defaults()).write(FixtureTests.LOCAL, root, ok(Table.rows("t",
                    List.of(Map.of("id", 3L, "ts", at)), new Schema(List.of(Field.of("id", DataType.INT64),
                            Field.of("ts", DataType.TIMESTAMP)))))));
            final var after = ok(new DeltaReader(DeltaOptions.defaults()).read(FixtureTests.LOCAL, root,
                    ScanOptions.defaults()));
            assertEquals(true, after.schema().field("ts").orElseThrow().metadata().get(ParquetWriter.LOCAL));
            assertEquals(before.size() + 1, after.size());
            assertTrue(after.rows().contains(Map.of("id", 3L, "ts", at)));
        }

        @Test
        void testTimestampNtzReadsAsTheWallClockTimeAtUTC() throws IOException {
            final var table = read(fixture(NTZ), ScanOptions.builder().projection(List.of("ts")).build());
            assertEquals(DataType.TIMESTAMP, table.schema().field("ts").orElseThrow().type());
            assertEquals(6000, table.size());
            assertEquals(List.of(Instant.parse("2020-01-01T00:00:00Z"), Instant.parse("2020-01-01T00:00:37Z"),
                    Instant.parse("2020-01-01T00:01:14Z")),
                    table.column("ts").value().orElseThrow().values().subList(0, 3));
        }

        @Test
        void testTimestampNtzWithoutTheFeatureIsUnsupported() throws IOException {
            for (final var protocol : List.of(protocol(1, 2, null, null), protocol(3, 7, List.of("deletionVectors"),
                    List.of("deletionVectors")))) {
                final var storage = fixture(protocol);
                final var message = "Cannot read Delta table " + ROOT + ": column \"ts\" is timestamp_ntz, which "
                        + "needs the timestampNtz reader feature";
                failsWith(READER.read(storage, ROOT, ScanOptions.defaults()), Kind.UNSUPPORTED, message);
                failsWith(READER.schema(storage, ROOT), Kind.UNSUPPORTED, message);
            }
        }

        @Test
        void testANestedTimestampNtzNeedsTheFeature() {
            final var storage = new MemoryStorage();
            final var schema = schema(Field.nested("info", DataType.STRUCT, List.of(Field.of("at",
                    DataType.TIMESTAMP))), Field.nested("tags", DataType.LIST, List.of(
                            Field.of("element",
                                    DataType.TIMESTAMP))));
            commit(storage, 0, protocol(1, 2, null, null), metadata(schema).replace("\\\"timestamp\\\"",
                    "\\\"timestamp_ntz\\\""));
            failsWith(READER.schema(storage, ROOT), Kind.UNSUPPORTED, "column \"info.at\" is timestamp_ntz");
            assertEquals(List.of("info.at", "tags"), List.copyOf(Schemas.ntz(Schemas.toJSON(schema)
                    .replace("\"timestamp\"", "\"timestamp_ntz\""))));
        }

        @Test
        void testATimestampNtzPartitionValueIsTheWallClockTimeAtUTC() {
            final var zone = TimeZone.getDefault();
            // A zone away from UTC: neither a plain timestamp partition value nor a timestamp_ntz one is read in it.
            TimeZone.setDefault(TimeZone.getTimeZone("America/New_York"));
            try {
                final var storage = new MemoryStorage();
                final var data = schema(Field.of("id", DataType.INT64));
                parquet(storage, "a.parquet", table(data, List.of(row("id", 1L))));
                final var schema = schema(Field.of("id", DataType.INT64), Field.of("at", DataType.TIMESTAMP),
                        Field.of("zoned", DataType.TIMESTAMP));
                final var text = metadata(schema, List.of("at", "zoned"), Map.of()).replaceFirst(
                        "\\\\\"timestamp\\\\\"", "\\\\\"timestamp_ntz\\\\\"");
                commit(storage, 0, NTZ, text, add("a.parquet", Map.of("at", "2021-03-04 05:06:07", "zoned",
                        "2021-03-04 05:06:07"), null));
                final var row = read(storage, ScanOptions.defaults()).row(0);
                assertEquals(Instant.parse("2021-03-04T05:06:07Z"), row.get("at"));
                assertEquals(Instant.parse("2021-03-04T05:06:07Z"), row.get("zoned"));
            } finally {
                TimeZone.setDefault(zone);
            }
        }
    }
}

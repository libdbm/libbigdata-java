package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.internal.Replay;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.math.BigInteger;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.libdbm.bigdata.format.delta.DeleteTests.mutations;
import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.FixtureTests.read;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.ReaderTests.table;
import static com.libdbm.bigdata.format.delta.WriterTests.actions;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Partitioned writes: partition value serialization, special-character partition values round-tripping, an append's
 * partition validation, the parallel read, partitioning, the read caps, and partition explosion capped in the
 * grouping. The cap leaves no file, a partition column the table lacks, an overwrite changing the partitioning, a
 * partitioned table in memory storage, and each logged segment encoded as the reference encodes it.
 */
@Timeout(60)
class PartitionTests {

    private static final DeltaWriter WRITER = new DeltaWriter(DeltaOptions.defaults());

    @TempDir
    Path directory;

    /**
     * A writer partitioning by {@code columns}, in {@code mode}.
     */
    private static DeltaWriter by(final DeltaWriteMode mode, final String... columns) {
        return new DeltaWriter(DeltaOptions.builder().mode(mode).partitions(List.of(columns)).build());
    }

    private static DeltaWriter by(final String... columns) {
        return by(DeltaWriteMode.APPEND, columns);
    }

    /**
     * A table of an {@code id} 0, 1, ... and a nullable {@code name} column of {@code type}.
     */
    private static Table partitioned(final String name, final DataType type, final Object... values) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < values.length; i++) {
            rows.add(row("id", (long) i, name, values[i]));
        }
        return table(new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of(name, type))), rows);
    }

    /**
     * Each row's {@code id} to its {@code column}.
     */
    private static Map<Long, Object> pairs(final Table table, final String column) {
        final var out = new HashMap<Long, Object>();
        for (final var row : table.rows()) {
            out.put((Long) row.get("id"), row.get(column));
        }
        return out;
    }

    private Path path() {
        return directory.resolve("tbl");
    }

    private Long write(final DeltaWriter writer, final Table table) {
        return ok(writer.write(LOCAL, location(path()), table));
    }

    /**
     * The first {@code add} of version 0.
     */
    private Map<?, ?> add() throws IOException {
        for (final var action : actions(path(), 0)) {
            if (action.get("add") instanceof Map<?, ?> add) {
                return add;
            }
        }
        throw new AssertionError("no add action");
    }

    private long parquets() throws IOException {
        try (var files = Files.walk(path())) {
            return files.filter(file -> file.toString().endsWith(".parquet")).count();
        }
    }

    /**
     * An unknown partition column is CORRUPT, plainly, on a read and a write.
     */
    @Test
    void testAnUnknownPartitionColumnIsCorruptPlainly() throws IOException {
        final var rows = ok(Table.rows("t", List.of(Map.of("id", 1L, "p", 1L))));
        ok(by("p").write(LOCAL, location(path()), rows));
        final var log = path().resolve("_delta_log/" + "0".repeat(20) + ".json");
        final var text = Files.readString(log);
        assertTrue(text.contains("\"partitionColumns\":[\"p\"]"), text);
        Files.writeString(log, text.replace("\"partitionColumns\":[\"p\"]", "\"partitionColumns\":[\"nope\"]"));
        failsWith(new DeltaReader(DeltaOptions.defaults()).read(LOCAL, location(path()), ScanOptions.defaults()),
                Kind.CORRUPT, "partition column nope");
        failsWith(by("p").write(LOCAL, location(path()), rows), Kind.CORRUPT, "partition column nope");
    }

    /**
     * A partition column's name is escaped in its directory as its value is: a column named {@code ../x} writes its
     * file under the table, and the rows read back.
     */
    @Test
    void testAPartitionColumnsNameIsEscapedInItsDirectory() throws IOException {
        final var rows = ok(Table.rows("t", List.of(Map.of("id", 1L, "../x", "v"))));
        ok(by("../x").write(LOCAL, location(path()), rows));
        try (var files = Files.walk(directory)) {
            final var outside = files.filter(file -> file.toString().endsWith(".parquet"))
                    .filter(file -> !file.startsWith(path())).toList();
            assertEquals(List.of(), outside);
        }
        assertEquals(1, parquets());
        assertEquals(Map.of(1L, "v"), pairs(read(path(), null), "../x"));
    }

    @Nested
    class PartitionValueSerialization {

        @Test
        void testPartitioningByEveryColumnFailsLoudWouldLoseAllRows() {
            failsWith(by("id", "region").write(LOCAL, location(path()), partitioned("region", DataType.STRING, "US",
                    "EU")), Kind.INVALID, "Cannot partition by every column (id, region): partition columns are "
                            + "stored in the directory path, so this would write empty data files and lose every "
                            + "row. Leave at least one non-partition column.");
            assertFalse(Files.exists(path().resolve("_delta_log")));
        }

        @Test
        void testPartitioningByAStrictSubsetStillRoundTrips() {
            write(by("region"), partitioned("region", DataType.STRING, "US", "EU"));
            assertEquals(2, read(path(), null).size());
        }

        @Test
        void testARejectedPartitionedAppendDeletesItsStagedFiles() throws IOException {
            write(by("region"), partitioned("region", DataType.STRING, "US", "EU"));
            assertEquals(2, parquets());
            // A schema-mismatched append is refused at commit time. Its staged file is region=EU/... on storage but
            // logged URL-encoded, so the cleanup must remove it by its name on storage.
            final var wide = table(new Schema(List.of(Field.of("id", DataType.INT64, false),
                    Field.of("region", DataType.STRING), Field.of("extra", DataType.INT64, false))),
                    List.of(row("id", 0L, "region", "EU", "extra", 9L)));
            failsWith(by("region").write(LOCAL, location(path()), wide), Kind.SCHEMA);
            assertEquals(2, parquets());
        }

        @Test
        void testPartitionedAddActionsCarryPrecomputedStats() throws IOException {
            write(by("region"), partitioned("region", DataType.STRING, "US", "EU"));
            assertTrue(((String) add().get("stats")).contains("numRecords"));
        }

        /**
         * A NULL is written as Spark writes it, JSON null, since delta-spark reads an empty string back as an empty
         * string.
         */
        @Test
        void testANullPartitionValueSerializesAsJSONNull() throws IOException {
            write(by("region"), partitioned("region", DataType.STRING, (Object) null));
            final var expected = new HashMap<String, Object>();
            expected.put("region", null);
            assertEquals(expected, add().get("partitionValues"));
            // The directory keeps the Hive marker.
            assertTrue(((String) add().get("path")).contains("__HIVE_DEFAULT_PARTITION__"));
        }

        @Test
        void testANullPartitionValueRoundTripsBackToNull() {
            write(by("region"), partitioned("region", DataType.STRING, "eu", null));
            final var expected = new HashMap<Long, Object>();
            expected.put(0L, "eu");
            expected.put(1L, null);
            assertEquals(expected, pairs(read(path(), null), "region"));
        }

        @Test
        void testADatePartitionSerializesAsYyyyMMDd() throws IOException {
            write(by("d"), partitioned("d", DataType.DATE, Instant.parse("2024-01-15T00:00:00Z")));
            assertEquals(Map.of("d", "2024-01-15"), add().get("partitionValues"));
        }

        @Test
        void testADatePartitionReadsBackAsADateTimeNotAString() {
            write(by("d"), partitioned("d", DataType.DATE, Instant.parse("2024-01-15T00:00:00Z")));
            final var table = read(path(), null);
            assertEquals(DataType.DATE, table.schema().field("d").orElseThrow().type());
            assertEquals(Instant.parse("2024-01-15T00:00:00Z"), table.rows().getFirst().get("d"));
        }

        @Test
        void testABooleanPartitionSerializesAsTrueFalse() throws IOException {
            write(by("b"), partitioned("b", DataType.BOOLEAN, true));
            assertEquals(Map.of("b", "true"), add().get("partitionValues"));
        }

        @Test
        void testAStringPartitionIsUnchanged() throws IOException {
            write(by("region"), partitioned("region", DataType.STRING, "eu-west"));
            assertEquals(Map.of("region", "eu-west"), add().get("partitionValues"));
        }

        @Test
        void testAHighPrecisionDecimalPartitionRoundTripsExactly() {
            final var unscaled = new BigInteger("12345678901234567890");
            write(by("p"), table(new Schema(List.of(Field.of("id", DataType.INT64, false),
                    Field.decimal("p", 38, 0).withNullable(false))), List.of(row("id", 0L, "p", unscaled))));
            assertEquals(List.of(unscaled), read(path(), null).column("p").value().orElseThrow().values());
        }

        /**
         * Only a null or an empty value means NULL in the map, as the Delta protocol and other engines read it, so the
         * Hive marker written there reads as text.
         */
        @Test
        void testTheHiveMarkerTextInPartitionValuesIsAString() throws IOException {
            write(by("region"), partitioned("region", DataType.STRING, "eu", null));
            final var commit = path().resolve("_delta_log/" + Replay.name(0));
            Files.writeString(commit, Files.readString(commit).replace("\"region\":null",
                    "\"region\":\"__HIVE_DEFAULT_PARTITION__\""));
            assertEquals(Map.of(0L, "eu", 1L, "__HIVE_DEFAULT_PARTITION__"), pairs(read(path(), null), "region"));
        }
    }

    @Nested
    class SpecialCharacterPartitionValuesRoundTrip {

        @ParameterizedTest
        @ValueSource(strings = {"50%", "a b", "a/b", "ünïcode", "a=b", "x%2Fy"})
        void testValueWritesReadsDeletesAndAppends(final String value) {
            write(by("c"), partitioned("c", DataType.STRING, value, "plain"));
            final var first = read(path(), null);
            assertEquals(Set.of(value, "plain"), new HashSet<>(first.column("c").value().orElseThrow().values()));
            // Mutations resolve add.path too.
            ok(mutations(LOCAL, location(path())).delete(DeleteTests.where(row -> "plain".equals(row.get("c"))), null));
            write(by("c"), partitioned("c", DataType.STRING, value, "plain"));
            final var after = read(path(), null);
            assertEquals(2, after.column("c").value().orElseThrow().values().stream().filter(value::equals).count());
        }

        @Test
        void testDeleteSeesPartitionValuesAtTheirLOGICALTypes() {
            // A predicate given the log's raw text would compare 5 with "5", match nothing and delete nothing.
            write(by("p"), partitioned("p", DataType.INT64, 5L, 5L, 7L));
            final var deleted = ok(mutations(LOCAL, location(path())).delete(DeleteTests.where(row -> Long.valueOf(5)
                    .equals(row.get("p"))), null));
            assertTrue(deleted.isPresent());
            assertEquals(Set.of(7L), new HashSet<>(read(path(), null).column("p").value().orElseThrow().values()));

            final var dates = directory.resolve("tbl_date");
            final var first = Instant.parse("2024-01-15T00:00:00Z");
            final var second = Instant.parse("2024-02-20T00:00:00Z");
            ok(by("p").write(LOCAL, location(dates), partitioned("p", DataType.DATE, first, second)));
            assertTrue(ok(mutations(LOCAL, location(dates)).delete(DeleteTests.where(row -> first.equals(row.get("p"))),
                    null)).isPresent());
            assertEquals(List.of(second), read(dates, null).column("p").value().orElseThrow().values());

            // A null partition value, which the map holds as the empty string.
            final var nulls = directory.resolve("tbl_null");
            ok(by("p").write(LOCAL, location(nulls), partitioned("p", DataType.STRING, null, "keep")));
            assertTrue(ok(mutations(LOCAL, location(nulls)).delete(DeleteTests.where(row -> row.get("p") == null),
                    null)).isPresent());
            assertEquals(List.of("keep"), read(nulls, null).column("p").value().orElseThrow().values());
        }

        @Test
        void testACorruptPartitionValueFailsLoudOnRead() throws IOException {
            final var schema = new Schema(List.of(Field.of("id", DataType.INT64, false),
                    Field.of("n", DataType.INT64, false)));
            write(by("n"), table(schema, List.of(row("id", 1L, "n", 5L))));
            final var commit = path().resolve("_delta_log/" + Replay.name(0));
            final var lines = new ArrayList<String>();
            for (final var line : Files.readAllLines(commit, StandardCharsets.UTF_8)) {
                lines.add(line.contains("\"add\"") ? line.replaceFirst("\"n\":\"5\"", "\"n\":\"12x\"") : line);
            }
            Files.writeString(commit, String.join("\n", lines) + "\n");
            final var error = failsWith(new DeltaReader(DeltaOptions.defaults()).read(LOCAL, location(path()),
                    ScanOptions.defaults()), Kind.CORRUPT);
            assertTrue(error.message().contains("12x") && error.message().contains("n"), error.message());
        }

        @Test
        void testTheLoggedAddPathURLDecodesToTheOnDiskFile() throws IOException {
            write(by("c"), partitioned("c", DataType.STRING, "50%"));
            final var decoded = URLDecoder.decode((String) add().get("path"), StandardCharsets.UTF_8);
            assertTrue(Files.exists(path().resolve(decoded)), decoded);
            // On storage, the Hive-escaped form.
            assertTrue(decoded.startsWith("c=50%25/"), decoded);
        }
    }

    @Nested
    class DeltaAppendPartitionValidation {

        @Test
        void testAppendWithoutPartitionByToAPartitionedTableThrows() {
            final var table = table(new Schema(List.of(Field.of("id", DataType.INT64, false),
                    Field.of("p", DataType.STRING, false))), List.of(row("id", 1L, "p", "x")));
            write(by("p"), table);
            failsWith(WRITER.write(LOCAL, location(path()), table), Kind.SCHEMA);
        }
    }

    @Nested
    class ParallelRead {

        @Test
        void testPartitionedMultiFileTableConcurrency4EqualsSequential() {
            final var regions = List.of("us", "eu", "us", "ap", "eu", "ap");
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = 0; i < regions.size(); i++) {
                rows.add(row("id", i + 1L, "region", regions.get(i)));
            }
            write(by("region"), table(new Schema(List.of(Field.of("id", DataType.INT64, false),
                    Field.of("region", DataType.STRING, false))), rows));
            final var sequential = read(path(), null).rows();
            final var parallel = ok(new DeltaReader(DeltaOptions.builder().concurrency(4).build()).read(LOCAL,
                    location(path()), ScanOptions.defaults())).rows();
            assertEquals(sequential, parallel);
            assertEquals(6, sequential.size());
        }
    }

    @Nested
    class Partitioning {

        @Test
        void testDeltaPartitionedWriteHiveDirsReadReconstructsRegion() throws IOException {
            final var regions = List.of("us", "eu", "us", "eu");
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = 0; i < regions.size(); i++) {
                rows.add(row("id", i + 1L, "region", regions.get(i)));
            }
            write(by("region"), table(new Schema(List.of(Field.of("id", DataType.INT64, false),
                    Field.of("region", DataType.STRING, false))), rows));
            // Hive directories, the partition column not in the data file.
            assertTrue(Files.isDirectory(path().resolve("region=us")));
            assertTrue(Files.isDirectory(path().resolve("region=eu")));
            try (var files = Files.list(path().resolve("region=us"))) {
                final var file = files.filter(each -> each.toString().endsWith(".parquet")).findFirst().orElseThrow();
                assertEquals(List.of("id"), ok(new ParquetReader(ParquetOptions.defaults()).schema(LOCAL,
                        location(file), ScanOptions.defaults())).names());
            }
            assertEquals(Map.of(1L, "us", 2L, "eu", 3L, "us", 4L, "eu"), pairs(read(path(), null), "region"));
        }
    }

    @Nested
    class ReadCaps {

        @Test
        void testDeltaReadCapsTotalRowsAcrossFilesNullOptsOut() {
            final var parts = List.of("a", "a", "b", "b");
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = 0; i < parts.size(); i++) {
                rows.add(row("id", i + 1L, "p", parts.get(i)));
            }
            write(by("p"), table(new Schema(List.of(Field.of("id", DataType.INT64, false),
                    Field.of("p", DataType.STRING))), rows));
            final var reader = new DeltaReader(DeltaOptions.defaults());
            failsWith(reader.read(LOCAL, location(path()), ScanOptions.builder().maxRows(1L).build()), Kind.LIMIT);
            assertEquals(4, ok(reader.read(LOCAL, location(path()), ScanOptions.builder().maxRows(null).build()))
                    .size());
            // batches streams one file at a time, without the cap.
            try (var batches = reader.batches(LOCAL, location(path()), 1024, ScanOptions.defaults())) {
                final var tables = batches.map(batch -> ok(batch)).toList();
                assertTrue(tables.size() >= 2);
                assertEquals(4, tables.stream().mapToInt(Table::size).sum());
            }
        }
    }

    @Nested
    class PartitionExplosionIsCappedInTheGrouping {

        @Test
        void testADeltaPartitionedWriteOverTheCapFailsLoud() throws IOException {
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = 0L; i < 5; i++) {
                rows.add(row("id", i, "v", i));
            }
            final var writer = new DeltaWriter(DeltaOptions.builder().partitions(List.of("id")).maxPartitions(2)
                    .build());
            failsWith(writer.write(LOCAL, location(path()), table(new Schema(List.of(Field.of("id", DataType.INT64),
                    Field.of("v", DataType.INT64))), rows)), Kind.LIMIT, "would create more than 2 partitions");
            // The cap is met before any file is written.
            assertFalse(Files.exists(path()) && parquets() > 0);
            assertFalse(Files.exists(path().resolve("_delta_log")));
        }
    }

    @Nested
    class Added {

        @Test
        void testAPartitionColumnTheTableLacksIsInvalid() {
            failsWith(by("nope").write(LOCAL, location(path()), WriterTests.ids(1)), Kind.INVALID,
                    "Column not found: nope");
            assertFalse(Files.exists(path().resolve("_delta_log")));
        }

        @Test
        void testAnOverwriteChangesThePartitioning() throws IOException {
            final var table = partitioned("region", DataType.STRING, "eu", "us");
            write(WRITER, table);
            write(by(DeltaWriteMode.OVERWRITE, "region"), table);
            final var log = new DeltaLog(LOCAL, location(path()));
            assertEquals(List.of("region"), ok(log.snapshot(null, null)).metadata().partitions());
            assertEquals(2, ok(log.snapshot(null, null)).files().size());
            assertEquals(Map.of(0L, "eu", 1L, "us"), pairs(read(path(), null), "region"));
            // And back, without partitions.
            write(new DeltaWriter(DeltaOptions.builder().mode(DeltaWriteMode.OVERWRITE).build()), table);
            log.refresh();
            assertEquals(List.of(), ok(log.snapshot(null, null)).metadata().partitions());
            assertEquals(Map.of(0L, "eu", 1L, "us"), pairs(read(path(), null), "region"));
        }

        @Test
        void testAPartitionedTableInMemoryStorageReadsBack() {
            final var storage = new MemoryStorage();
            final var root = Location.parse("mem://test/table").value();
            ok(by("c").write(storage, root, partitioned("c", DataType.STRING, "50%", "a b", "a/b", null)));
            final var back = ok(new DeltaReader(DeltaOptions.defaults()).read(storage, root, ScanOptions.defaults()));
            assertEquals(Arrays.asList("50%", "a b", "a/b", null), back.column("c").value().orElseThrow().values());
        }

        @Test
        void testEachLoggedSegmentIsEncoded() throws IOException {
            // Each Hive segment as the reference encodes it (Uri.encodeComponent).
            final Map<String, String> expected = new HashMap<>();
            expected.put("50%", "c%3D50%2525");
            expected.put("a b", "c%3Da%20b");
            expected.put("a/b", "c%3Da%252Fb");
            expected.put("ünïcode", "c%3D%C3%BCn%C3%AFcode");
            expected.put("x%2Fy", "c%3Dx%25252Fy");
            expected.put("-_.!~*'()", "c%3D-_.!~%252A%2527()");
            expected.put("😀", "c%3D%F0%9F%98%80");
            var index = 0;
            for (final var entry : expected.entrySet()) {
                final var root = directory.resolve("t" + index++);
                ok(by("c").write(LOCAL, location(root), partitioned("c", DataType.STRING, entry.getKey())));
                final var logged = actions(root, 0).stream().filter(action -> action.containsKey("add"))
                        .map(action -> (String) ((Map<?, ?>) action.get("add")).get("path")).findFirst()
                        .orElseThrow();
                assertEquals(entry.getValue(), logged.substring(0, logged.indexOf('/')), entry.getKey());
                assertEquals(Collections.singletonList(entry.getKey()),
                        read(root, null).column("c").value().orElseThrow().values());
            }
        }
    }
}

package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaLog.Add;
import com.libdbm.bigdata.format.delta.DeltaLog.Metadata;
import com.libdbm.bigdata.format.delta.DeltaLog.Protocol;
import com.libdbm.bigdata.format.delta.internal.Actions;
import com.libdbm.bigdata.format.delta.internal.Replay;
import com.libdbm.bigdata.format.delta.internal.Schemas;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.copy;
import static com.libdbm.bigdata.format.delta.FixtureTests.ids;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.ReplayTests.ROOT;
import static com.libdbm.bigdata.format.delta.ReplayTests.commit;
import static com.libdbm.bigdata.format.delta.ReplayTests.fixtures;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * {@link DeltaReader#read}, {@link DeltaReader#schema} and {@link DeltaReader#version}. Through the writer: path
 * confinement, the protocol check, and an unknown projected column being INVALID. Over tables built in
 * {@link MemoryStorage} (Parquet files written by {@link ParquetWriter}, logs by hand) and the
 * fixtures: the caps, concurrency against a sequential read, path confinement, the protocol refusal before any data
 * file is read, an absent data file, the projection, an empty table, partition values, stored {@code TIME}s and
 * URL-encoded paths.
 */
class ReaderTests {

    static final DeltaReader READER = new DeltaReader(DeltaOptions.defaults());

    private static final DeltaWriter WRITER = new DeltaWriter(DeltaOptions.defaults());
    private static final Schema IDS = schema(Field.of("id", DataType.INT64), Field.of("name", DataType.STRING));

    /**
     * {@code rows} (one map per row) as a table of {@code schema}.
     */
    static Table table(final Schema schema, final List<Map<String, Object>> rows) {
        return ok(Table.rows("t", rows, schema));
    }

    /**
     * One row of {@code values}, alternating names and values.
     */
    static Map<String, Object> row(final Object... values) {
        final var row = new LinkedHashMap<String, Object>();
        for (var i = 0; i < values.length; i += 2) {
            row.put((String) values[i], values[i + 1]);
        }
        return row;
    }

    /**
     * Writes {@code table} as the Parquet file {@code path} under {@link ReplayTests#ROOT}.
     */
    static void parquet(final MemoryStorage storage, final String path, final Table table) {
        ok(new ParquetWriter(ParquetOptions.defaults()).write(storage, ROOT.child(path).value(), table));
    }

    static String protocol(final int reader, final int writer, final List<String> readerFeatures,
            final List<String> writerFeatures) {
        return Actions.write(new Protocol(reader, writer, readerFeatures, writerFeatures));
    }

    static String metadata(final Schema schema, final List<String> partitions,
            final Map<String, String> configuration) {
        return Actions.write(new Metadata("t", null, Schemas.toJSON(schema), partitions, configuration, null));
    }

    static String metadata(final Schema schema) {
        return metadata(schema, List.of(), Map.of());
    }

    static String add(final String path, final Map<String, String> partitions, final String stats) {
        return Actions.write(new Add(path, partitions, 1, 0, true, stats, null));
    }

    static String add(final String path) {
        return add(path, Map.of(), null);
    }

    static Schema schema(final Field... fields) {
        return ok(Schema.of(Arrays.asList(fields)));
    }

    static Table read(final MemoryStorage storage, final ScanOptions scan) {
        return ok(READER.read(storage, ROOT, scan));
    }

    /**
     * A table of two files, {@code a.parquet} (ids 1 to 3) and {@code b.parquet} (ids 4 and 5).
     */
    private static MemoryStorage two() {
        final var storage = new MemoryStorage();
        parquet(storage, "a.parquet", table(IDS, List.of(row("id", 1L, "name", "a"), row("id", 2L, "name", "b"),
                row("id", 3L, "name", "c"))));
        parquet(storage, "b.parquet", table(IDS, List.of(row("id", 4L, "name", "d"), row("id", 5L, "name", "e"))));
        commit(storage, 0, protocol(1, 2, null, null), metadata(IDS), add("a.parquet"), add("b.parquet"));
        return storage;
    }

    @Nested
    class Caps {

        @Test
        void testTheRowCapCountsRowsAcrossFiles() {
            final var storage = two();
            // Each file is under the cap; the two together are over it.
            failsWith(READER.read(storage, ROOT, ScanOptions.builder().maxRows(4L).build()), Kind.LIMIT,
                    "Delta result exceeds maxRows=4");
            assertEquals(5, read(storage, ScanOptions.builder().maxRows(5L).build()).size());
            assertEquals(5, read(storage, ScanOptions.builder().maxRows(null).build()).size());
        }

        @Test
        void testTheCapsReachEachFilesRead() {
            // A single file over the cap fails in its own read, before the total is charged.
            failsWith(READER.read(two(), ROOT, ScanOptions.builder().maxRows(2L).build()), Kind.LIMIT,
                    "Parquet result exceeds maxRows=2");
        }

        @Test
        void testTheByteCapCountsBytesAcrossFiles() {
            failsWith(READER.read(two(), ROOT, ScanOptions.builder().maxBytes(100L).build()), Kind.LIMIT,
                    "exceeds maxBytes=100");
        }

        @Test
        void testAConcurrentReadChecksTheCaps() {
            final var reader = new DeltaReader(DeltaOptions.builder().concurrency(4).build());
            failsWith(reader.read(two(), ROOT, ScanOptions.builder().maxRows(4L).build()), Kind.LIMIT,
                    "Delta result exceeds maxRows=4");
        }
    }

    @Nested
    class Concurrency {

        @Test
        void testAConcurrentReadEqualsASequentialOne() throws URISyntaxException {
            for (final var name : List.of("rs_checkpoint", "libbigdata_written", "spark4_row_groups")) {
                final var path = location(fixtures().resolve(name));
                final var sequential = ok(READER.read(LOCAL, path, ScanOptions.defaults()));
                final var concurrent = ok(new DeltaReader(DeltaOptions.builder().concurrency(4).build()).read(LOCAL,
                        path, ScanOptions.defaults()));
                assertEquals(sequential.rows(), concurrent.rows(), name);
                assertEquals(sequential.schema(), concurrent.schema(), name);
            }
        }
    }

    @Nested
    class Paths {

        @Test
        void testADataPathOutsideTheRootIsDenied() {
            final var storage = new MemoryStorage();
            ok(new ParquetWriter(ParquetOptions.defaults()).write(storage,
                    ROOT.parent().child("outside.parquet").value(),
                    table(IDS, List.of(row("id", 1L, "name", "a")))));
            commit(storage, 0, metadata(IDS), add("../outside.parquet"));
            failsWith(READER.read(storage, ROOT, ScanOptions.defaults()), Kind.DENIED);
        }

        @Test
        void testAnAbsolutePathOutsideTheRootIsReadOnlyWhenExternal(@TempDir final Path dir) {
            final var outside = location(dir.resolve("outside.parquet"));
            ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, outside,
                    table(IDS, List.of(row("id", 7L, "name", "a")))));
            final var root = location(dir.resolve("t"));
            ok(LOCAL.publish(root.child("_delta_log/00000000000000000000.json").value(),
                    (metadata(IDS) + "\n" + add(outside.toString()) + "\n").getBytes()));
            failsWith(READER.read(LOCAL, root, ScanOptions.defaults()), Kind.DENIED);
            final var external = new DeltaReader(DeltaOptions.builder().external(true).build());
            assertEquals(List.of(7L), ids(ok(external.read(LOCAL, root, ScanOptions.defaults()))));
        }

        @Test
        void testALoggedPathIsURLDecoded() {
            final var storage = new MemoryStorage();
            parquet(storage, "a b%.parquet", table(IDS, List.of(row("id", 1L, "name", "a"))));
            commit(storage, 0, metadata(IDS), add("a%20b%25.parquet"));
            assertEquals(List.of(1L), ids(read(storage, ScanOptions.defaults())));
        }

        @Test
        void testAnAbsentDataFileIsMissing() {
            final var storage = new MemoryStorage();
            commit(storage, 0, metadata(IDS), add("gone.parquet"));
            failsWith(READER.read(storage, ROOT, ScanOptions.defaults()), Kind.MISSING);
        }
    }

    @Nested
    class Protocols {

        @Test
        void testAnUnsupportedReaderFeatureIsRefusedBeforeAnyDataFileIsRead() {
            final var storage = new MemoryStorage();
            // The data file is absent: reading it would be MISSING.
            commit(storage, 0, protocol(3, 7, List.of("deletionVectors", "variantType"), List.of()), metadata(IDS),
                    add("gone.parquet"));
            final var message = "Cannot read Delta table " + ROOT + ": unsupported reader feature \"variantType\"";
            failsWith(READER.read(storage, ROOT, ScanOptions.defaults()), Kind.UNSUPPORTED, message);
            failsWith(READER.schema(storage, ROOT), Kind.UNSUPPORTED, message);
            failsWith(READER.version(storage, ROOT), Kind.UNSUPPORTED, message);
        }

        @Test
        void testAnUnsupportedReaderVersionIsRefused() {
            final var storage = new MemoryStorage();
            commit(storage, 0, protocol(4, 7, null, null), metadata(IDS), add("gone.parquet"));
            failsWith(READER.read(storage, ROOT, ScanOptions.defaults()), Kind.UNSUPPORTED,
                    "unsupported minReaderVersion 4");
        }

        @Test
        void testOptionsOutOfRangeAreInvalidBeforeStorageIsTouched() {
            final var reader = new DeltaReader(DeltaOptions.builder().concurrency(0).build());
            final var missing = new MemoryStorage();
            failsWith(reader.read(missing, ROOT, ScanOptions.defaults()), Kind.INVALID, "concurrency");
            failsWith(reader.schema(missing, ROOT), Kind.INVALID, "concurrency");
            failsWith(reader.version(missing, ROOT), Kind.INVALID, "concurrency");
        }

        @Test
        void testAMissingTableIsMissing() {
            failsWith(READER.read(new MemoryStorage(), ROOT, ScanOptions.defaults()), Kind.MISSING,
                    "Not a Delta table (no _delta_log)");
        }
    }

    @Nested
    class Shapes {

        @Test
        void testAProjectionReadsTheNamedColumnsInTableOrder() throws URISyntaxException {
            final var path = location(fixtures().resolve("rs_checkpoint"));
            final var table = ok(READER.read(LOCAL, path, ScanOptions.builder().projection(List.of("part", "id"))
                    .build()));
            assertEquals(List.of("id", "part"), table.schema().names());
            assertEquals(21, table.size());
            final var parts = ok(READER.read(LOCAL, path, ScanOptions.builder().projection(List.of("part"))
                    .build()));
            assertEquals(List.of("part"), parts.schema().names());
            assertEquals(21, parts.size());
        }

        @Test
        void testAnUnknownProjectedColumnIsInvalid() {
            failsWith(READER.read(two(), ROOT, ScanOptions.builder().projection(List.of("id", "x", "y")).build()),
                    Kind.INVALID, "Unknown column(s) x, y in " + ROOT);
        }

        @Test
        void testATableWithNoLiveFilesIsAnEmptyTableOfItsSchema() {
            final var storage = new MemoryStorage();
            final var schema = schema(Field.of("id", DataType.INT64), Field.of("at", DataType.INT64)
                    .withMetadata(Map.of("extended.type", "time")));
            commit(storage, 0, metadata(schema));
            final var table = read(storage, ScanOptions.defaults());
            assertEquals("delta", table.name());
            assertEquals(0, table.size());
            assertEquals(List.of(DataType.INT64, DataType.TIME), table.schema().fields().stream().map(Field::type)
                    .toList());
        }

        @Test
        void testAColumnAFileLacksIsNull() {
            final var storage = new MemoryStorage();
            final var wide = schema(Field.of("id", DataType.INT64), Field.of("name", DataType.STRING),
                    Field.of("c", DataType.INT32));
            parquet(storage, "a.parquet", table(IDS, List.of(row("id", 1L, "name", "a"))));
            parquet(storage, "b.parquet", table(wide, List.of(row("id", 2L, "name", "b", "c", 5))));
            commit(storage, 0, metadata(wide), add("a.parquet"), add("b.parquet"));
            final var table = read(storage, ScanOptions.defaults());
            assertEquals(Arrays.asList(null, 5L), table.column("c").value().orElseThrow().values());
        }

        @Test
        void testPartitionValuesBecomeColumnsOfTheirType() {
            final var storage = new MemoryStorage();
            final var schema = schema(Field.of("id", DataType.INT64), Field.of("day", DataType.DATE),
                    Field.of("n", DataType.INT32));
            final var data = schema(Field.of("id", DataType.INT64));
            parquet(storage, "a.parquet", table(data, List.of(row("id", 1L), row("id", 2L))));
            parquet(storage, "b.parquet", table(data, List.of(row("id", 3L))));
            final var none = new HashMap<String, String>();
            none.put("day", null);
            none.put("n", "");
            commit(storage, 0, metadata(schema, List.of("day", "n"), Map.of()),
                    add("a.parquet", Map.of("day", "2024-02-29", "n", "7"), null), add("b.parquet", none, null));
            final var table = read(storage, ScanOptions.defaults());
            assertEquals(List.of("id", "day", "n"), table.schema().names());
            assertEquals(Arrays.asList(7L, 7L, null), table.column("n").value().orElseThrow().values());
            assertEquals(DataType.DATE, table.column("day").value().orElseThrow().type());
            assertNull(table.column("day").value().orElseThrow().value(2));
        }

        @Test
        void testAPartitionValueThatDoesNotDecodeIsCorrupt() {
            final var storage = new MemoryStorage();
            final var schema = schema(Field.of("id", DataType.INT64), Field.of("n", DataType.INT32));
            parquet(storage, "a.parquet", table(schema(Field.of("id", DataType.INT64)), List.of(row("id", 1L))));
            commit(storage, 0, metadata(schema, List.of("n"), Map.of()),
                    add("a.parquet", Map.of("n", "seven"), null));
            failsWith(READER.read(storage, ROOT, ScanOptions.defaults()), Kind.CORRUPT, "seven");
        }

        @Test
        void testStoredTimesAreDecoded() {
            final var storage = new MemoryStorage();
            final var micros = Field.of("at", DataType.INT64).withMetadata(Map.of("extended.type", "time"));
            final var text = Field.of("clock", DataType.STRING).withMetadata(Map.of("extended.type", "time"));
            final var schema = schema(micros, text);
            parquet(storage, "a.parquet", table(schema(Field.of("at", DataType.INT64),
                    Field.of("clock", DataType.STRING)),
                    List.of(row("at", 3_723_000_001L, "clock",
                            "23:59:59.999999"))));
            commit(storage, 0, metadata(schema), add("a.parquet"));
            final var table = read(storage, ScanOptions.defaults());
            assertEquals(List.of(DataType.TIME, DataType.TIME), table.schema().fields().stream().map(Field::type)
                    .toList());
            assertEquals(List.of(Duration.ofSeconds(3723, 1000), Duration.ofNanos(86_399_999_999_000L)),
                    new ArrayList<>(table.row(0).values()));
            assertEquals(List.of(DataType.TIME, DataType.TIME), ok(READER.schema(storage, ROOT)).fields().stream()
                    .map(Field::type).toList());
        }

        @Test
        void testAStoredTimeThatIsNotATimeOfDayIsCorrupt() {
            final var storage = new MemoryStorage();
            final var schema = schema(Field.of("at", DataType.INT64).withMetadata(Map.of("extended.type", "time")));
            parquet(storage, "a.parquet", table(schema(Field.of("at", DataType.INT64)),
                    List.of(row("at", 86_400_000_000L))));
            commit(storage, 0, metadata(schema), add("a.parquet"));
            failsWith(READER.read(storage, ROOT, ScanOptions.defaults()), Kind.CORRUPT, "not a time of day");
        }
    }

    @Nested
    class Versions {

        @Test
        void testTheVersionIsTheOneTheOptionsSelect(@TempDir final Path dir) throws IOException,
                URISyntaxException {
            final var path = location(copy("libbigdata_written", dir.resolve("t")));
            assertEquals(2L, ok(READER.version(LOCAL, path)));
            assertEquals(0L, ok(new DeltaReader(DeltaOptions.builder().version(0L).build()).version(LOCAL, path)));
            failsWith(new DeltaReader(DeltaOptions.builder().version(9L).build()).version(LOCAL, path),
                    Kind.MISSING, "Version 9 not found in " + path);
        }

        @Test
        void testTheSchemaComesFromTheLogAlone() {
            final var storage = new MemoryStorage();
            commit(storage, 0, metadata(IDS), add("gone.parquet"));
            assertEquals(IDS.names(), ok(READER.schema(storage, ROOT)).names());
            assertEquals(0L, (long) ok(READER.version(storage, ROOT)));
        }
    }

    @Nested
    class PathConfinement {

        @Test
        void testAFileURIAddPathInsideTheTableReads(@TempDir final Path dir) throws IOException {
            final var path = dir.resolve("t");
            ok(WRITER.write(LOCAL, location(path), WriterTests.only(1, 2)));
            final var log = path.resolve("_delta_log/" + Replay.name(0));
            final var lines = new ArrayList<String>();
            for (final var line : Files.readAllLines(log, StandardCharsets.UTF_8)) {
                final var action = (Map<?, ?>) ok(JSON.parse(line, true));
                if (!(action.get("add") instanceof Map<?, ?> add)) {
                    lines.add(line);
                    continue;
                }
                final var changed = new LinkedHashMap<Object, Object>(add);
                changed.put("path", "file:" + path.toAbsolutePath() + "/" + add.get("path"));
                lines.add(JSON.write(Map.of("add", changed)));
            }
            Files.writeString(log, String.join("\n", lines));
            assertEquals(2, ok(READER.read(LOCAL, location(path), ScanOptions.defaults())).size());
        }

        @Test
        void testAddPathOutsideTheTableRootIsConfinedByDefault(@TempDir final Path dir) throws IOException {
            final var path = dir.resolve("t");
            ok(WRITER.write(LOCAL, location(path), WriterTests.only(1, 2, 3)));
            // A data file outside the table, referenced by an absolute path in a hand-written commit 1.
            final var outside = dir.resolve("outside.parquet");
            ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, location(outside), WriterTests.only(99)));
            Files.writeString(path.resolve("_delta_log/" + Replay.name(1)), Actions.write(new Add(outside.toString(),
                    Map.of(), Files.size(outside), 0, true, null, null)) + "\n");
            failsWith(READER.read(LOCAL, location(path), ScanOptions.defaults()), Kind.DENIED);
            final var external = new DeltaReader(DeltaOptions.builder().external(true).build());
            assertEquals(List.of(1L, 2L, 3L, 99L), ids(ok(external.read(LOCAL, location(path),
                    ScanOptions.defaults()))));
        }
    }

    @Nested
    class LogEdgeCases {

        @Test
        void testReadingATableWithAnUnsupportedProtocolThrows(@TempDir final Path dir) throws IOException {
            final var path = dir.resolve("t");
            ok(WRITER.write(LOCAL, location(path), WriterTests.only(1)));
            // columnMapping is read; typeWidening is refused.
            Files.writeString(path.resolve("_delta_log/" + Replay.name(1)), protocol(3, 7, List.of("typeWidening"),
                    List.of()) + "\n");
            failsWith(READER.read(LOCAL, location(path), ScanOptions.defaults()), Kind.UNSUPPORTED,
                    "unsupported reader feature \"typeWidening\"");
        }
    }

    @Nested
    class MutationEdgeCases {

        @Test
        void testDeltaTableReadMaxRowsNullReadsAFileOverThePerFileDefault(@TempDir final Path dir) {
            final var path = location(dir.resolve("tbl"));
            final var schema = schema(Field.of("id", DataType.INT64, false), Field.of("v", DataType.INT64),
                    Field.of("name", DataType.STRING, false));
            ok(WRITER.write(LOCAL, path, table(schema, List.of(row("id", 0L, "v", 1L, "name", "a"),
                    row("id", 1L, "v", 2L, "name", "b"), row("id", 2L, "v", 3L, "name", "c")))));
            // A cap below the row count fails; opting out (null) reads it all.
            failsWith(READER.read(LOCAL, path, ScanOptions.builder().maxRows(1L).build()), Kind.LIMIT);
            assertEquals(3, ok(READER.read(LOCAL, path, ScanOptions.builder().maxRows(null).build())).size());
        }
    }

    @Nested
    class LakeScanDetails {

        @Test
        void testAnUnknownProjectedColumnIsInvalid(@TempDir final Path dir) {
            final var path = location(dir.resolve("delta"));
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = 1L; i <= 5; i++) {
                rows.add(row("id", i, "text", "x".repeat(10_000)));
            }
            ok(WRITER.write(LOCAL, path, table(schema(Field.of("id", DataType.INT64, false), Field.of("text",
                    DataType.STRING, false)), rows)));
            try (var batches = READER.batches(LOCAL, path, 1024, ScanOptions.builder().projection(List.of("nope"))
                    .build())) {
                failsWith(batches.findFirst().orElseThrow(), Kind.INVALID);
            }
        }
    }
}

package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Stats;
import com.libdbm.bigdata.format.iceberg.internal.Planner;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.iceberg.DeleteTests.STORAGE;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.live;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.range;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.rows;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.snapshots;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.summary;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.written;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * {@link IcebergWriter#append}: Parquet files written elsewhere registered in a table as they are, their manifest
 * entries built from their footers.
 */
class AppendTests {

    @TempDir
    private Path path;

    @TempDir
    private Path outside;

    private Location root;

    @BeforeEach
    void setup() {
        root = Location.file(path.toString());
        ok(new IcebergWriter(IcebergOptions.defaults()).write(STORAGE, root, rows(range(4))));
    }

    /**
     * {@link DeleteTests#rows} of {@code ids}, with the table's field ids.
     */
    private static Table identified(final long... ids) {
        final var table = rows(ids);
        final var fields = new ArrayList<Field>();
        for (var i = 0; i < table.schema().fields().size(); i++) {
            fields.add(table.schema().fields().get(i).withId(i + 1));
        }
        return ok(Table.of("t", table.columns(), new Schema(fields)));
    }

    /**
     * Writes {@code table} at {@code directory}/{@code name}, in row groups of 2.
     */
    private static IcebergFile file(final Path directory, final String name, final Table table) {
        final var location = Location.file(directory.resolve(name).toString());
        ok(new ParquetWriter(ParquetOptions.builder().rows(2).build()).write(STORAGE, location, table));
        return new IcebergFile(location, Map.of());
    }

    private List<String> metadata() throws IOException {
        try (Stream<Path> files = Files.list(path.resolve("metadata"))) {
            return files.map(file -> file.getFileName().toString()).sorted().toList();
        }
    }

    @Test
    void testAppendedFilesReadBack() throws IOException {
        final var first = file(path, "first.parquet", identified(10, 11, 12, 13, 14));
        final var second = file(path, "second.parquet", identified(20, 21, 22));
        final var options = IcebergOptions.builder().summary(Map.of("app.watermark", "42")).build();
        assertEquals(1L, ok(new IcebergWriter(options).append(STORAGE, root, List.of(first, second))));
        assertEquals(List.of(0L, 1L, 2L, 3L, 10L, 11L, 12L, 13L, 14L, 20L, 21L, 22L), live(root));
        final var summary = summary(path);
        assertEquals("append", summary.get("operation"));
        assertEquals("2", summary.get("added-data-files"));
        assertEquals("8", summary.get("added-records"));
        assertEquals("12", summary.get("total-records"));
        assertEquals("42", summary.get("app.watermark"));
        assertEquals(2, snapshots(path).size());
        // The counts and bounds, merged over the file's three row groups.
        final var entry = written(root).stream().filter(file -> file.path().endsWith("first.parquet")).findFirst()
                .orElseThrow();
        assertEquals(5L, entry.records());
        assertEquals(Map.of(1, 5L, 2, 5L, 3, 5L), entry.values());
        assertEquals(Map.of(1, 0L, 2, 0L, 3, 0L), entry.nulls());
        assertArrayEquals(Stats.bound(10L, DataType.INT64), entry.lower().get(1));
        assertArrayEquals(Stats.bound(14L, DataType.INT64), entry.upper().get(1));
        assertArrayEquals(Stats.bound("n10", DataType.STRING), entry.lower().get(2));
        assertArrayEquals(Stats.bound("n14", DataType.STRING), entry.upper().get(2));
        assertEquals(Files.size(path.resolve("first.parquet")), entry.size());
    }

    @Test
    void testATypeThatDiffersIsSchemaAndNothingIsCommitted() throws IOException {
        final var before = metadata();
        final var table = rows(30, 31);
        final var fields = new ArrayList<Field>();
        fields.add(Field.of("id", DataType.STRING, false).withId(1));
        fields.add(table.schema().fields().get(1).withId(2));
        fields.add(table.schema().fields().get(2).withId(3));
        final var text = ok(Table.of("t", List.of(ok(Columns.values("id",
                DataType.STRING, List.of("30", "31"))), table.column(1), table.column(2)), new Schema(fields)));
        final var good = file(path, "good.parquet", identified(40));
        failsWith(new IcebergWriter(IcebergOptions.defaults()).append(STORAGE, root, List.of(good,
                file(path, "text.parquet", text))), Kind.SCHEMA, "text.parquet");
        assertEquals(before, metadata());
        assertEquals(1, snapshots(path).size());
    }

    @Test
    void testAFieldIdThatDiffersIsSchema() {
        final var table = rows(30);
        final var fields = new ArrayList<Field>();
        for (var i = 0; i < 3; i++) {
            fields.add(table.schema().fields().get(i).withId(i + 7));
        }
        final var file = file(path, "ids.parquet", ok(Table.of("t", table.columns(), new Schema(fields))));
        failsWith(new IcebergWriter(IcebergOptions.defaults()).append(STORAGE, root, List.of(file)), Kind.SCHEMA,
                "field id");
    }

    @Test
    void testAFileOutsideTheRootIsRefusedUnlessExternal() throws IOException {
        final var before = metadata();
        final var file = file(outside, "outside.parquet", identified(50));
        failsWith(new IcebergWriter(IcebergOptions.defaults()).append(STORAGE, root, List.of(file)), Kind.DENIED);
        assertEquals(before, metadata());
        ok(new IcebergWriter(IcebergOptions.builder().external(true).build()).append(STORAGE, root, List.of(file)));
        final var read = ok(new IcebergReader(IcebergOptions.builder().external(true).build()).read(STORAGE, root,
                ScanOptions.defaults()));
        assertEquals(List.of(0L, 1L, 2L, 3L, 50L), read.rows().stream().map(row -> (Long) row.get("id")).sorted()
                .toList());
    }

    @Test
    void testAFileListedTwiceIsInvalid() {
        final var file = file(path, "twice.parquet", identified(60));
        failsWith(new IcebergWriter(IcebergOptions.defaults()).append(STORAGE, root, List.of(file, file)),
                Kind.INVALID, "twice");
        failsWith(new IcebergWriter(IcebergOptions.defaults()).append(STORAGE, root, List.of()), Kind.INVALID);
    }

    @Test
    void testAMissingTableIsMissing() {
        final var file = file(outside, "lonely.parquet", identified(70));
        failsWith(new IcebergWriter(IcebergOptions.defaults()).append(STORAGE, Location.file(outside.toString()),
                List.of(file)), Kind.MISSING);
    }

    @Test
    void testFilesWithNoFieldIdsSetTheNameMapping() throws IOException {
        // A table another engine made, with no name mapping.
        final var latest = Tables.latest(path);
        @SuppressWarnings("unchecked")
        final var json = (Map<String, Object>) ok(JSON.parse(Files.readString(latest),
                true));
        final var properties = new LinkedHashMap<>((Map<?, ?>) json.get("properties"));
        assertNotNull(properties.remove("schema.name-mapping.default"));
        final var edited = new LinkedHashMap<>(json);
        edited.put("properties", properties);
        Files.writeString(latest, JSON.write(edited));
        final var file = file(path, "plain.parquet", rows(80, 81));
        ok(new IcebergWriter(IcebergOptions.defaults()).append(STORAGE, root, List.of(file)));
        final var mapping = (Map<?, ?>) DeleteTests.metadata(path).get("properties");
        assertEquals("[{\"field-id\":1,\"names\":[\"id\"]},{\"field-id\":2,\"names\":[\"name\"]},"
                + "{\"field-id\":3,\"names\":[\"p\"]}]", mapping.get("schema.name-mapping.default"));
        assertEquals(List.of(0L, 1L, 2L, 3L, 80L, 81L), live(root));
        // Its statistics are keyed by the table's ids, by name.
        final var entry = written(root).stream().filter(found -> found.path().endsWith("plain.parquet")).findFirst()
                .orElseThrow();
        assertArrayEquals(Stats.bound(81L, DataType.INT64), entry.upper().get(1));
    }

    @Test
    void testPartitionedFilesArePrunedByTheirValues() {
        final var table = Location.file(outside.toString());
        DeleteTests.write(table, rows(0, 1, 2), "p");
        final var files = new ArrayList<IcebergFile>();
        for (final var p : List.of(0L, 1L, 2L)) {
            // Each row's p is its id % 3, as the partition value says.
            final var written = file(outside, "p" + p + ".parquet", identified(p + 30, p + 33, p + 36));
            files.add(new IcebergFile(written.location(), Map.of("p", p)));
        }
        ok(new IcebergWriter(IcebergOptions.defaults()).append(STORAGE, table, files));
        final var filter = new RowFilter.Compare("p", FilterOp.EQ, 1L);
        final var planned = Planner.plan(STORAGE, table, ok(new IcebergReader(IcebergOptions.defaults()).metadata(
                STORAGE, table)), IcebergOptions.defaults(), filter).data();
        // The written file of p = 1 and the appended one.
        assertEquals(2, planned.size());
        final var read = ok(new IcebergReader(IcebergOptions.defaults()).read(STORAGE, table, ScanOptions.builder()
                .filter(filter).build()));
        assertEquals(read.size(), read.rows().stream().filter(row -> (Long) row.get("p") == 1L).count());
    }

    @Test
    void testPartitionValuesThatDoNotFitTheSpecAreInvalid() {
        final var table = Location.file(outside.toString());
        DeleteTests.write(table, rows(0, 1, 2), "p");
        final var file = file(outside, "one.parquet", identified(1));
        final var writer = new IcebergWriter(IcebergOptions.defaults());
        failsWith(writer.append(STORAGE, table, List.of(new IcebergFile(file.location(), Map.of()))), Kind.INVALID,
                "no value for the partition column p");
        failsWith(writer.append(STORAGE, table, List.of(new IcebergFile(file.location(), Map.of("p", 1L, "id",
                1L)))), Kind.INVALID, "id, which is not");
        failsWith(writer.append(STORAGE, table, List.of(new IcebergFile(file.location(), Map.of("p", "one")))),
                Kind.INVALID, "partition column p");
        // An unpartitioned table takes none.
        failsWith(writer.append(STORAGE, root, List.of(new IcebergFile(file(path, "two.parquet", identified(2))
                .location(), Map.of("p", 1L)))), Kind.INVALID, "p, which is not");
    }

    @Test
    void testATableWithANonIdentityPartitionIsInvalid() {
        Tables.respec(path, List.of(List.of("id", "bucket[4]", "id_bucket")));
        final var file = file(path, "bucketed.parquet", identified(5));
        final var before = snapshots(path).size();
        failsWith(new IcebergWriter(IcebergOptions.defaults()).append(STORAGE, root, List.of(new IcebergFile(
                file.location(), Map.of("id", 5L)))), Kind.INVALID, "is partitioned by bucket[4] of id, and an "
                        + "Iceberg append takes identity partitions only");
        assertEquals(before, snapshots(path).size());
    }

    @Test
    void testConcurrentAppendsBothCommit() throws Exception {
        final var options = IcebergOptions.builder().backend(IcebergBackend.locked(Duration.ofSeconds(30))).build();
        final var tasks = new ArrayList<Callable<Result<Long, ErrorDetails>>>();
        for (final var base : List.of(100L, 200L)) {
            final var file = file(path, "race-" + base + ".parquet", identified(LongStream.range(base, base + 3)
                    .toArray()));
            tasks.add(() -> new IcebergWriter(options).append(STORAGE, root, List.of(file)));
        }
        for (final var result : ConcurrencyTests.race(tasks)) {
            ok(result);
        }
        assertEquals(List.of(0L, 1L, 2L, 3L, 100L, 101L, 102L, 200L, 201L, 202L), live(root));
        assertEquals(3, snapshots(path).size());
    }
}

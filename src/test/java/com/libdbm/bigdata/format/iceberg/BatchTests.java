package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.Measured;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.net.URISyntaxException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import static com.libdbm.bigdata.format.iceberg.Handmade.field;
import static com.libdbm.bigdata.format.iceberg.Handmade.file;
import static com.libdbm.bigdata.format.iceberg.Handmade.table;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link IcebergReader#batches} and the projection of both reads, over hand-built tables and the pyiceberg fixture:
 * batch sizes, the INVALID size, the projection by field id, an unknown column, and a failure mid-stream.
 */
class BatchTests {

    @RegisterExtension
    static final Measured MEASURED = new Measured();

    private static final IcebergOptions DEFAULTS = IcebergOptions.defaults();

    private static final String FIELDS = "{\"id\":1,\"name\":\"id\",\"required\":false,\"type\":\"long\"},"
            + "{\"id\":2,\"name\":\"name\",\"required\":false,\"type\":\"string\"}";

    private static final ScanOptions WHOLE = new ScanOptions(null, null, null, null, null);

    private MemoryStorage storage;
    private Location root;
    private Handmade made;

    private static List<Result<Table, ErrorDetails>> drain(final IcebergReader reader, final MemoryStorage storage,
            final Location root, final int size, final ScanOptions scan) {
        try (var batches = reader.batches(storage, root, size, scan)) {
            return batches.toList();
        }
    }

    private static List<Object> ids(final List<Table> tables) {
        final var out = new ArrayList<Object>();
        tables.forEach(table -> table.rows().forEach(row -> out.add(row.get("id"))));
        return out;
    }

    @BeforeEach
    void setup() {
        storage = new MemoryStorage();
        root = ok(Location.parse("mem://test/t"));
        made = new Handmade(storage, root);
    }

    private List<Table> batches(final int size, final ScanOptions scan) {
        final var out = new ArrayList<Table>();
        for (final var batch : drain(new IcebergReader(DEFAULTS), storage, root, size, scan)) {
            out.add(ok(batch));
        }
        return out;
    }

    /**
     * Two data files: ids 1 to 5 in rows of two per row group, and ids 6 and 7.
     */
    private void files() {
        final var first = made.data("a.parquet", table(List.of(field("id", DataType.INT64, 1),
                field("name", DataType.STRING, 2)),
                List.of(List.of(1L, 2L, 3L, 4L, 5L),
                        List.of("a", "b", "c", "d", "e"))),
                ParquetOptions.builder().rows(2).build());
        final var second = made.data("b.parquet", table(List.of(field("id", DataType.INT64, 1),
                field("name", DataType.STRING, 2)), List.of(List.of(6L, 7L), List.of("f", "g"))));
        made.commit(FIELDS, "{}", List.of(file(first, 5), file(second, 2)));
    }

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void testBatchesHoldAtMostTheBatchSizeInFileOrder() {
        files();
        final var tables = batches(3, WHOLE);
        assertEquals(List.of(2, 2, 1, 2), tables.stream().map(Table::size).toList());
        assertEquals(List.of(1L, 2L, 3L, 4L, 5L, 6L, 7L), ids(tables));
        assertEquals(List.of(1, 1, 1, 1, 1, 1, 1), batches(1, WHOLE).stream().map(Table::size).toList());
        tables.forEach(table -> assertEquals("iceberg", table.name()));
    }

    @Test
    void testABatchSizeBelowOneIsInvalidAsTheOnlyElement() {
        files();
        for (final var size : List.of(0, -1)) {
            final var all = drain(new IcebergReader(DEFAULTS), storage, root, size, WHOLE);
            assertEquals(1, all.size());
            final var error = failsWith(all.getFirst(), Kind.INVALID);
            assertEquals("The batch size must be at least 1: " + size, error.message());
        }
    }

    @Test
    void testABatchSizeBelowOneIsInvalidBeforeStorageIsRead() {
        // No table at all: the size is refused before the metadata is looked for.
        final var all = drain(new IcebergReader(DEFAULTS), storage, root, 0, WHOLE);
        assertEquals(1, all.size());
        failsWith(all.getFirst(), Kind.INVALID);
    }

    @Test
    void testOptionsOutOfRangeAreTheOnlyElement() {
        files();
        final var reader = new IcebergReader(DEFAULTS.toBuilder().entries(0L).build());
        final var all = drain(reader, storage, root, 10, WHOLE);
        assertEquals(1, all.size());
        failsWith(all.getFirst(), Kind.INVALID);
    }

    @Test
    void testAMissingTableIsTheOnlyElement() {
        final var all = drain(new IcebergReader(DEFAULTS), storage, root, 10, WHOLE);
        assertEquals(1, all.size());
        failsWith(all.getFirst(), Kind.MISSING);
    }

    @Test
    void testATableWithNoSnapshotHasNoBatches() {
        made.commit(FIELDS, "", "{}", null);
        assertEquals(List.of(), batches(10, WHOLE));
    }

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void testAFailureEndsTheStreamWithAnErr() {
        final var first = made.data("a.parquet", table(List.of(field("id", DataType.INT64, 1)),
                List.of(List.of(1L))));
        made.commit(FIELDS, "{}", List.of(file(first, 1), file(made.at("data/none.parquet"), 1), file(first, 1)));
        final var all = drain(new IcebergReader(DEFAULTS), storage, root, 10, WHOLE);
        assertEquals(2, all.size());
        assertEquals(1, ok(all.getFirst()).size());
        failsWith(all.get(1), Kind.MISSING);
    }

    @Test
    void testTheProjectionReadsOnlyTheProjectedColumnsInTableOrder() {
        files();
        final var before = Counters.current().columns.get();
        final var tables = batches(10, new ScanOptions(null, null, List.of("name"), null, null));
        // One column for each of the four row groups.
        assertEquals(4, Counters.current().columns.get() - before);
        tables.forEach(table -> assertEquals(List.of("name"), table.schema().names()));
        final var both = batches(10, new ScanOptions(null, null, List.of("name", "id"), null, null));
        assertEquals(List.of("id", "name"), both.getFirst().schema().names());
    }

    @Test
    void testTheProjectionMatchesAFilesColumnsByFieldId() {
        final var data = made.data("a.parquet", table(List.of(field("old", DataType.STRING, 2),
                field("id", DataType.INT64, 1)), List.of(List.of("a"), List.of(1L))));
        made.commit(FIELDS, "{}", List.of(file(data, 1)));
        final var before = Counters.current().columns.get();
        final var table = batches(10, new ScanOptions(null, null, List.of("name"), null, null)).getFirst();
        assertEquals(1, Counters.current().columns.get() - before);
        assertEquals("a", table.rows().getFirst().get("name"));
    }

    @Test
    void testAProjectedColumnAFileLacksIsNullForEachOfItsRows() {
        final var data = made.data("a.parquet", table(List.of(field("id", DataType.INT64, 1)),
                List.of(List.of(1L, 2L))));
        made.commit(FIELDS, "{}", List.of(file(data, 2)));
        final var table = batches(10, new ScanOptions(null, null, List.of("name"), null, null)).getFirst();
        assertEquals(2, table.size());
        assertEquals(Arrays.asList(null, null), table.rows().stream().map(row -> row.get("name")).toList());
    }

    @Test
    void testAnUnknownProjectedColumnIsInvalid() {
        files();
        final var scan = new ScanOptions(null, null, List.of("x", "id", "y"), null, null);
        final var all = drain(new IcebergReader(DEFAULTS), storage, root, 10, scan);
        assertEquals(1, all.size());
        final var error = failsWith(all.getFirst(), Kind.INVALID);
        assertEquals("Unknown column(s) x, y in " + root, error.message());
        failsWith(new IcebergReader(DEFAULTS).read(storage, root, scan), Kind.INVALID);
    }

    @Test
    void testReadProjectsTheColumns() {
        files();
        final var table = ok(new IcebergReader(DEFAULTS).read(storage, root, new ScanOptions(null, null,
                List.of("name"), null, null)));
        assertEquals(List.of("name"), table.schema().names());
        assertEquals(7, table.size());
    }

    @Test
    void testAnEmptyProjectedReadIsAnEmptyTableOfTheProjection() {
        made.commit(FIELDS, "", "{}", null);
        final var table = ok(new IcebergReader(DEFAULTS).read(storage, root, new ScanOptions(null, null,
                List.of("name"), null, null)));
        assertEquals(List.of("name"), table.schema().names());
        assertEquals(0, table.size());
    }

    @Test
    void testThePyicebergFixtureStreams() throws URISyntaxException {
        final var base = Path.of(Objects.requireNonNull(BatchTests.class.getResource("README.md")).toURI())
                .getParent();
        final var fixture = Location.file(base.resolve("pyiceberg_written").toString());
        try (var stream = new IcebergReader(DEFAULTS).batches(new LocalStorage(), fixture, 2, WHOLE)) {
            final var tables = stream.map(batch -> ok(batch)).toList();
            tables.forEach(table -> assertTrue(table.size() <= 2));
            assertEquals(List.of(1L, 2L, 3L, 4L, 5L), ids(tables).stream().sorted().toList());
        }
    }
}

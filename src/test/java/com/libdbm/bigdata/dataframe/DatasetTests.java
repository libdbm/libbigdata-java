package com.libdbm.bigdata.dataframe;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.format.dataset.DatasetOptions;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.internal.physical.PhysicalFileScan;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/**
 * The dataset's DataFrame entry points: a projection of an unknown column, a frame pinning its listing and schema,
 * its {@code count()} from the files' footers, the frame read when called with both caps off and a concurrency above
 * 1, a dataset of no rows as a frame of its unified schema, and the storage operations and footers of each.
 */
class DatasetTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    /**
     * Three rows of {@code id} int64 and {@code v} float64 from {@code 3 * k}.
     */
    private static Table ids(final int k) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 3; i++) {
            final var row = new LinkedHashMap<String, Object>();
            row.put("id", (long) (k * 3L + i));
            row.put("v", (double) (k * 3 + i));
            rows.add(row);
        }
        return ok(Table.rows("t", rows, new Schema(List.of(Field.of("id", DataType.INT64, false),
                Field.of("v", DataType.FLOAT64, false)))));
    }

    /**
     * Writes {@code table} as the Parquet file {@code location} of {@code storage}.
     */
    private static void parquet(final Storage storage, final Location location, final Table table) {
        ok(new ParquetWriter(ParquetOptions.defaults()).write(storage, location, table));
    }

    /**
     * Writes the partitions {@code k=0} to {@code k=count-1} below {@code root}, three rows each.
     */
    private static void partitions(final Storage storage, final Location root, final int count) {
        for (var k = 0; k < count; k++) {
            parquet(storage, ok(root.child("k=" + k + "/part.parquet")), ids(k));
        }
    }

    private static Location at(final Path path) {
        return Location.file(path.toString());
    }

    private static long count(final Map<Fault.Operation, AtomicLong> counts, final Fault.Operation operation) {
        final var count = counts.get(operation);
        return count == null ? 0 : count.get();
    }

    /**
     * The frame keeps the listing and the schema found when it is made, as a Delta frame keeps its
     * version, so a file added later is not seen by it, by its execute or its count, and a fresh frame sees it.
     */
    @Test
    void testAFrameDoesNotSeeAFileAddedAfterItIsMade(@TempDir final Path directory) {
        final var root = at(directory);
        partitions(LOCAL, root, 2);
        final var frame = ok(DataFrame.read(root, DatasetOptions.defaults()));
        parquet(LOCAL, at(directory.resolve("k=2/part.parquet")), ids(2));
        assertEquals(6, ok(frame.execute()).size());
        assertEquals(6L, ok(frame.count()));
        assertEquals(6L, ok(frame.filter("id >= 0").count()));
        final var fresh = ok(DataFrame.read(root, DatasetOptions.defaults()));
        assertEquals(9, ok(fresh.execute()).size());
        assertEquals(9L, ok(fresh.count()));
    }

    /**
     * A frame's {@code count()} adds the kept files' footer counts, reading no column data, when it has no
     * filter or one on partition columns alone; a filter on a file's column is read and counted, as a later filter is.
     */
    @Test
    void testAFrameCountsFromTheFilesFootersUnlessAFilterNamesAFileColumn(@TempDir final Path directory) {
        final var root = at(directory);
        partitions(LOCAL, root, 4);
        final var counters = new Counters();
        final var whole = counters.measure(() -> ok(ok(DataFrame.read(root, DatasetOptions.defaults())).count()));
        assertEquals(12L, whole);
        assertEquals(0, counters.columns.get(), "no column read");
        final var keys = RowFilter.or(List.of(RowFilter.compare("k", FilterOp.EQ, 1L),
                RowFilter.compare("k", FilterOp.EQ, 3L)));
        final var pruned = counters.measure(() -> ok(ok(DataFrame.read(LOCAL, root, DatasetOptions.defaults(),
                ScanOptions.builder().filter(keys).build())).count()));
        assertEquals(6L, pruned);
        assertEquals(0, counters.columns.get(), "a filter on the keys reads no column");
        final var values = RowFilter.compare("id", FilterOp.GE, 6L);
        final var read = counters.measure(() -> ok(ok(DataFrame.read(LOCAL, root, DatasetOptions.defaults(),
                ScanOptions.builder().filter(values).build())).count()));
        // The filter is a pruning hint: each kept file's one row group comes back whole, and is counted.
        assertEquals(6L, read);
        assertEquals(4, counters.columns.get(), "two files' two columns read");
        final var later = counters.measure(() -> ok(ok(DataFrame.read(root, DatasetOptions.defaults()))
                .filter("k = 1").count()));
        assertEquals(3L, later);
        assertEquals(6, counters.columns.get(), "a later filter is read");
    }

    /**
     * As the Delta frame does, a {@code concurrency} above 1 with both caps off reads the
     * dataset when called, its files in parallel; under a cap the frame is lazy.
     */
    @Test
    void testAParallelFrameWithBothCapsOffIsReadWhenCalled(@TempDir final Path directory) {
        final var root = at(directory);
        partitions(LOCAL, root, 3);
        final var options = DatasetOptions.builder().concurrency(4).build();
        final var eager = ok(DataFrame.read(LOCAL, root, options, ScanOptions.builder().maxRows(null).maxBytes(null)
                .build()));
        assertFalse(ok(eager.plan()) instanceof PhysicalFileScan);
        assertEquals(9, ok(eager.execute()).size());
        final var lazy = ok(DataFrame.read(LOCAL, root, options, ScanOptions.defaults()));
        assertInstanceOf(PhysicalFileScan.class, ok(lazy.plan()));
        assertEquals(9, ok(lazy.execute()).size());
    }

    /**
     * Files holding no rows make a lazy frame of their unified schema, partition columns included; a dataset of no
     * file is read when called, a table of no columns.
     */
    @Test
    void testADatasetOfNoRowsIsAFrameOfItsUnifiedSchema(@TempDir final Path directory) {
        final var root = at(directory.resolve("set"));
        final var empty = ok(Table.rows("t", List.of(), ids(0).schema()));
        parquet(LOCAL, ok(root.child("k=0/part.parquet")), empty);
        parquet(LOCAL, ok(root.child("k=1/part.parquet")), empty);
        final var frame = ok(DataFrame.read(root, DatasetOptions.defaults()));
        assertInstanceOf(PhysicalFileScan.class, ok(frame.plan()));
        final var table = ok(frame.execute());
        assertEquals(0, table.size());
        assertEquals(List.of("id", "v", "k"), table.schema().names());
        assertEquals(0L, ok(frame.count()));
        final var none = ok(DataFrame.read(at(directory.resolve("set/*.csv")), DatasetOptions.defaults()));
        assertFalse(ok(none.plan()) instanceof PhysicalFileScan);
        assertEquals(List.of(), ok(none.execute()).schema().names());
    }

    /**
     * The storage operations and footers of a frame over ten partitions on memory storage. Making the frame lists the
     * dataset (one stat and two listings of the table probe, one recursive listing) and opens each file once for its
     * schema, pruned or not, since the schema is the full listing's whatever the filter keeps; a terminal opens each
     * kept file once more, with no listing and no stat, and parses no footer, the frame's reader keeping those its
     * schema read, and a count opens nothing and reads no column.
     */
    @Test
    void testAFramesStorageOperationsAndFooters() {
        // Concurrent: the footer pass opens up to 16 files at once.
        final var counts = new ConcurrentHashMap<Fault.Operation, AtomicLong>();
        final var storage = new MemoryStorage((operation, location) -> {
            counts.computeIfAbsent(operation, key -> new AtomicLong()).incrementAndGet();
            return Optional.empty();
        });
        final var root = ok(Location.parse("mem://b/set"));
        partitions(storage, root, 10);
        final var frames = new ArrayList<DataFrame>();
        final var whole = ScanOptions.defaults();
        final var pruned = ScanOptions.builder().filter(RowFilter.compare("k", FilterOp.EQ, 3L)).build();
        final var projected = ScanOptions.builder().projection(List.of("id")).build();
        final Map<String, Supplier<Object>> work = new LinkedHashMap<>();
        work.put("readDataset", () -> frames.add(ok(DataFrame.read(storage, root, DatasetOptions.defaults(), whole))));
        work.put("execute", () -> ok(frames.getLast().execute()).size());
        work.put("count", () -> ok(frames.getLast().count()));
        work.put("pruned readDataset", () -> frames.add(ok(DataFrame.read(storage, root, DatasetOptions.defaults(),
                pruned))));
        work.put("pruned execute", () -> ok(frames.getLast().execute()).size());
        work.put("pruned count", () -> ok(frames.getLast().count()));
        work.put("projected readDataset", () -> frames.add(ok(DataFrame.read(storage, root,
                DatasetOptions.defaults(), projected))));
        work.put("projected execute", () -> ok(frames.getLast().execute()).size());
        // A read lists the dataset, and its parent (the bucket) asked whether it is a table.
        final var expected = new LinkedHashMap<String, List<Long>>();
        expected.put("readDataset", List.of(4L, 2L, 10L, 10L, 0L));
        expected.put("execute", List.of(0L, 0L, 10L, 0L, 20L));
        expected.put("count", List.of(0L, 0L, 0L, 0L, 0L));
        expected.put("pruned readDataset", List.of(4L, 2L, 10L, 10L, 0L));
        expected.put("pruned execute", List.of(0L, 0L, 1L, 0L, 2L));
        expected.put("pruned count", List.of(0L, 0L, 0L, 0L, 0L));
        expected.put("projected readDataset", List.of(4L, 2L, 10L, 10L, 0L));
        expected.put("projected execute", List.of(0L, 0L, 10L, 0L, 10L));
        final var answers = new LinkedHashMap<String, Object>();
        work.forEach((name, run) -> {
            counts.clear();
            final var counters = new Counters();
            answers.put(name, counters.measure(run));
            assertEquals(expected.get(name), List.of(count(counts, Fault.Operation.LIST),
                    count(counts, Fault.Operation.STAT), count(counts, Fault.Operation.OPEN), counters.footers.get(),
                    counters.columns.get()), name + ": list, stat, open, footers, columns");
        });
        assertEquals(30, answers.get("execute"));
        assertEquals(30L, answers.get("count"));
        assertEquals(3, answers.get("pruned execute"));
        assertEquals(3L, answers.get("pruned count"));
        assertEquals(30, answers.get("projected execute"));
    }

    @Nested
    class ProjectionGuardRelocated {

        @Test
        void testDatasetProjectionOfAnUnknownColumnThrows(@TempDir final Path directory) {
            parquet(LOCAL, at(directory.resolve("data.parquet")), ids(0));
            failsWith(DataFrame.read(LOCAL, at(directory.resolve("data.parquet")), DatasetOptions.defaults(),
                    ScanOptions.builder().projection(List.of("id", "ghost")).build()), Kind.INVALID,
                    "Unknown column(s) in projection: ghost");
        }
    }
}

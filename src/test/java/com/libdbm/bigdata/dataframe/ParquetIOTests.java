package com.libdbm.bigdata.dataframe;

import com.libdbm.bigdata.Measured;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.internal.physical.PhysicalFileScan;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/**
 * The Parquet entry points of the DataFrame: the read, batches and write overloads taking {@link ParquetOptions},
 * and a plain read of a {@code .parquet} file. The Parquet reader and writer are tested in the parquet tests, and the
 * DataFrame tests that read Parquet files are in {@link ParityTests}, {@link RegisterTests} and {@link IOTests}.
 */
class ParquetIOTests {

    @RegisterExtension
    static final Measured MEASURED = new Measured();

    private final LocalStorage local = new LocalStorage();

    @TempDir
    private Path directory;

    /**
     * 1,000 ids and names n0 to n999, written by a frame in row groups of 100.
     */
    private Location path;

    private static List<Object> values(final Table table, final String column) {
        return table.column(column).value().orElseThrow().values();
    }

    private Location at(final String name) {
        return Location.file(directory.resolve(name).toString());
    }

    @BeforeEach
    void setup() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0L; i < 1000; i++) {
            rows.add(DataFrameTests.row("id", i, "name", "n" + i));
        }
        path = at("d.parquet");
        ok(ok(DataFrame.rows(rows)).write(path, ParquetOptions.builder().rows(100).build()));
    }

    @Test
    void testReadChoosesParquetByTheExtensionAndIsLazy() {
        final var frame = ok(DataFrame.read(path));
        assertInstanceOf(PhysicalFileScan.class, ok(frame.plan()));
        assertEquals(List.of("id", "name"), frame.schema().orElseThrow().names());
        assertEquals(List.of(998L, 999L), values(ok(frame.filter("id >= 998").execute()), "id"));
    }

    @Test
    void testALaterFilterAndProjectionPruneRowGroupsAndColumns() {
        final var frame = ok(DataFrame.read(path, ParquetOptions.defaults()));
        final var pruned = Counters.current().pruned.get();
        final var columns = Counters.current().columns.get();
        final var table = ok(frame.filter("id >= 950").select(List.of("name")).execute());
        assertEquals(50, table.size());
        assertEquals("n999", values(table, "name").getLast());
        assertEquals(9, Counters.current().pruned.get() - pruned);
        // The filtered and projected columns of the one row group kept.
        assertEquals(2, Counters.current().columns.get() - columns);
    }

    @Test
    void testTheSelectionPrunesAndProjectsAndTheLimitKeepsTheFirstRows() {
        final var scan = ScanOptions.builder().filter(RowFilter.compare("id", FilterOp.GE, 500L))
                .projection(List.of("id")).limit(3).build();
        final var table = ok(ok(DataFrame.read(local, path, ParquetOptions.defaults(), scan)).execute());
        assertEquals(List.of("id"), table.schema().names());
        assertEquals(List.of(500L, 501L, 502L), values(table, "id"));
        // The filter only prunes row groups: a kept group comes back whole.
        final var whole = ok(ok(DataFrame.read(local, path, ParquetOptions.defaults(), ScanOptions.builder()
                .filter(RowFilter.compare("id", FilterOp.EQ, 550L)).build())).execute());
        assertEquals(100, whole.size());
    }

    @Test
    void testTheCapsBoundTheLazyFrame() {
        final var frame = ok(DataFrame.read(local, path, ParquetOptions.defaults(), ScanOptions.builder()
                .maxRows(10L).build()));
        failsWith(frame.execute(), Kind.LIMIT);
        assertEquals(5, ok(frame.head(5)).size());
    }

    @Test
    void testBatchesTakeTheSizeAndTheSelection() {
        try (var batches = DataFrame.batches(path, ParquetOptions.defaults(), 64)) {
            final var sizes = batches.map(batch -> ok(ok(batch).execute()).size()).toList();
            assertEquals(1000, sizes.stream().mapToInt(Integer::intValue).sum());
            assertEquals(64, sizes.stream().mapToInt(Integer::intValue).max().orElseThrow());
        }
        final var scan = ScanOptions.builder().filter(RowFilter.compare("id", FilterOp.LT, 200L))
                .projection(List.of("name")).limit(150).build();
        try (var batches = DataFrame.batches(local, path, ParquetOptions.defaults(), 64, scan)) {
            final var names = new ArrayList<Object>();
            batches.forEach(batch -> names.addAll(values(ok(ok(batch).execute()), "name")));
            assertEquals(IntStream.range(0, 150).mapToObj(i -> "n" + i).toList(), names);
        }
    }

    @Test
    void testAFrameWritesAndReadsParquetThroughStorage() {
        final var storage = new MemoryStorage();
        final var location = Location.parse("mem://test/t.parquet").value();
        ok(ok(DataFrame.read(path)).filter("id < 3").write(storage, location, ParquetOptions.defaults()));
        final var back = ok(ok(DataFrame.read(storage, location)).execute());
        assertEquals(List.of(0L, 1L, 2L), values(back, "id"));
        assertEquals(List.of("n0", "n1", "n2"), values(back, "name"));
    }

    /**
     * A missing Parquet file is an error in the stream.
     */
    @Test
    void testAMissingFileIsAnErrorInTheStream() {
        try (var batches = DataFrame.batches(at("missing.parquet"), ParquetOptions.defaults(), 10)) {
            failsWith(batches.findFirst().orElseThrow(), Kind.MISSING);
        }
    }

    @Test
    void testInvalidInputIsAnErr() {
        final var bad = ParquetOptions.builder().version(3).build();
        final var missing = at("none.parquet");
        failsWith(DataFrame.read(missing, bad), Kind.INVALID);
        failsWith(DataFrame.read(missing, ParquetOptions.defaults()), Kind.MISSING);
        try (var batches = DataFrame.batches(path, ParquetOptions.defaults(), 0)) {
            failsWith(batches.toList().getFirst(), Kind.INVALID);
        }
        try (var batches = DataFrame.batches(path, bad, 10)) {
            failsWith(batches.toList().getFirst(), Kind.INVALID);
        }
        final var out = at("out.parquet");
        failsWith(ok(DataFrame.read(path)).write(out, bad), Kind.INVALID);
        failsWith(DataFrame.write(out, Stream.of(DataFrame.read(path)), bad), Kind.INVALID);
        assertFalse(Files.exists(Path.of(out.path())));
    }
}

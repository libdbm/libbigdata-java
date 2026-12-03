package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.Measured;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.Formats;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Set;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The parquet format's registration and {@link ParquetScan}:
 * the footer the schema read parses is kept for the scan's later reads, the scan's filter and the pushed one prune
 * row groups, and the scan's columns or the caller's projection reach the reader. The counters are read as deltas.
 * SQL over a Parquet file opens it through the format registry.
 */
class ScanTests {

    @RegisterExtension
    static final Measured MEASURED = new Measured();

    private static final LocalStorage LOCAL = new LocalStorage();

    @TempDir
    private Path directory;

    /**
     * 1,000 ids (int32) and names in 10 row groups of 100: group i covers [100i, 100i + 99].
     */
    private Location path;

    private static List<Object> values(final Table table, final String name) {
        return table.column(name).value().orElseThrow().values();
    }

    @BeforeEach
    void setup() {
        path = Location.file(directory.resolve("d.parquet").toString());
        ok(new ParquetWriter(ParquetOptions.builder().rows(100).build()).write(LOCAL, path, Written.table(
                List.of(Written.longs("id", DataType.INT32, Written.range(1000), false),
                        ok(StringColumn.of("name", Written.range(1000).stream()
                                .map(i -> "n" + i).toList(), false))),
                Field.of("id", DataType.INT32, false),
                Field.of("name", DataType.STRING, false))));
    }

    @Test
    void testTheInstalledFormatsIncludeParquet() {
        final var installed = Formats.installed();
        assertTrue(installed.names().contains("parquet"), installed.names().toString());
        final var format = new ParquetFormat();
        assertEquals("parquet", format.name());
        assertEquals(Set.of("parquet"), format.extensions());
        assertEquals(false, ok(format.holds(LOCAL, Location.file(directory.toString()))));
    }

    @Test
    void testAParquetLocationOpensAParquetScan() {
        final var scan = ok(Formats.installed().open(LOCAL, path, Context.empty()));
        assertInstanceOf(ParquetScan.class, scan);
        assertEquals(1000, ok(scan.read(ScanOptions.defaults())).size());
        assertEquals("Parquet result", scan.label());
        assertEquals(List.of("id", "name"), ok(scan.schema()).orElseThrow().names());
    }

    @Test
    void testTheSchemaReadKeepsTheFooterForTheScansLaterReads() {
        final var before = Counters.current().footers.get();
        final var scan = ParquetScan.builder(LOCAL, path).build();
        ok(scan.schema());
        ok(scan.schema());
        assertEquals(1000, ok(scan.read(ScanOptions.defaults())).size());
        try (var batches = scan.batches(300, null, null)) {
            assertEquals(1000, batches.mapToLong(batch -> ok(batch).size()).sum());
        }
        assertEquals(1, Counters.current().footers.get() - before);
        // A scan whose schema was never read parses the footer at each read.
        final var fresh = ParquetScan.builder(LOCAL, path).build();
        ok(fresh.read(ScanOptions.defaults()));
        ok(fresh.read(ScanOptions.defaults()));
        assertEquals(3, Counters.current().footers.get() - before);
    }

    @Test
    void testThePushedFilterAndTheScansOwnPruneRowGroupsTogether() {
        final var own = RowFilter.compare("id", FilterOp.GE, 300L);
        final var scan = ParquetScan.builder(LOCAL, path).filter(own).build();
        var before = Counters.current().pruned.get();
        assertEquals(700, ok(scan.read(ScanOptions.defaults())).size());
        assertEquals(3, Counters.current().pruned.get() - before);
        // Both must hold: groups 3 and 4 are kept, whole.
        before = Counters.current().pruned.get();
        try (var batches = scan.batches(1000, null, RowFilter.compare("id", FilterOp.LT, 500L))) {
            final var table = ok(Table.concat(batches.map(batch -> ok(batch)).toList()));
            assertEquals(200, table.size());
            assertEquals(300L, values(table, "id").getFirst());
            assertEquals(499L, values(table, "id").getLast());
        }
        assertEquals(8, Counters.current().pruned.get() - before);
        before = Counters.current().pruned.get();
        assertEquals(100, ok(scan.read(ScanOptions.builder().filter(RowFilter.compare("id", FilterOp.GE, 900L))
                .build())).size());
        assertEquals(9, Counters.current().pruned.get() - before);
    }

    @Test
    void testTheScansColumnsAndTheCallersProjectionReachTheReader() {
        final var scan = ParquetScan.builder(LOCAL, path).columns(List.of("id")).build();
        assertEquals(List.of("id"), ok(scan.schema()).orElseThrow().names());
        var before = Counters.current().columns.get();
        assertEquals(List.of("id"), ok(scan.read(ScanOptions.defaults())).schema().names());
        // One column of each of the 10 row groups.
        assertEquals(10, Counters.current().columns.get() - before);
        before = Counters.current().columns.get();
        try (var batches = scan.batches(1000, List.of("name"), null)) {
            assertEquals(List.of("name"), ok(batches.findFirst().orElseThrow()).schema().names());
        }
        assertEquals(1, Counters.current().columns.get() - before);
        assertEquals(List.of("name"), ok(scan.read(ScanOptions.builder().projection(List.of("name")).build()))
                .schema().names());
        failsWith(ParquetScan.builder(LOCAL, path).columns(List.of("ghost")).build().schema(), Kind.INVALID,
                "Unknown column(s) in projection: ghost");
    }

    @Test
    void testAReadWithALimitStopsAtIt() {
        final var scan = ParquetScan.builder(LOCAL, path).build();
        final var before = Counters.current().columns.get();
        final var table = ok(scan.read(ScanOptions.builder().limit(150).projection(List.of("id")).build()));
        assertEquals(150, table.size());
        assertEquals(149L, values(table, "id").getLast());
        assertTrue(Counters.current().columns.get() - before < 10, "the read stops before the last row group");
    }

    @Test
    void testTheReadCapsApply() {
        failsWith(ParquetScan.builder(LOCAL, path).build().read(ScanOptions.builder().maxRows(10L).build()),
                Kind.LIMIT);
    }

    @Test
    void testOptionsThatFailTheirCheckAreAnErrBeforeTheFileIsRead() {
        final var missing = Location.file(directory.resolve("none.parquet").toString());
        final var bad = ParquetOptions.builder().concurrency(0).build();
        final var scan = ParquetScan.builder(LOCAL, missing).options(bad).build();
        failsWith(scan.schema(), Kind.INVALID);
        failsWith(scan.read(ScanOptions.defaults()), Kind.INVALID);
        try (var batches = scan.batches(10, null, null)) {
            failsWith(batches.findFirst().orElseThrow(), Kind.INVALID);
        }
        failsWith(ParquetScan.builder(LOCAL, missing).build().schema(), Kind.MISSING);
    }

    @Test
    void testSQLOverAParquetFileGoesThroughTheRegistryAndPrunes() {
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()))) {
            final var before = Counters.current().pruned.get();
            final var table = ok(engine.execute("SELECT name FROM '" + path.path()
                    + "' WHERE id >= 995 ORDER BY id"));
            assertEquals(List.of("n995", "n996", "n997", "n998", "n999"), values(table, "name"));
            assertEquals(9, Counters.current().pruned.get() - before);
        }
    }
}

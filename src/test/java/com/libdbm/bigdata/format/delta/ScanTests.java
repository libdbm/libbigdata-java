package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.Measured;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.Formats;
import com.libdbm.bigdata.scan.Scan;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import java.net.URISyntaxException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.format.delta.DeleteTests.id;
import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.ReaderTests.table;
import static com.libdbm.bigdata.format.delta.ReplayTests.fixtures;
import static com.libdbm.bigdata.format.delta.WriterTests.ids;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link DeltaScan} and {@link DeltaFormat}: a scan pruning by partition and statistics, a nested column selected by
 * name, the library's Parquet and Delta statistics agreeing on -0.0 and NaN, and a read projecting before the byte cap
 * applies. Row groups pruned in a file with a nested field; the format's name, extensions and
 * {@code holds}, the scan's label, schema, columns and filter, the {@link DeltaOptions} a {@link Context} carries, the
 * version resolved when each scan starts, and the registry's mutations of a Delta table and of an empty location.
 */
@Timeout(60)
class ScanTests {

    @RegisterExtension
    static final Measured MEASURED = new Measured();

    @TempDir
    Path directory;

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private Path path() {
        return directory.resolve("t");
    }

    @Test
    void testTheLibrarysParquetAndDeltaStatisticsAgree() {
        // Two rows, both -0.0.
        final var zeros = table(new Schema(List.of(Field.of("f", DataType.FLOAT64))), List.of(row("f", -0.0),
                row("f", -0.0)));
        final var parquet = directory.resolve("zeros.parquet");
        ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, location(parquet), zeros));
        assertEquals(List.of(2L, 2L, 2L), counts("'" + parquet + "'"));
        final var delta = directory.resolve("zeros_delta");
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(delta), zeros));
        assertEquals(List.of(2L, 2L, 2L), counts("'" + delta + "'"));
    }

    // -0.0 and NaN statistics.

    private List<Long> counts(final String from) {
        return List.of("f >= 0", "f = 0", "f <= 0").stream().map(where -> (Long) ok(engine.execute(
                "SELECT COUNT(*) AS n FROM " + from + " WHERE " + where)).column("n").value().orElseThrow().value(0))
                .toList();
    }

    @Test
    void testReadProjectsBeforeTheByteCapApplies() {
        // Five rows of a small id and a wide text column.
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 1L; i <= 5; i++) {
            rows.add(row("id", i, "text", "x".repeat(10_000)));
        }
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(path()), table(new Schema(List.of(
                Field.of("id", DataType.INT64, false), Field.of("text", DataType.STRING, false))), rows)));
        final var scan = ok(Formats.installed().open(LOCAL, location(path()), Context.empty()));
        final var table = ok(scan.read(ScanOptions.builder().projection(List.of("id")).maxBytes(10_000L).build()));
        assertEquals(List.of("id"), table.schema().names());
    }

    @Test
    void testTheFormatHoldsADirectoryWithALog() {
        final var format = new DeltaFormat();
        assertEquals("delta", format.name());
        assertTrue(format.extensions().isEmpty());
        assertEquals(false, ok(format.holds(LOCAL, location(path()))));
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(path()), ids(1, 2)));
        assertEquals(true, ok(format.holds(LOCAL, location(path()))));
        assertEquals(true, ok(Formats.installed().table(LOCAL, location(path()))));
        // Registered before any Iceberg format, as the service loader keeps the declaration order.
        assertTrue(Formats.installed().names().contains("delta"));
    }

    // Lake scan details.

    @Test
    void testTheScanIsLabelledAndReadsItsSchemaFromTheLog() {
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(path()), ids(1, 2)));
        final var scan = DeltaScan.builder(LOCAL, location(path())).columns(List.of("id")).build();
        assertEquals("Delta table " + location(path()), scan.label());
        assertEquals(List.of("id", "name"), ok(scan.schema()).orElseThrow().names());
        final var read = ok(scan.read(ScanOptions.defaults()));
        assertEquals(List.of("id"), read.schema().names());
        failsWith(scan.read(ScanOptions.builder().maxRows(1L).build()), Kind.LIMIT, "Delta table "
                + location(path()));
    }

    // The format, the scan and the registry.

    @Test
    void testTheScansFilterAndTheCallersBothHold() {
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(path()), ids(1, 2)));
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(path()), ids(3, 4)));
        final var scan = DeltaScan.builder(LOCAL, location(path())).filter(RowFilter.compare("id", FilterOp.GE, 3L))
                .build();
        assertEquals(List.of(3L, 4L), FixtureTests.ids(ok(scan.read(ScanOptions.defaults()))));
        final var none = ok(scan.read(ScanOptions.builder().filter(RowFilter.compare("id", FilterOp.LE, 2L))
                .build()));
        assertEquals(0, none.size());
        failsWith(scan.read(ScanOptions.builder().filter(RowFilter.compare("nope", FilterOp.EQ, 1L)).build()),
                Kind.INVALID, "Unknown filter column(s) nope");
    }

    @Test
    void testTheContextsOptionsChooseTheVersion() {
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(path()), ids(1)));
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(path()), ids(2)));
        final var formats = Formats.installed();
        final var latest = ok(formats.open(LOCAL, location(path()), Context.empty()));
        assertInstanceOf(DeltaScan.class, latest);
        final var first = ok(formats.open(LOCAL, location(path()), Context.of(DeltaOptions.builder().version(0L)
                .build())));
        assertEquals(List.of(1L), FixtureTests.ids(ok(first.read(ScanOptions.defaults()))));
        assertEquals(List.of(1L, 2L), FixtureTests.ids(ok(latest.read(ScanOptions.defaults()))));
        // The latest version is resolved when each scan starts.
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(path()), ids(3)));
        assertEquals(List.of(1L, 2L, 3L), FixtureTests.ids(ok(latest.read(ScanOptions.defaults()))));
        failsWith(ok(formats.open(LOCAL, location(path()), Context.of(DeltaOptions.builder().version(-1L).build())))
                .read(ScanOptions.defaults()), Kind.INVALID);
    }

    @Test
    void testTheRegistryWritesADeltaTableAndFallsBackToDelta() {
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(path()), ids(1, 2)));
        final var mutations = ok(Formats.installed().mutations(LOCAL, location(path()), Context.empty()));
        assertInstanceOf(DeltaMutations.class, mutations);
        assertEquals(OptionalLong.of(1), ok(mutations.delete(id(id -> id == 1), null)));
        // An empty location falls back to the default writer, Delta, which reports that no table is there.
        final var memory = new MemoryStorage();
        final var empty = Location.parse("mem://lake/new").value();
        final var fallback = ok(Formats.installed().mutations(memory, empty, Context.empty()));
        assertInstanceOf(DeltaMutations.class, fallback);
        failsWith(fallback.exists(), Kind.MISSING, "Not a Delta table (no _delta_log): " + empty);
    }

    @Nested
    class ScanWithPartitionAndStatsPrune {

        private static final Schema SCHEMA = new Schema(List.of(Field.of("id", DataType.INT64),
                Field.of("part", DataType.STRING), Field.of("v", DataType.STRING)));

        private static Table rows(final String part, final long... ids) {
            final var rows = new ArrayList<Map<String, Object>>();
            for (final var id : ids) {
                rows.add(row("id", id, "part", part, "v", "v" + id));
            }
            return table(SCHEMA, rows);
        }

        /**
         * One file per partition: a holds ids 0..9, b 10..19, c 20..29.
         */
        private void partitioned() {
            final var writer = new DeltaWriter(DeltaOptions.builder().partitions(List.of("part")).build());
            final var parts = List.of("a", "b", "c");
            for (var i = 0; i < parts.size(); i++) {
                ok(writer.write(LOCAL, location(path()), rows(parts.get(i), LongStream.range(i * 10L, i * 10L + 10)
                        .toArray())));
            }
        }

        private Query query(final String where) {
            final var footers = Counters.current().footers.get();
            final var table = ok(engine.execute("SELECT id, part, v FROM '" + path() + "' WHERE " + where
                    + " ORDER BY id"));
            return new Query(table.rows(), Counters.current().footers.get() - footers);
        }

        private List<Map<String, Object>> eager(final Predicate<Map<String, Object>> where) {
            final var table = ok(new DeltaReader(DeltaOptions.defaults()).read(LOCAL, location(path()),
                    ScanOptions.defaults()));
            return table.rows().stream().filter(where).map(row -> row("id", row.get("id"), "part", row.get("part"),
                    "v", row.get("v"))).sorted(Comparator.comparing(row -> (Long) row.get("id"))).toList();
        }

        private List<Table> batches(final List<String> columns) {
            try (var batches = DeltaScan.builder(LOCAL, location(path())).columns(columns).build()
                    .batches(Scan.BATCH, null, null)) {
                return batches.map(result -> ok(result)).toList();
            }
        }

        @Test
        void testAPartitionFilterOpensOnlyTheMatchingFiles() {
            partitioned();
            final var result = query("part = 'a'");
            assertEquals(1, result.files());
            assertEquals(eager(row -> "a".equals(row.get("part"))), result.rows());
            assertEquals(10, result.rows().size());
        }

        @Test
        void testReadBatchesReadsOnlyTheRequestedColumns() {
            partitioned();
            final var batches = batches(List.of("v", "part"));
            for (final var batch : batches) {
                assertEquals(Set.of("v", "part"), Set.copyOf(batch.schema().names()));
            }
            final var expected = new ArrayList<String>();
            final var parts = List.of("a", "b", "c");
            for (var i = 0; i < parts.size(); i++) {
                for (var id = i * 10; id < i * 10 + 10; id++) {
                    expected.add(parts.get(i) + "v" + id);
                }
            }
            assertEquals(expected.stream().sorted().toList(), batches.stream().flatMap(batch -> batch.rows().stream())
                    .map(row -> "" + row.get("part") + row.get("v")).sorted().toList());
            // Only a partition column: its value on every row of every file.
            final var values = batches(List.of("part")).stream()
                    .flatMap(batch -> batch.column("part").value().orElseThrow()
                            .values().stream())
                    .map(String.class::cast).sorted().toList();
            final var all = new ArrayList<String>();
            for (final var part : parts) {
                all.addAll(Collections.nCopies(10, part));
            }
            assertEquals(all, values);
        }

        @Test
        void testAFilterOnAnUnselectedColumnStillFilters() {
            partitioned();
            final var table = ok(engine.execute("SELECT v FROM '" + path() + "' WHERE id >= 25 ORDER BY v"));
            assertEquals(List.of("v"), table.schema().names());
            assertEquals(List.of("v25", "v26", "v27", "v28", "v29"), table.column("v").value().orElseThrow().values());
        }

        @Test
        void testColumnStatsPruneFilesWhoseRangeCannotMatch() {
            partitioned();
            final var result = query("id >= 25");
            assertEquals(1, result.files());
            assertEquals(eager(row -> (Long) row.get("id") >= 25), result.rows());
            final var between = query("id > 8 AND id < 11");
            assertEquals(2, between.files());
            assertEquals(List.of(9L, 10L), between.rows().stream().map(row -> row.get("id")).toList());
        }

        @Test
        void testAFilterNoFileCanMatchOpensNone() {
            partitioned();
            final var result = query("part = 'z'");
            assertEquals(0, result.files());
            assertTrue(result.rows().isEmpty());
        }

        @Test
        void testAnUnprunableFilterReadsEveryFileAndMatches() {
            partitioned();
            final var result = query("v <> 'v3'");
            assertEquals(3, result.files());
            assertEquals(eager(row -> !"v3".equals(row.get("v"))), result.rows());
        }

        @Test
        void testANaNRowSurvivesPruningFor() {
            ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(path()), table(new Schema(List.of(
                    Field.of("x", DataType.FLOAT64))), List.of(row("x", 5.0), row("x", Double.NaN)))));
            final var table = ok(engine.execute("SELECT x FROM '" + path() + "' WHERE x <> 5"));
            assertEquals(1, table.size());
            assertTrue(((Double) table.column("x").value().orElseThrow().value(0)).isNaN());
        }

        @Test
        void testAFileWithADeletionVectorIsNotPrunedByRowGroup() throws URISyntaxException {
            // spark4_row_groups: spark4_written with its one data file rewritten as five row groups of two rows (ids
            // 0..9); the deletion vector removes positions 5..9. Pruning the first two groups for `id >= 4` would read
            // the deleted positions against the wrong rows.
            final var fixture = fixtures().resolve("spark4_row_groups");
            final var table = ok(engine.execute("SELECT id FROM '" + fixture + "' WHERE id >= 4"));
            assertEquals(List.of(4L), table.column("id").value().orElseThrow().values());
        }

        @Test
        void testARegisteredDeltaTableScansWithPruning() {
            partitioned();
            ok(engine.register("d", location(path())));
            final var footers = Counters.current().footers.get();
            final var table = ok(engine.execute("SELECT id FROM d WHERE part = 'c' ORDER BY id"));
            assertEquals(1, Counters.current().footers.get() - footers);
            assertEquals(LongStream.range(20, 30).boxed().toList(), table.column("id").value().orElseThrow().values());
        }

        @Test
        void testDeletedRowsStayDeletedThroughTheScan() {
            partitioned();
            ok(new DeltaMutations(LOCAL, location(path()), DeltaOptions.defaults()).delete(id(id -> id == 3), null));
            final var result = query("part = 'a'");
            assertEquals(List.of(0L, 1L, 2L, 4L, 5L, 6L, 7L, 8L, 9L), result.rows().stream().map(row -> row.get("id"))
                    .toList());
            assertEquals(eager(row -> "a".equals(row.get("part"))), result.rows());
        }

        private record Query(List<Map<String, Object>> rows, long files) {
        }
    }

    /**
     * Selecting a nested column of a Delta table by name.
     */
    @Nested
    class SelectingANestedColumnByName {

        private Read read(final List<String> columns) throws URISyntaxException {
            final var before = Counters.current().columns.get();
            try (var batches = new DeltaReader(DeltaOptions.defaults()).batches(LOCAL,
                    location(fixtures().resolve("rs_nested")), Scan.BATCH, new ScanOptions(null, null, columns, null,
                            null))) {
                final var tables = batches.map(result -> ok(result)).toList();
                return new Read(tables, Counters.current().columns.get() - before);
            }
        }

        @Test
        void testADeltaTablePrunesTheLeavesOfUnrequestedFields() throws URISyntaxException {
            final var ids = read(List.of("id"));
            assertEquals(1, ids.columns());
            assertEquals(List.of("id"), ids.batches().getFirst().schema().names());
            assertEquals(1, ids.batches().size());
            final var info = read(List.of("info"));
            assertEquals(2, info.columns());
            assertEquals(1, info.batches().size());
            // Unordered.
            assertEquals(List.of("null", "{a=1, b=x}", "{a=3, b=null}"), info.batches().getFirst().column("info")
                    .value().orElseThrow().values().stream().map(String::valueOf).sorted().toList());
        }

        @Test
        void testAFilterPrunesTheRowGroupsOfAFileWithANestedField() {
            final var schema = new Schema(List.of(Field.of("id", DataType.INT64), Field.nested("s", DataType.STRUCT,
                    List.of(Field.of("a", DataType.INT64)))));
            final var rows = new ArrayList<Map<String, Object>>();
            for (long id = 0; id < 10; id++) {
                rows.add(row("id", id, "s", Map.of("a", id)));
            }
            // Five row groups of two rows.
            ok(new DeltaWriter(DeltaOptions.builder().parquet(ParquetOptions.builder().rows(2).build()).build())
                    .write(LOCAL, location(path()), table(schema, rows)));
            final var pruned = Counters.current().pruned.get();
            try (var batches = new DeltaReader(DeltaOptions.defaults()).batches(LOCAL, location(path()), Scan.BATCH,
                    new ScanOptions(null, null, List.of("id", "s"), RowFilter.compare("id", FilterOp.GE, 8L), null))) {
                final var kept = batches.map(result -> ok(result)).flatMap(batch -> batch.rows().stream())
                        .map(row -> row.get("id") + " " + row.get("s")).toList();
                assertEquals(List.of("8 {a=8}", "9 {a=9}"), kept);
            }
            assertEquals(4, Counters.current().pruned.get() - pruned);
        }

        /**
         * The batches of {@code rs_nested} projected to {@code columns}, and the leaf chunks they read.
         */
        private record Read(List<Table> batches, long columns) {
        }
    }
}

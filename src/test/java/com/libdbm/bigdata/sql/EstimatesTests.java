package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.IcebergReader;
import com.libdbm.bigdata.format.iceberg.IcebergScan;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetScan;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.Format;
import com.libdbm.bigdata.scan.Formats;
import com.libdbm.bigdata.scan.Scan;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * File scans estimate their rows from metadata, and a join builds its hash table on the side estimated smaller;
 * then a registered file, an Iceberg table, grouping sets, a format that cannot say and a count that fails to read.
 */
@Timeout(60)
class EstimatesTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    @TempDir
    Path directory;

    private SQLEngine engine;

    /**
     * The physical steps of {@code sql}'s plan, each without its indentation.
     */
    private static List<String> physical(final SQLEngine engine, final String sql) {
        return ok(engine.execute("EXPLAIN " + sql)).rows().stream().filter(row -> row.get("plan").equals("physical"))
                .map(row -> ((String) row.get("step")).stripLeading()).toList();
    }

    /**
     * The first of {@code steps} that starts with {@code label}.
     */
    private static String first(final List<String> steps, final String label) {
        return steps.stream().filter(step -> step.startsWith(label)).findFirst().orElseThrow();
    }

    @BeforeEach
    void setup() {
        for (final var name : List.of("big", "small")) {
            final var n = name.equals("big") ? 5000 : 50;
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = 0L; i < n; i++) {
                final var row = new LinkedHashMap<String, Object>();
                row.put("k", i);
                row.put("v", i % 7);
                rows.add(row);
            }
            ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, Location.file(path(name + ".parquet")),
                    ok(Table.rows(name, rows))));
        }
        engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    /**
     * The file {@code name} in the directory.
     */
    private String path(final String name) {
        return directory.resolve(name).toString();
    }

    @Test
    void testAParquetScanEstimatesItsFooterRows() {
        final var steps = physical(engine, "SELECT k FROM '" + path("big.parquet") + "'");
        assertTrue(first(steps, "FileScan").contains("(estimated 5000 rows)"), steps.toString());
    }

    @Test
    void testAJoinBuildsOnTheSmallerSideWhicheverIsWrittenFirst() {
        final var big = "'" + path("big.parquet") + "'";
        final var small = "'" + path("small.parquet") + "'";
        final var left = physical(engine, "SELECT COUNT(*) AS n FROM " + small + " s JOIN " + big + " b ON s.k = b.k");
        assertTrue(first(left, "HashJoin").contains("build left"), left.toString());
        final var right = physical(engine, "SELECT COUNT(*) AS n FROM " + big + " b JOIN " + small
                + " s ON s.k = b.k");
        assertTrue(first(right, "HashJoin").contains("build right"), right.toString());
        for (final var sql : List.of("SELECT COUNT(*) AS n FROM " + small + " s JOIN " + big + " b ON s.k = b.k",
                "SELECT COUNT(*) AS n FROM " + big + " b JOIN " + small + " s ON s.k = b.k")) {
            assertEquals(50L, ok(engine.execute(sql)).rows().getFirst().get("n"), sql);
        }
    }

    @Test
    void testAGroupedAggregateEstimatesItsGroups() {
        final var steps = physical(engine, "SELECT v, COUNT(*) AS n FROM '" + path("big.parquet") + "' GROUP BY v");
        assertTrue(first(steps, "Aggregate").contains("(estimated 500 rows)"), steps.toString());
    }

    /**
     * A file registered with the engine keeps the count read at registration.
     */
    @Test
    void testARegisteredFileEstimatesItsFooterRows() {
        ok(engine.register("small", Location.file(path("small.parquet"))));
        final var steps = physical(engine, "SELECT k FROM small");
        assertEquals("FileScan '" + path("small.parquet") + "' [k] (estimated 50 rows)", first(steps, "FileScan"));
        assertEquals("Aggregate by [small.v] COUNT(*) AS __agg$0 (estimated 5 rows)",
                first(physical(engine, "SELECT v, COUNT(*) AS n FROM small GROUP BY v"), "Aggregate"));
    }

    /**
     * A Parquet scan reads its footer once for the schema and the count, either first.
     */
    @Test
    void testAParquetScanCountsFromItsFooter() {
        final var at = Location.file(path("small.parquet"));
        assertEquals(OptionalLong.of(50), ok(ParquetScan.builder(LOCAL, at).build().rows()));
        final var scan = ParquetScan.builder(LOCAL, at).build();
        assertTrue(ok(scan.schema()).isPresent());
        assertEquals(OptionalLong.of(50), ok(scan.rows()));
        Results.failsWith(ParquetScan.builder(LOCAL, Location.file(path("none.parquet"))).build().rows(),
                Kind.MISSING);
    }

    /**
     * An Iceberg scan estimates the current snapshot's {@code total-records} (pyiceberg's fixture, 3 then 5), and
     * nothing when a snapshot is pinned.
     */
    @Test
    void testAnIcebergScanEstimatesItsSnapshotsRecords() throws URISyntaxException {
        final var root = Path.of(Objects.requireNonNull(IcebergReader.class.getResource("pyiceberg_written"))
                .toURI()).toString();
        final var at = Location.file(root);
        assertEquals(OptionalLong.of(5), ok(IcebergScan.builder(LOCAL, at).build().rows()));
        final var pinned = IcebergOptions.builder().snapshot(3583392388707010077L).build();
        assertEquals(OptionalLong.empty(), ok(IcebergScan.builder(LOCAL, at).options(pinned).build().rows()));
        assertEquals(List.of("Projection pyiceberg_written.id AS id (estimated 5 rows)",
                "FileScan '" + root + "' [id] (estimated 5 rows)"), physical(engine, "SELECT id FROM '" + root + "'"));
    }

    /**
     * An aggregate over grouping sets estimates a tenth of its input too.
     */
    @Test
    void testAGroupingSetsAggregateEstimatesItsGroups() {
        assertEquals("Aggregate by [big.v] in sets (0), () COUNT(*) AS __agg$0, __GROUPING_SET(*) AS __agg$1 "
                + "(estimated 500 rows)",
                first(physical(engine, "SELECT v, COUNT(*) AS n FROM '" + path("big.parquet")
                        + "' GROUP BY ROLLUP (v)"), "Aggregate"));
    }

    /**
     * A format that cannot say estimates nothing.
     */
    @Test
    void testACSVScanEstimatesNothing() throws IOException {
        Files.writeString(directory.resolve("c.csv"), "k\n1\n2\n");
        assertEquals("FileScan '" + path("c.csv") + "' [k]",
                first(physical(engine, "SELECT k FROM '" + path("c.csv") + "'"), "FileScan"));
    }

    /**
     * A count that fails to read is no estimate, and the query answers.
     */
    @Test
    void testAFailedCountLeavesTheQueryAnswering() throws IOException {
        Files.writeString(directory.resolve("x.rows"), "");
        final var table = ok(Table.rows("x", List.of(Map.of("k", 1L), Map.of("k", 2L))));
        final var format = new Format() {
            @Override
            public String name() {
                return "rows";
            }

            @Override
            public Set<String> extensions() {
                return Set.of("rows");
            }

            @Override
            public Result<Scan, ErrorDetails> open(final Storage storage, final Location location,
                    final Context context) {
                return Result.ok(new Scan() {
                    @Override
                    public Result<Optional<Schema>, ErrorDetails> schema() {
                        return Result.ok(Optional.of(table.schema()));
                    }

                    @Override
                    public Result<OptionalLong, ErrorDetails> rows() {
                        return Result.fail(Kind.CORRUPT, "no count");
                    }

                    @Override
                    public Stream<Result<Table, ErrorDetails>> batches(final int size, final List<String> projection,
                            final RowFilter filter) {
                        return Stream.of(Result.ok(table));
                    }
                });
            }
        };
        try (var rows = ok(SQLEngine.open(EngineOptions.builder().external(true).formats(Formats.of(List.of(format)))
                .build()))) {
            final var sql = "SELECT k FROM '" + path("x.rows") + "'";
            assertEquals("FileScan '" + path("x.rows") + "' [k]", first(physical(rows, sql), "FileScan"));
            assertEquals(List.of(1L, 2L), ok(rows.execute(sql)).rows().stream().map(row -> row.get("k")).toList());
        }
    }
}

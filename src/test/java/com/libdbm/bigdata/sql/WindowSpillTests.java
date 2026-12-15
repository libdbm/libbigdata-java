package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.sql.internal.Catalog;
import com.libdbm.bigdata.sql.internal.MemoryManager;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;
import com.libdbm.bigdata.sql.internal.physical.PhysicalProjection;
import com.libdbm.bigdata.sql.internal.physical.PhysicalSort;
import com.libdbm.bigdata.sql.internal.physical.PhysicalWindow;
import com.libdbm.bigdata.sql.internal.planner.QueryPlanner;
import com.libdbm.bigdata.sql.internal.spill.Session;
import com.libdbm.bigdata.sql.internal.spill.SpillBudget;
import com.libdbm.bigdata.sql.parser.SQLParser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A window's spill: one partition past
 * the 1 MiB partition budget, read as each frame class reads it, answers as in memory; a huge peer group is spilled
 * and read twice, never LIMIT, where a general frame over the partition is LIMIT past the materialization caps; and
 * with spilling off the partition stays in memory. The partition and a huge peer group each go to one spill run.
 * Every spilling engine works under a {@link TempDir}, and no spill file is left.
 */
class WindowSpillTests {

    /**
     * Rows enough that the one partition, and each of its two peer groups of {@code g}, pass 1 MiB.
     */
    private static final int N = 200_000;

    @TempDir
    Path directory;

    private SQLEngine memory;
    private SQLEngine spilled;

    /**
     * The rows: {@code i} the id, {@code g} two huge peer groups, {@code p} three partitions, {@code v} values.
     */
    private static Table table() {
        final var rows = new ArrayList<Map<String, Object>>(N);
        for (var i = 0L; i < N; i++) {
            final var row = new HashMap<String, Object>();
            row.put("i", i);
            row.put("g", i * 2 / N);
            row.put("p", i % 3);
            row.put("v", i % 11 == 0 ? null : i * 7 % 101);
            rows.add(row);
        }
        return ok(Table.rows("t", rows));
    }

    /**
     * The window of {@code plan}, under its projection.
     */
    private static PhysicalWindow window(final PhysicalPlan plan) {
        return switch (plan) {
            case PhysicalWindow window -> window;
            case PhysicalProjection projection -> window(projection.input());
            default -> throw new IllegalArgumentException("No window in " + plan);
        };
    }

    /**
     * The window of {@code sql} over {@code table}, reading the table without the sort, as it is in order.
     */
    private static PhysicalWindow presorted(final Table table, final String sql) {
        final var catalog = new Catalog();
        catalog.register("t", table);
        final var options = EngineOptions.builder().threshold(4096).build();
        final var planned = window(ok(new QueryPlanner(catalog, options).plan(ok(new SQLParser().parse(sql)))));
        return new PhysicalWindow(((PhysicalSort) planned.input()).input(), planned.partitions(), planned.orders(),
                planned.calls(), options);
    }

    @BeforeEach
    void setup() {
        final var table = table();
        memory = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(memory.register("t", table));
        spilled = ok(SQLEngine.open(EngineOptions.builder().threshold(4096).directory(directory).build()));
        ok(spilled.register("t", table));
    }

    @AfterEach
    void teardown() {
        memory.close();
        spilled.close();
    }

    @Test
    @Timeout(300)
    void testEachFrameClassAnswersTheSameSpilled() throws IOException {
        for (final var sql : List.of(
                // Ranking, over two huge peer groups and over every row.
                "SELECT i, ROW_NUMBER() OVER (ORDER BY g, i) AS a, RANK() OVER (ORDER BY g) AS b, DENSE_RANK() "
                        + "OVER (ORDER BY g) AS c, PERCENT_RANK() OVER (ORDER BY g) AS d, CUME_DIST() OVER (ORDER BY "
                        + "g) AS e, NTILE(7) OVER (ORDER BY g, i) AS f FROM t ORDER BY i",
                // Running frames: ROWS row by row, RANGE a peer group at a time.
                "SELECT i, SUM(v) OVER (ORDER BY g, i ROWS UNBOUNDED PRECEDING) AS a, COUNT(v) OVER (ORDER BY g) "
                        + "AS b, MAX(v) OVER (ORDER BY g) AS c FROM t ORDER BY i",
                // Whole partitions, with and without an ORDER BY.
                "SELECT i, SUM(v) OVER () AS a, COUNT(*) OVER (PARTITION BY p) AS b, MIN(v) OVER (ORDER BY g ROWS "
                        + "BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS c FROM t ORDER BY i",
                // General frames and the value functions.
                "SELECT i, SUM(v) OVER (ORDER BY i ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS a, LAG(v, 3) OVER "
                        + "(ORDER BY i) AS b, FIRST_VALUE(v) OVER (ORDER BY g) AS c, COUNT(*) OVER (ORDER BY i "
                        + "RANGE BETWEEN 5 PRECEDING AND CURRENT ROW) AS d, ROW_NUMBER() OVER (ORDER BY i) AS e "
                        + "FROM t ORDER BY i",
                // LAG and LEAD of a constant offset, read by a second cursor: over partitions, with a default, of
                // offset 0 and of an offset past the partition.
                "SELECT i, LAG(v) OVER (PARTITION BY p ORDER BY i) AS a, LEAD(v, 2, 0) OVER (PARTITION BY p ORDER "
                        + "BY g, i) AS b, LAG(v, 0) OVER (ORDER BY i) AS c, LEAD(v, 300000) OVER (ORDER BY i) AS d, "
                        + "LAG(i, 199999, -1) OVER (ORDER BY i) AS e FROM t ORDER BY i",
                // The value functions by frame cursors: the default frame, a moving ROWS frame, frames before and
                // after the row, an empty one, and peer groups.
                "SELECT i, FIRST_VALUE(v) OVER (ORDER BY i) AS a, LAST_VALUE(v) OVER (ORDER BY g) AS b, "
                        + "NTH_VALUE(v, 5) OVER (ORDER BY i) AS c, FIRST_VALUE(v) OVER (ORDER BY i ROWS BETWEEN 1000 "
                        + "PRECEDING AND 1000 FOLLOWING) AS d, LAST_VALUE(v) OVER (PARTITION BY p ORDER BY i ROWS "
                        + "BETWEEN 3 PRECEDING AND 2 PRECEDING) AS e, NTH_VALUE(i, 3) OVER (ORDER BY i ROWS BETWEEN "
                        + "CURRENT ROW AND 4 FOLLOWING) AS f, FIRST_VALUE(i) OVER (ORDER BY i ROWS BETWEEN 2 "
                        + "FOLLOWING AND 1 FOLLOWING) AS h, LAST_VALUE(i) OVER (ORDER BY g RANGE BETWEEN CURRENT ROW "
                        + "AND UNBOUNDED FOLLOWING) AS k, NTH_VALUE(v, 2) OVER (ORDER BY g ROWS BETWEEN UNBOUNDED "
                        + "PRECEDING AND UNBOUNDED FOLLOWING) AS m FROM t ORDER BY i",
                // RANGE offsets: ascending and descending, over an order key with NULLs.
                "SELECT i, FIRST_VALUE(i) OVER (ORDER BY v, i RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) "
                        + "AS a, COUNT(*) OVER (ORDER BY v RANGE BETWEEN 2 PRECEDING AND 3 FOLLOWING) AS b, "
                        + "SUM(i) OVER (ORDER BY v DESC NULLS FIRST RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS c, "
                        + "LAST_VALUE(i) OVER (ORDER BY i RANGE BETWEEN 5 PRECEDING AND 3 FOLLOWING) AS d, "
                        + "MIN(i) OVER (ORDER BY v NULLS FIRST RANGE BETWEEN 4 FOLLOWING AND 9 FOLLOWING) AS e, "
                        + "MAX(i) OVER (ORDER BY i DESC RANGE BETWEEN 7 PRECEDING AND 2 PRECEDING) AS f FROM t "
                        + "ORDER BY i",
                // Moving aggregates: sums, counts, averages, MIN and MAX, over doubles too, and aggregates
                // recomputed over each frame.
                "SELECT i, SUM(v) OVER w AS a, COUNT(v) OVER w AS b, AVG(v) OVER w AS c, MIN(v) OVER w AS d, "
                        + "MAX(v) OVER w AS e, SUM(CAST(v AS DOUBLE)) OVER w AS f, AVG(CAST(v AS DOUBLE)) OVER w AS h, "
                        + "COUNT(*) OVER (PARTITION BY p ORDER BY i ROWS BETWEEN 5 FOLLOWING AND 20 FOLLOWING) AS k, "
                        + "COUNT_IF(v > 50) OVER (ORDER BY i ROWS BETWEEN 3 PRECEDING AND 1 FOLLOWING) AS m, "
                        + "ARG_MAX(i, v) OVER (ORDER BY g, i ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING) AS n, "
                        + "SUM(v) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND 3 FOLLOWING) AS o, "
                        + "MAX(v) OVER (ORDER BY i ROWS BETWEEN 3 PRECEDING AND UNBOUNDED FOLLOWING) AS q FROM t "
                        + "WINDOW w AS (ORDER BY i ROWS BETWEEN 1000 PRECEDING AND 1000 FOLLOWING) ORDER BY i")) {
            assertEquals(ok(memory.execute(sql)).rows(), ok(spilled.execute(sql)).rows(), sql);
            assertEquals(0, SortSpillTests.files(directory), sql);
        }
    }

    /**
     * AVG of a DECIMAL over a spilled partition divides its exact sum once, as in memory: every frame of 100.1 is
     * 100.1, a moving frame, a running frame and a whole partition alike.
     */
    @Test
    @Timeout(300)
    void testAVGOfADECIMALOverASpilledPartitionIsExact() {
        final var sql = "SELECT MIN(a) AS a, MAX(a) AS b, MIN(r) AS c, MAX(r) AS d, MIN(w) AS e, MAX(w) AS f FROM "
                + "(SELECT AVG(x) OVER (ORDER BY g, i ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS a, AVG(x) OVER "
                + "(ORDER BY g, i ROWS UNBOUNDED PRECEDING) AS r, AVG(x) OVER () AS w FROM (SELECT g, i, "
                + "CAST(100.1 AS DECIMAL(10,1)) AS x FROM t) q) z";
        assertEquals(List.of(List.of(100.1, 100.1, 100.1, 100.1, 100.1, 100.1)), JoinTests.values(spilled, sql));
    }

    @Test
    @Timeout(300)
    void testAPartitionAndAHugePeerGroupEachSpillToOneRun() {
        // The rows are in g's order already, so the window reads them without the sort, whose runs would be counted
        // too: the partition is one run and the peer group in hand another.
        final var catalog = new Catalog();
        catalog.register("t", table());
        final var options = EngineOptions.builder().threshold(4096).build();
        final var planned = window(ok(new QueryPlanner(catalog, options).plan(ok(new SQLParser().parse(
                "SELECT i, SUM(v) OVER (ORDER BY g) AS s FROM t")))));
        final var plan = new PhysicalWindow(((PhysicalSort) planned.input()).input(), planned.partitions(),
                planned.orders(), planned.calls(), options);
        Inputs.run(directory, null, () -> {
            try (var operator = plan.execute()) {
                assertTrue(ok(operator.next()).isPresent());
                assertEquals(2, Inputs.spilled(directory));
            }
            assertEquals(0, Inputs.spilled(directory));
            return null;
        });
    }

    @Test
    @Timeout(300)
    void testAHugePeerGroupIsReadTwiceNeverLIMIT() throws IOException {
        try (var capped = ok(SQLEngine.open(EngineOptions.builder().threshold(4096).directory(directory)
                .maxMaterializedRows(1000L).build()))) {
            ok(capped.register("t", table()));
            final var sql = "SELECT MAX(s) AS s, MAX(r) AS r FROM (SELECT SUM(v) OVER (ORDER BY g) AS s, "
                    + "RANK() OVER (ORDER BY g) AS r FROM t) z";
            assertEquals(ok(memory.execute(sql)).rows(), ok(capped.execute(sql)).rows());
            // A general frame reads the spilled partition back whole, within the caps: here a LAG whose offset is a
            // column. One of a constant offset reads the run a second time instead (MaterializedMemoryTests).
            failsWith(capped.execute("SELECT MAX(l) AS l FROM (SELECT LAG(v, p) OVER (ORDER BY i) AS l FROM t) z"),
                    Kind.LIMIT, "window partition exceeds maxRows=1000");
            assertEquals(0, SortSpillTests.files(directory));
        }
    }

    @Test
    @Timeout(300)
    void testWithSpillingOffAPartitionStaysInMemory() throws IOException {
        try (var off = ok(SQLEngine.open(EngineOptions.builder().threshold(0).directory(directory)
                .maxMaterializedRows(1000L).build()))) {
            ok(off.register("t", table()));
            final var sql = "SELECT MAX(s) AS s, MAX(r) AS r FROM (SELECT SUM(v) OVER (ORDER BY g) AS s, "
                    + "RANK() OVER (ORDER BY g) AS r FROM t) z";
            assertEquals(ok(memory.execute(sql)).rows(), ok(off.execute(sql)).rows());
            // A general frame reads the partition whole within the caps in memory too.
            failsWith(off.execute("SELECT MAX(l) AS l FROM (SELECT LAG(v) OVER (ORDER BY i) AS l FROM t) z"),
                    Kind.LIMIT, "window partition exceeds maxRows=1000");
            assertEquals(0, SortSpillTests.files(directory));
        }
    }

    /**
     * The rows of {@code plan}, its operator built under a spill session and a memory budget of 4 KiB and read
     * outside them, as a stream reads it; or, when {@code budgeted} is false, built and read in memory.
     */
    private Read read(final PhysicalPlan plan, final boolean budgeted) {
        final var session = ok(Session.open(directory, new SpillBudget(Long.MAX_VALUE)));
        final var manager = new MemoryManager(4096, false);
        final var rows = new ArrayList<String>();
        var most = 0L;
        try (var operator = budgeted ? session.run(() -> manager.run(plan::execute)) : plan.execute()) {
            for (var next = ok(operator.next()); next.isPresent(); next = ok(operator.next())) {
                final var batch = next.get();
                ok(Table.of("t", batch.columns(), batch.schema())).rows().forEach(row -> rows.add(row.toString()));
                most = Math.max(most, Inputs.spilled(directory));
            }
        }
        ok(session.remove());
        return new Read(rows, most);
    }

    @Test
    @Timeout(300)
    void testAStreamedPartitionSpillsPastTheBudget() {
        // A stream reads outside the budget, so a partition made as the window is read, the
        // second here, must still be counted against the budget the window was built under: its 3,000 rows, past
        // 4 KiB but within the partition budget, are spilled and read back.
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0L; i <= 3000; i++) {
            rows.add(Map.of("i", i, "p", i == 0 ? 0L : 1L, "v", i * 7 % 101));
        }
        final var plan = presorted(ok(Table.rows("t", rows)), "SELECT i, SUM(v) OVER (PARTITION BY p) AS s FROM t");
        final var streamed = read(plan, true);
        assertTrue(streamed.most() > 0, "the second partition should have spilled");
        assertEquals(read(plan, false).rows(), streamed.rows());
        assertEquals(0, Inputs.spilled(directory));
    }

    @Test
    @Timeout(300)
    void testAStreamedPeerGroupSpillsPastTheBudget() {
        // The partition, past the partition budget, is spilled; each peer group of 3,000 rows,
        // made as the window is read, past 4 KiB, is spilled too, so its run is held beside the partition's.
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0L; i < 100_000; i++) {
            rows.add(Map.of("i", i, "g", i / 3000, "v", i * 7 % 101));
        }
        final var plan = presorted(ok(Table.rows("t", rows)), "SELECT i, SUM(v) OVER (ORDER BY g) AS s FROM t");
        final var streamed = read(plan, true);
        assertEquals(2, streamed.most(), "a peer group should have spilled beside the partition");
        assertEquals(read(plan, false).rows(), streamed.rows());
        assertEquals(0, Inputs.spilled(directory));
    }

    @Test
    @Timeout(300)
    void testAStreamedMovingFrameAnswersAsInMemory() {
        // A partition of doubles with a NaN and infinities, past 4 KiB so it spills: each frame's sum is of its own
        // rows, so a NaN or an infinity counts only while in the frame; a recomputed aggregate over a frame from the
        // partition's start is fed row by row.
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0L; i < 3000; i++) {
            final double x = i == 100 ? Double.NaN : i == 900 ? Double.POSITIVE_INFINITY
                    : i == 905 ? Double.NEGATIVE_INFINITY : i == 2000 ? Double.POSITIVE_INFINITY : i % 13;
            rows.add(Map.of("i", i, "x", x, "v", i * 7 % 101));
        }
        final var table = ok(Table.rows("t", rows));
        // One call a plan: calls over different frames are windows stacked over the sort, which presorted skips.
        for (final var call : List.of("SUM(x) OVER (ORDER BY i ROWS BETWEEN 3 PRECEDING AND 2 FOLLOWING)",
                "AVG(x) OVER (ORDER BY i ROWS BETWEEN 10 PRECEDING AND CURRENT ROW)",
                "BOOL_OR(v > 99) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND 2 FOLLOWING)",
                "MIN(x) OVER (ORDER BY i ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING)")) {
            final var plan = presorted(table, "SELECT i, " + call + " AS a FROM t");
            final var streamed = read(plan, true);
            assertTrue(streamed.most() > 0, "the partition should have spilled");
            assertEquals(read(plan, false).rows(), streamed.rows(), call);
        }
        assertEquals(0, Inputs.spilled(directory));
    }

    /**
     * The rows read from {@code plan} and the most spill files held between two of its batches.
     *
     * @param rows the rows, each as text
     * @param most the most spill files seen after a batch
     */
    private record Read(List<String> rows, long most) {
    }
}

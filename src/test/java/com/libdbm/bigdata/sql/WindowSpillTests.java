package com.libdbm.bigdata.sql;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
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

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;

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
                        + "FROM t ORDER BY i")) {
            assertEquals(ok(memory.execute(sql)).rows(), ok(spilled.execute(sql)).rows(), sql);
            assertEquals(0, SortSpillTests.files(directory), sql);
        }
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
            // A general frame reads the spilled partition back whole, within the caps.
            failsWith(capped.execute("SELECT MAX(l) AS l FROM (SELECT LAG(v) OVER (ORDER BY i) AS l FROM t) z"),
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

    /**
     * The rows read from {@code plan} and the most spill files held between two of its batches.
     *
     * @param rows the rows, each as text
     * @param most the most spill files seen after a batch
     */
    private record Read(List<String> rows, long most) {
    }
}

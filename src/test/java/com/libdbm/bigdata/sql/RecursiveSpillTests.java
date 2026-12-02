package com.libdbm.bigdata.sql;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;

/**
 * A recursive CTE's working table past the memory budget, in the style of {@link ScalarJoinSpillTests}: spilled, it
 * gives the rows it gives in memory and leaves no spill file; it keeps maxSpillBytes and stops at the deadline. A
 * UNION's rows given so far are held under the budget, past which it is a LIMIT.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class RecursiveSpillTests {

    @TempDir
    Path directory;

    /**
     * 2,000 rows of {@code v} from 0.
     */
    private static Table big() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var v = 0L; v < 2000; v++) {
            final var row = new HashMap<String, Object>();
            row.put("v", v);
            rows.add(row);
        }
        return ok(Table.rows("big", rows));
    }

    /**
     * The rows of {@code sql} over {@code big} with {@code options}, each as text.
     */
    private static List<String> rows(final EngineOptions options, final String sql) {
        try (var engine = ok(SQLEngine.open(options))) {
            ok(engine.register("big", big()));
            return ok(engine.execute(sql)).rows().stream().map(Object::toString).toList();
        }
    }

    /**
     * The rows of {@code sql} over {@code big} with {@code options}, read as a stream, each as text.
     */
    private static List<String> streamed(final EngineOptions options, final String sql) {
        try (var engine = ok(SQLEngine.open(options))) {
            ok(engine.register("big", big()));
            try (var batches = engine.stream(sql)) {
                return batches.flatMap(batch -> ok(batch).rows().stream()).map(Object::toString).toList();
            }
        }
    }

    /**
     * Strict 16 KiB of memory, in the test's spill directory.
     */
    private EngineOptions.Builder strict() {
        return EngineOptions.builder().memory(16L << 10).strict(true).directory(directory);
    }

    @Test
    void testAWorkingTablePastTheBudgetMatchesInMemory() throws IOException {
        for (final var sql : List.of(
                "WITH RECURSIVE r(n, k) AS (SELECT 1, v FROM big UNION ALL SELECT n + 1, k FROM r WHERE n < 3) "
                        + "SELECT n, k FROM r ORDER BY n, k",
                "WITH RECURSIVE r(n, k) AS (SELECT 1, v FROM big UNION ALL SELECT a.n + 1, a.k FROM r a, r b "
                        + "WHERE a.k = b.k AND a.n < 4) SELECT COUNT(*) c, SUM(k) s FROM r")) {
            assertEquals(rows(EngineOptions.builder().threshold(0).build(), sql), rows(strict().build(), sql), sql);
            assertEquals(0, SortSpillTests.files(directory), "spill dir not clean: " + sql);
        }
    }

    @Test
    void testAStepThatSpillsMatchesInMemoryExecutedAndStreamed() throws IOException {
        // Each iteration's step is opened as the CTE reads, so a stream, which reads outside
        // the spill session and the budget, must still open it under them. The join's build side, big, spills.
        final var sql = "WITH RECURSIVE r(n, k) AS (SELECT 1, v FROM big UNION ALL SELECT r.n + 1, big.v FROM r "
                + "JOIN big ON r.k = big.v WHERE r.n < 3) SELECT n, k FROM r";
        final var memory = rows(EngineOptions.builder().threshold(0).build(), sql).stream().sorted().toList();
        assertEquals(6000, memory.size());
        final var spilled = EngineOptions.builder().threshold(2048).directory(directory).build();
        assertEquals(memory, rows(spilled, sql).stream().sorted().toList(), "executed");
        assertEquals(0, SortSpillTests.files(directory));
        assertEquals(memory, streamed(spilled, sql).stream().sorted().toList(), "streamed");
        assertEquals(0, SortSpillTests.files(directory));
    }

    @Test
    void testAStreamedWorkingTableSpillsPastTheBudget() throws IOException {
        // The working table a stream holds is counted against the budget, so the anchor's
        // 2,000 rows, past 16 KiB, are on disk while the first step reads them.
        final var sql = "WITH RECURSIVE r(n, k) AS (SELECT 1, v FROM big UNION ALL SELECT n + 1, k FROM r "
                + "WHERE n < 3) SELECT n, k FROM r";
        try (var engine = ok(SQLEngine.open(strict().build()))) {
            ok(engine.register("big", big()));
            try (var batches = engine.stream(sql)) {
                var count = 0L;
                var spilled = false;
                for (final var iterator = batches.iterator(); iterator.hasNext(); ) {
                    count += ok(iterator.next()).size();
                    spilled |= count > 2000 && SortSpillTests.files(directory) > 0;
                }
                assertEquals(6000, count);
                assertTrue(spilled, "the working table is held on disk");
            }
        }
        assertEquals(0, SortSpillTests.files(directory));
    }

    @Test
    void testAUNIONPastTheBudgetIsALimit() throws IOException {
        // The rows a UNION has given are held in memory alone.
        try (var engine = ok(SQLEngine.open(strict().build()))) {
            ok(engine.register("big", big()));
            failsWith(engine.execute("WITH RECURSIVE r(n, k) AS (SELECT 1, v FROM big UNION SELECT n + 1, k FROM r "
                    + "WHERE n < 3) SELECT COUNT(*) c FROM r"), Kind.LIMIT, "A recursive UNION exceeded the shared "
                    + "memory budget holding the rows it has given");
        }
        assertEquals(0, SortSpillTests.files(directory));
    }

    @Test
    void testAWorkingTableKeepsMaxSpillBytesLeavingNoSpillFiles() throws IOException {
        try (var engine = ok(SQLEngine.open(strict().maxSpillBytes(4096L).build()))) {
            ok(engine.register("big", big()));
            failsWith(engine.execute("WITH RECURSIVE r(n, k) AS (SELECT 1, v FROM big UNION ALL SELECT n + 1, k "
                    + "FROM r WHERE n < 3) SELECT COUNT(*) c FROM r"), Kind.LIMIT, "maxSpillBytes=4096");
        }
        assertEquals(0, SortSpillTests.files(directory));
    }

    @Test
    void testARecursiveCTEStopsAtItsDeadlineLeavingNoSpillFiles() throws IOException {
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().memory(16L << 10).strict(true)
                .directory(directory).unbounded(true).build()))) {
            ok(engine.register("big", big()));
            failsWith(engine.execute("WITH RECURSIVE r(n, k) AS (SELECT 1, v FROM big UNION ALL SELECT n, k FROM r) "
                            + "SELECT COUNT(*) FROM r", new ScanOptions(null, null, null, null, null), Duration.ofMillis(300)),
                    Kind.TIMEOUT);
            // The caller is answered at the deadline; the CTE may still be unwinding. The next query waits for it.
            ok(engine.execute("SELECT 1 AS one"));
        }
        assertEquals(0, SortSpillTests.files(directory));
    }
}

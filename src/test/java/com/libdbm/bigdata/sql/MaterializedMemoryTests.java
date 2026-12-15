package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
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
 * What a statement holds of a definition read more than once: with spilling on, the rows are reserved from the memory
 * budget and spill past it, so the materialization caps no longer apply; with spilling off, they are held whole within
 * the caps. The definition is a LIMIT over the table, which is held rather than planned at each reference and holds
 * nothing of its own, so what is reserved and spilled is the definition's rows.
 */
class MaterializedMemoryTests {

    /**
     * Rows enough to pass a 1 MiB budget several times over.
     */
    private static final int N = 200_000;

    /**
     * The budget the spilling engines work under.
     */
    private static final long BUDGET = 1L << 20;

    /**
     * The definition read twice, and the sums of both reads.
     */
    private static final String SQL = "WITH c AS (SELECT i, v FROM t LIMIT 100000000) "
            + "SELECT COUNT(*) AS n, SUM(v) AS s FROM (SELECT * FROM c UNION ALL SELECT * FROM c) z";

    @TempDir
    Path directory;

    private Table table;

    @BeforeEach
    void setup() {
        final var rows = new ArrayList<Map<String, Object>>(N);
        for (var i = 0L; i < N; i++) {
            final var row = new HashMap<String, Object>();
            row.put("i", i);
            row.put("v", i % 7);
            rows.add(row);
        }
        table = ok(Table.rows("t", rows));
    }

    /**
     * An engine over {@code t} with {@code options}.
     */
    private SQLEngine engine(final EngineOptions options) {
        final var engine = ok(SQLEngine.open(options));
        ok(engine.register("t", table));
        return engine;
    }

    /**
     * The options of a spilling engine under a strict {@link #BUDGET}, its materialization caps far below the
     * definition's rows.
     */
    private EngineOptions.Builder strict() {
        return EngineOptions.builder().directory(directory).memory(BUDGET).strict(true).threshold(64 << 10)
                .maxMaterializedRows(1000L).maxMaterializedBytes(64L << 10);
    }

    /**
     * The regular files under the spill directory.
     */
    private long files() throws IOException {
        try (var walk = Files.walk(directory)) {
            return walk.filter(Files::isRegularFile).filter(path -> !path.getFileName().toString().startsWith("."))
                    .count();
        }
    }

    @Test
    @Timeout(120)
    void testASharedDefinitionSpillsUnderAStrictBudget() throws IOException {
        try (var engine = engine(strict().build())) {
            final var row = ok(engine.execute(SQL)).rows().getFirst();
            assertEquals(2L * N, ((Number) row.get("n")).longValue());
            var sum = 0L;
            for (var i = 0L; i < N; i++) {
                sum += i % 7;
            }
            assertEquals(String.valueOf(2 * sum), row.get("s").toString());
            final var peak = engine.memory().peak();
            assertTrue(peak > 0, "the rows are reserved");
            assertTrue(peak <= BUDGET, () -> "peak " + peak);
            assertEquals(0, engine.memory().used());
            assertEquals(0, files(), "the spill run is removed");
        }
    }

    @Test
    @Timeout(120)
    void testASharedDefinitionWritesASpillRun() {
        // A spill budget of one byte refuses the run the rows spill to, so the definition is seen to spill.
        try (var engine = engine(strict().maxSpillBytes(1L).build())) {
            failsWith(engine.execute(SQL), Kind.LIMIT, "maxSpillBytes");
        }
    }

    @Test
    @Timeout(120)
    void testAStreamReleasesTheSpilledDefinitionWhenClosed() throws IOException {
        try (var engine = engine(strict().build())) {
            try (var batches = engine.stream(SQL)) {
                final var first = ok(batches.iterator().next());
                assertEquals(2L * N, ((Number) first.rows().getFirst().get("n")).longValue());
            }
            assertEquals(0, engine.memory().used());
            assertEquals(0, files(), "the spill run is removed");
        }
    }

    @Test
    void testWithSpillingOffTheCapsStand() {
        assertTrue(!EngineOptions.builder().threshold(0).build().spills());
        try (var engine = engine(EngineOptions.builder().threshold(0).maxMaterializedRows(1000L).build())) {
            failsWith(engine.execute(SQL), Kind.LIMIT);
        }
        try (var engine = engine(EngineOptions.builder().threshold(0).build())) {
            final var row = ok(engine.execute(SQL)).rows().getFirst();
            assertEquals(2L * N, ((Number) row.get("n")).longValue());
        }
    }

    @Test
    @Timeout(300)
    void testLAGAndLEADOfAConstantOffsetReadASpilledPartitionByCursor() {
        // One partition, spilled past the budget; its rows' LAG and LEAD values come from second reads of the run,
        // so the partition is never read back whole and no materialization cap applies.
        final var sql = "SELECT COUNT(l) AS a, SUM(l) AS b, COUNT(e) AS c, SUM(e) AS d, SUM(z) AS f, "
                + "SUM(CASE WHEN e = -1 THEN 1 ELSE 0 END) AS g FROM (SELECT LAG(v) OVER (ORDER BY i) AS l, "
                + "LEAD(v, 3, -1) OVER (ORDER BY i) AS e, LAG(v, 0) OVER (ORDER BY i) AS z FROM t) q";
        final List<Map<String, Object>> expected;
        try (var engine = engine(EngineOptions.defaults())) {
            expected = ok(engine.execute(sql)).rows();
        }
        try (var engine = engine(strict().build())) {
            assertEquals(expected, ok(engine.execute(sql)).rows());
            final var peak = engine.memory().peak();
            assertTrue(peak > 0, "the partition is reserved");
            assertTrue(peak <= BUDGET, () -> "peak " + peak);
            assertEquals(0, engine.memory().used());
        }
    }

    @Test
    @Tag("hostile")
    @Timeout(900)
    void testTheValueFunctionsReadAPartitionOfMillionsByCursor() {
        // One partition of 3M rows under a strict 16 MiB budget: every value function, with the default frame and
        // with a moving one, gives the values of the partition held in memory, and none reads it back whole.
        final var count = 3_000_000;
        final var values = new ArrayList<Long>(count);
        final var keys = new ArrayList<Long>(count);
        for (var i = 0L; i < count; i++) {
            keys.add(i);
            values.add(i * 7 % 101);
        }
        final var big = ok(Table.of("t", List.of(ok(IntegerColumn.of("i", DataType.INT64, keys, false)),
                ok(IntegerColumn.of("v", DataType.INT64, values, false))),
                new Schema(List.of(
                        Field.of("i", DataType.INT64, false), Field.of("v", DataType.INT64, false)))));
        final var sql = "SELECT SUM(l) AS a, SUM(e) AS b, SUM(f) AS c, SUM(z) AS d, SUM(n) AS h, SUM(f2) AS k, "
                + "SUM(z2) AS m, SUM(n2) AS o, SUM(s) AS q, SUM(x) AS r, SUM(y) AS u FROM (SELECT LAG(v) OVER (ORDER "
                + "BY i) AS l, LEAD(v, 3) OVER (ORDER BY i) AS e, FIRST_VALUE(v) OVER (ORDER BY i) AS f, "
                + "LAST_VALUE(v) OVER (ORDER BY i) AS z, NTH_VALUE(v, 5) OVER (ORDER BY i) AS n, "
                + "FIRST_VALUE(v) OVER w AS f2, LAST_VALUE(v) OVER w AS z2, NTH_VALUE(v, 7) OVER w AS n2, "
                + "SUM(v) OVER w AS s, MIN(v) OVER w AS x, MAX(v) OVER w AS y FROM t "
                + "WINDOW w AS (ORDER BY i ROWS BETWEEN 1000 PRECEDING AND 1000 FOLLOWING)) q";
        final List<Map<String, Object>> expected;
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(0).unbounded(true).build()))) {
            ok(engine.register("t", big));
            expected = ok(engine.execute(sql)).rows();
        }
        final var budget = 16L << 20;
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().directory(directory).memory(budget).strict(true)
                .maxMaterializedRows(1000L).build()))) {
            ok(engine.register("t", big));
            assertEquals(expected, ok(engine.execute(sql)).rows());
            final var peak = engine.memory().peak();
            assertTrue(peak > 0, "the partition is reserved");
            assertTrue(peak <= budget, () -> "peak " + peak);
            assertEquals(0, engine.memory().used());
        }
    }
}

package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * SQL over {@link Synth}'s tables of more than a million rows: the tests check results at scale and log their
 * timings, asserting no time. They run only when asked ({@code RUN_PERF=1}). The Parquet performance tests are
 * {@code format.parquet.PerfTests}.
 */
@Timeout(600)
class PerfTests {

    private static final Logger LOGGER = LoggerFactory.getLogger(PerfTests.class);

    /**
     * The row count: past a million, across the 100,000-row Parquet row-group boundary.
     */
    private static final int ROWS = 1_200_000;

    /**
     * About 8 MB, far below the data's size, so the operator spills and nothing runs out of memory.
     */
    private static final long SPILL = 8 << 20;

    private Table fact;

    private SQLEngine engine;

    /**
     * {@code body}'s value, its time logged as {@code label}.
     */
    private static <T> T timed(final String label, final Supplier<T> body) {
        final var start = System.nanoTime();
        final var value = body.get();
        LOGGER.info("{}: {}ms", label, (System.nanoTime() - start) / 1_000_000);
        return value;
    }

    private static Object first(final Table table, final String column) {
        return table.column(column).value().orElseThrow().values().getFirst();
    }

    /**
     * An engine spilling past {@code threshold} bytes (0 for none) over a fresh {@link Synth} fact table.
     */
    private static SQLEngine spilling(final long threshold) {
        final var spilling = ok(SQLEngine.open(EngineOptions.builder().threshold(threshold).build()));
        ok(spilling.register("fact", Synth.table(ROWS)));
        return spilling;
    }

    private static List<Map<String, Object>> sorted(final Table table) {
        return table.rows().stream().sorted(Comparator.comparing(row -> String.valueOf(row.get("category"))))
                .toList();
    }

    @BeforeEach
    void setup() {
        assumeTrue("1".equals(System.getenv("RUN_PERF")), "set RUN_PERF=1 to run the perf tests");
        fact = Synth.table(ROWS);
        engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()));
        ok(engine.register("fact", fact));
        ok(engine.register("dim", Synth.dimension(1000)));
    }

    @AfterEach
    void teardown() {
        if (engine != null) {
            engine.close();
        }
    }

    @Test
    void testCOUNTOver1MRows() {
        final var result = timed("count(*)", () -> ok(engine.execute("SELECT COUNT(*) AS n FROM fact")));
        assertEquals((long) ROWS, first(result, "n"));
    }

    @Test
    void testFilteredCountMatchesAReference() {
        final var expected = fact.column("amount").value().orElseThrow().values().stream()
                .filter(amount -> (Double) amount > 500).count();
        final var result = timed("filter count", () -> ok(engine.execute(
                "SELECT COUNT(*) AS n FROM fact WHERE amount > 500")));
        assertEquals(expected, first(result, "n"));
        LOGGER.info("filter count: {} rows", expected);
    }

    @Test
    void testGROUPBYGroupCountSumTotalAreConsistent() {
        final var grouped = timed("group by", () -> ok(engine.execute(
                "SELECT category, SUM(amount) AS s FROM fact GROUP BY category")));
        assertEquals(Synth.CATEGORIES, grouped.size());
        final var total = grouped.column("s").value().orElseThrow().values().stream()
                .mapToDouble(value -> (Double) value)
                .sum();
        final var global = (Double) first(ok(engine.execute("SELECT SUM(amount) AS s FROM fact")), "s");
        assertEquals(global, total, Math.abs(global) * 1e-9 + 1e-6);
    }

    @Test
    void testORDERBYLIMITReturnsSortedPrefix() {
        final var result = timed("order by limit", () -> ok(engine.execute(
                "SELECT amount FROM fact ORDER BY amount LIMIT 100")));
        final var amounts = result.column("amount").value().orElseThrow().values();
        assertEquals(100, amounts.size());
        for (var i = 1; i < amounts.size(); i++) {
            assertTrue((Double) amounts.get(i) >= (Double) amounts.get(i - 1));
        }
    }

    /**
     * Every {@code fact.key} is in [0, 1000) and {@code dim} has the keys 0 to 999, so every row matches.
     */
    @Test
    void testHashJOINFactOver1MXDim() {
        final var result = timed("join", () -> ok(engine.execute(
                "SELECT COUNT(*) AS n FROM fact f JOIN dim d ON f.key = d.key")));
        assertEquals((long) ROWS, first(result, "n"));
    }

    @Test
    void testCTEViewOver1MRows() {
        final var cte = ok(engine.execute("WITH t AS (SELECT category, amount FROM fact WHERE amount > 100) "
                + "SELECT category, COUNT(*) AS n FROM t GROUP BY category"));
        assertEquals(Synth.CATEGORIES, cte.size());
        // The read-only default engine denies a CREATE VIEW, so the view runs on a writable engine over the same
        // table.
        try (var writable = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).build()))) {
            ok(writable.register("fact", fact));
            ok(writable.execute("CREATE VIEW v AS (SELECT category, amount FROM fact WHERE flag = true)"));
            final var view = ok(writable.execute("SELECT COUNT(*) AS n FROM v"));
            assertEquals(
                    fact.column("flag").value().orElseThrow().values().stream().filter(Boolean.TRUE::equals).count(),
                    first(view, "n"));
        }
    }

    @Test
    void testGROUPBYSpillsAtOver1MRowsAndMatchesInMemory() {
        final var sql = "SELECT category, SUM(amount) AS s FROM fact GROUP BY category";
        final List<Map<String, Object>> memory;
        try (var plain = spilling(0)) {
            memory = sorted(ok(plain.execute(sql)));
        }
        try (var spilled = spilling(SPILL)) {
            final var rows = timed("spilled GROUP BY (" + ROWS + " rows)", () -> sorted(ok(spilled.execute(sql))));
            assertEquals(Synth.CATEGORIES, rows.size());
            assertEquals(memory.toString(), rows.toString());
        }
    }

    /**
     * Every fact row matches exactly one dim row.
     */
    @Test
    void testHashJOINSpillsAtOver1MRowsAndMatchesInMemory() {
        final var sql = "SELECT COUNT(*) AS n FROM fact f JOIN dim d ON f.key = d.key";
        final Object memory;
        try (var plain = spilling(0)) {
            ok(plain.register("dim", Synth.dimension(1000)));
            memory = first(ok(plain.execute(sql)), "n");
        }
        try (var spilled = spilling(SPILL)) {
            ok(spilled.register("dim", Synth.dimension(1000)));
            final var count = timed("spilled JOIN (" + ROWS + " rows)", () -> first(ok(spilled.execute(sql)), "n"));
            assertEquals(memory, count);
            assertEquals((long) ROWS, count);
        }
    }

    @Test
    void testORDERBYSpillsAtOver1MRowsAndStaysSorted() {
        try (var spilled = spilling(SPILL)) {
            final var result = timed("spilled ORDER BY (" + ROWS + " rows)", () -> ok(spilled.execute(
                    "SELECT id, amount FROM fact ORDER BY amount ASC, id ASC")));
            assertEquals(ROWS, result.size());
            final var amounts = result.column("amount").value().orElseThrow().values();
            final var ids = result.column("id").value().orElseThrow().values();
            for (var i = 1; i < result.size(); i++) {
                final var before = (Double) amounts.get(i - 1);
                final var after = (Double) amounts.get(i);
                final var row = i;
                assertTrue(after > before || after.equals(before) && (Long) ids.get(i) >= (Long) ids.get(i - 1),
                        () -> "spilled ORDER BY must be globally sorted, at row " + row);
            }
        }
    }
}

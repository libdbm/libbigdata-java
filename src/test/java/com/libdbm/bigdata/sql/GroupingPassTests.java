package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.sql.internal.BinaryOperator;
import com.libdbm.bigdata.sql.internal.Catalog;
import com.libdbm.bigdata.sql.internal.logical.LogicalExpression;
import com.libdbm.bigdata.sql.internal.logical.LogicalPlan;
import com.libdbm.bigdata.sql.internal.planner.PhysicalPlanBuilder;
import com.libdbm.bigdata.sql.internal.planner.Pushdown;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Grouping sets in one aggregate pass. Every set is computed in a pass over the input, and each answers as the UNION
 * ALL of one plain GROUP BY per set does, held in memory or under a small spill threshold. The table is 20,000 rows
 * drawn from a generator with a fixed seed.
 */
class GroupingPassTests {

    private static final int N = 20000;
    private static final List<Map<String, Object>> ROWS = rows();
    @TempDir
    Path directory;
    private SQLEngine roomy;
    private SQLEngine tight;

    private static List<Map<String, Object>> rows() {
        final var random = new Random(161);
        final var texts = List.of("a", "b", "é", "");
        final var out = new ArrayList<Map<String, Object>>(N);
        for (var i = 0; i < N; i++) {
            final var row = new HashMap<String, Object>();
            row.put("g", i % 19 == 0 ? null : (long) random.nextInt(40));
            row.put("h", (long) random.nextInt(3000));
            row.put("s", texts.get(random.nextInt(4)));
            row.put("v", (long) random.nextInt(100));
            out.add(row);
        }
        return out;
    }

    /**
     * Each row's values joined by {@code |}, the rows sorted.
     */
    static List<String> answer(final SQLEngine engine, final String sql) {
        return ok(engine.execute(sql)).rows().stream().map(row -> row.values().stream().map(String::valueOf)
                .collect(Collectors.joining("|"))).sorted().toList();
    }

    /**
     * The one scan under {@code plan}.
     */
    private static LogicalPlan.Scan scan(final LogicalPlan plan) {
        return plan instanceof LogicalPlan.Scan scan ? scan : scan(plan.children().getFirst());
    }

    @BeforeEach
    void setup() {
        roomy = ok(SQLEngine.open(EngineOptions.builder().unbounded(true).build()));
        ok(roomy.register("t", ok(Table.rows("t", ROWS))));
        // Past the 1 MiB partition floor: the h sets spill.
        tight = ok(SQLEngine.open(EngineOptions.builder().threshold(1024).directory(directory).build()));
        ok(tight.register("t", ok(Table.rows("t", ROWS))));
    }

    @AfterEach
    void teardown() {
        roomy.close();
        tight.close();
    }

    @ParameterizedTest(name = "{0} answers as a union of plain groupings")
    @CsvSource(delimiter = ';', value = {
            "ROLLUP (g, h); ROLLUP (g, h); SELECT g, h, COUNT(*), SUM(v), 0 FROM t GROUP BY g, h UNION ALL "
                    + "SELECT g, NULL, COUNT(*), SUM(v), 1 FROM t GROUP BY g UNION ALL "
                    + "SELECT NULL, NULL, COUNT(*), SUM(v), 3 FROM t",
            "CUBE (g, s); CUBE (g, s); SELECT g, s, COUNT(*), SUM(v), 0 FROM t GROUP BY g, s UNION ALL "
                    + "SELECT g, NULL, COUNT(*), SUM(v), 1 FROM t GROUP BY g UNION ALL "
                    + "SELECT NULL, s, COUNT(*), SUM(v), 2 FROM t GROUP BY s UNION ALL "
                    + "SELECT NULL, NULL, COUNT(*), SUM(v), 3 FROM t",
            "a repeated set and an empty one; GROUPING SETS ((h), (h), ()); SELECT h, COUNT(*), SUM(v), 0 FROM t GROUP BY "
                    + "h UNION ALL SELECT h, COUNT(*), SUM(v), 0 FROM t GROUP BY h UNION ALL "
                    + "SELECT NULL, COUNT(*), SUM(v), 1 FROM t"})
    void testAnswersAsAUnionOfPlainGroupings(final String label, final String sets, final String union) {
        final var keys = sets.startsWith("GROUPING") ? "h" : sets.substring(sets.indexOf('(') + 1,
                sets.indexOf(')'));
        final var sql = "SELECT " + keys + ", COUNT(*), SUM(v), GROUPING(" + keys + ") FROM t GROUP BY " + sets;
        final var want = answer(roomy, union);
        assertEquals(want, answer(roomy, sql), label);
        assertEquals(want, answer(tight, sql), label + ", spilled");
    }

    @Test
    void testADISTINCTAggregateHAVINGOnGROUPINGAndAKey() {
        final var sql = "SELECT g, s, COUNT(DISTINCT h) AS d FROM t GROUP BY ROLLUP (g, s) "
                + "HAVING GROUPING(g, s) < 3 AND (g IS NULL OR g > 30)";
        final var union = "SELECT g, s, COUNT(DISTINCT h) FROM t WHERE g IS NULL OR g > 30 GROUP BY g, s UNION ALL "
                + "SELECT g, NULL, COUNT(DISTINCT h) FROM t WHERE g IS NULL OR g > 30 GROUP BY g";
        final var want = answer(roomy, union);
        assertEquals(want, answer(roomy, sql));
        assertEquals(want, answer(tight, sql), "spilled");
    }

    @Test
    void testAFilterOnANULLFilledKeyStaysAboveTheAggregate() {
        final var nulls = ROWS.stream().filter(row -> row.get("g") == null).count();
        assertEquals(List.of("null|" + N, "null|" + nulls).stream().sorted().toList(), answer(roomy,
                "SELECT * FROM (SELECT g, COUNT(*) AS c FROM t GROUP BY ROLLUP (g)) q WHERE g IS NULL"));
    }

    @Test
    void testOverNoRowsOnlyTheEmptySetGivesARow() {
        assertEquals(List.of("null|0|null"), answer(roomy, "SELECT g, COUNT(*), SUM(v) FROM t WHERE v < 0 "
                + "GROUP BY ROLLUP (g)"));
        assertEquals(List.of("1", "1"), answer(roomy, "SELECT 1 FROM t WHERE v < 0 GROUP BY GROUPING SETS ((), ())"));
    }

    @Test
    void testTheInputIsReadOnce() {
        final var plan = ok(roomy.execute("EXPLAIN SELECT g, h, SUM(v) FROM t GROUP BY CUBE (g, h)")).rows().stream()
                .map(row -> row.values().stream().map(String::valueOf).collect(Collectors.joining(" "))).toList();
        assertEquals(1, plan.stream().filter(Pattern.compile("physical.*TableScan").asPredicate()).count());
        assertTrue(String.join("\n", plan).contains("in sets (0, 1), (0), (1), ()"));
    }

    /**
     * A filter reaches a scan through an aggregate only by a key every set groups by. No SQL puts a
     * WHERE right above an aggregate of sets (its keys reach the outer SELECT renamed), so the plan is built by hand.
     */
    @Test
    void testAFilterReachesThroughOnlyAKeyEverySetGroupsBy() {
        final var table = ok(Table.rows("t", ROWS));
        final var g = new LogicalExpression.Column("g", "t", DataType.INT64, true);
        final var predicate = new LogicalExpression.Binary(g, BinaryOperator.GREATER, new LogicalExpression.Literal(
                15L, DataType.INT64));
        final Function<List<List<Integer>>, LogicalPlan> filtered = sets -> Pushdown.filter(new LogicalPlan.Filter(
                new LogicalPlan.Aggregate(new LogicalPlan.Scan("t", "t", table.schema()), List.of(g), List.of(),
                        List.of(), sets),
                predicate), new PhysicalPlanBuilder(new Catalog(), EngineOptions.defaults()));
        assertNull(scan(filtered.apply(List.of(List.of(0), List.of()))).filter());
        assertEquals(RowFilter.compare("g", FilterOp.GT, 15L), scan(filtered.apply(List.of(List.of(0), List.of(0))))
                .filter());
        assertEquals(RowFilter.compare("g", FilterOp.GT, 15L), scan(filtered.apply(null)).filter());
    }
}

package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A subtree that reads no column is evaluated once when the query is planned, keeping its type and scale, over a
 * table of 300,000 rows.
 */
class FoldingTests {

    private static final int ROWS = 300_000;

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        final var ids = new ArrayList<Long>(ROWS);
        final var values = new ArrayList<Double>(ROWS);
        final var days = new ArrayList<Instant>(ROWS);
        final var prices = new ArrayList<BigInteger>(ROWS);
        final var start = Instant.parse("1998-01-01T00:00:00Z");
        for (var i = 0; i < ROWS; i++) {
            ids.add((long) i);
            values.add((double) (i % 1000));
            days.add(start.plus(Duration.ofDays(i % 365)));
            prices.add(BigInteger.valueOf(i % 10));
        }
        final List<Column> columns = List.of(ok(IntegerColumn.of("id", DataType.INT64, ids, false)),
                ok(FloatColumn.of("v", DataType.FLOAT64, values, false)), ok(ListColumn.of("d", DataType.DATE, days)),
                ok(ListColumn.of("p", DataType.DECIMAL, prices)));
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64, false),
                Field.of("v", DataType.FLOAT64, false), Field.of("d", DataType.DATE), Field.decimal("p", 12, 2)));
        ok(engine.register("t", ok(Table.of("t", columns, schema))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private List<String> physical(final String sql) {
        return ok(engine.execute("EXPLAIN " + sql)).rows().stream().filter(row -> "physical".equals(row.get("plan")))
                .map(row -> (String) row.get("step")).toList();
    }

    private Object count(final String where) {
        return ok(engine.execute("SELECT COUNT(*) AS n FROM t WHERE " + where)).rows().getFirst().get("n");
    }

    @Test
    void testAConstantComparandIsALiteralInThePlan() {
        for (final var sql : List.of("SELECT COUNT(*) AS n FROM t WHERE d <= CAST('1998-09-02' AS DATE)",
                "SELECT COUNT(*) AS n FROM t WHERE p BETWEEN 0.05 AND 0.07",
                "SELECT COUNT(*) AS n FROM t WHERE d < DATE '1998-12-01' - INTERVAL 90 DAY")) {
            final var filter = physical(sql).stream().filter(step -> step.stripLeading().startsWith("Filter"))
                    .findFirst().orElseThrow();
            assertFalse(filter.contains("CAST("), sql + ": " + filter);
        }
    }

    @Test
    void testFoldedValuesKeepTheirTypeAndScale() {
        final var row = ok(engine.execute("SELECT 1.50 + 0 AS a, CAST('2024-01-31' AS DATE) + INTERVAL 1 "
                + "MONTH AS b, 'x' || 'y' AS c, 2 * 3 + 1 AS e")).rows().getFirst();
        assertEquals("1.50", String.valueOf(row.get("a")));
        assertEquals(Instant.parse("2024-02-29T00:00:00Z"), row.get("b"));
        assertEquals("xy", row.get("c"));
        assertEquals(7L, row.get("e"));
    }

    @Test
    void testAConstantThatFailsIsLeftToFailOnlyWhereItIsReached() {
        final var table = ok(engine.execute("SELECT CASE WHEN id < 0 THEN 1 / 0 ELSE 1 END AS x FROM t "
                + "WHERE id = 3"));
        assertEquals(1.0, table.rows().getFirst().get("x"));
        // A function of constants whose evaluation fails (a pattern that does not compile) is left in place too.
        final var pattern = ok(engine.execute("SELECT CASE WHEN id < 0 THEN REGEXP_MATCHES('a', '(') ELSE false END "
                + "AS x FROM t WHERE id = 3"));
        assertEquals(false, pattern.rows().getFirst().get("x"));
        failsWith(engine.execute("SELECT 1 / 0"), Kind.INVALID);
    }

    @Test
    void testAFoldedNaNInAnINListMatchesNaN() {
        final var table = ok(engine.execute("SELECT CAST('NaN' AS DOUBLE) IN (CAST('NaN' AS DOUBLE), 2e0) AS a, "
                + "v + CAST('NaN' AS DOUBLE) IN (CAST('NaN' AS DOUBLE)) AS b FROM t WHERE id = 0"));
        assertEquals(Map.of("a", true, "b", true), Map.copyOf(table.rows().getFirst()));
    }

    @Test
    void testTheCountsAgreeWithTheUnfoldedForms() {
        assertEquals(count("v > 500.0"), count("v > 500.0e0"));
        assertEquals(count("p BETWEEN 0.05 AND 0.07"),
                count("p >= CAST(5 AS DECIMAL(12,2)) / 100 AND p <= 0.07"));
    }

    @Test
    @Timeout(120)
    void testADecimalComparandOverADoubleIsAsFastAsADouble() {
        // The two forms alternate, so load affects both alike.
        final var decimal = new ArrayList<Long>();
        final var floating = new ArrayList<Long>();
        for (var i = 0; i < 9; i++) {
            for (final var form : List.of(Map.entry("SELECT COUNT(*) AS n FROM t WHERE v > 500.0", decimal),
                    Map.entry("SELECT COUNT(*) AS n FROM t WHERE v > 500.0e0", floating))) {
                final var start = System.nanoTime();
                ok(engine.execute(form.getKey()));
                form.getValue().add((System.nanoTime() - start) / 1000);
            }
        }
        Collections.sort(decimal);
        Collections.sort(floating);
        assertTrue(decimal.get(4) < floating.get(4) * 2, decimal.get(4) + " vs " + floating.get(4) + " us");
    }

    /**
     * A constant folds once its expression is typed and checked, so no check sees a folded literal where it saw an
     * expression: a folded NULL still types its
     * VALUES column, a folded string is not read as a literal, and a folded integer does not narrow its neighbour.
     */
    @Test
    void testAConstantFoldsOnceItIsTypedAndChecked() {
        failsWith(engine.execute("SELECT * FROM (VALUES (CAST(NULL AS INT)), ('a')) AS v(x)"), Kind.INVALID,
                "VALUES column 1 has no common type (int32 vs string); CAST one value to the other's type");
        failsWith(engine.execute("SELECT COUNT(*) AS n FROM t WHERE '1' || '0' = 10"), Kind.INVALID,
                "A string value cannot be compared or combined with a int32 value; CAST one side to the other's type");
        assertEquals("INTEGER", ok(engine.execute("SELECT TYPEOF(CAST(id AS TINYINT) + (1 + 1)) AS y FROM t "
                + "WHERE id = 1")).rows().getFirst().get("y"));
    }
}

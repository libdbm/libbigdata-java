package com.libdbm.bigdata.sql;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static com.libdbm.bigdata.sql.Results.ok;

/**
 * A decimal of scale 19 or more divides by a power of ten past 2^63. Answers are DuckDB 1.4.1's.
 */
class DecimalScaleTests {

    private SQLEngine engine;

    /**
     * {@code CAST('text' AS DECIMAL(38,scale))}.
     */
    private static String decimal(final String text, final int scale) {
        return "CAST('" + text + "' AS DECIMAL(38," + scale + "))";
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    /**
     * Each row's values in column order.
     */
    private List<List<Object>> rows(final String sql) {
        return ok(engine.execute(sql)).rows().stream().map(row -> (List<Object>) new ArrayList<Object>(row.values()))
                .toList();
    }

    @Test
    void testAVGOverTheWholeInputByGroupAndOverAFrame() {
        assertEquals(List.of(List.of(2.0)), rows("SELECT AVG(x) AS v FROM (VALUES (" + decimal("1.5", 20) + "), ("
                + decimal("2.5", 20) + ")) t(x)"));
        assertEquals(List.of(List.of(1L, 2.0), List.of(2L, 4.0)), rows("SELECT k, AVG(x) AS v FROM (VALUES (1, "
                + decimal("1.5", 19) + "), (1, " + decimal("2.5", 19) + "), (2, " + decimal("4", 19) + ")) t(k, x) "
                + "GROUP BY k ORDER BY k"));
        assertEquals(List.of(List.of(0L, 1.5), List.of(1L, 2.0)), rows("SELECT i, AVG(x) OVER (ORDER BY i ROWS "
                + "BETWEEN 1 PRECEDING AND CURRENT ROW) AS v FROM (VALUES (0, " + decimal("1.5", 20) + "), (1, "
                + decimal("2.5", 20) + ")) t(i, x) ORDER BY i"));
    }

    @Test
    void testTRUNCToDigitsPastTheIntRange() {
        assertEquals(List.of(List.of(0L, 0L, 9000000000000000000L)),
                rows("SELECT TRUNC(123456789, -20) AS a, TRUNC(CAST(9000000000000000000 AS BIGINT), -20) AS b, "
                        + "TRUNC(CAST(9000000000000000000 AS BIGINT), -18) AS c"));
        assertEquals(List.of(List.of(1.23456789)), rows("SELECT TRUNC(CAST(1.23456789 AS DOUBLE), 20) AS v"));
    }

    @Test
    void testTheQuantilesAndTheSpreadAggregates() {
        final var three = "(" + decimal("1.5", 20) + "), (" + decimal("2.5", 20) + "), (" + decimal("3", 20) + ")";
        final var answer = rows("SELECT QUANTILE_CONT(x, 0.5) AS q, MEDIAN(x) AS m, STDDEV_SAMP(x) AS s, "
                + "VAR_POP(x) AS v FROM (VALUES " + three + ") t(x)").getFirst();
        assertEquals("2.50000000000000000000", answer.getFirst().toString());
        assertEquals("2.50000000000000000000", answer.get(1).toString());
        assertEquals(0.7637626158259733, (Double) answer.get(2), 1e-12);
        assertEquals(0.38888888888888884, (Double) answer.get(3), 1e-12);
    }

    @Test
    void testADoubleAgainstADecimalLiteralOfScale19Or20() {
        final var doubles = "(CAST(1.25 AS DOUBLE)), (CAST(2.5 AS DOUBLE))";
        for (final var condition : List.of("x < " + decimal("1.5", 20), "x > " + decimal("2.0000000000000000001",
                19))) {
            assertEquals(List.of(List.of(1L)), rows("SELECT COUNT(*) AS v FROM (VALUES " + doubles + ") t(x) WHERE "
                    + condition), condition);
        }
    }
}

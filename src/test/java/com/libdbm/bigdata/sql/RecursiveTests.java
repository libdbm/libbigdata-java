package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * WITH RECURSIVE, each answer as DuckDB gives it, and its caps.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class RecursiveTests {

    private SQLEngine engine;

    /**
     * The rows of {@code sql} over {@code over}, a decimal as its text.
     */
    private static List<List<Object>> rows(final SQLEngine over, final String sql) {
        final var out = new ArrayList<List<Object>>();
        for (final var row : ok(over.execute(sql)).rows()) {
            final var values = new ArrayList<Object>();
            for (final var value : row.values()) {
                values.add(value instanceof Decimal ? value.toString() : value);
            }
            out.add(values);
        }
        return out;
    }

    private static List<Object> row(final Object... values) {
        return Arrays.asList(values);
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", ok(Table.rows("t", List.of(Map.of("n", 1L))))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private List<List<Object>> rows(final String sql) {
        return rows(engine, sql);
    }

    @Test
    void testUNIONALLCountsUp() {
        assertEquals(List.of(row("15")), rows("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL "
                + "SELECT n + 1 FROM r WHERE n < 5) SELECT SUM(n) s FROM r"));
        assertEquals(List.of(row(1L, "a"), row(2L, "ab"), row(3L, "abb"), row(4L, "abbb")),
                rows("WITH RECURSIVE r(n, s) AS (SELECT 1, 'a' UNION ALL "
                        + "SELECT n + 1, s || 'b' FROM r WHERE n < 4) SELECT * FROM r"));
    }

    @Test
    void testTheStepIsCastToTheAnchorsTypes() {
        assertEquals(List.of(row(1L), row(3L)), rows("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL "
                + "SELECT n + 1.5 FROM r WHERE n < 3) SELECT n FROM r"));
        assertEquals(List.of(row("1.5"), row("2.5"), row("3.5")), rows("WITH RECURSIVE r(n) AS (SELECT 1.5 UNION ALL "
                + "SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r"));
    }

    @Test
    void testUNIONStopsAtRowsAlreadyFoundNULLAmongThem() {
        assertEquals(List.of(row(0L), row(1L), row(2L)), rows("WITH RECURSIVE r(n) AS (SELECT 1 UNION "
                + "SELECT (n + 1) % 3 FROM r) SELECT n FROM r ORDER BY n"));
        assertEquals(List.of(row((Object) null), row(1L)), rows("WITH RECURSIVE r(n) AS (SELECT CAST(NULL AS INT) "
                + "UNION SELECT 1 FROM r) SELECT n FROM r ORDER BY n NULLS FIRST"));
    }

    @Test
    void testTheLastUNIONRecursesTheBranchesBeforeItAreTheAnchor() {
        assertEquals(List.of(row(1L), row(2L), row(3L)), rows("WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT 1 "
                + "UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r ORDER BY n"));
    }

    @Test
    void testARECURSIVECTEThatDoesNotReadItselfIsACTE() {
        assertEquals(List.of(row(5L)), rows("WITH RECURSIVE a AS (SELECT 5 x) SELECT x FROM a"));
    }

    @Test
    void testTheStepReadsTheWorkingTableTwiceOrInASubquery() {
        assertEquals(List.of(row(1L), row(2L), row(4L)), rows("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL "
                + "SELECT a.n + b.n FROM r a, r b WHERE a.n < 3) SELECT n FROM r"));
        assertEquals(List.of(row(1L), row(2L)), rows("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t "
                + "WHERE n IN (SELECT n FROM r)) SELECT n FROM r"));
    }

    @Test
    void testARecursiveCTEReadTwice() {
        assertEquals(List.of(row(9L)), rows("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL "
                + "SELECT n + 1 FROM r WHERE n < 3) SELECT COUNT(*) c FROM r a, r b"));
    }

    @Test
    void testAnOuterLIMITStopsAStepThatNeverEnds() {
        assertEquals(List.of(row(1L), row(1L), row(1L)), rows("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL "
                + "SELECT n FROM r) SELECT n FROM r LIMIT 3"));
    }

    @Test
    void testFormsDuckDBRejectsAreRejected() {
        failsWith(engine.execute("WITH RECURSIVE r(n) AS (SELECT n FROM r UNION ALL SELECT 1) SELECT n FROM r"),
                Kind.INVALID, "r");
        failsWith(engine.execute("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r "
                + "WHERE n < 3 LIMIT 1) SELECT n FROM r"), Kind.INVALID, "LIMIT");
        failsWith(engine.execute("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n, n FROM r) SELECT n FROM r"),
                Kind.INVALID, "columns");
    }

    @Test
    void testTheIterationAndRowCapsAreKindLimit() {
        try (var capped = ok(SQLEngine.open(EngineOptions.builder().maxRecursion(10L).maxOutputRows(50L).build()))) {
            assertEquals(List.of(row(10L)), rows(capped, "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL "
                    + "SELECT n + 1 FROM r WHERE n < 10) SELECT COUNT(*) c FROM r"));
            failsWith(capped.execute("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL "
                    + "SELECT n + 1 FROM r WHERE n < 12) SELECT COUNT(*) c FROM r"), Kind.LIMIT, "10");
            failsWith(capped.execute("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL "
                    + "SELECT n + 1 FROM r CROSS JOIN (VALUES (1), (2), (3)) v(k) "
                    + "WHERE n < 5) SELECT COUNT(*) c FROM r"), Kind.LIMIT);
        }
    }

    @Test
    void testAWorkingTablePastTheBudgetSpills() {
        try (var spilled = ok(SQLEngine.open(EngineOptions.builder().memory(16L << 10).strict(true).build()))) {
            final var big = new ArrayList<Map<String, Object>>();
            for (var v = 0L; v < 2000; v++) {
                final var map = new HashMap<String, Object>();
                map.put("v", v);
                big.add(map);
            }
            ok(spilled.register("big", ok(Table.rows("big", big))));
            assertEquals(List.of(row("6000", "5997000")), rows(spilled, "WITH RECURSIVE r(n, k) AS (SELECT 1, v "
                    + "FROM big UNION ALL SELECT n + 1, k FROM r WHERE n < 3) SELECT COUNT(*) c, SUM(k) s FROM r")
                    .stream().map(values -> values.stream().map(value -> (Object) String.valueOf(value)).toList())
                    .toList());
        }
    }

    @Test
    void testTheRefusedFormsSayWhy() {
        // A form that is refused says why.
        assertEquals("A recursive CTE is a query UNION [ALL] a query that reads r", failsWith(engine.execute(
                "WITH RECURSIVE r(n) AS (SELECT 1 INTERSECT SELECT n FROM r) SELECT n FROM r"), Kind.INVALID)
                .message());
        assertEquals("ORDER BY, LIMIT or OFFSET in a recursive query is not allowed", failsWith(engine.execute(
                "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3 ORDER BY 1) "
                        + "SELECT n FROM r"),
                Kind.INVALID).message());
        assertEquals("The first query of recursive CTE r cannot read it", failsWith(engine.execute(
                "WITH RECURSIVE r(n) AS (SELECT n FROM r UNION ALL SELECT 1) SELECT n FROM r"), Kind.INVALID)
                .message());
        assertEquals("Recursive CTE r has 1 columns, not 2", failsWith(engine.execute(
                "WITH RECURSIVE r(n, m) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r"),
                Kind.INVALID).message());
        assertEquals("Set operations can only apply to expressions with the same number of result columns",
                failsWith(engine.execute("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1, 2 FROM r "
                        + "WHERE n < 3) SELECT n FROM r"), Kind.INVALID).message());
    }

    @Test
    void testARecursiveCTEReadsAnEarlierOneNestsAndIsFiltered() {
        assertEquals(List.of(row(10L), row(11L), row(12L), row(20L), row(30L)), rows("WITH RECURSIVE a(n) AS "
                + "(SELECT 1 UNION ALL SELECT n + 1 FROM a WHERE n < 3), b(m) AS (SELECT n * 10 FROM a UNION ALL "
                + "SELECT m + 1 FROM b WHERE m < 12) SELECT m FROM b ORDER BY m"));
        assertEquals(List.of(row(1L), row(2L), row(3L)), rows("SELECT * FROM (WITH RECURSIVE r(n) AS (SELECT 1 "
                + "UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r) s"));
        assertEquals(List.of(row(1L), row(2L), row(3L)), rows("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL "
                + "SELECT n + 1 FROM r WHERE n < (SELECT 3)) SELECT n FROM r"));
        assertEquals(List.of(row(2L), row(3L)), rows("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL "
                + "SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r WHERE n > 1"));
    }

    @Test
    void testTheStepReadsTheWorkingTableUnderTheCTEsNameAlone() {
        // The step's subquery reads the working table, not the table r, and an outer
        // CTE r is out of the step's scope.
        ok(engine.register("r", ok(Table.rows("r", List.of(Map.of("n", 100L))))));
        assertEquals(List.of(row(1L), row(2L), row(3L), row(4L), row(5L)), rows("WITH RECURSIVE r(n) AS (SELECT 1 "
                + "UNION ALL SELECT n + 1 FROM r WHERE n >= (SELECT MAX(n) FROM r) AND n < 5) SELECT n FROM r"));
        assertEquals(List.of(row(1L), row(2L), row(3L)), rows("WITH r AS (SELECT 5 n) SELECT * FROM (WITH RECURSIVE "
                + "r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r) s"));
        assertEquals(List.of(row(1L), row(2L), row(3L)), rows("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL "
                + "SELECT n + 1 FROM r WHERE n < 3) SELECT * FROM r x(m)"));
    }

    @Test
    void testTheRowCapCountsTheRowsTheCTEGives() {
        try (var capped = ok(SQLEngine.open(EngineOptions.builder().maxOutputRows(50L).build()))) {
            assertEquals(List.of(row(50L)), rows(capped, "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL "
                    + "SELECT n + 1 FROM r WHERE n < 50) SELECT COUNT(*) c FROM r"));
            assertEquals("A recursive CTE produced more than maxOutputRows=50 rows", failsWith(capped.execute(
                    "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 60) "
                            + "SELECT COUNT(*) c FROM r"),
                    Kind.LIMIT).message());
        }
    }
}

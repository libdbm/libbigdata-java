package org.libdbm.bigdata.sql;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.Table;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.libdbm.bigdata.sql.Results.failsWith;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * WITH inside a derived table, a subquery and a CTE body, with names shadowed as in DuckDB, and the MATERIALIZED
 * hints.
 */
class NestedWithTests {

    private SQLEngine engine;

    private static List<List<Object>> table(final Object... values) {
        return List.of(List.of(values));
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", ok(Table.rows("t", List.of(Map.of("x", 10L))))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private List<List<Object>> rows(final String sql) {
        final var out = new ArrayList<List<Object>>();
        for (final var row : ok(engine.execute(sql)).rows()) {
            out.add(new ArrayList<>(row.values()));
        }
        return out;
    }

    @Test
    void testWITHInADerivedTableShadowsATable() {
        assertEquals(table(2L), rows("SELECT * FROM (WITH t AS (SELECT 2 x) SELECT * FROM t)"));
    }

    @Test
    void testAnInnerCTEReadingItsOwnNameReadsTheOuterOne() {
        assertEquals(table(2L), rows("WITH t AS (SELECT 1 x) SELECT * FROM "
                + "(WITH t AS (SELECT x + 1 x FROM t) SELECT * FROM t)"));
    }

    @Test
    void testAnInnerCTEReadsAnOuterOneAndOuterNamesStayVisible() {
        assertEquals(table(6L), rows("WITH a AS (SELECT 1 x) SELECT * FROM "
                + "(WITH b AS (SELECT x + 5 x FROM a) SELECT * FROM b)"));
        assertEquals(table(1L), rows("WITH t AS (SELECT 1 x) SELECT * FROM "
                + "(WITH u AS (SELECT 5 x) SELECT * FROM t)"));
    }

    @Test
    void testWITHInACTEBody() {
        assertEquals(table(6L), rows("WITH a AS (WITH b AS (SELECT 3 x) SELECT x * 2 x FROM b) SELECT * FROM a"));
    }

    @Test
    void testWITHInScalarEXISTSINAndSetOperationSubqueries() {
        assertEquals(table(7L), rows("SELECT (WITH c AS (SELECT 7 x) SELECT x FROM c) v"));
        assertEquals(table(1L), rows("SELECT 1 v WHERE EXISTS (WITH c AS (SELECT 7 x) SELECT x FROM c)"));
        assertEquals(table(1L), rows("SELECT 1 v WHERE 1 IN (WITH c AS (SELECT 1 y) SELECT y FROM c)"));
        assertEquals(List.of(List.of(1L), List.of(2L)),
                rows("(WITH c AS (SELECT 1 x) SELECT x FROM c) UNION ALL SELECT 2 ORDER BY x"));
    }

    @Test
    void testAnUncorrelatedSubqueryReadsTheCTENotTheTableItShadows() {
        assertEquals(table(1L), rows("WITH t AS (SELECT 1 x) SELECT (SELECT max(x) FROM t) v"));
        assertEquals(List.of(), rows("WITH t AS (SELECT 1 x) SELECT * FROM t WHERE EXISTS (SELECT 1 FROM t WHERE "
                + "x = 10)"));
        assertEquals(table(1L), rows("SELECT * FROM (WITH t AS (SELECT 1 x) SELECT (SELECT max(x) FROM t) v)"));
    }

    @Test
    void testAnInnerCTEReadTwiceIsTheSameResult() {
        assertEquals(table(20L), rows("SELECT * FROM (WITH c AS (SELECT x FROM t) SELECT a.x + b.x s FROM c a, c b)"));
    }

    @Test
    void testMATERIALIZEDAndNOTMATERIALIZEDAreAccepted() {
        assertEquals(table(1L, 2L), rows("WITH a AS MATERIALIZED (SELECT 1 x), b AS NOT MATERIALIZED (SELECT 2 y) "
                + "SELECT * FROM a, b"));
    }

    @Test
    void testTwoCTEsOfOneWITHCannotShareAName() {
        failsWith(engine.execute("SELECT * FROM (WITH c AS (SELECT 1 x), c AS (SELECT 2 x) SELECT * FROM c)"),
                Kind.INVALID, "Duplicate CTE name");
    }

    @Test
    void testAConstantRunsInTheNestedWITHItIsWrittenIn() {
        // A LIMIT takes only a constant, run with the CTEs in scope where it is
        // written, the inner c shadowing the outer.
        assertEquals(table(10L), rows("SELECT x FROM (WITH c AS (SELECT 1 n) SELECT x FROM t LIMIT (SELECT n FROM c)) "
                + "s"));
        assertEquals(table(10L), rows("WITH c AS (SELECT 0 n) SELECT x FROM (WITH c AS (SELECT 1 n) SELECT x FROM t "
                + "LIMIT (SELECT n FROM c)) s"));
    }
}

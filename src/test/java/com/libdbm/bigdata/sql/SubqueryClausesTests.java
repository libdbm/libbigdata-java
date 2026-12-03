package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Kind;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * An outer reference anywhere but a top-level {@code inner = outer} equality of a
 * correlated subquery's WHERE (a join condition, a derived table, a nested subquery, another clause) is UNSUPPORTED,
 * and the message names the construct; a nested WITH is kept by the
 * rewritten subquery, as are its QUALIFY and named WINDOW; a correlated body with QUALIFY is UNSUPPORTED.
 */
class SubqueryClausesTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = JoinTests.correctness(EngineOptions.defaults());
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    @Test
    void testAnOuterReferenceBesideTheWHEREIsUnsupportedByName() {
        for (final var run : List.of(
                List.of("SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u JOIN t t2 ON t2.id = t.id)", "EXISTS"),
                List.of("SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE EXISTS (SELECT 1 FROM u u2 WHERE "
                        + "u2.tid = t.id))", "EXISTS"),
                List.of("SELECT id, (SELECT sum(x) FROM (SELECT amount x FROM u WHERE u.tid = t.id) s) FROM t",
                        "scalar"),
                List.of("SELECT id, (SELECT name FROM t t2 WHERE t2.id = t.id + 1) n FROM t", "scalar"))) {
            failsWith(engine.execute(run.getFirst()), Kind.UNSUPPORTED, run.getLast());
        }
    }

    /**
     * The first value of each row of {@code sql}.
     */
    private List<Object> ids(final String sql) {
        final var out = new ArrayList<Object>();
        for (final var row : ok(engine.execute(sql)).rows()) {
            out.add(row.values().iterator().next());
        }
        return out;
    }

    @Test
    void testQUALIFYAndANamedWINDOWInAnINSubquery() {
        assertEquals(List.of(1L), ids("SELECT id FROM t WHERE id IN (SELECT tid FROM u WHERE t.age > 20 "
                + "QUALIFY row_number() OVER (ORDER BY u.id) = 1) ORDER BY id"));
        assertEquals(List.of(1L), ids("SELECT id FROM t WHERE id IN (SELECT tid FROM u WHERE t.age > 20 "
                + "WINDOW w AS (ORDER BY u.id) QUALIFY row_number() OVER w = 2) ORDER BY id"));
    }

    @Test
    void testACorrelatedBodyWithQUALIFYIsUnsupported() {
        for (final var sql : List.of(
                "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.tid = t.id "
                        + "QUALIFY row_number() OVER (ORDER BY u.id) > 10)",
                "SELECT id, (SELECT max(u.amount) FROM u WHERE u.tid = t.id "
                        + "QUALIFY count(*) OVER () > 100) m FROM t")) {
            failsWith(engine.execute(sql), Kind.UNSUPPORTED, "QUALIFY");
        }
    }

    @Test
    void testAWITHInsideINEXISTSAndAScalarSubquery() {
        assertEquals(List.of(1L, 3L), ids("SELECT id FROM t WHERE id IN (WITH c AS (SELECT tid FROM u) "
                + "SELECT tid FROM c WHERE t.age > 20) ORDER BY id"));
        assertEquals(List.of(1L, 3L, 10L), ids("SELECT id FROM t WHERE EXISTS (WITH c AS (SELECT * FROM u) "
                + "SELECT 1 FROM c WHERE t.age > 20) ORDER BY id"));
        final var scalar = ok(engine.execute("SELECT id, (WITH c AS (SELECT * FROM u) SELECT max(amount) FROM c "
                + "WHERE c.tid = t.id) m FROM t ORDER BY id"));
        final var values = new ArrayList<Object>();
        scalar.rows().forEach(row -> values.add(row.get("m")));
        assertEquals(Arrays.asList(7.0, null, 1.0, null, null), values);
    }

    @Test
    void testAWITHBodyReadingTheOuterQueryIsUnsupportedByName() {
        // A nested WITH's bodies count as the subquery's when its outer references are found.
        for (final var run : List.of(
                List.of("SELECT id FROM t WHERE id IN (WITH c AS (SELECT id AS k FROM t t2 WHERE t2.id = t.id) "
                        + "SELECT k FROM c)", "IN"),
                List.of("SELECT id FROM t WHERE EXISTS (WITH c AS (SELECT 1 AS k WHERE t.id > 2) SELECT k FROM c)",
                        "EXISTS"),
                List.of("SELECT id, (WITH c AS (SELECT max(t2.id) m FROM t t2 WHERE t2.id < t.id) SELECT m FROM c) "
                        + "FROM t", "scalar"))) {
            failsWith(engine.execute(run.getFirst()), Kind.UNSUPPORTED, run.getLast());
        }
    }
}

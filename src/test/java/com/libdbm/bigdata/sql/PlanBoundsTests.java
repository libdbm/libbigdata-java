package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.scan.ScanOptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Planning is bounded: it checks the query's deadline as it goes, so a statement whose plan runs away ends at its
 * deadline and frees the engine.
 */
@Tag("hostile")
@Timeout(value = 120, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class PlanBoundsTests {

    /**
     * {@code depth} CTEs, each reading the one before it twice, once in a correlated scalar subquery, so each level
     * plans the level before it again.
     */
    static String chain(final int depth) {
        final var ctes = new ArrayList<String>();
        ctes.add("c0 AS (SELECT 1 AS x)");
        for (var i = 1; i <= depth; i++) {
            ctes.add("c" + i + " AS (SELECT x FROM c" + (i - 1) + " a WHERE x = (SELECT max(x) FROM c" + (i - 1)
                    + " b WHERE b.x = a.x))");
        }
        return "WITH " + String.join(", ", ctes) + " SELECT count(*) AS n FROM c" + depth;
    }

    /**
     * A statement whose plan runs far past a 500 ms deadline ends within 2 s with TIMEOUT naming the planning, and
     * the next statement on the engine runs at once.
     */
    @Test
    void testAPlanPastItsDeadlineEndsAndFreesTheEngine() {
        final var options = EngineOptions.builder().unbounded(true).timeout(Duration.ofMillis(500)).build();
        try (var engine = ok(SQLEngine.open(options))) {
            final var start = System.nanoTime();
            failsWith(engine.execute(chain(24)), Kind.TIMEOUT, "Query exceeded its deadline while planning");
            final var took = Duration.ofNanos(System.nanoTime() - start);
            assertTrue(took.compareTo(Duration.ofSeconds(2)) < 0, "the statement took " + took);
            final var next = System.nanoTime();
            ok(engine.execute("SELECT 1 AS one", ScanOptions.defaults(), Duration.ofSeconds(60)));
            final var waited = Duration.ofNanos(System.nanoTime() - next);
            assertTrue(waited.compareTo(Duration.ofSeconds(1)) < 0, "the next statement waited " + waited);
        }
    }

    /**
     * The chain 24 deep plans more than the default 100,000 query bodies: LIMIT, in under 5 s.
     */
    @Test
    void testTooManyPlannedBodiesIsALimit() {
        try (var engine = ok(SQLEngine.open(EngineOptions.defaults()))) {
            final var start = System.nanoTime();
            failsWith(engine.execute(chain(24)), Kind.LIMIT,
                    "The statement plans more than 100000 query bodies");
            final var took = Duration.ofNanos(System.nanoTime() - start);
            assertTrue(took.compareTo(Duration.ofSeconds(5)) < 0, "the statement took " + took);
        }
    }

    /**
     * {@code maxPlannedBodies} sets the limit: 1,000 stops the chain sooner, naming 1000; a short chain is within it.
     */
    @Test
    void testThePlannedBodiesLimitIsASetting() {
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().maxPlannedBodies(1000L).build()))) {
            failsWith(engine.execute(chain(24)), Kind.LIMIT, "The statement plans more than 1000 query bodies");
            assertEquals(1L, ((Number) ok(engine.execute(chain(3))).rows().getFirst().get("n")).longValue());
        }
    }

    /**
     * {@code form} wrapped round {@code base} {@code depth} times, {@code %s} marking where the inner one goes, read
     * from one row where x is 1.
     */
    private static String nested(final String form, final String base, final int depth) {
        var text = base;
        for (var i = 0; i < depth; i++) {
            text = form.replace("%s", text);
        }
        return "SELECT " + text + " AS v FROM (VALUES (1)) t(x)";
    }

    /**
     * IS TRUE, NULLIF and BETWEEN read their operand once however they nest: 24 levels of each plan and run in
     * under 2 s, with DuckDB's answers.
     */
    @Test
    void testRewrittenFormsNestLinearly() {
        final var forms = List.of(List.of("(%s) IS TRUE", "x > 0", true), List.of("(%s) IS NOT FALSE", "x > 0", true),
                List.of("NULLIF(%s, 0)", "x", 1L), List.of("CASE WHEN %s BETWEEN 0 AND 10 THEN 1 ELSE 0 END", "x", 1L),
                List.of("CASE WHEN %s NOT BETWEEN 5 AND 10 THEN 1 ELSE 0 END", "x", 1L));
        try (var engine = ok(SQLEngine.open(EngineOptions.defaults()))) {
            for (final var form : forms) {
                final var sql = nested((String) form.get(0), (String) form.get(1), 24);
                final var start = System.nanoTime();
                final var value = ok(engine.execute(sql)).rows().getFirst().get("v");
                final var took = Duration.ofNanos(System.nanoTime() - start);
                assertTrue(took.compareTo(Duration.ofSeconds(2)) < 0, form.getFirst() + " nested 24 deep took " + took);
                assertEquals(form.get(2), value instanceof Number number ? (Object) number.longValue() : value,
                        (String) form.getFirst());
            }
        }
    }

    /**
     * Each form of an expression answers as its rewrite does: NULLs, a string literal read as a date, a column read
     * only by a bound, a decimal kept by NULLIF and a parameter as a bound.
     */
    @Test
    void testFormsOfAnExpressionAnswerAsTheirRewrites() {
        try (var engine = ok(SQLEngine.open(EngineOptions.defaults()))) {
            final var rows = ok(engine.execute("SELECT x + 0 BETWEEN y AND 10 AS b, x + 0 NOT BETWEEN 0 AND 2 AS n, "
                    + "NULLIF(x + 0, 1) AS f, NULLIF(m * 1, 0) AS m, (x > 0) IS TRUE AS t, (x > 0) IS NOT FALSE AS nf, "
                    + "(x > 5) IS FALSE AS f5, (x > 5) IS NOT TRUE AS nt, "
                    + "CAST(d AS DATE) BETWEEN '2024-01-01' AND '2024-12-31' AS d, x + 0 BETWEEN $1 AND 3 AS p "
                    + "FROM (VALUES (1, 2, '2024-06-01', 1.50), (NULL, 5, '2023-01-01', 0.00)) t(x, y, d, m) "
                    + "ORDER BY x NULLS LAST", List.of(1), ScanOptions.defaults(), null)).rows();
            final var first = rows.get(0);
            assertEquals(false, first.get("b"));
            assertEquals(true, first.get("n") == Boolean.FALSE);
            assertEquals(null, first.get("f"));
            assertEquals("1.50", first.get("m").toString());
            assertEquals(true, first.get("t"));
            assertEquals(true, first.get("nf"));
            assertEquals(true, first.get("f5"));
            assertEquals(true, first.get("nt"));
            assertEquals(true, first.get("d"));
            assertEquals(true, first.get("p"));
            final var second = rows.get(1);
            assertEquals(null, second.get("b"));
            assertEquals(null, second.get("n"));
            assertEquals(null, second.get("f"));
            assertEquals(null, second.get("m"));
            assertEquals(false, second.get("t"));
            assertEquals(true, second.get("nf"));
            assertEquals(false, second.get("f5"));
            assertEquals(true, second.get("nt"));
            assertEquals(false, second.get("d"));
            assertEquals(null, second.get("p"));
        }
    }
}

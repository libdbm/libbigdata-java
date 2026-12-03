package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * LATERAL derived tables, written or implied by a correlation, each answer as DuckDB gives it.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class LateralTests {

    private SQLEngine engine;

    private static Map<String, Object> row(final Object... pairs) {
        final var row = new LinkedHashMap<String, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            row.put((String) pairs[i], pairs[i + 1]);
        }
        return row;
    }

    private static List<Object> values(final Object... values) {
        return Arrays.asList(values);
    }

    /**
     * A chain of {@code n} LATERAL subqueries, each reading the one before.
     */
    private static String chain(final int n) {
        return "SELECT COUNT(*) FROM t l0, " + IntStream.rangeClosed(1, n)
                .mapToObj(i -> "LATERAL (SELECT l" + (i - 1) + ".id + 1 AS id) l" + i)
                .collect(Collectors.joining(", "));
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", ok(Table.rows("t", List.of(row("id", 1L, "name", "a"), row("id", 2L, "name", "b"),
                row("id", 3L, "name", null), row("id", null, "name", "d"))))));
        ok(engine.register("u", ok(Table.rows("u", List.of(row("tid", 1L, "val", 10L), row("tid", 1L, "val", 11L),
                row("tid", 2L, "val", 20L), row("tid", 4L, "val", 40L))))));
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
    void testAnOuterColumnInTheSelectListWithAndWithoutLATERAL() {
        final var expected = List.of(values(1L, 2L), values(2L, 4L), values(3L, 6L), values(null, null));
        assertEquals(expected, rows("SELECT t.id, s.y FROM t, LATERAL (SELECT t.id * 2 AS y) s ORDER BY t.id NULLS "
                + "LAST"));
        assertEquals(expected, rows("SELECT t.id, s.y FROM t, (SELECT t.id * 2 AS y) s ORDER BY t.id NULLS LAST"));
    }

    @Test
    void testJOINLATERALAndLEFTJOINLATERAL() {
        assertEquals(List.of(values(1L, 10L), values(1L, 11L), values(2L, 20L)), rows("SELECT t.id, s.val FROM t "
                + "JOIN LATERAL (SELECT val FROM u WHERE u.tid = t.id) s ON true ORDER BY t.id, s.val"));
        assertEquals(List.of(values(1L, 10L), values(1L, 11L), values(2L, 20L), values(3L, null), values(null, null)),
                rows("SELECT t.id, s.val FROM t LEFT JOIN LATERAL (SELECT val FROM u WHERE u.tid = t.id) s ON true "
                        + "ORDER BY t.id NULLS LAST, s.val"));
        assertEquals(List.of(values(1L, 11L), values(2L, 20L)), rows("SELECT t.id, s.x FROM t JOIN LATERAL "
                + "(SELECT val x FROM u WHERE u.tid = t.id) s ON s.x > 10 ORDER BY t.id, s.x"));
    }

    @Test
    void testAnAggregateGivesEveryOuterRowItsValueCOUNT0ForNone() {
        assertEquals(List.of(values(1L, 2L), values(2L, 1L), values(3L, 0L), values(null, 0L)), rows("SELECT t.id, "
                + "s.c FROM t, LATERAL (SELECT COUNT(*) c FROM u WHERE u.tid = t.id) s ORDER BY t.id NULLS LAST"));
        assertEquals(List.of(values(1L, 41L), values(2L, 42L), values(3L, 43L), values(null, null)), rows("SELECT "
                + "t.id, s.m FROM t, LATERAL (SELECT MAX(val) + t.id m FROM u WHERE u.tid <> t.id) s ORDER BY t.id "
                + "NULLS LAST"));
    }

    @Test
    void testGROUPBYInsideGroupedPerOuterRow() {
        assertEquals(List.of(values(1L, 2L, 1L), values(1L, 4L, 1L), values(2L, 4L, 1L), values(3L, 4L, 1L)),
                rows("SELECT t.id, s.k, s.n FROM t, LATERAL (SELECT tid k, COUNT(*) n FROM u WHERE u.tid > t.id "
                        + "GROUP BY tid) s ORDER BY t.id, s.k"));
    }

    @Test
    void testORDERBYAndLIMITPerOuterRow() {
        assertEquals(List.of(values(1L, 11L), values(2L, 20L)), rows("SELECT t.id, s.val FROM t, LATERAL (SELECT val "
                + "FROM u WHERE u.tid = t.id ORDER BY val DESC LIMIT 1) s ORDER BY t.id"));
        assertEquals(List.of(values(1L, 10L), values(1L, 11L), values(2L, 20L), values(2L, 40L), values(3L, 40L)),
                rows("SELECT t.id, s.val FROM t, LATERAL (SELECT val FROM u WHERE u.tid >= t.id ORDER BY val LIMIT 2) "
                        + "s ORDER BY t.id, s.val"));
    }

    @Test
    void testBareNamesBindInnermostFirstTheStarListsNoKey() {
        final var result = ok(engine.execute("SELECT * FROM t, LATERAL (SELECT val FROM u WHERE tid = id) s "
                + "ORDER BY id, val"));
        assertEquals(List.of("id", "name", "val"), result.schema().names());
        final var out = new ArrayList<List<Object>>();
        result.rows().forEach(each -> out.add(new ArrayList<>(each.values())));
        assertEquals(List.of(values(1L, "a", 10L), values(1L, "a", 11L), values(2L, "b", 20L)), out);
    }

    @Test
    void testALATERALReadsTheOneBeforeIt() {
        assertEquals(List.of(values(1L, 2L, 20L), values(2L, 3L, 30L), values(3L, 4L, 40L), values(null, null, null)),
                rows("SELECT a.id, b.z, c.w FROM t a, LATERAL (SELECT a.id + 1 z) b, LATERAL (SELECT b.z * 10 w) c "
                        + "ORDER BY a.id NULLS LAST"));
    }

    @Test
    void testALongLATERALChainIsRefusedBeforeItIsPlannedOut() {
        assertEquals(List.of(values(4L)), rows(chain(8)));
        failsWith(engine.execute(chain(12)), Kind.LIMIT, "LATERAL");
    }

    @Test
    void testAnUncorrelatedLATERALIsAPlainJoin() {
        assertEquals(List.of(values(16L)), rows("SELECT COUNT(*) FROM t, LATERAL (SELECT val FROM u) s"));
    }

    @Test
    void testACorrelatedSetOperationInsideIsRejectedByName() {
        failsWith(engine.execute("SELECT * FROM t, LATERAL (SELECT t.id x UNION ALL SELECT 1) s"), Kind.UNSUPPORTED,
                "LATERAL");
    }

    /**
     * The forms LATERAL takes and refuses, over the table t.
     */
    @Nested
    class Forms {

        private SQLEngine forms;

        @BeforeEach
        void setup() {
            forms = ok(SQLEngine.open(EngineOptions.defaults()));
            ok(forms.register("t", ok(Table.rows("t", List.of(row("id", 1L, "dept", "Eng", "name", "b"),
                    row("id", 2L, "dept", "Eng", "name", "a"), row("id", 3L, "dept", "HR", "name", "c"),
                    row("id", 4L, "dept", null, "name", "d"), row("id", 10L, "dept", "HR", "name", "e"))))));
        }

        @AfterEach
        void teardown() {
            forms.close();
        }

        private List<List<Object>> query(final String sql) {
            final var out = new ArrayList<List<Object>>();
            for (final var each : ok(forms.execute(sql)).rows()) {
                out.add(new ArrayList<>(each.values()));
            }
            return out;
        }

        @Test
        void testTheRefusedFormsSayWhy() {
            for (final var run : List.of(
                    List.of("SELECT t.id, s.x FROM t RIGHT JOIN LATERAL (SELECT t.id x) s ON true",
                            "A LATERAL subquery is joined by an inner or a LEFT join, not RIGHT"),
                    List.of("SELECT t.id, s.x FROM t JOIN LATERAL (SELECT t.id x) s USING (x)",
                            "A LATERAL subquery is joined with ON, by an inner or a LEFT join"),
                    List.of("SELECT t.id, s.x FROM t SEMI JOIN LATERAL (SELECT t.id x) s ON true",
                            "A LATERAL subquery is joined with ON, by an inner or a LEFT join"),
                    List.of("SELECT t.id, s.x FROM t, LATERAL (SELECT t.id x LIMIT 10%) s",
                            "A LATERAL subquery that reads the columns before it cannot have a LIMIT percentage"),
                    List.of("SELECT t.id, s.c FROM t, LATERAL (SELECT COUNT(*) c FROM t t2 WHERE t2.id < t.id "
                            + "HAVING COUNT(*) > 1) s",
                            "A LATERAL subquery that reads the columns before it cannot "
                                    + "have HAVING without GROUP BY"),
                    List.of("SELECT t.id, s.c FROM t, LATERAL (SELECT COUNT(*) c FROM t t2 WHERE t2.id < t.id "
                            + "LIMIT 1) s",
                            "A LATERAL subquery that reads the columns before it cannot have LIMIT "
                                    + "over an aggregate without GROUP BY"))) {
                assertEquals(run.getLast(), failsWith(forms.execute(run.getFirst()), Kind.UNSUPPORTED).message());
            }
        }

        @Test
        void testAColumnListAWHEREJoinBeforeItAStarAndSubqueriesInside() {
            assertEquals(List.of(values(1L, 0L), values(2L, 1L), values(3L, 2L), values(4L, 3L), values(10L, 4L)),
                    query("SELECT t.id, s.n FROM t, LATERAL (SELECT COUNT(*) FROM t t2 WHERE t2.id < t.id) s(n) "
                            + "ORDER BY t.id"));
            assertEquals(List.of(values(1L, 1L), values(2L, 2L), values(3L, 3L), values(4L, 4L), values(10L, 10L)),
                    query("SELECT a.id, b.id FROM t a, t b, LATERAL (SELECT a.id + b.id s) c WHERE a.id = b.id "
                            + "ORDER BY a.id"));
            assertEquals(List.of(values(3L, "HR", "c", 30L), values(4L, null, "d", 40L), values(10L, "HR", "e", 100L)),
                    query("SELECT * FROM t JOIN LATERAL (SELECT t.id * 10 AS z) s ON s.z > 20 ORDER BY t.id"));
            assertEquals(List.of(values(2L, 1L), values(3L, 1L), values(3L, 2L), values(4L, 1L), values(4L, 2L),
                    values(10L, 1L), values(10L, 2L)),
                    query("SELECT t.id, s.k FROM t, LATERAL (SELECT k FROM "
                            + "(VALUES (1), (2)) v(k) WHERE k < t.id) s ORDER BY t.id, s.k"));
            assertEquals(List.of(values(1L), values(2L), values(3L)), query("SELECT t.id FROM t, LATERAL (SELECT 1 x "
                    + "WHERE EXISTS (SELECT 1 FROM t t3 WHERE t3.id = t.id + 1)) s ORDER BY t.id"));
        }

        @Test
        void testADerivedTableInsideALATERALReadsTheLeftSide() {
            // DuckDB 1.5.5's answer.
            assertEquals(List.of(values(1L, 2L), values(2L, 3L), values(3L, 4L), values(4L, 5L), values(10L, 11L)),
                    query("SELECT t.id, s.z FROM t, LATERAL (SELECT z FROM (SELECT t.id + 1 z) q) s ORDER BY t.id"));
        }

        @Test
        void testALIMITOrOFFSETCountsPerOuterRow() {
            // Each answer DuckDB 1.5.5's: ORDER BY a select alias, an expression it does not select, an
            // OFFSET alone, a LEFT join, the star, a grouped and a DISTINCT body, and the counts as LIMIT reads them.
            assertEquals(List.of(values(2L, 1L), values(3L, 2L), values(4L, 3L), values(10L, 4L)), query("SELECT t.id, "
                    + "s.n FROM t, LATERAL (SELECT id n FROM t t2 WHERE t2.id < t.id ORDER BY id DESC LIMIT 1) s "
                    + "ORDER BY t.id"));
            assertEquals(List.of(values(3L, 1L), values(4L, 1L), values(4L, 2L), values(10L, 2L), values(10L, 3L)),
                    query("SELECT t.id, s.n FROM t, LATERAL (SELECT id n FROM t t2 WHERE t2.id < t.id ORDER BY n DESC "
                            + "LIMIT 2 OFFSET 1) s ORDER BY t.id, s.n"));
            assertEquals(List.of(values(3L, "b"), values(4L, "a"), values(4L, "b"), values(10L, "a"), values(10L, "b"),
                    values(10L, "c")),
                    query("SELECT t.id, s.n FROM t, LATERAL (SELECT name n FROM t t2 WHERE t2.id "
                            + "<= t.id ORDER BY t2.id * -1 OFFSET 2) s ORDER BY t.id, s.n"));
            assertEquals(List.of(values(1L, null), values(2L, 1L), values(3L, 1L), values(4L, 1L), values(10L, 1L)),
                    query("SELECT t.id, s.n FROM t LEFT JOIN LATERAL (SELECT id n FROM t t2 WHERE t2.id < t.id ORDER "
                            + "BY id LIMIT 1) s ON true ORDER BY t.id"));
            final var star = ok(forms.execute("SELECT * FROM t, LATERAL (SELECT id n FROM t t2 WHERE t2.id < t.id "
                    + "ORDER BY id DESC LIMIT 1) s ORDER BY t.id"));
            assertEquals(List.of("id", "dept", "name", "n"), star.schema().names());
            assertEquals(4, star.size());
            assertEquals(List.of(values(1L, "Eng", 1L), values(2L, "Eng", 2L), values(3L, "Eng", 2L),
                    values(4L, "Eng", 2L), values(10L, "Eng", 2L)),
                    query("SELECT t.id, s.d, s.c FROM t, LATERAL "
                            + "(SELECT dept d, COUNT(*) c FROM t t2 WHERE t2.id <= t.id GROUP BY dept ORDER BY c DESC, d "
                            + "LIMIT 1) s ORDER BY t.id"));
            assertEquals(List.of(values(1L, "Eng"), values(2L, "Eng"), values(3L, "Eng"), values(3L, "HR"),
                    values(4L, "Eng"), values(4L, null), values(10L, "Eng"), values(10L, null)),
                    query("SELECT t.id, "
                            + "s.d FROM t, LATERAL (SELECT DISTINCT dept d FROM t t2 WHERE t2.id <= t.id ORDER BY d NULLS "
                            + "FIRST LIMIT 2) s ORDER BY t.id, s.d"));
            final var within = "SELECT t.id, s.n FROM t, LATERAL (SELECT id n FROM t t2 WHERE t2.id < t.id ORDER BY id "
                    + "LIMIT %s) s ORDER BY t.id, s.n";
            assertEquals(List.of(), query(within.formatted("0")));
            assertEquals(10, query(within.formatted("NULL")).size());
            assertEquals(List.of(values(2L, 1L), values(3L, 1L), values(3L, 2L), values(4L, 1L), values(4L, 2L),
                    values(10L, 1L), values(10L, 2L)), query(within.formatted("1.5")));
            assertEquals(List.of(values(2L, 1L), values(3L, 1L), values(4L, 1L), values(10L, 1L)),
                    query(within.formatted("(SELECT 1)")));
            assertEquals("LIMIT must not be negative, got -1", failsWith(forms.execute(within.formatted("-1")),
                    Kind.INVALID).message());
            assertEquals("LIMIT takes a constant number", failsWith(forms.execute(within.formatted("t.id")),
                    Kind.INVALID).message());
            assertEquals("LIMIT takes a number, not x", failsWith(forms.execute(within.formatted("'x'")),
                    Kind.INVALID).message());
        }
    }
}

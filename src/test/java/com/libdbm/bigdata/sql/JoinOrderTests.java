package com.libdbm.bigdata.sql;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Table;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static com.libdbm.bigdata.sql.Results.ok;

/**
 * A comma list joins a relation connected to what is already joined before one that would make a cross product; a
 * CTE's filter reaches its scan, and a comma join against a derived table hash-joins.
 */
class JoinOrderTests {

    private static final String QUERY = "SELECT COUNT(*) AS n FROM p, s, l WHERE s.sk = l.ls AND p.pk = l.lp";

    private SQLEngine engine;

    // A row with its columns in the order written.
    private static Map<String, Object> row(final String first, final Object one, final String second,
                                           final Object two) {
        final var out = new LinkedHashMap<String, Object>();
        out.put(first, one);
        out.put(second, two);
        return out;
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        final var p = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 200; i++) {
            p.add(row("pk", (long) i, "pn", "n" + i));
        }
        final var s = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 100; i++) {
            s.add(Map.of("sk", (long) i));
        }
        final var l = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 1000; i++) {
            l.add(row("lp", (long) (i % 200), "ls", (long) (i % 100)));
        }
        ok(engine.register("p", ok(Table.rows("p", p))));
        ok(engine.register("s", ok(Table.rows("s", s))));
        ok(engine.register("l", ok(Table.rows("l", l))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private List<String> physical(final String sql) {
        return ok(engine.execute("EXPLAIN " + sql)).rows().stream().filter(row -> "physical".equals(row.get("plan")))
                .map(row -> ((String) row.get("step")).strip()).toList();
    }

    @Test
    void testNoCrossProductWhileAConnectedRelationRemains() {
        final var joins = physical(QUERY).stream().filter(step -> step.startsWith("HashJoin")).toList();
        assertEquals(2, joins.size(), joins.toString());
        assertTrue(joins.stream().allMatch(join -> join.contains(" on ")), joins.toString());
    }

    @Test
    void testTheAnswerIsUnchanged() {
        assertEquals(1000L, ok(engine.execute(QUERY)).rows().getFirst().get("n"));
    }

    @Test
    void testAStarKeepsTheWrittenColumnOrder() {
        final var table = ok(engine.execute("SELECT * FROM p, s, l WHERE s.sk = l.ls AND p.pk = l.lp "
                + "AND l.lp = 3 AND l.ls = 3"));
        assertEquals(List.of("pk", "pn", "sk", "lp", "ls"), table.schema().fields().stream().map(Field::name).toList());
    }

    @Test
    void testACTEFilterReachesItsScan() {
        final var steps = ok(engine.execute("EXPLAIN WITH q AS (SELECT pk, pn FROM p) SELECT pn FROM q "
                + "WHERE pk = 3")).rows().stream().filter(row -> "logical".equals(row.get("plan")))
                .map(row -> ((String) row.get("step")).strip()).toList();
        assertTrue(steps.stream().anyMatch(step -> step.startsWith("TableScan p filter pk = 3")), steps.toString());
        assertEquals(List.of(Map.of("pn", "n3")),
                ok(engine.execute("WITH q AS (SELECT pk, pn FROM p) SELECT pn FROM q WHERE pk = 3")).rows());
    }

    @Test
    void testACommaJoinWithADerivedTableHashJoins() {
        final var sql = "SELECT COUNT(*) AS n FROM (SELECT pk FROM p) x, p u WHERE x.pk = u.pk";
        final var joins = physical(sql).stream().filter(step -> step.startsWith("HashJoin")).toList();
        assertEquals(1, joins.size(), joins.toString());
        assertTrue(joins.getFirst().contains("inner") && joins.getFirst().contains(" on "), joins.toString());
        assertEquals(200L, ok(engine.execute(sql)).rows().getFirst().get("n"));
    }
}

package org.libdbm.bigdata.sql;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.libdbm.bigdata.core.Table;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * A conjunct every OR branch has is taken out of the OR, so a comma list joins on it.
 */
class ORFactorTests {

    private static final String QUERY = "SELECT COUNT(*) AS n FROM l, p WHERE (pk = lp AND b = 'B1' AND q < 10) "
            + "OR (pk = lp AND b = 'B2' AND q >= 20) OR (lp = pk AND b = 'B3')";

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
        final var l = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 2000; i++) {
            l.add(row("lp", (long) (i % 100), "q", (long) (i % 30)));
        }
        final var p = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 100; i++) {
            p.add(row("pk", (long) i, "b", "B" + i % 4));
        }
        ok(engine.register("l", ok(Table.rows("l", l))));
        ok(engine.register("p", ok(Table.rows("p", p))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private Object count(final String sql) {
        return ok(engine.execute(sql)).rows().getFirst().get("n");
    }

    @Test
    void testAKeyEveryBranchSharesJoinsTheCommaList() {
        final var join = ok(engine.execute("EXPLAIN " + QUERY)).rows().stream()
                .filter(row -> "physical".equals(row.get("plan"))).map(row -> ((String) row.get("step")).strip())
                .filter(step -> step.startsWith("HashJoin")).findFirst().orElseThrow();
        assertTrue(join.contains("inner"), join);
        assertTrue(join.contains(" on "), join);
    }

    @Test
    void testTheAnswerIsUnchanged() {
        // B1 rows: 25 parts x 20 lines, a third with q < 10; B2 likewise with q >= 20; B3 all 20 lines of 25 parts.
        assertEquals(count("SELECT COUNT(*) AS n FROM l JOIN p ON p.pk = l.lp "
                + "WHERE (b = 'B1' AND q < 10) OR (b = 'B2' AND q >= 20) OR b = 'B3'"), count(QUERY));
    }

    @Test
    void testAConjunctOnlySomeBranchesHaveStaysInTheOR() {
        assertEquals(count("SELECT COUNT(*) AS n FROM l CROSS JOIN p WHERE (pk = lp AND b = 'B1') OR q = 1"),
                count("SELECT COUNT(*) AS n FROM l, p WHERE (pk = lp AND b = 'B1') OR q = 1"));
    }
}

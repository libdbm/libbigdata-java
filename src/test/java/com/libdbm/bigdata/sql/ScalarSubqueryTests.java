package com.libdbm.bigdata.sql;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import com.libdbm.bigdata.core.Table;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static com.libdbm.bigdata.sql.Results.ok;

/**
 * An uncorrelated scalar subquery or EXISTS runs once and is a constant of the plan, as EXPLAIN shows. The other
 * scalar subquery tests are in {@link SubqueryTests}.
 */
class ScalarSubqueryTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0L; i < 5; i++) {
            rows.add(Map.of("id", i));
        }
        ok(engine.register("t", ok(Table.rows("t", rows))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    @Test
    void testThePlanHoldsTheValueNotTheSubquery() {
        final List<String> steps = ok(engine.execute("EXPLAIN SELECT id FROM t WHERE id > (SELECT AVG(id) FROM t)"))
                .rows().stream().filter(row -> row.get("plan").equals("physical")).map(row -> (String) row.get("step"))
                .toList();
        assertEquals(1, steps.stream().filter(step -> step.contains("TableScan")).count());
        assertTrue(String.join("\n", steps).contains("2.0"));
    }
}

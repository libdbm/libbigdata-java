package com.libdbm.bigdata.sql.internal.planner;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.internal.Catalog;
import com.libdbm.bigdata.sql.internal.logical.LogicalPlan;
import com.libdbm.bigdata.sql.parser.SQLParser;
import com.libdbm.bigdata.sql.parser.Statement;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The planner's constants: each uncorrelated scalar subquery and EXISTS runs once before the statement is planned,
 * and the plan reads its value as a literal, joining none; a correlated one is still joined.
 */
class ConstantsTests {

    private Catalog catalog;

    /**
     * Whether {@code plan} holds a join or a mark join.
     */
    private static boolean joined(final LogicalPlan plan) {
        return plan instanceof LogicalPlan.Join || plan instanceof LogicalPlan.Mark
                || plan.children().stream().anyMatch(ConstantsTests::joined);
    }

    @BeforeEach
    void setup() {
        catalog = new Catalog();
        catalog.register("t", ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64, List.of(1L, 2L, 3L),
                false)), ok(IntegerColumn.of("v", DataType.INT64, List.of(10L, 20L, 30L), false))),
                new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("v", DataType.INT64, false))))));
    }

    /**
     * The logical plan of {@code sql}, its uncorrelated subqueries run first when {@code run}.
     */
    private LogicalPlan plan(final String sql, final boolean run) {
        final var select = (Statement.Select) ok(new SQLParser().parse(sql));
        final var query = new Statement.Query(List.of(), select);
        final var constants = run ? ok(Constants.run(catalog, Map.of(), EngineOptions.defaults(), List.of(query)))
                : Constants.NONE;
        return ok(new LogicalPlanBuilder(catalog, Map.of(), constants).plan(query));
    }

    @Test
    void testAnUncorrelatedScalarSubqueryAndEXISTSAreConstants() {
        final var sql = "SELECT id, (SELECT MAX(v) FROM t) AS m FROM t WHERE EXISTS (SELECT 1 FROM t WHERE v > 20) "
                + "OR id = 1";
        assertFalse(joined(plan(sql, true)));
        // Not run, each is joined as a subquery that is no constant is joined.
        assertTrue(joined(plan(sql, false)));
    }

    @Test
    void testACorrelatedScalarSubqueryIsJoined() {
        final var sql = "SELECT id, (SELECT MAX(s.v) FROM t AS s WHERE s.id = t.id) AS m FROM t";
        final var plan = plan(sql, true);
        assertTrue(joined(plan));
        assertEquals("m", plan.schema().fields().getLast().name());
    }
}

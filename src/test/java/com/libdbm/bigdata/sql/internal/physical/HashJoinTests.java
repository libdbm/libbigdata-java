package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.internal.BinaryOperator;
import com.libdbm.bigdata.sql.internal.Catalog;
import com.libdbm.bigdata.sql.internal.logical.LogicalExpression;
import com.libdbm.bigdata.sql.internal.logical.LogicalPlan;
import com.libdbm.bigdata.sql.internal.planner.QueryPlanner;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The semi and anti joins of {@link PhysicalHashJoin}, which SQL reaches only through IN and EXISTS subqueries:
 * hand-built logical joins, lowered and run. Each expectation is the answer of the subquery that
 * plans to the same join ({@code t.id IN (SELECT id FROM u)} is SEMI, {@code NOT EXISTS (... u.id = t.id)} ANTI and
 * {@code NOT IN} the null-aware ANTI).
 */
class HashJoinTests {

    private Catalog catalog;
    private QueryPlanner planner;

    private static Map<String, Object> row(final Object... pairs) {
        final var row = new LinkedHashMap<String, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            row.put((String) pairs[i], pairs[i + 1]);
        }
        return row;
    }

    private static LogicalExpression column(final String table, final String name) {
        return new LogicalExpression.Column(name, table, DataType.INT64, true);
    }

    private static LogicalExpression equal(final String left, final String right) {
        return new LogicalExpression.Binary(column(left, "id"), BinaryOperator.EQUAL, column(right, "id"));
    }

    @BeforeEach
    void setup() {
        catalog = new Catalog();
        catalog.register("t", ok(Table.rows("t", List.of(row("id", 1L, "a", 10L), row("id", 2L, "a", 20L),
                row("id", 3L, "a", null)))));
        catalog.register("u", ok(Table.rows("u", List.of(row("id", 2L, "b", 200L), row("id", 3L, "b", 300L),
                row("id", 4L, "b", 400L), row("id", null, "b", 500L)))));
        catalog.register("v", ok(Table.rows("v", List.of(row("id", 3L), row("id", 4L)))));
        catalog.register("e", ok(Table.of("e", List.of(ok(IntegerColumn.of("id", DataType.INT64, List.of(), false))),
                new Schema(List.of(Field.of("id", DataType.INT64, false))))));
        planner = new QueryPlanner(catalog, EngineOptions.defaults());
    }

    private LogicalPlan.Scan scan(final String name) {
        return new LogicalPlan.Scan(name, name, catalog.table(name).orElseThrow().schema());
    }

    private List<Object> ids(final String right, final LogicalPlan.Join.Type type, final LogicalExpression on) {
        final var plan = ok(planner.lower(new LogicalPlan.Join(scan("t"), scan(right), type, on, null, null)));
        assertEquals(List.of("id", "a"), plan.schema().names());
        return SortTests.values(plan, "id");
    }

    @Test
    void testASemiJoinKeepsTheLeftRowsWithAMatch() {
        assertEquals(List.of(2L, 3L), ids("u", LogicalPlan.Join.Type.SEMI, equal("t", "u")));
        // With a residual, a row is kept only through a pair the residual holds for.
        final var residual = new LogicalExpression.Binary(equal("t", "u"), BinaryOperator.AND,
                new LogicalExpression.Binary(column("u", "b"), BinaryOperator.GREATER,
                        new LogicalExpression.Literal(250L, DataType.INT64)));
        assertEquals(List.of(3L), ids("u", LogicalPlan.Join.Type.SEMI, residual));
        assertEquals(List.of(1L, 2L), ids("u", LogicalPlan.Join.Type.ANTI, residual));
    }

    @Test
    void testAnAntiJoinKeepsTheLeftRowsWithNoMatchANullKeyIncluded() {
        assertEquals(List.of(1L), ids("u", LogicalPlan.Join.Type.ANTI, equal("t", "u")));
        final var plan = ok(planner.lower(new LogicalPlan.Join(scan("u"), scan("v"), LogicalPlan.Join.Type.ANTI,
                equal("u", "v"), null, null)));
        // NOT EXISTS: u's NULL id matches nothing, so no matching row exists.
        assertEquals(Arrays.asList(2L, null), SortTests.values(plan, "id"));
    }

    @Test
    void testANullAwareAntiJoinFollowsNOTIN() {
        // A NULL in the subquery makes NOT IN UNKNOWN for every row.
        assertEquals(List.of(), ids("u", LogicalPlan.Join.Type.ANTI_NULL_AWARE, equal("t", "u")));
        assertEquals(List.of(1L, 2L), ids("v", LogicalPlan.Join.Type.ANTI_NULL_AWARE, equal("t", "v")));
        // NOT IN of an empty subquery is TRUE for every row.
        assertEquals(List.of(1L, 2L, 3L), ids("e", LogicalPlan.Join.Type.ANTI_NULL_AWARE, equal("t", "e")));
        // A NULL probe key is UNKNOWN, so not kept.
        final var plan = ok(planner.lower(new LogicalPlan.Join(scan("u"), scan("v"),
                LogicalPlan.Join.Type.ANTI_NULL_AWARE, equal("u", "v"), null, null)));
        assertEquals(List.of(2L), SortTests.values(plan, "id"));
    }

    @Test
    void testTheUnsupportedSemiJoinsKeepTheirMessages() {
        failsWith(planner.lower(new LogicalPlan.Join(scan("t"), scan("u"), LogicalPlan.Join.Type.SEMI, null, null,
                null)), Kind.UNSUPPORTED, "An unconditional semi join is not supported");
        failsWith(planner.lower(new LogicalPlan.Join(scan("t"), scan("u"), LogicalPlan.Join.Type.ANTI_NULL_AWARE,
                null, null, null)), Kind.UNSUPPORTED, "An unconditional antiNullAware join is not supported");
        final var residual = new LogicalExpression.Binary(equal("t", "u"), BinaryOperator.AND,
                new LogicalExpression.Binary(column("t", "a"), BinaryOperator.LESS, column("u", "b")));
        failsWith(planner.lower(new LogicalPlan.Join(scan("t"), scan("u"), LogicalPlan.Join.Type.ANTI_NULL_AWARE,
                residual, null, null)), Kind.UNSUPPORTED,
                "NOT IN with a condition beyond its equality is not supported");
    }
}

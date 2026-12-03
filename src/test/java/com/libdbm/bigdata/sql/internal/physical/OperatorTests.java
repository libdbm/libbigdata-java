package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.sql.internal.BinaryOperator;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;
import com.libdbm.bigdata.sql.internal.expression.Builtin;
import com.libdbm.bigdata.sql.internal.expression.Functions;
import com.libdbm.bigdata.sql.internal.expression.PhysicalAggregateExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalBinaryExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalCaseExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalCastExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalColumnExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalFunctionExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalLiteralExpression;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/**
 * The aggregate and the projection over hand-built plans: grouping and global aggregates, CASE, CAST and functions,
 * over the people table ({@link SortTests#people}), and typed columns that survive a filter and a projection.
 */
class OperatorTests {

    private static PhysicalColumnExpression column(final String name, final DataType type) {
        return new PhysicalColumnExpression(name, type, null);
    }

    private static PhysicalAggregateExpression aggregate(final String function, final PhysicalExpression argument,
            final Builtin.Signature signature) {
        return new PhysicalAggregateExpression(function, argument, false, null, signature);
    }

    /**
     * Every batch of {@code plan}, as the values of each column, and the column of the first batch.
     */
    private static Map<String, List<Object>> run(final PhysicalPlan plan, final Map<String, Column> firsts) {
        final var out = new HashMap<String, List<Object>>();
        for (final var name : plan.schema().names()) {
            final var columns = new ArrayList<Column>();
            out.put(name, SortTests.values(plan, name, columns));
            firsts.put(name, columns.getFirst());
        }
        return out;
    }

    private static Map<String, List<Object>> run(final PhysicalPlan plan) {
        return run(plan, new HashMap<>());
    }

    private static List<Object> project(final PhysicalExpression expression, final String alias) {
        return run(new PhysicalProjection(new PhysicalTableScan("people", SortTests.people(), null),
                List.of(expression), List.of(alias))).get(alias);
    }

    private static PhysicalExpression function(final String name, final List<PhysicalExpression> arguments) {
        return new PhysicalFunctionExpression(name, Functions.find(name).orElseThrow(), arguments,
                Builtin.Signature.of(DataType.STRING));
    }

    // vectorized Aggregate

    @Test
    void testTypedNumericGroupingGroupKeyStaysNumericColumn() {
        final var plan = new PhysicalAggregate(new PhysicalTableScan("people", SortTests.people(), null),
                List.of(column("grp", DataType.INT64)), List.of(aggregate("COUNT", null,
                        Builtin.Signature.of(DataType.INT64)),
                        aggregate("SUM", column("age", DataType.INT64),
                                new Builtin.Signature(DataType.DECIMAL, 38, 0))),
                List.of("c", "s"), EngineOptions.defaults());
        final var firsts = new HashMap<String, Column>();
        final var rows = run(plan, firsts);
        assertEquals(2, rows.get("grp").size());
        assertInstanceOf(IntegerColumn.class, firsts.get("grp"));
        final var groups = new HashMap<Object, List<Object>>();
        for (var i = 0; i < rows.get("grp").size(); i++) {
            groups.put(rows.get("grp").get(i), List.of(rows.get("c").get(i), rows.get("s").get(i)));
        }
        // An integer SUM is a lossless decimal, a BigInteger.
        assertEquals(List.of(2L, BigInteger.valueOf(50)), groups.get(1L));
        assertEquals(List.of(3L, BigInteger.valueOf(150)), groups.get(2L));
    }

    @Test
    void testGlobalAggregatesNoGroupBy() {
        final var age = column("age", DataType.INT64);
        final var plan = new PhysicalAggregate(new PhysicalTableScan("people", SortTests.people(), null), List.of(),
                List.of(aggregate("COUNT", null, Builtin.Signature.of(DataType.INT64)), aggregate("AVG", age,
                        Builtin.Signature.of(DataType.FLOAT64)),
                        aggregate("MIN", age, Builtin.Signature.of(DataType.INT64)),
                        aggregate("MAX", age, Builtin.Signature.of(DataType.INT64))),
                List.of("c", "a", "mn", "mx"),
                EngineOptions.defaults());
        final var rows = run(plan);
        assertEquals(List.of(5L), rows.get("c"));
        assertEquals(List.of(40.0), rows.get("a"));
        assertEquals(List.of(20L), rows.get("mn"));
        assertEquals(List.of(60L), rows.get("mx"));
    }

    // expression completion (CASE / CAST / functions)

    @Test
    void testCASEWHEN() {
        final var expression = new PhysicalCaseExpression(List.of(new PhysicalCaseExpression.When(
                new PhysicalBinaryExpression(column("age", DataType.INT64), BinaryOperator.GREATEREQUAL,
                        new PhysicalLiteralExpression(40L, DataType.INT64), DataType.BOOLEAN),
                new PhysicalLiteralExpression("old", DataType.STRING))),
                new PhysicalLiteralExpression("young", DataType.STRING), DataType.STRING);
        assertEquals(List.of("young", "young", "old", "old", "old"), project(expression, "cat"));
    }

    @Test
    void testUPPERAndCOALESCEHandleNulls() {
        final var dept = column("dept", DataType.STRING);
        assertEquals(Arrays.asList("X", "X", "Y", null, "Y"), project(function("UPPER", List.of(dept)), "u"));
        assertEquals(List.of("x", "x", "y", "none", "y"), project(function("COALESCE", List.of(dept,
                new PhysicalLiteralExpression("none", DataType.STRING))), "co"));
    }

    @Test
    void testCASTIntToDouble() {
        assertEquals(List.of(20.0, 30.0, 40.0, 50.0, 60.0), project(new PhysicalCastExpression(column("age",
                DataType.INT64), DataType.FLOAT64, null, null, false), "d"));
    }

    // typed columns survive filter -> project (end to end)

    @Test
    void testSELECTIdFROMTWHEREId2KeepsNumericColumn() {
        final var table = ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64, List.of(1L, 2L, 3L, 4L,
                5L), false)), ok(FloatColumn.of("v", DataType.FLOAT64, List.of(1.0, 2.0, 3.0, 4.0, 5.0), false))),
                new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("v", DataType.FLOAT64, false)))));
        try (var engine = ok(SQLEngine.open(EngineOptions.defaults()))) {
            ok(engine.register("t", table));
            final var result = ok(engine.execute("SELECT id, v FROM t WHERE id > 2"));
            assertEquals(3, result.size());
            // Numeric typing must survive the filter and the projection.
            assertInstanceOf(IntegerColumn.class, result.column("id").value().orElseThrow());
            assertEquals(List.of(3L, 4L, 5L), result.column("id").value().orElseThrow().values());
            assertEquals(List.of(3.0, 4.0, 5.0), result.column("v").value().orElseThrow().values());
        }
    }
}

package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;
import com.libdbm.bigdata.sql.internal.expression.PhysicalColumnExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalLiteralExpression;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/**
 * The in-memory sort: typed columns kept, ties kept in their order, and a single sort key ascending
 * and descending.
 */
class SortTests {

    private static final Table NUMBERS = numbers();

    static Table people() {
        return ok(Table.of("people", List.of(
                ok(IntegerColumn.of("grp", DataType.INT64, List.of(1L, 1L, 2L, 2L, 2L), false)),
                ok(IntegerColumn.of("age", DataType.INT64, List.of(20L, 30L, 40L, 50L, 60L), false)),
                ok(StringColumn.of("dept", Arrays.asList("x", "x", "y", null, "y")))),
                new Schema(List.of(Field.of("grp", DataType.INT64, false), Field.of("age", DataType.INT64, false),
                        Field.of("dept", DataType.STRING)))));
    }

    /**
     * Every batch of {@code plan}, as the values of its column {@code name}, and the column type each had.
     */
    static List<Object> values(final PhysicalPlan plan, final String name, final List<Column> columns) {
        final var out = new ArrayList<Object>();
        try (var operator = plan.execute()) {
            while (true) {
                final var next = ok(operator.next());
                if (next.isEmpty()) {
                    return out;
                }
                final var column = ok(next.get().column(name, null)).orElseThrow();
                columns.add(column);
                out.addAll(column.values());
            }
        }
    }

    static List<Object> values(final PhysicalPlan plan, final String name) {
        return values(plan, name, new ArrayList<>());
    }

    // vectorized Sort

    private static PhysicalSort.Key key(final String name, final DataType type, final boolean ascending) {
        return new PhysicalSort.Key(new PhysicalColumnExpression(name, type, null), ascending, false);
    }

    private static Table numbers() {
        final var doubles = List.of(Double.NaN, -0.0, 0.0, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, 1.5,
                -1.5, 0.0, Double.NaN, 2.0);
        final var ids = new ArrayList<Long>();
        final var xs = new ArrayList<Double>();
        final var ks = new ArrayList<Long>();
        for (var i = 0; i < 400; i++) {
            ids.add((long) i);
            xs.add(doubles.get((i * 7) % 10));
            ks.add((long) ((i * 13) % 17 - 8));
        }
        return ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64, ids, false)),
                ok(FloatColumn.of("x", DataType.FLOAT64, xs, false)), ok(IntegerColumn.of("k", DataType.INT64, ks,
                        false))),
                new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("x",
                        DataType.FLOAT64, false), Field.of("k", DataType.INT64, false)))));
    }

    // a single numeric sort key: the order of one NULL-free numeric key is the general order, which a second
    // (constant) key forces.

    private static List<Object> sorted(final String name, final boolean ascending, final boolean general) {
        final var type = NUMBERS.schema().field(name).orElseThrow().type();
        final var keys = new ArrayList<PhysicalSort.Key>();
        keys.add(key(name, type, ascending));
        if (general) {
            keys.add(new PhysicalSort.Key(new PhysicalLiteralExpression(0L, DataType.INT64), true, false));
        }
        return values(new PhysicalSort(new PhysicalTableScan("t", NUMBERS, null, null, 64), keys,
                EngineOptions.defaults()), "id");
    }

    @Test
    void testDescendingByAgeTypedColumnPreserved() {
        final var sort = new PhysicalSort(new PhysicalTableScan("people", people(), null),
                List.of(key("age", DataType.INT64, false)), EngineOptions.defaults());
        final var columns = new ArrayList<Column>();
        assertEquals(List.of(60L, 50L, 40L, 30L, 20L), values(sort, "age", columns));
        assertInstanceOf(IntegerColumn.class, columns.getFirst());
    }

    @Test
    void testStableTiesKeepOriginalOrder() {
        // Sorted by grp alone: within grp 1 the input order of age (20, 30) is kept.
        final var sort = new PhysicalSort(new PhysicalTableScan("people", people(), null),
                List.of(key("grp", DataType.INT64, true)), EngineOptions.defaults());
        assertEquals(List.of(20L, 30L, 40L, 50L, 60L), values(sort, "age"));
    }

    @Test
    void testXAscending() {
        assertEquals(sorted("x", true, true), sorted("x", true, false));
    }

    @Test
    void testXDescending() {
        assertEquals(sorted("x", false, true), sorted("x", false, false));
    }

    @Test
    void testKAscending() {
        assertEquals(sorted("k", true, true), sorted("k", true, false));
    }

    @Test
    void testKDescending() {
        assertEquals(sorted("k", false, true), sorted("k", false, false));
    }
}

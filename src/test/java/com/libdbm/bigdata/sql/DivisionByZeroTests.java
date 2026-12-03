package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Division and modulo by zero are INVALID {@code division by zero}, as in standard SQL (SQLSTATE 22012), over the
 * correctness table {@code t}.
 */
class DivisionByZeroTests {

    private SQLEngine engine;

    /**
     * The correctness table {@code t}: id, name, age, salary and dept, one row all NULL but its id.
     */
    private static Table t() {
        final var fields = List.of(Field.of("id", DataType.INT32), Field.of("name", DataType.STRING),
                Field.of("age", DataType.INT32), Field.of("salary", DataType.FLOAT64),
                Field.of("dept", DataType.STRING));
        final var rows = List.of(Arrays.asList(1L, "Alice", 30L, 70000.0, "Eng"),
                Arrays.asList(2L, "Bob", 9L, 80000.0, "Eng"), Arrays.asList(3L, "Carol", 100L, 600.5, "Sales"),
                Arrays.<Object>asList(4L, null, null, null, null), Arrays.asList(10L, "Eve", 29L, 65000.0, "HR"));
        final var maps = new ArrayList<Map<String, Object>>();
        for (final var row : rows) {
            final var map = new HashMap<String, Object>();
            for (var i = 0; i < fields.size(); i++) {
                map.put(fields.get(i).name(), row.get(i));
            }
            maps.add(map);
        }
        return ok(Table.rows("t", maps, new Schema(fields)));
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", t()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    /**
     * The rows of {@code sql}, each as its values in column order.
     */
    private List<List<Object>> values(final String sql) {
        final var result = ok(engine.execute(sql));
        final var names = result.schema().names();
        return result.rows().stream().map(row -> names.stream().map(row::get).toList()).toList();
    }

    @Test
    void testEveryNumericTypeRaises() {
        for (final var sql : List.of("SELECT 7 / 0", "SELECT 7 % 0", "SELECT 7.5 / 0", "SELECT 7.5 % 0",
                "SELECT CAST(7 AS DOUBLE) / 0", "SELECT CAST(7 AS DOUBLE) % 0.0", "SELECT MOD(7, 0)",
                "SELECT 1 / (id - 4) FROM t", "SELECT salary / (age - age) FROM t")) {
            failsWith(engine.execute(sql), Kind.INVALID, "division by zero");
        }
    }

    /**
     * MOD by zero, and a float division by negative zero or of NaN by zero, raise; MOD takes the per-row path.
     */
    @Test
    void testMODAndAFloatNegativeZeroRaise() {
        for (final var sql : List.of("SELECT MOD(7.5, 0)", "SELECT MOD(CAST(7 AS DOUBLE), 0)",
                "SELECT MOD(CAST(7 AS DOUBLE), -0.0)", "SELECT CAST(7 AS DOUBLE) / CAST('-0.0' AS DOUBLE)",
                "SELECT CAST('NaN' AS DOUBLE) / 0")) {
            failsWith(engine.execute(sql), Kind.INVALID, "division by zero");
        }
    }

    @Test
    void testANULLOperandGivesNULL() {
        assertEquals(List.of(Arrays.asList(null, null, null)), values("SELECT 7 / NULL, NULL % 0, 7 % NULL"));
    }

    @Test
    void testMODABIsAPercentBValuesTypesAndErrors() {
        for (final var pair : List.of(List.of("7", "3"), List.of("-7", "3"), List.of("7", "-3"), List.of("7.5", "2"),
                List.of("-7.5", "2.25"), List.of("CAST(7.25 AS DECIMAL(5,2))", "2"),
                List.of("CAST(7.5 AS DOUBLE)", "2"), List.of("7", "NULL"), List.of("NULL", "2"),
                List.of("-9223372036854775808", "-1"), List.of("id", "3"), List.of("salary", "7"),
                List.of("age", "CAST(NULL AS INTEGER)"))) {
            final var a = pair.getFirst();
            final var b = pair.get(1);
            final var function = ok(engine.execute("SELECT MOD(" + a + ", " + b + ") AS v FROM t ORDER BY id"));
            final var operator = ok(engine.execute("SELECT " + a + " % " + b + " AS v FROM t ORDER BY id"));
            final var reason = "MOD(" + a + ", " + b + ")";
            assertEquals(operator.rows(), function.rows(), reason);
            final var left = function.schema().fields().getFirst();
            final var right = operator.schema().fields().getFirst();
            assertEquals(right.type(), left.type(), reason);
            assertEquals(right.scale(), left.scale(), reason);
        }
        for (final var sql : List.of("SELECT MOD(7.5, 0)", "SELECT MOD(CAST(7 AS DOUBLE), 0.0)",
                "SELECT MOD(id, age - age) FROM t")) {
            failsWith(engine.execute(sql), Kind.INVALID, "division by zero");
        }
        // A string operand fails as `'a' % 2` does.
        failsWith(engine.execute("SELECT MOD('a', 2)"), Kind.INVALID, "Cannot apply %");
    }

    @Test
    void testOnlyRowsThatAreEvaluatedRaise() {
        assertEquals(List.of(List.of(-10.0 / 3), List.of(-5.0), List.of(-10.0), List.of(10.0 / 6)),
                values("SELECT 10 / (id - 4) FROM t WHERE id <> 4 ORDER BY id"));
        assertEquals(List.of(List.of(0L), List.of(0L), List.of(0L), List.of(0L), List.of(0L)),
                values("SELECT CASE WHEN id = 4 THEN 0 ELSE 12 % (id - 4) END FROM t ORDER BY id"));
    }
}

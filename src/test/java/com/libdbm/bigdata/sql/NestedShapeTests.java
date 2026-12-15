package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * An expression over a nested column keeps the column's shape (its list element, struct members or map key and
 * value), so its type is the column's: through CASE, COALESCE, NULLIF, a set operation, a derived table, MIN and MAX, a grouping key
 * and a window.
 */
class NestedShapeTests {

    private static final Field LIST = Field.nested("l", DataType.LIST, List.of(Field.of("element", DataType.INT64)));

    private static final Field STRUCT = Field.nested("s", DataType.STRUCT, List.of(Field.of("a", DataType.INT64),
            Field.of("b", DataType.STRING)));

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        final var row = new HashMap<String, Object>();
        row.put("l", List.of(1L, 2L));
        row.put("s", Map.of("a", 1L, "b", "x"));
        ok(engine.register("t", ok(Table.rows("t", List.of(row), new Schema(List.of(LIST, STRUCT))))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private Field field(final String sql) {
        return ok(engine.execute(sql)).schema().fields().getFirst();
    }

    private Object value(final String sql) {
        return ok(engine.execute(sql)).rows().getFirst().values().iterator().next();
    }

    private void shaped(final String expression, final Field expected) {
        final var field = field("SELECT " + expression + " AS v FROM t");
        assertEquals(expected.type(), field.type(), expression);
        assertEquals(expected.children(), field.children(), expression);
    }

    @Test
    void testCASEKeepsTheShape() {
        shaped("CASE WHEN true THEN l END", LIST);
        shaped("CASE WHEN true THEN s ELSE s END", STRUCT);
    }

    @Test
    void testCOALESCEAndNULLIFKeepTheShape() {
        shaped("COALESCE(l, l)", LIST);
        shaped("COALESCE(s, NULL)", STRUCT);
        shaped("NULLIF(s, s)", STRUCT);
    }

    @Test
    void testMINAndMAXKeepTheShape() {
        shaped("MIN(s)", STRUCT);
        shaped("MAX(l)", LIST);
    }

    @Test
    void testAGroupingKeyAndAWindowKeepTheShape() {
        assertEquals(STRUCT.children(), field("SELECT s FROM t GROUP BY s").children());
        shaped("MAX(l) OVER ()", LIST);
    }

    @Test
    void testASetOperationKeepsTheShape() {
        final var field = field("SELECT s FROM t UNION ALL SELECT s FROM t");
        assertEquals(STRUCT.children(), field.children());
        assertEquals(STRUCT.children(), field("SELECT s FROM t INTERSECT SELECT s FROM t").children());
    }

    @Test
    void testADerivedTableKeepsTheShape() {
        assertEquals(STRUCT.children(), field("SELECT v FROM (SELECT CASE WHEN true THEN s END AS v FROM t)")
                .children());
    }

    @Test
    void testTYPEOFFollowsTheShape() {
        assertEquals("BIGINT[]", value("SELECT TYPEOF(CASE WHEN true THEN l END) FROM t"));
        assertEquals("BIGINT[]", value("SELECT TYPEOF(COALESCE(l, l)) FROM t"));
    }
}

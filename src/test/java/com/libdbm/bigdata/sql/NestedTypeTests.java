package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * LIST, STRUCT and MAP types by name: CAST, TRY_CAST, {@code ::} and CREATE TABLE take {@code T[]}, {@code LIST(T)},
 * {@code STRUCT(name T, ...)} and {@code MAP(K, V)}, nested, and TYPEOF writes them as DuckDB 1.5.5 does. Ported
 * from Dart's {@code nested_types_test.dart}; its table of nested columns, which needs literals and text casts, is
 * in {@link NestedValueTests}.
 */
class NestedTypeTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).build()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private Object value(final String sql) {
        return ok(engine.execute(sql)).rows().getFirst().values().iterator().next();
    }

    @Test
    void testEachFormParsesToItsShapeNested() {
        final var field = ok(engine.execute(
                "SELECT CAST(NULL AS STRUCT(a DECIMAL(4,1)[], b MAP(VARCHAR, LIST(DATE)))[]) AS v")).schema().fields()
                .getFirst();
        assertEquals(DataType.LIST, field.type());
        final var element = field.children().getFirst();
        assertEquals("element", element.name());
        assertEquals(DataType.STRUCT, element.type());
        final var a = element.children().getFirst();
        final var b = element.children().get(1);
        assertEquals("a", a.name());
        assertEquals(DataType.LIST, a.type());
        assertEquals(4, a.children().getFirst().precision());
        assertEquals(1, a.children().getFirst().scale());
        assertEquals("b", b.name());
        assertEquals(DataType.MAP, b.type());
        final var key = b.children().getFirst().children().getFirst();
        final var value = b.children().getFirst().children().get(1);
        assertEquals("key", key.name());
        assertEquals(DataType.STRING, key.type());
        assertFalse(key.nullable());
        assertEquals("value", value.name());
        assertEquals(DataType.DATE, value.children().getFirst().type());
    }

    @Test
    void testTYPEOFWritesEachFormAsDuckDB() {
        assertEquals("STRUCT(a DECIMAL(4,1)[], b MAP(VARCHAR, DATE[]))[]",
                value("SELECT TYPEOF(CAST(NULL AS STRUCT(a DECIMAL(4,1)[], b MAP(VARCHAR, LIST(DATE)))[]))"));
        assertEquals("INTEGER[][]", value("SELECT TYPEOF(NULL::LIST(INTEGER[]))"));
        assertEquals("MAP(BIGINT, VARCHAR)", value("SELECT TYPEOF(TRY_CAST(NULL AS MAP(BIGINT, VARCHAR)))"));
        assertEquals("STRUCT(\"a b\" INTEGER, \"x\"\"y\" VARCHAR)",
                value("SELECT TYPEOF(CAST(NULL AS STRUCT(\"a b\" INTEGER, \"x\"\"y\" VARCHAR)))"));
    }

    @Test
    void testADuplicateMemberIsAnError() {
        failsWith(engine.execute("CREATE TABLE p (s STRUCT(a INTEGER, A VARCHAR))"), Kind.INVALID,
                "Duplicate struct entry name \"A\"");
        failsWith(engine.execute("SELECT CAST(NULL AS STRUCT(a INTEGER, a INTEGER))"), Kind.INVALID,
                "Duplicate struct entry name \"a\"");
    }

    @Test
    void testATableOfNestedColumnsHoldsRowsOfItsTypes() {
        ok(engine.execute("CREATE TABLE p (k INTEGER, l BIGINT[], s STRUCT(a BIGINT, b VARCHAR), m MAP(VARCHAR, "
                + "BIGINT))"));
        final var row = new HashMap<String, Object>();
        row.put("k", 1);
        row.put("l", List.of(1L, 2L));
        row.put("s", Map.of("a", 1L, "b", "x"));
        row.put("m", Map.of("d", 2L));
        ok(engine.register("src", ok(Table.rows("src", List.of(row), ok(engine.execute("SELECT * FROM p"))
                .schema()))));
        ok(engine.execute("INSERT INTO p SELECT * FROM src"));
        final var rows = ok(engine.execute("SELECT l, s, m, TYPEOF(k) AS tk, TYPEOF(l) AS tl, TYPEOF(s) AS ts, "
                + "TYPEOF(m) AS tm FROM p")).rows();
        assertEquals(1, rows.size());
        final var first = rows.getFirst();
        assertEquals(List.of(1L, 2L), first.get("l"));
        assertEquals(Map.of("a", 1L, "b", "x"), first.get("s"));
        assertEquals(Map.of("d", 2L), first.get("m"));
        assertEquals(List.of("INTEGER", "BIGINT[]", "STRUCT(a BIGINT, b VARCHAR)", "MAP(VARCHAR, BIGINT)"),
                List.of(first.get("tk"), first.get("tl"), first.get("ts"), first.get("tm")));
    }

    @Test
    void testACastOfANestedValueToItsOwnTypeIsTheValue() {
        final var row = new HashMap<String, Object>();
        row.put("l", List.of(1L, 2L));
        ok(engine.register("t", ok(Table.rows("t", List.of(row), new Schema(List.of(Field.nested("l", DataType.LIST,
                List.of(Field.of("element", DataType.INT64)))))))));
        assertEquals(List.of(1L, 2L), value("SELECT CAST(l AS BIGINT[]) FROM t"));
        assertEquals(List.of(1L, 2L), value("SELECT l::LIST(BIGINT) FROM t"));
        assertEquals("BIGINT[]", value("SELECT TYPEOF(l::BIGINT[]) FROM t"));
    }
}

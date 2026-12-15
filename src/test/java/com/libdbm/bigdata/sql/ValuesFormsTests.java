package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.CTETests.row;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * VALUES in parentheses in FROM and joins, and as a statement, with its rows' types unified, as in DuckDB.
 */
class ValuesFormsTests {

    private SQLEngine engine;

    private static String type(final Field field) {
        return field.name() + ":" + field.type().label()
                + (field.precision() == null ? "" : "(" + field.precision() + "," + field.scale() + ")");
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", ok(Table.rows("t", List.of(row("id", 1L), row("id", 2L), row("id", 3L))))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private List<Map<String, Object>> rows(final String sql) {
        return ok(engine.execute(sql)).rows();
    }

    /**
     * Each field's name and type, as {@code name:type} or {@code name:decimal(p,s)}.
     */
    private List<String> types(final String sql) {
        return ok(engine.execute(sql)).schema().fields().stream().map(ValuesFormsTests::type).toList();
    }

    @Test
    void testVALUESVABInFROMAndInAJoin() {
        assertEquals(List.of(row("a", 1L, "b", "a"), row("a", 2L, "b", null)),
                rows("SELECT a, b FROM (VALUES (1, 'a'), (2, NULL)) v(a, b) ORDER BY a"));
        assertEquals(List.of(row("id", 1L, "label", "one"), row("id", 3L, "label", "three")),
                rows("SELECT t.id, v.label FROM t JOIN (VALUES (1, 'one'), (3, 'three')) v(k, label) "
                        + "ON v.k = t.id ORDER BY t.id"));
        final var single = rows("SELECT * FROM (VALUES (1 + 1, UPPER('a'))) v(a, b)");
        assertEquals(1, single.size());
        assertEquals(List.of(2L, "A"), new ArrayList<>(single.getFirst().values()));
        // The output types.
        assertEquals(List.of("a:int32", "b:string"), types("SELECT a, b FROM (VALUES (1, 'a'), (2, NULL)) v(a, b)"));
        assertEquals(List.of("id:int64", "label:string"), types("SELECT t.id, v.label FROM t JOIN (VALUES (1, "
                + "'one'), (3, 'three')) v(k, label) ON v.k = t.id"));
    }

    @Test
    void testAVALUESStatement() {
        final var result = ok(engine.execute("VALUES (1, 'a'), (2, 'b')"));
        assertEquals(2, result.rows().size());
        assertEquals(List.of(1L, "a"), new ArrayList<>(result.rows().getFirst().values()));
        // The output names and types.
        assertEquals(List.of("column1:int32", "column2:string"), types("VALUES (1, 'a'), (2, 'b')"));
    }

    @Test
    void testEachColumnTakesItsRowsCommonType() {
        final var result = ok(engine.execute("SELECT x FROM (VALUES (1), (2.5), (NULL)) v(x) ORDER BY x"));
        assertEquals(DataType.DECIMAL, result.schema().fields().getFirst().type());
        assertEquals(Arrays.asList("1.0", "2.5", null),
                result.rows().stream().map(each -> each.get("x") == null ? null : each.get("x").toString()).toList());
        // The precision and scale; a NULL takes no part in them.
        assertEquals(List.of("x:decimal(11,1)"), types("SELECT x FROM (VALUES (1), (2.5), (NULL)) v(x)"));
        // INVALID, as for a set operation.
        failsWith(engine.execute("SELECT * FROM (VALUES (1), ('a')) v(x)"), Kind.INVALID, "no common type");
    }

    @Test
    void testVALUESFormsAnswer() {
        // The forms around these.
        assertEquals(List.of("column1:int32", "column2:string"), types("SELECT * FROM (VALUES (1, 'a'))"));
        assertEquals(List.of("column1:int32", "column2:string"), types("SELECT v.* FROM (VALUES (1, 'a')) v"));
        assertEquals(List.of(row("column1", 3L)), rows("WITH c AS (SELECT 1 AS a) VALUES (3)"));
        assertEquals(List.of("column1:int32"), types("VALUES (1, 'a'), (2, 'b');").subList(0, 1));
        assertEquals(List.of("a:int16"), types("SELECT * FROM (VALUES (CAST(1 AS TINYINT)), (CAST(300 AS "
                + "SMALLINT))) v(a)"));
        assertEquals(List.of("a:decimal(12,2)"), types("SELECT * FROM (VALUES (1.5), (2.25), (100)) v(a)"));
        assertEquals(List.of("a:null", "b:int32"), types("SELECT * FROM (VALUES (NULL, 1), (NULL, NULL)) v(a, b)"));
        assertEquals(List.of(row("a", 1L, "b", 1L)),
                rows("SELECT * FROM (VALUES (1)) v(a) JOIN (VALUES (1)) w(b) ON a = b"));
        failsWith(engine.execute("SELECT * FROM (VALUES (1, 'a')) AS v(x)"), Kind.INVALID,
                "VALUES has 2 column(s) but 1 column alias(es) were given");
        failsWith(engine.execute("SELECT * FROM (VALUES (1), (1, 2)) v"), Kind.INVALID,
                "VALUES rows have different column counts (2 vs 1)");
        // A VALUES statement takes no ORDER BY or set operation.
        failsWith(engine.execute("VALUES (1), (2) ORDER BY 1"), Kind.INVALID,
                "SQL Parse Error at line 1, column 17: end of input expected");
        failsWith(engine.execute("VALUES (1) UNION VALUES (2)"), Kind.INVALID,
                "SQL Parse Error at line 1, column 12: end of input expected");
    }

    @Test
    void testVALUESRowsAreHeldToTheCapsOfTheOperatorsTheyReach() {
        // VALUES itself has no cap; its rows are held to the caps of the operators they reach.
        try (var capped = ok(SQLEngine.open(EngineOptions.builder().maxOutputRows(1L).build()))) {
            failsWith(capped.execute("SELECT * FROM (VALUES (1),(2)) a(x), (VALUES (1),(2)) b(y)"), Kind.LIMIT,
                    "CROSS JOIN exceeds maxOutputRows=1");
            assertEquals(2, ok(capped.execute("VALUES (1), (2)")).rows().size());
        }
        // Spilling off: with it on, a held result spills and no materialization cap applies.
        try (var capped = ok(SQLEngine.open(EngineOptions.builder().threshold(0).maxMaterializedRows(1L).build()))) {
            failsWith(capped.execute("WITH c AS (SELECT * FROM (VALUES (1), (2)) v(a)) SELECT * FROM c x JOIN c y "
                    + "ON x.a = y.a"), Kind.LIMIT, "The result of c, read more than once, exceeds maxRows=1");
        }
    }
}

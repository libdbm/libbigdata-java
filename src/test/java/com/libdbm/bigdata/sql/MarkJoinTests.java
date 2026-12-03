package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * IN, NOT IN and EXISTS over a subquery anywhere an expression can be, three-valued as in DuckDB, through a mark
 * join.
 */
class MarkJoinTests {

    private SQLEngine engine;

    /**
     * A table of nullable INT64 columns {@code names}, one row per entry of {@code rows}.
     */
    private static Table table(final String name, final List<String> names, final List<List<Long>> rows) {
        final var columns = new ArrayList<Column>(names.size());
        final var fields = new ArrayList<Field>(names.size());
        for (var j = 0; j < names.size(); j++) {
            final var index = j;
            columns.add(ok(IntegerColumn.of(names.get(j), DataType.INT64, rows.stream().map(row -> row.get(index))
                    .toList(), true)));
            fields.add(Field.of(names.get(j), DataType.INT64, true));
        }
        return ok(Table.of(name, columns, new Schema(fields)));
    }

    private static List<Long> row(final Long... values) {
        return Arrays.asList(values);
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", table("t", List.of("id", "x"), List.of(row(1L, 1L), row(2L, 2L), row(3L, null),
                row(4L, 4L), row(5L, 5L)))));
        ok(engine.register("s", table("s", List.of("v"), List.of(row(1L), row((Long) null), row(4L)))));
        ok(engine.register("e", table("e", List.of("v"), List.of())));
        // Per k: 1 holds {1}, 2 holds {NULL, 3}, 3 holds nothing.
        ok(engine.register("u", table("u", List.of("k", "v"), List.of(row(1L, 1L), row(2L, null), row(2L, 3L)))));
        ok(engine.register("w", table("w", List.of("id", "k", "x"), List.of(row(1L, 1L, 1L), row(2L, 1L, 2L),
                row(3L, 2L, 3L), row(4L, 2L, 9L), row(5L, 3L, 7L), row(6L, null, 1L)))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    /**
     * The mark {@code expression} gives each row of {@code from}, in id order.
     */
    private List<Object> marks(final String expression, final String from) {
        return ok(engine.execute("SELECT id, " + expression + " AS m FROM " + from + " ORDER BY id")).column("m")
                .value().orElseThrow().values();
    }

    private List<Object> marks(final String expression) {
        return marks(expression, "t");
    }

    private List<Object> ids(final String sql) {
        return ok(engine.execute(sql)).column("id").value().orElseThrow().values();
    }

    @Test
    void testINIsNULLWithNoMatchAndANULLOnEitherSide() {
        assertEquals(Arrays.asList(true, null, null, true, null), marks("x IN (SELECT v FROM s)"));
        assertEquals(Arrays.asList(false, null, null, false, null), marks("x NOT IN (SELECT v FROM s)"));
        assertEquals(Arrays.asList(true, false, null, true, false),
                marks("x IN (SELECT v FROM s WHERE v IS NOT NULL)"));
    }

    @Test
    void testOverNoRowsINIsFALSEAndNOTINTRUEANULLValueToo() {
        assertEquals(Collections.nCopies(5, false), marks("x IN (SELECT v FROM e)"));
        assertEquals(Collections.nCopies(5, true), marks("x NOT IN (SELECT v FROM e)"));
    }

    @Test
    void testACorrelatedINAndNOTINDecideNULLPerRow() {
        assertEquals(Arrays.asList(true, false, true, null, false, false),
                marks("x IN (SELECT v FROM u WHERE u.k = w.k)", "w"));
        assertEquals(Arrays.asList(false, true, false, null, true, true),
                marks("x NOT IN (SELECT v FROM u WHERE u.k = w.k)", "w"));
    }

    @Test
    void testANYSOMEAndALL() {
        final var set = "(SELECT v FROM s WHERE v IS NOT NULL)";
        assertEquals(Arrays.asList(false, true, null, true, true), marks("x > ANY " + set));
        assertEquals(Arrays.asList(false, true, null, true, true), marks("x > SOME " + set));
        assertEquals(Arrays.asList(false, false, null, false, true), marks("x > ALL " + set));
        assertEquals(Arrays.asList(true, null, null, true, null), marks("x = ANY (SELECT v FROM s)"));
        assertEquals(Arrays.asList(false, null, null, false, null), marks("x <> ALL (SELECT v FROM s)"));
        // ALL over no rows is TRUE, ANY FALSE, whatever the value.
        assertEquals(Collections.nCopies(5, true), marks("x < ALL (SELECT v FROM e)"));
        assertEquals(Collections.nCopies(5, false), marks("x < ANY (SELECT v FROM e)"));
        assertEquals(Arrays.asList(true, true, null, null, true, true),
                marks("x >= ALL (SELECT v FROM u WHERE u.k = w.k)", "w"));
    }

    @Test
    void testEXISTSInTheSELECTListUnderORAndNOTAndInCASE() {
        assertEquals(List.of(true, true, true, true, false, false),
                marks("EXISTS (SELECT 1 FROM u WHERE u.k = w.k)", "w"));
        assertEquals(List.of(1L, 3L, 5L), ids("SELECT id FROM w WHERE x = 7 OR EXISTS "
                + "(SELECT 1 FROM u WHERE u.k = w.k AND u.v >= w.x) ORDER BY id"));
        assertEquals(List.of(4L, 5L, 6L), ids("SELECT id FROM w WHERE NOT (EXISTS "
                + "(SELECT 1 FROM u WHERE u.k = w.k) AND x < 5) ORDER BY id"));
        assertEquals(List.of("in", "?", "?", "in", "?"), marks("CASE WHEN x IN (SELECT v FROM s) THEN 'in' "
                + "WHEN x NOT IN (SELECT v FROM s) THEN 'out' ELSE '?' END"));
    }

    @Test
    void testInHAVINGInAnAggregateAndWithAnExpressionProbe() {
        final var having = ok(engine.execute("SELECT k FROM w GROUP BY k HAVING MAX(x) IN (SELECT v FROM u) "
                + "ORDER BY k"));
        assertEquals(Collections.singletonList(null), having.column("k").value().orElseThrow().values());
        final var counted = ok(engine.execute("SELECT SUM(CASE WHEN x IN (SELECT v FROM s) THEN 1 ELSE 0 END) AS n "
                + "FROM t"));
        assertEquals("2", String.valueOf(counted.column("n").value().orElseThrow().values().getFirst()));
        assertEquals(Arrays.asList(true, false, null, true, false),
                marks("x + 0 IN (SELECT v FROM s WHERE v IS NOT NULL)"));
    }

    @Test
    void testSELECTDoesNotListAMark() {
        final var result = ok(engine.execute("SELECT * FROM t WHERE x IN (SELECT v FROM s) OR id = 2 ORDER BY id"));
        assertEquals(List.of("id", "x"), result.schema().names());
        assertEquals(List.of(1L, 2L, 4L), result.column("id").value().orElseThrow().values());
    }

    @Test
    void testAComparedSubqueryMustReturnOneColumn() {
        final var error = failsWith(engine.execute("SELECT x IN (SELECT v, v FROM s) FROM t"), Kind.INVALID);
        assertTrue(error.message().contains("one column"), error.message());
        final var quantified = failsWith(engine.execute("SELECT x > ANY (SELECT k, v FROM u) FROM t"), Kind.INVALID);
        assertTrue(quantified.message().contains("one column"), quantified.message());
    }
}

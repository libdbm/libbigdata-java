package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.internal.Catalog;
import com.libdbm.bigdata.sql.internal.logical.LogicalPlan;
import com.libdbm.bigdata.sql.internal.planner.QueryPlanner;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * LIMIT and OFFSET, alone, over a full sort and over a top-N, and their messages.
 */
class LimitTests {

    private SQLEngine engine;

    private static Map<String, Object> row(final Object... pairs) {
        final var row = new LinkedHashMap<String, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            row.put((String) pairs[i], pairs[i + 1]);
        }
        return row;
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", ok(Table.of("t", List.of(ok(StringColumn.of("k", List.of("a", "b", "a", "c"), false)),
                ok(IntegerColumn.of("v", DataType.INT64, List.of(3L, 1L, 4L, 2L), false))),
                new Schema(List.of(Field.of("k", DataType.STRING, false), Field.of("v", DataType.INT64, false)))))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private List<Object> column(final String sql, final String name) {
        return ok(engine.execute(sql)).column(name).value().orElseThrow().values();
    }

    @Test
    void testLIMITAndOFFSETOverTheInputOrder() {
        assertEquals(List.of(), column("SELECT v FROM t LIMIT 0", "v"));
        assertEquals(List.of(2L), column("SELECT v FROM t LIMIT 2 OFFSET 3", "v"));
        assertEquals(List.of(3L, 1L), column("SELECT v FROM t LIMIT 2", "v"));
        assertEquals(List.of(3L, 1L, 4L, 2L), column("SELECT v FROM t LIMIT 10", "v"));
    }

    @Test
    void testOFFSETWithoutLIMIT() {
        // OFFSET alone, as SQL:2008, DuckDB and PostgreSQL read it.
        assertEquals(List.of(2L), column("SELECT v FROM t OFFSET 3", "v"));
        assertEquals(List.of(3L, 4L), column("SELECT v FROM t ORDER BY v OFFSET 2", "v"));
        assertEquals(List.of(), column("SELECT v FROM t ORDER BY v OFFSET 9", "v"));
    }

    @Test
    void testOFFSETBeforeLIMIT() {
        // OFFSET before LIMIT, as DuckDB and PostgreSQL read it.
        assertEquals(List.of(1L, 4L), column("SELECT v FROM t OFFSET 1 LIMIT 2", "v"));
        assertEquals(List.of(2L, 3L), column("SELECT v FROM t ORDER BY v OFFSET 1 LIMIT 2", "v"));
        assertEquals(column("SELECT v FROM t ORDER BY v LIMIT 2 OFFSET 1", "v"),
                column("SELECT v FROM t ORDER BY v OFFSET 1 LIMIT 2", "v"));
    }

    @Test
    void testLIMITAndOFFSETTwiceIsInvalid() {
        failsWith(engine.execute("SELECT v FROM t OFFSET 1 LIMIT 2 OFFSET 3"), Kind.INVALID,
                "SQL Parse Error at line 1, column 34: end of input expected");
        failsWith(engine.execute("SELECT v FROM t LIMIT 2 OFFSET 1 LIMIT 3"), Kind.INVALID,
                "SQL Parse Error at line 1, column 34: end of input expected");
    }

    @Test
    void testLIMITAndOFFSETOverORDERBY() {
        assertEquals(List.of(3L, 2L), column("SELECT v FROM t ORDER BY -v LIMIT 2 OFFSET 1", "v"));
        assertEquals(List.of("b", "c"), column("SELECT k FROM t ORDER BY k LIMIT 10 OFFSET 2", "k"));
        assertEquals(List.of(), column("SELECT k FROM t ORDER BY v LIMIT 1 OFFSET 5", "k"));
        assertEquals(List.of(1L), column("SELECT v FROM t ORDER BY v LIMIT 1 OFFSET 0", "v"));
        assertEquals(List.of(4L), column("SELECT v FROM t WHERE v > 1 ORDER BY v DESC LIMIT 1", "v"));
        // Past the top-N's bound: a full sort under the limit.
        assertEquals(List.of("a", "a", "b", "c"), column("SELECT k FROM t ORDER BY k LIMIT 1000000", "k"));
        // Ties keep their input order, as in the full sort.
        assertEquals(List.of(row("k", "c", "v", 2L), row("k", "b", "v", 1L), row("k", "a", "v", 4L)),
                ok(engine.execute("SELECT k, v FROM t ORDER BY k DESC, v DESC LIMIT 3")).rows());
    }

    @Test
    void testLIMITOverDISTINCTAndAggregates() {
        assertEquals(List.of("a", "b"), column("SELECT DISTINCT k FROM t ORDER BY k LIMIT 2", "k"));
        assertEquals(List.of(), column("SELECT SUM(v) AS s FROM t ORDER BY s LIMIT 0", "s"));
        assertEquals(List.of("c", "b"), column("SELECT k FROM t GROUP BY k ORDER BY k DESC LIMIT 2", "k"));
        assertEquals(List.of(row("k", "a", "c", 2L), row("k", "c", "c", 1L)),
                ok(engine.execute("SELECT k, COUNT(*) AS c FROM t GROUP BY k ORDER BY c DESC, k DESC LIMIT 2")).rows());
    }

    @Test
    void testLIMITInADerivedTable() {
        assertEquals(List.of(row("k", "c", "v", 2L), row("k", "b", "v", 1L)),
                ok(engine.execute("SELECT * FROM (SELECT k, v FROM t ORDER BY v LIMIT 2) s ORDER BY k DESC")).rows());
    }

    @Test
    void testANegativeLIMITOrOFFSETIsInvalid() {
        // A hand-built plan's counts are read as a query's are, with the planner's message.
        final var catalog = new Catalog();
        catalog.register("t", ok(engine.execute("SELECT * FROM t")));
        final var planner = new QueryPlanner(catalog, EngineOptions.defaults());
        final var scan = new LogicalPlan.Scan("t", null, catalog.table("t").orElseThrow().schema());
        failsWith(Malformed.caught(() -> planner.lower(new LogicalPlan.Limit(scan, -1L, null))), Kind.INVALID,
                "LIMIT must not be negative, got -1");
        failsWith(Malformed.caught(() -> planner.lower(new LogicalPlan.Limit(scan, 1L, -2L))), Kind.INVALID,
                "OFFSET must not be negative, got -2");
    }
}

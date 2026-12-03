package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.dataframe.DataFrame;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.CTETests.row;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * A repeated output name is numbered ({@code k_1}) at the top level and in derived tables alike, and
 * {@code Table.row} keys by those names, and a DataFrame join numbers them too.
 */
class OutputNamesTests {

    private SQLEngine engine;
    private Table p;
    private Table d;

    @BeforeEach
    void setup() {
        p = ok(Table.rows("p", List.of(row("k", 1L, "a", 2L))));
        d = ok(Table.rows("d", List.of(row("k", 1L, "a", 3L, "p.a", 4L))));
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("p", p));
        ok(engine.register("d", d));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private Table run(final String sql) {
        return ok(engine.execute(sql));
    }

    @Test
    void testTheJoinedTablesGiveDuckDBsNumberedNames() {
        for (final var sql : List.of("SELECT * FROM p JOIN d ON p.k = d.k",
                "SELECT * FROM (SELECT * FROM p JOIN d ON p.k = d.k) q")) {
            final var table = run(sql);
            assertEquals(List.of("k", "a", "k_1", "a_1", "p.a"), table.schema().names(), sql);
            assertEquals(List.of(1L, 2L, 1L, 3L, 4L), new ArrayList<>(table.rows().getFirst().values()), sql);
        }
        assertEquals(List.of("a", "a_1"),
                run("SELECT * FROM (SELECT p.a, d.a FROM p JOIN d ON p.k = d.k) q").schema().names());
    }

    @Test
    void testALaterNameIsNumberedPastTheOnesBeforeIt() {
        assertEquals(List.of("x", "x_1", "x_1_1"),
                run("SELECT * FROM (SELECT 1 AS x, 2 AS x, 3 AS x_1) q").schema().names());
        assertEquals(List.of("x", "x_1", "x_2", "x_1_1"), Schema.numbered(List.of("x", "x", "x", "x_1")));
    }

    @Test
    void testTheDataFrameJoinAnswersOverTheJoinedTables() {
        final var joined = ok(DataFrame.of(p).join(DataFrame.of(d), "k").execute());
        assertEquals(joined.width(), new HashSet<>(joined.schema().names()).size());
        assertEquals(1, joined.size());
    }

    @Test
    void testRowKeysEveryColumnByItsNumberedName() {
        final var table = ok(Table.of("t", List.of(IntegerColumn.of("a", DataType.INT64, List.of(1L), true).value(),
                IntegerColumn.of("a", DataType.INT64, List.of(2L), true).value()),
                new Schema(List.of(
                        Field.of("a", DataType.INT64).withQualifier("x"),
                        Field.of("a", DataType.INT64).withQualifier("y")))));
        assertEquals(Map.of("a", 1L, "a_1", 2L), table.row(0));
        assertEquals(List.of(Map.of("a", 1L, "a_1", 2L)), table.rows());
    }

    @Test
    void testSplitByKeysNamesAMissingColumn() {
        // The Err names the column.
        failsWith(p.split(List.of("zz"), null), Kind.INVALID, "zz");
    }

    @Test
    void testFieldWithoutClearsWhatCopyWithKeeps() {
        // Each with... method given null clears its property.
        final var field = Field.of("d", DataType.DECIMAL).withQualifier("q").withDecimal(9, 2).withId(7);
        final var cleared = field.withQualifier(null).withDecimal(null, field.scale()).withId(null);
        assertNull(cleared.qualifier());
        assertNull(cleared.precision());
        assertNull(cleared.id());
        assertEquals(2, cleared.scale());
    }

    @Test
    void testTheTopLevelNumbersRepeatedNames() {
        // At the top level, `t.id` and `u.id` and two equal aliases are numbered.
        ok(engine.register("t", ok(Table.rows("t", List.of(row("id", 1L, "age", 30L), row("id", 3L, "age", 50L))))));
        ok(engine.register("u", ok(Table.rows("u", List.of(row("tid", 1L, "id", 100L), row("tid", 1L, "id", 101L),
                row("tid", 3L, "id", 102L))))));
        assertEquals(List.of(row("id", 3L, "id_1", 102L), row("id", 1L, "id_1", 101L), row("id", 1L, "id_1", 100L)),
                run("SELECT t.id, u.id FROM t JOIN u ON t.id = u.tid ORDER BY u.id DESC").rows());
        assertEquals(List.of("x", "x_1", "x_1_1"), run("SELECT 1 AS x, 2 AS x, 3 AS x_1").schema().names());
        assertEquals(List.of("id", "id_1"), run("SELECT id, ID FROM t").schema().names());
        assertEquals(List.of("id", "age", "tid", "id_1"),
                run("SELECT * FROM t JOIN u ON t.id = u.tid").schema().names());
        assertEquals(List.of("id", "id_1", "n"), run("SELECT t.id, u.id, COUNT(*) AS n FROM t JOIN u "
                + "ON t.id = u.tid GROUP BY t.id, u.id").schema().names());
        // A computed item's automatic name is still suffixed by its position.
        assertEquals(List.of("expr", "expr_2"), run("SELECT age + 1, age + 2 FROM t").schema().names());
    }
}

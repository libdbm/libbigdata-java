package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.sql.parser.Expression;
import com.libdbm.bigdata.sql.parser.SQLParser;
import com.libdbm.bigdata.sql.parser.Statement;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static com.libdbm.bigdata.sql.CTETests.row;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * {@code ROLLUP (...)} in GROUP BY and {@code COLUMNS(...)} in a SELECT list each parse to their own node, a grouping
 * and a columns item, and each is planned ({@link GroupingSetsTests} and {@link StarModifierTests}).
 */
class PendingFormsTests {

    private SQLEngine engine;

    private static Statement.Select select(final String sql) {
        return (Statement.Select) ok(new SQLParser().parse(sql));
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", ok(Table.rows("t", List.of(row("id", 1L, "dept", "Eng"), row("id", 2L, "dept",
                null))))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    @Test
    void testROLLUPParsesToTheKeyListsItStandsFor() {
        final var groups = select("SELECT a, b FROM t GROUP BY c, ROLLUP (a, b)").groups();
        final var a = new Expression.Column(null, "a", false);
        final var b = new Expression.Column(null, "b", false);
        assertEquals(List.of(new Expression.Column(null, "c", false),
                new Expression.Grouping(List.of(List.of(a, b), List.of(a), List.of()))), groups);
        // ROLLUP without its parentheses is a name.
        assertEquals(List.of(new Expression.Column(null, "rollup", false)),
                select("SELECT 1 FROM t GROUP BY rollup").groups());
    }

    @Test
    void testCOLUMNSParsesToAColumnsItem() {
        final var items = select("SELECT id, COLUMNS('na.*'), COLUMNS(*) FROM t").items();
        assertEquals(new Expression.Columns(null, "na.*", List.of(), List.of()), items.get(1).expression());
        assertEquals(new Expression.Columns(null, null, List.of(), List.of()), items.get(2).expression());
        // Another argument is a call, and a COLUMNS item takes no alias.
        assertEquals(new Expression.Call("COLUMNS", List.of(new Expression.Column(null, "id", false)), false, null),
                select("SELECT COLUMNS(id) FROM t").items().getFirst().expression());
        failsWith(new SQLParser().parse("SELECT COLUMNS('id') AS x FROM t"), Kind.INVALID,
                "SQL Parse Error at line 1, column 22: end of input expected");
    }

    /**
     * A COLUMNS item is planned and answers.
     */
    @Test
    void testCOLUMNSIsPlanned() {
        assertEquals(List.of(row("id", 1L), row("id", 2L)), ok(engine.execute("SELECT COLUMNS('id') FROM t")).rows());
        assertEquals(List.of(row("id", 1L, "dept", "Eng"), row("id", 2L, "dept", null)),
                ok(engine.execute("SELECT * FROM (SELECT COLUMNS(*) FROM t) s")).rows());
    }
}

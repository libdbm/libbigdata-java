package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.Arrays;
import java.util.List;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Lexical forms run through the engine: float literals, keyword whitespace, double-quoted identifiers and comments
 * in queries over a table, and a doubled-quote escape in a WHERE string. The parser's own tests of these forms are in
 * the {@code parser} package.
 */
class LexicalTests {

    private SQLEngine engine;

    private static Table ints(final String name, final String column, final Long... values) {
        return ok(Table.of(name, List.of(ok(IntegerColumn.of(column, DataType.INT64, Arrays.asList(values), false))),
                new Schema(List.of(Field.of(column, DataType.INT64, false)))));
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private Table query(final String sql) {
        return ok(engine.execute(sql));
    }

    private List<Object> values(final String sql, final String column) {
        return query(sql).column(column).value().orElseThrow().values();
    }

    // float literals

    private Object literal(final String expression) {
        ok(engine.register("t", ints("t", "n", 1L)));
        return query("SELECT " + expression + " AS n FROM t").rows().getFirst().get("n");
    }

    @Test
    void testLeadingDotTrailingDotAndExponentFormsParse() {
        // A point without an exponent is an exact DECIMAL, as in DuckDB; an exponent makes a double.
        assertEquals("0.5", literal(".5").toString());
        assertEquals(new Decimal(BigInteger.ONE, 0), literal("1."));
        assertEquals(1000.0, literal("1e3"));
        assertEquals(0.15, (Double) literal("1.5E-1"), 1e-12);
    }

    // the top-level doubled-quote test

    @Test
    void testParserHandlesADoubledQuoteEscapeInAWHEREString() {
        ok(engine.register("p", ok(Table.of("p", List.of(ok(ListColumn.of("s", DataType.STRING,
                List.of("it's", "plain", "o''nope"), false))), new Schema(List.of(Field.of("s", DataType.STRING)))))));
        // The 'it''s' literal is the value it's.
        assertEquals(List.of("it's"), values("SELECT s FROM p WHERE s = 'it''s'", "s"));
    }

    // keyword whitespace

    private void spaced() {
        ok(engine.register("t", ints("t", "a", 1L, 2L)));
        ok(engine.register("u", ints("u", "b", 2L, 3L)));
    }

    @Test
    void testATRUELiteralIsTrueEvenWhenFollowedByWhitespace() {
        spaced();
        assertEquals(List.of(true, true), values("SELECT true AS v FROM t", "v"));
        assertEquals(List.of(5L, 5L), values("SELECT CASE WHEN true THEN 5 END AS v FROM t", "v"));
        assertEquals(List.of(false, false), values("SELECT false AS v FROM t", "v"));
    }

    @Test
    void testLEFTOUTERJOINSurvivesDoubledNewlineWhitespace() {
        spaced();
        for (final var sql : List.of("SELECT a, b FROM t LEFT  OUTER JOIN u ON t.a = u.b",
                "SELECT a, b FROM t LEFT\nOUTER JOIN u ON t.a = u.b")) {
            final var table = query(sql);
            // The null-padded row shows the join stayed LEFT; INNER drops it.
            assertEquals(2, table.rows().size(), sql);
            assertTrue(table.rows().stream().anyMatch(row -> row.get("b") == null), sql);
        }
    }

    @Test
    void testUNIONALLSurvivesDoubledNewlineWhitespace() {
        spaced();
        for (final var sql : List.of("SELECT a FROM t UNION  ALL SELECT a FROM t",
                "SELECT a FROM t UNION\nALL SELECT a FROM t")) {
            assertEquals(4, query(sql).rows().size(), sql + " must not dedup as plain UNION");
        }
    }

    @Test
    void testCASTKeepsItsTargetTypeWhenFollowedByWhitespace() {
        spaced();
        final var table = query("SELECT CAST('12' AS INTEGER ) AS v FROM t");
        assertEquals(DataType.INT32, table.schema().fields().getFirst().type());
        assertEquals(List.of(12L, 12L), table.column("v").value().orElseThrow().values());
    }

    // double-quoted identifiers and comments

    private void quoted() {
        ok(engine.register("t", ok(Table.of("t", List.of(
                ok(IntegerColumn.of("id", DataType.INT64, List.of(1L, 2L), false)),
                ok(ListColumn.of("name", DataType.STRING, List.of("a", "b"), true)),
                ok(ListColumn.of("two words", DataType.STRING, List.of("x", "y"), true))),
                new Schema(List.of(Field.of("id", DataType.INT64), Field.of("name", DataType.STRING),
                        Field.of("two words", DataType.STRING)))))));
    }

    @Test
    void testNameIsAColumnNotAString() {
        quoted();
        assertEquals(List.of("a", "b"), values("SELECT \"name\" FROM t ORDER BY id", "name"));
    }

    @Test
    void testAQuotedIdentifierMayHoldASpace() {
        quoted();
        assertEquals(List.of("x", "y"), values("SELECT \"two words\" AS w FROM t", "w"));
    }

    @Test
    void testTextIsStillAString() {
        quoted();
        assertEquals(List.of("name", "name"), values("SELECT 'name' AS s FROM t", "s"));
    }

    @Test
    void testAnUnknownQuotedColumnSuggestsSingleQuotes() {
        quoted();
        failsWith(engine.execute("SELECT \"hello\" FROM t"), Kind.INVALID, "'hello'");
    }

    @Test
    void testACommentRunsToTheEndOfTheLine() {
        quoted();
        assertEquals(List.of(1L, 2L), values("SELECT id --1\nFROM t ORDER BY id", "id"));
    }

    @Test
    void testACommentIsWhitespace() {
        quoted();
        assertEquals(List.of(1L, 2L), values("SELECT /* a, b */ id FROM /* the table */ t ORDER BY id", "id"));
    }

    @Test
    void testCommentMarkersInsideStringsAreText() {
        quoted();
        final var row = query("SELECT '--not a comment' AS a, '/* nor this */' AS b FROM t").rows().getFirst();
        assertEquals("--not a comment", row.get("a"));
        assertEquals("/* nor this */", row.get("b"));
    }

    @Test
    void testADoubleQuotedNameInFROMIsAPath() {
        quoted();
        // FROM, JOIN and a MERGE source read "..." as a file path, departing from SQL-92's delimited identifier. A
        // backtick name is still the table. A name without a dot has no extension.
        failsWith(engine.execute("SELECT id FROM \"t\" ORDER BY id"), Kind.UNSUPPORTED,
                "Unsupported file extension: none");
        failsWith(engine.execute("SELECT id FROM t JOIN \"t\" ON TRUE"), Kind.UNSUPPORTED, "file extension: none");
        assertEquals("SQL Parse Error at line 1, column 18: end of input expected",
                failsWith(engine.execute("SELECT * FROM \"s\".\"t\""), Kind.INVALID).message());
        assertEquals(List.of(1L, 2L), values("SELECT id FROM `t` ORDER BY id", "id"));
    }
}

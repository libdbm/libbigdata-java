package com.libdbm.bigdata.sql;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;

import java.math.BigInteger;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;

/**
 * VALUES in FROM: its rows, decimals and column alias lists.
 */
class ValuesTests {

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
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private Table query(final String sql) {
        return ok(engine.execute(sql));
    }

    private List<Object> column(final String sql, final String name) {
        return query(sql).column(name).value().orElseThrow().values();
    }

    // Each row's value of name as text: a decimal at its scale.
    private List<String> text(final String sql, final String name) {
        return query(sql).rows().stream().map(row -> String.valueOf(row.get(name))).toList();
    }

    // VALUES

    @Test
    void testRowsDefaultToColumn1N() {
        final var result = query("SELECT * FROM VALUES (1), (2)");
        assertEquals(List.of("column1"), result.schema().names());
        assertEquals(List.of(1L, 2L), result.column("column1").value().orElseThrow().values());
    }

    @Test
    void testAColumnAliasListNamesTheColumns() {
        final var result = query("SELECT n, s FROM VALUES (1, 'a'), (2, 'b') AS t(n, s)");
        assertEquals(List.of("n", "s"), result.schema().names());
        assertEquals(List.of(row("n", 1L, "s", "a"), row("n", 2L, "s", "b")), result.rows());
    }

    @Test
    void testTheAliasQualifiesItsColumns() {
        assertEquals(List.of(1L, 2L), column("SELECT t.n FROM VALUES (1), (2) AS t(n)", "n"));
    }

    @Test
    void testAColumnIsTypedOverALLRowsNotJustTheFirst() {
        // 2.5 is a DECIMAL literal, as in DuckDB.
        final var sql = "SELECT n FROM VALUES (1), (2.5) AS t(n)";
        assertEquals(DataType.DECIMAL, query(sql).schema().field("n").orElseThrow().type());
        assertEquals(List.of("1.0", "2.5"), text(sql, "n"));
    }

    @Test
    void testANULLAnywhereInAColumnMakesItNullable() {
        for (final var sql : List.of("SELECT n FROM VALUES (1), (NULL) AS t(n)",
                "SELECT n FROM VALUES (NULL), (1) AS t(n)")) {
            final var result = query(sql);
            assertTrue(result.schema().field("n").orElseThrow().nullable(), sql);
            assertTrue(result.column("n").value().orElseThrow().values().contains(null), sql);
        }
    }

    @Test
    void testCellsMayBeConstantExpressions() {
        assertEquals(List.of(2L), column("SELECT n FROM VALUES (1 + 1) AS t(n)", "n"));
    }

    @Test
    void testVALUESComposesWithTheRestOfTheQuery() {
        assertEquals(List.of(2L, 3L), column("SELECT n FROM VALUES (1), (2), (3) AS t(n) WHERE n > 1", "n"));
        assertEquals(List.of(BigInteger.valueOf(6)), column("SELECT SUM(n) AS s FROM VALUES (1), (2), (3) AS t(n)",
                "s"));
    }

    @Test
    void testSELECTWithNoFROMWorks() {
        assertEquals(List.of(1L), column("SELECT 1 AS v", "v"));
        assertEquals(List.of(2L), column("SELECT 1 + 1 AS v", "v"));
        assertEquals(List.of("hi"), column("SELECT 'hi' AS v", "v"));
    }

    @Test
    void testRaggedRowsFailLoud() {
        failsWith(engine.execute("SELECT n FROM VALUES (1), (2, 3) AS t(n)"), Kind.INVALID);
    }

    @Test
    void testAnAliasListOfTheWrongArityFailsLoud() {
        failsWith(engine.execute("SELECT n FROM VALUES (1) AS t(n, extra)"), Kind.INVALID);
    }

    @Test
    void testACellReferencingAColumnFailsLoud() {
        // VALUES has no input rows, so a column reference cannot resolve.
        failsWith(engine.execute("SELECT n FROM VALUES (x) AS t(n)"), Kind.INVALID);
    }

    // Cells with no common type are INVALID while planning.
    @Test
    void testAValueItsColumnCannotHoldIsInvalid() {
        failsWith(engine.execute("SELECT * FROM VALUES ('a'), (1)"), Kind.INVALID,
                "VALUES column 1 has no common type (string vs int32); CAST one value to the other's type");
        failsWith(engine.execute("SELECT * FROM VALUES (true), (1)"), Kind.INVALID,
                "VALUES column 1 has no common type (boolean vs int32)");
    }

    /**
     * A DOUBLE cell beside a decimal makes a DOUBLE column, as in standard SQL.
     */
    @Test
    void testADOUBLECellBesideADecimalIsADOUBLEColumn() {
        final var result = query("SELECT * FROM VALUES (1.5e0), (2.25)");
        assertEquals(DataType.FLOAT64, result.schema().fields().getFirst().type());
        assertEquals(List.of(1.5, 2.25), result.column("column1").value().orElseThrow().values());
    }

    // VALUES decimals and column alias lists: t = (a 1, b 10), (a 2, b 20)

    private void table() {
        ok(engine.register("t", ok(Table.rows("t", List.of(row("a", 1L, "b", 10L), row("a", 2L, "b", 20L))))));
    }

    @Test
    void testAVALUESDecimalKeepsItsScale() {
        assertEquals(List.of("1.50"), text("SELECT * FROM VALUES (CAST(1.5 AS DECIMAL(5,2)))", "column1"));
        assertEquals(List.of("2.50"), text("SELECT column1 + 1 AS x FROM VALUES (CAST(1.5 AS DECIMAL(5,2)))", "x"));
    }

    @Test
    void testVALUESRowsAtDifferentScalesShareTheWidest() {
        assertEquals(List.of("1.50", "1.25"), text("SELECT * FROM VALUES (CAST(1.5 AS DECIMAL(5,1))), "
                + "(CAST(1.25 AS DECIMAL(5,2)))", "column1"));
    }

    @Test
    void testAVALUESDecimalMatchesAnINList() {
        assertEquals(List.of("true"),
                text("SELECT column1 IN (1, 2) AS hit FROM VALUES (CAST(1 AS DECIMAL(5,2)))", "hit"));
    }

    @Test
    void testADerivedTableRenamesItsColumns() {
        table();
        assertEquals(row("b", 1L, "a", 10L),
                query("SELECT * FROM (SELECT a, b FROM t) v(b, a) ORDER BY b").rows().getFirst());
    }

    @Test
    void testATableRenamesItsColumnsLeadingOnesOnly() {
        table();
        assertEquals(List.of("1", "2"), text("SELECT p FROM t x(p) ORDER BY p", "p"));
        assertEquals(List.of("10", "20"), text("SELECT x.p, x.b FROM t x(p) ORDER BY p", "b"));
    }

    @Test
    void testMoreColumnAliasesThanColumnsIsAnError() {
        table();
        failsWith(engine.execute("SELECT * FROM t x(p, q, r)"), Kind.INVALID);
    }

    /**
     * VALUES keeps each decimal cell's scale, over the correctness tables.
     */
    @Nested
    class DecimalCells {

        private SQLEngine fixture;

        @BeforeEach
        void setup() {
            fixture = JoinTests.correctness(EngineOptions.defaults());
        }

        @AfterEach
        void teardown() {
            fixture.close();
        }

        /**
         * The scale of the one column of {@code VALUES cells}, then its values as text.
         */
        private List<Object> column(final String cells) {
            final var table = ok(fixture.execute("SELECT * FROM VALUES " + cells + " v"));
            return List.of(table.schema().fields().getFirst().scale(), String.join(" ",
                    table.rows().stream().map(row -> String.valueOf(row.values().iterator().next())).toList()));
        }

        @Test
        void testAnArithmeticCell() {
            assertEquals(List.of(1, "1.3 2.7"), column("(1.1 + 0.2), (2.3 + 0.4)"));
        }

        @Test
        void testCASEROUNDAndCASTCells() {
            assertEquals(List.of(2, "1.25 2.50"), column("(CASE WHEN true THEN 1.25 END), (2.5)"));
            assertEquals(List.of(2, "1.26 2.50"), column("(ROUND(1.255, 2)), (2.5)"));
            assertEquals(List.of(2, "1.25 2.50"), column("(CAST(1.25 AS DECIMAL(4,2))), (2.5)"));
        }
    }
}

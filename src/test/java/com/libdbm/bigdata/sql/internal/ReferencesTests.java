package com.libdbm.bigdata.sql.internal;

import org.junit.jupiter.api.Test;
import com.libdbm.bigdata.sql.parser.Expression;
import com.libdbm.bigdata.sql.parser.SQLParser;
import com.libdbm.bigdata.sql.parser.Statement;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;
import static com.libdbm.bigdata.sql.Results.ok;

/**
 * The walk for the files and tables a statement names.
 */
class ReferencesTests {

    private final SQLParser parser = new SQLParser();

    private References walk(final String sql) {
        return switch (ok(parser.parse(sql))) {
            case Statement.Query query -> References.of(query);
            case Statement.Select select -> References.of(select);
            default -> fail("not a query: " + sql);
        };
    }

    private void found(final String sql, final Set<String> tables) {
        found(sql, tables, Set.of());
    }

    private void found(final String sql, final Set<String> tables, final Set<String> files) {
        final var references = walk(sql);
        assertEquals(tables, references.tables(), sql);
        assertEquals(files, references.files(), sql);
    }

    @Test
    void testFROMTablesAndFilePaths() {
        found("SELECT * FROM a, 'f.csv'", Set.of("a"), Set.of("f.csv"));
    }

    @Test
    void testTheSelectList() {
        found("SELECT (SELECT x FROM a) FROM b", Set.of("a", "b"));
    }

    @Test
    void testWHERE() {
        found("SELECT * FROM a WHERE x IN (SELECT y FROM 'f.csv')", Set.of("a"), Set.of("f.csv"));
    }

    @Test
    void testGROUPBYAndHAVING() {
        found("SELECT k FROM a GROUP BY (SELECT y FROM b) HAVING COUNT(*) > (SELECT COUNT(*) FROM c)",
                Set.of("a", "b", "c"));
    }

    @Test
    void testORDERBY() {
        found("SELECT * FROM a ORDER BY (SELECT y FROM b)", Set.of("a", "b"));
    }

    @Test
    void testJoinONConditions() {
        found("SELECT * FROM a JOIN 'f.csv' ON a.x IN (SELECT y FROM b) LEFT JOIN c ON a.x = c.x",
                Set.of("a", "b", "c"), Set.of("f.csv"));
    }

    @Test
    void testSetOperationBranches() {
        found("SELECT x FROM a UNION SELECT x FROM b EXCEPT SELECT x FROM c", Set.of("a", "b", "c"));
    }

    @Test
    void testCTEBodies() {
        found("WITH w AS (SELECT * FROM 'f.csv') SELECT * FROM w", Set.of("w"), Set.of("f.csv"));
    }

    @Test
    void testCASEOperandWHENTHENAndELSE() {
        found("SELECT CASE (SELECT x FROM a) WHEN (SELECT x FROM b) THEN (SELECT x FROM c) "
                + "ELSE (SELECT x FROM d) END FROM e", Set.of("a", "b", "c", "d", "e"));
        found("SELECT CASE WHEN x IN (SELECT y FROM a) THEN 1 END FROM b", Set.of("a", "b"));
    }

    @Test
    void testCAST() {
        found("SELECT CAST((SELECT x FROM a) AS INT) FROM b", Set.of("a", "b"));
    }

    @Test
    void testFunctionArguments() {
        found("SELECT COALESCE((SELECT x FROM a), 1) FROM b", Set.of("a", "b"));
        // Built directly, though the parser reads FILTER too.
        final var subquery = (Statement.Select) ok(parser.parse("SELECT y FROM c"));
        final var call = new Expression.Call("sum", List.of(new Expression.Column(null, "x", false)), false,
                new Expression.Exists(subquery, false));
        assertEquals(Set.of("c"), References.of(call).tables());
    }

    @Test
    void testINOperandValuesAndSubquery() {
        found("SELECT * FROM a WHERE (SELECT x FROM b) IN ((SELECT x FROM c), 1)", Set.of("a", "b", "c"));
        found("SELECT * FROM a WHERE x NOT IN (SELECT y FROM 'f.csv')", Set.of("a"), Set.of("f.csv"));
    }

    @Test
    void testEXISTSAndScalarSubqueries() {
        found("SELECT * FROM a WHERE EXISTS (SELECT 1 FROM b) AND x = (SELECT MAX(y) FROM c)", Set.of("a", "b", "c"));
    }

    @Test
    void testUnaryAndBinaryOperands() {
        found("SELECT -(SELECT x FROM a) + (SELECT x FROM b) FROM c WHERE NOT x IN (SELECT y FROM d)",
                Set.of("a", "b", "c", "d"));
    }

    @Test
    void testVALUESRowsAndFROMSubqueries() {
        found("SELECT * FROM VALUES ((SELECT x FROM a), 1) v(p, q), (SELECT * FROM b) s", Set.of("a", "b"));
    }

    @Test
    void testANestedWITHsNamesAreReadFromItAlone() {
        // The walk leaves out each read of a nested WITH's table, after the body that defines it.
        final var references = walk("SELECT * FROM (WITH b AS (SELECT * FROM a), c AS (SELECT * FROM b) "
                + "SELECT * FROM c, d) s");
        assertEquals(List.of("a", "d"), references.reads());
        assertEquals(Set.of("a", "b", "c", "d"), references.tables());
    }
}

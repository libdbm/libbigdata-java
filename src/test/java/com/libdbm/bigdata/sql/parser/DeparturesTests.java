package com.libdbm.bigdata.sql.parser;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@code departures.jsonl}, which holds the inputs this parser reads otherwise than the reference parser
 * that produced the corpus, by design: each entry builds its tree or fails with its message. Also tests trailing
 * text, prefix and IS chains, bare aliases, DML targets, FILTER and parenthesized queries.
 */
class DeparturesTests {

    private final SQLParser parser = new SQLParser();

    private String text(final String mode, final String sql) {
        final var result = mode.equals(Corpus.EXPRESSION) ? parser.expression(sql).map(Trees::text)
                : parser.parse(sql).map(Trees::text);
        return result.ok() ? result.value() : "error: " + result.error().message();
    }

    @Test
    void testEveryDepartureBuildsItsResult() {
        final var misses = new ArrayList<String>();
        final var seen = new HashSet<String>();
        for (final var entry : Corpus.departures()) {
            assertNotNull(entry.reason(), entry.sql());
            assertTrue(seen.add(entry.mode() + ":" + entry.sql()), "listed twice: " + entry.sql());
            final var actual = text(entry.mode(), entry.sql());
            if (!actual.equals(entry.expected())) {
                misses.add(entry.sql() + "\n  expected: " + entry.expected() + "\n  java:     " + actual);
            }
        }
        assertTrue(misses.isEmpty(), misses.size() + " differ:\n" + String.join("\n", misses));
    }

    // ---- trailing text and ";", read as the standard reads them ----

    @ParameterizedTest
    @ValueSource(strings = {"SELECT 1; SELECT 2", "SELECT 1;;", "SELECT 1; x", ";", "SELECT 1 ; ;"})
    void testOnlyOneTrailingSemicolonEndsAStatement(final String sql) {
        final var result = parser.parse(sql);
        assertFalse(result.ok(), sql);
        assertEquals(Kind.INVALID, result.error().kind());
    }

    @Test
    void testTheFailureAfterAStatementIsWhereItEnded() {
        // The failure is at the end of what was read, or the end of a ";" and the whitespace after it.
        assertEquals("SQL Parse Error at line 1, column 11: end of input expected",
                parser.parse("SELECT 1; SELECT 2").error().message());
        assertEquals("SQL Parse Error at line 1, column 10: end of input expected",
                parser.parse("SELECT 1 )").error().message());
        // A string takes the whitespace after it; x would be a bare alias.
        assertEquals("SQL Parse Error at line 1, column 13: end of input expected",
                parser.parse("SELECT 'a'  #").error().message());
    }

    @Test
    void testAnExpressionTakesTrailingWhitespaceButNoSemicolon() {
        assertTrue(parser.expression("a = 1 ").ok());
        assertEquals("SQL Parse Error at line 1, column 6: end of input expected",
                parser.expression("a = 1;").error().message());
    }

    @Test
    void testAnExpressionWithSurroundingWhitespace() {
        // Whitespace before and after an expression is taken.
        for (final var text : List.of(" 'Bob' = name", "name = 'Bob' ", " name = 'Bob'\n")) {
            assertInstanceOf(Expression.Binary.class, parser.expression(text).value(), text);
        }
    }

    // ---- repeated prefixes and IS chains ----

    @Test
    void testRepeatedPrefixesAndISChainsParse() {
        assertEquals("(unary \"-\" (unary \"-\" (literal int:1)))", text(Corpus.EXPRESSION, "- -1"));
        assertEquals("(unary \"NOT\" (unary \"NOT\" (literal true)))", text(Corpus.EXPRESSION, "NOT NOT TRUE"));
        assertEquals("(binary \"=\" (binary \"IS\" (column _ \"a\") (literal _)) (literal false))",
                text(Corpus.EXPRESSION, "a IS NULL = false"));
        assertEquals("(binary \"IS\" (binary \"IS\" (column _ \"a\") (literal true)) (literal true))",
                text(Corpus.EXPRESSION, "a IS TRUE IS TRUE"));
        assertEquals("(binary \"IS NOT\" (in (column _ \"a\") [(literal int:1)] _ false) (literal true))",
                text(Corpus.EXPRESSION, "a IN (1) IS NOT TRUE"));
        assertEquals("(unary \"NOT\" (binary \"IS\" (binary \"=\" (column _ \"a\") (literal int:1)) "
                + "(literal true)))", text(Corpus.EXPRESSION, "NOT a = 1 IS TRUE"));
        // Two orderings do not chain, and the message names the operator as written.
        assertEquals("SQL Parse Error: comparisons do not chain: parenthesize one side of =",
                parser.parse("SELECT a = 1 IS TRUE = b").error().message());
        assertEquals("SQL Parse Error: comparisons do not chain: parenthesize one side of !=",
                parser.parse("SELECT a < b != c").error().message());
        // A run of more than 256 prefixes is refused.
        assertEquals("SQL Parse Error: SQL nesting too deep: 257 levels",
                parser.parse("SELECT " + "NOT ".repeat(257) + "TRUE").error().message());
        assertEquals("SQL Parse Error: SQL nesting too deep: 300 levels",
                parser.parse("SELECT " + "- ".repeat(300) + "1").error().message());
        assertTrue(parser.parse("SELECT " + "NOT ".repeat(256) + "TRUE").ok());
    }

    // ---- a column alias without AS ----

    @Test
    void testABareAliasNamesTheColumn() {
        // The bare alias names the column, as the standard, DuckDB and PostgreSQL read it.
        final var select = assertInstanceOf(Statement.Select.class, parser.parse("SELECT name n FROM t").value());
        assertEquals("n", select.items().getFirst().alias());
        assertEquals("(select false [(item (column _ \"a\") \"x\") (item (literal int:1) \"semi\")] [] _ [] _ [] _ _ "
                + "[])", text(Corpus.STATEMENT, "SELECT a x, 1 \"semi\""));
    }

    @Test
    void testASNamesTheColumn() {
        try (var engine = SQLEngine.open(EngineOptions.defaults()).value()) {
            engine.register("t", Table.rows("t", List.of(Map.of("id", 1L, "name", "Alice"))).value());
            final var table = engine.execute("SELECT name AS n FROM t WHERE id = 1").value();
            assertEquals(List.of("n"), table.schema().names());
            final var bare = engine.execute("SELECT name n FROM t WHERE id = 1").value();
            assertEquals(List.of("n"), bare.schema().names());
            assertEquals(List.of("Alice"), bare.column("n").value().orElseThrow().values());
        }
    }

    @Test
    void testAClauseWordIsNoBareColumnAlias() {
        // As for a table: a word the grammar may meet after an item is never an alias unless quoted or after AS.
        assertEquals("error: SQL Parse Error at line 1, column 10: end of input expected",
                text(Corpus.STATEMENT, "SELECT a window"));
        assertEquals("(select false [(item (column _ \"a\") \"window\")] [] _ [] _ [] _ _ [])",
                text(Corpus.STATEMENT, "SELECT a AS window"));
    }

    // ---- t.* and s.t ----

    @Test
    void testADMLTargetIsAPathInEitherQuote() {
        // The tree's DML target is a path, so both quote styles stay paths there.
        assertEquals("(update \"t\" [(set \"a\" (literal int:1))] _)",
                text(Corpus.STATEMENT, "UPDATE \"t\" SET a = 1"));
        assertEquals("(delete \"t\" _)", text(Corpus.STATEMENT, "DELETE FROM \"t\""));
        assertEquals("(insert \"t\" [] [[(literal int:1)]])", text(Corpus.STATEMENT, "INSERT INTO \"t\" VALUES (1)"));
        assertEquals("(merge \"t\" \"s\" _ [\"id\"] [\"id\"] false true false [] \"t\" \"s\")",
                text(Corpus.STATEMENT, "MERGE INTO \"t\" USING 's' ON t.id = s.id WHEN MATCHED THEN DELETE"));
    }

    @Test
    void testAMERGEStillNeedsAWHENClauseAndEachAtMostOnce() {
        // As in standard SQL, a MERGE without a WHEN clause is not a statement; a clause given twice is refused.
        assertEquals("error: SQL Parse Error at line 1, column 1: \"SELECT\" (case-insensitive) expected",
                text(Corpus.STATEMENT, "MERGE INTO 't' USING 's' ON t.id = s.id"));
        final var twice = "error: SQL Parse Error: MERGE takes at most one WHEN MATCHED and one WHEN NOT MATCHED "
                + "clause";
        assertEquals(twice, text(Corpus.STATEMENT, "MERGE INTO 't' USING 's' ON t.id = s.id WHEN MATCHED THEN DELETE "
                + "WHEN MATCHED THEN DELETE"));
        assertEquals(twice, text(Corpus.STATEMENT, "MERGE INTO 't' USING 's' ON t.id = s.id WHEN NOT MATCHED THEN "
                + "INSERT * WHEN NOT MATCHED THEN INSERT *"));
    }

    @Test
    void testAColumnIsStillAColumn() {
        assertEquals("(column \"t\" \"x\")", text(Corpus.EXPRESSION, "t.x"));
        assertEquals("(binary \"*\" (column _ \"a\") (column _ \"b\"))", text(Corpus.EXPRESSION, "a * b"));
        assertEquals("(binary \"*\" (column \"t\" \"a\") (column _ \"b\"))", text(Corpus.EXPRESSION, "t.a * b"));
    }

    @Test
    void testADotWithoutATableFails() {
        // The name is read as t alone, and the dot is where the statement ends.
        assertEquals("SQL Parse Error at line 1, column 16: end of input expected",
                parser.parse("SELECT * FROM t.").error().message());
        assertEquals("SQL Parse Error at line 1, column 16: end of input expected",
                parser.parse("SELECT * FROM t. WHERE a = 1").error().message());
    }

    // ---- FILTER and NATURAL JOIN ----

    @ParameterizedTest
    @ValueSource(strings = {"SUM(a) FILTER", "SUM(a) FILTER (a > 1)", "SUM(a) FILTER (WHERE)",
            "SUM(a) FILTER (WHERE a"})
    void testAFilterWithoutWhereLeavesTheCallUnfilteredAsBefore(final String sql) {
        // The call ends after its ")" and the space it takes, and the text after it fails there.
        assertEquals("SQL Parse Error at line 1, column 8: end of input expected",
                parser.expression(sql).error().message());
    }

    @Test
    void testNaturalStaysReservedAsAnAlias() {
        assertFalse(parser.parse("SELECT * FROM a natural").ok());
    }

    // ---- parenthesized queries and WITH in views ----

    @Test
    @Timeout(10)
    void testNestedParenthesesParseInBoundedTime() {
        // A query may begin with "(", so each level of parentheses is tried as a query before an expression.
        for (final var depth : new int[]{20, 250}) {
            final var start = System.nanoTime();
            assertTrue(parser.parse("(".repeat(depth) + "SELECT 1" + ")".repeat(depth)).ok());
            assertTrue(parser.expression("(".repeat(depth) + "1" + ")".repeat(depth)).ok());
            assertTrue(parser.parse("SELECT " + "(".repeat(depth) + "1" + ")".repeat(depth) + " + 1").ok());
            assertTrue(parser.parse("SELECT * FROM " + "(SELECT * FROM ".repeat(depth) + "t" + ") x".repeat(depth))
                    .ok());
            assertTrue(System.nanoTime() - start < 1_000_000_000L, "depth " + depth);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"CREATE VIEW v AS WITH x AS (SELECT #) SELECT 1", "SELECT 1 UNION (SELECT 2 ORDER BY #)",
            "(SELECT 1 UNION SELECT #) INTERSECT SELECT 3"})
    void testTheDepthLimitReachesTheNewPlaces(final String shape) {
        final var chain = String.join(" + ", Collections.nCopies(4097, "1"));
        assertEquals("SQL expression nests deeper than 4096 levels",
                parser.parse(shape.replace("#", chain)).error().message());
    }

    @Test
    void testAnUnclosedParenthesizedQueryFails() {
        // The SELECT core, tried last, reports its failure.
        assertEquals("SQL Parse Error at line 1, column 1: \"SELECT\" (case-insensitive) expected",
                parser.parse("(SELECT 1").error().message());
    }
}

package com.libdbm.bigdata.sql.parser;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link Source}: the checks before parsing, comments blanked, and line and column numbers.
 */
class SourceTests {

    @Test
    void testCommentsBecomeBlanksOfTheSameLength() {
        final var sql = "SELECT id --1\nFROM /* a,\n b */ t";
        final var blanked = Source.blank(sql).value();
        assertEquals("SELECT id    \nFROM      \n      t", blanked);
        assertEquals(sql.length(), blanked.length());
    }

    @Test
    void testCommentMarkersInsideQuotesAreText() {
        final var sql = "SELECT '--not a comment' AS a, \"/* nor */\" AS b, `-- this` FROM t";
        assertEquals(sql, Source.blank(sql).value());
    }

    @Test
    void testADoubledQuoteReopensTheQuote() {
        final var sql = "SELECT 'it''s -- text' -- comment";
        assertEquals("SELECT 'it''s -- text'           ", Source.blank(sql).value());
    }

    /**
     * A comment marker inside an {@code E'...'} string after a {@code \'} escape, or inside a dollar string, is text,
     * as the grammar reads the literal, so the comment pass leaves it in place.
     */
    @Test
    void testCommentMarkersInsideEAndDollarStringsAreText() {
        final var escaped = "SELECT E'it\\'s -- x' AS s";
        assertEquals(escaped, Source.blank(escaped).value());
        final var dollar = "SELECT $t$a;-- b$t$ AS s";
        assertEquals(dollar, Source.blank(dollar).value());
        assertEquals("SELECT E'a' AS s   ", Source.blank("SELECT E'a' AS s --").value());
        try (var engine = SQLEngine.open(EngineOptions.defaults()).value()) {
            assertEquals(List.of("it's -- x"),
                    engine.execute(escaped).value().column("s").value().orElseThrow().values());
            assertEquals(List.of("a;-- b"), engine.execute(dollar).value().column("s").value().orElseThrow().values());
        }
    }

    @Test
    void testALineCommentRunsToTheEndOfTheText() {
        assertEquals("SELECT 1    ", Source.blank("SELECT 1 --x").value());
    }

    @Test
    void testABlockCommentNests() {
        // A comment ends at its matching close, as in the standard, DuckDB and PostgreSQL.
        try (var engine = SQLEngine.open(EngineOptions.defaults()).value()) {
            final var table = engine.execute("SELECT 10 /* a /* b */ * 2 */").value();
            assertEquals(List.of(10L), table.column(table.schema().names().getFirst()).value().orElseThrow().values());
        }
        final var result = new SQLParser().parse("SELECT 1 /* a /* b */");
        assertEquals(Kind.INVALID, result.error().kind());
        assertTrue(result.error().message().contains("Unterminated /* comment"), result.error().message());
        assertEquals("SELECT 10" + " ".repeat(20), Source.blank("SELECT 10 /* a /* b */ * 2 */").value());
    }

    @Test
    void testAnUnterminatedBlockCommentIsInvalid() {
        final var result = Source.prepare("SELECT 1 /* never closed");
        assertEquals(Kind.INVALID, result.error().kind());
        assertEquals("Unterminated /* comment", result.error().message());
    }

    @Test
    void testTextPastTheSizeCapIsInvalid() {
        final var result = Source.prepare("SELECT 1" + " ".repeat(Source.LENGTH));
        assertEquals(Kind.INVALID, result.error().kind());
        assertEquals("SQL statement too large: " + (Source.LENGTH + 8) + " chars (limit 1048576)",
                result.error().message());
        assertTrue(Source.prepare(" ".repeat(Source.LENGTH)).ok());
    }

    @Test
    void testNestingPastTheLimitIsInvalid() {
        assertTrue(Source.prepare("SELECT " + "(".repeat(256) + "1" + ")".repeat(256)).ok());
        final var result = Source.prepare("SELECT " + "(".repeat(257) + "1" + ")".repeat(257));
        assertEquals(Kind.INVALID, result.error().kind());
        assertEquals("SQL nesting too deep: 257 levels", result.error().message());
    }

    @Test
    void testCaseCountsAsNestingInAnyCase() {
        final var sql = "SELECT " + "case WHEN a = 1 THEN ".repeat(300) + "1" + " End".repeat(300) + " FROM t";
        assertEquals("SQL nesting too deep: 300 levels", Source.prepare(sql).error().message());
    }

    /**
     * A column named {@code end} closes no level: 300 parentheses each holding {@code t.end} are 300 levels.
     */
    @Test
    void testAColumnNamedEndClosesNoLevel() {
        final var sql = "SELECT " + "(t.end + ".repeat(300) + "1" + ")".repeat(300) + " FROM t";
        assertEquals("SQL nesting too deep: 300 levels", Source.prepare(sql).error().message());
    }

    /**
     * END closes a CASE only: a bare {@code end} inside parentheses, as a column of no table, closes none of them.
     */
    @Test
    void testEndClosesOnlyACase() {
        final var sql = "SELECT " + "(end + ".repeat(300) + "1" + ")".repeat(300) + " FROM t";
        assertEquals("SQL nesting too deep: 300 levels", Source.prepare(sql).error().message());
    }

    /**
     * A CASE whose condition reads {@code t.end} still counts once: 300 nested are 300 levels.
     */
    @Test
    void testACaseReadingAColumnNamedEndCountsOnce() {
        final var sql = "SELECT " + "CASE WHEN t.end THEN ".repeat(300) + "1" + " END".repeat(300) + " FROM t";
        assertEquals("SQL nesting too deep: 300 levels", Source.prepare(sql).error().message());
    }

    /**
     * CASE inside parentheses inside CASE, to the limit, passes, and closes back to no depth.
     */
    @Test
    void testMixedNestingAtTheLimitPasses() {
        final var level = "(CASE WHEN a THEN ";
        final var sql = "SELECT " + level.repeat(128) + "1" + " END)".repeat(128) + " FROM t";
        assertTrue(Source.prepare(sql).ok());
        assertTrue(Source.prepare(sql + " WHERE " + sql.substring(7)).ok());
    }

    @Test
    void testAWordOnlyCountsWhole() {
        // CASES, ENDS and a_case are words of their own, not CASE or END.
        final var sql = "SELECT " + "cases a_case ".repeat(300) + "1";
        assertTrue(Source.prepare(sql).ok());
    }

    @Test
    void testAnEndWithoutACaseDoesNotGoNegative() {
        // An unmatched END or ")" would otherwise hide nesting that follows it.
        final var sql = "SELECT END END " + "(".repeat(257) + "1" + ")".repeat(257);
        assertEquals("SQL nesting too deep: 257 levels", Source.prepare(sql).error().message());
        assertEquals("SQL nesting too deep: 257 levels",
                Source.prepare("SELECT ))) " + "(".repeat(257) + "1").error().message());
    }

    @Test
    void testParenthesesInQuotesAndCommentsDoNotCount() {
        assertTrue(Source.prepare("SELECT \"" + "(".repeat(400) + "\"").ok());
        assertTrue(Source.prepare("SELECT `" + "(".repeat(400) + "` FROM t").ok());
        assertTrue(Source.prepare("SELECT '" + "(".repeat(400) + "'").ok());
        assertTrue(Source.prepare("SELECT /* " + "(".repeat(300) + " */ 1").ok());
    }

    // ---- double-quoted identifiers and comments, through the parser ----

    @Test
    void testParenthesesInsideACommentDoNotCountTowardNesting() {
        final var result = new SQLParser().parse("SELECT /* " + "(".repeat(300) + " */ 1");
        assertInstanceOf(Statement.Select.class, result.value());
    }

    @Test
    void testAnUnterminatedBlockCommentIsAParseError() {
        final var result = new SQLParser().parse("SELECT 1 /* never closed");
        assertEquals(Kind.INVALID, result.error().kind());
    }

    @Test
    void testThePlaceCountsLinesAndColumnsFromOne() {
        final var text = "SELECT\r\n  a,\n  b";
        assertEquals("line 1, column 1", Source.place(text, 0));
        assertEquals("line 1, column 8", Source.place(text, 7));
        assertEquals("line 2, column 3", Source.place(text, 10));
        assertEquals("line 3, column 4", Source.place(text, 16));
        assertEquals("line 3, column 4", Source.place(text, 99));
    }
}

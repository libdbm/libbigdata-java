package com.libdbm.bigdata.cli;

import com.libdbm.bigdata.cli.internal.Statements;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The splitter {@code -f} and the REPL share, and when the REPL's text has ended.
 */
@Timeout(10)
class StatementsTests {

    private static List<String> split(final String script) {
        return Statements.split(script).list();
    }

    @Test
    void testASemicolonOutsideQuotesAndCommentsEndsAStatement() {
        // The comment before a statement's first token is not kept.
        assertEquals(List.of("SELECT 'a;b' AS s", "SELECT 2 AS n /* ; */"),
                split("SELECT 'a;b' AS s; -- c;d\nSELECT 2 AS n /* ; */;\n"));
        assertEquals(List.of("SELECT 1", "SELECT 2"), split("SELECT 1;SELECT 2"));
        assertEquals(List.of("SELECT \"a;b\" FROM t"), split("SELECT \"a;b\" FROM t;"));
    }

    @Test
    void testADoubledQuoteIsAnEscapedOne() {
        assertEquals(List.of("SELECT 'it''s; here' AS s", "SELECT 2"), split("SELECT 'it''s; here' AS s; SELECT 2"));
        assertEquals(List.of("SELECT \"a\"\";b\" FROM t", "SELECT 3"), split("SELECT \"a\"\";b\" FROM t;SELECT 3"));
        // A doubled quote at the end leaves the quote open, so the text runs to the end.
        assertEquals(List.of("SELECT 'a'';"), split("SELECT 'a'';"));
    }

    @Test
    void testBothCommentFormsHideASemicolon() {
        assertEquals(List.of("SELECT 2"), split("-- c;\nSELECT 2"));
        assertEquals(List.of("SELECT /* a */ 1"), split("/* x; */ -- y\n  SELECT /* a */ 1"));
        assertEquals(List.of("SELECT /* ; */ 1", "SELECT 2"), split("SELECT /* ; */ 1; SELECT 2"));
        // Nested, as the parser reads them: the matching close ends the comment.
        assertEquals(List.of("SELECT /* /* */ 1; */ 2"), split("SELECT /* /* */ 1; */ 2"));
        assertEquals(List.of("SELECT /* a /* b */ c */ 1", "SELECT 2"), split("SELECT /* a /* b */ c */ 1; SELECT 2"));
        // An unterminated block comment runs to the end.
        assertEquals(List.of("SELECT 1 /* ; SELECT 2"), split("SELECT 1 /* ; SELECT 2"));
    }

    @Test
    void testAPieceOfOnlyCommentsIsDropped() {
        assertEquals(List.of("SELECT 1"), split("SELECT 1; -- done\n/* and */ ;\n;  ;"));
        assertEquals(List.of(), split("-- nothing\n/* at all */"));
    }

    @Test
    void testCRLFAndAByteOrderMarkAreWhiteSpace() {
        assertEquals(List.of("SELECT 1 AS a", "SELECT 2 AS b"), split("﻿SELECT 1 AS a;\r\nSELECT 2 AS b;\r\n"));
        assertEquals(List.of("SELECT 1\r\nFROM t"), split("SELECT 1\r\nFROM t;\r\n"));
        assertEquals(List.of(), split("﻿\r\n"));
    }

    @Test
    void testAnEmptyScriptHasNoStatements() {
        assertEquals(List.of(), split(""));
        assertEquals(List.of(), split(" \n\t"));
        assertFalse(Statements.split("").ended());
    }

    /**
     * The REPL reads on until the text holds a statement and ends after one, outside quotes and comments.
     */
    @Test
    void testTheTextEndsAfterASemicolonOutsideQuotesAndComments() {
        assertTrue(Statements.split("SELECT 1;").ended());
        assertTrue(Statements.split("SELECT 1 AS a\nFROM t; ").ended());
        assertTrue(Statements.split("SELECT 'a' AS s; -- c").ended());
        assertTrue(Statements.split("SELECT 1; SELECT 2;").ended());
        assertFalse(Statements.split("SELECT 1").ended());
        assertFalse(Statements.split("SELECT 1; SELECT 2").ended());
        assertFalse(Statements.split("SELECT 'x;").ended());
        assertFalse(Statements.split("SELECT 'x'';").ended());
        assertFalse(Statements.split("SELECT 1; /* ;").ended());
        assertFalse(Statements.split("-- c;").ended());
        assertFalse(Statements.split(";").ended());
    }

    /**
     * An {@code E'...'} string, in either case, reads its backslash escapes as the grammar does, so
     * {@code \'} does not end it; an {@code E} after a name's character is the name's, and the quote a plain one.
     */
    @Test
    void testAnEStringKeepsItsBackslashEscapes() {
        assertEquals(List.of("SELECT E'\\'; DROP VIEW v; --' AS note", "SELECT 2"),
                split("SELECT E'\\'; DROP VIEW v; --' AS note; SELECT 2"));
        assertEquals(List.of("SELECT e'a\\'b;c' AS s"), split("SELECT e'a\\'b;c' AS s;"));
        assertEquals(List.of("SELECT E'it''s; \\\\' AS s", "SELECT 3"), split("SELECT E'it''s; \\\\' AS s;SELECT 3"));
        assertEquals(List.of("SELECT xe'a\\'", "b'"), split("SELECT xe'a\\';b'"));
        assertFalse(Statements.split("SELECT E'a\\';").ended());
        // A backslash at a line's end escapes the line break, as the grammar reads it.
        assertEquals(List.of("SELECT E'a\\\n'", "b'"), split("SELECT E'a\\\n'; b'"));
        assertEquals(List.of("SELECT E'a\\"), split("SELECT E'a\\"));
        assertTrue(Statements.split("SELECT E'a\\'';").ended());
    }

    /**
     * A backtick name, a doubled backtick escaping one, hides a {@code ;} as a {@code "..."} name does.
     */
    @Test
    void testABacktickNameHidesASemicolon() {
        assertEquals(List.of("SELECT 1 AS `a;b`", "SELECT 2"), split("SELECT 1 AS `a;b`; SELECT 2"));
        assertEquals(List.of("SELECT 1 AS `a``;b`"), split("SELECT 1 AS `a``;b`;"));
        assertFalse(Statements.split("SELECT 1 AS `a;").ended());
    }

    /**
     * A {@code $$...$$} or {@code $tag$...$tag$} string runs to its tag again, as the grammar reads it; a
     * {@code $1} parameter is not one.
     */
    @Test
    void testADollarStringRunsToItsTag() {
        assertEquals(List.of("SELECT $$; DROP VIEW v; --$$ AS note", "SELECT 2"),
                split("SELECT $$; DROP VIEW v; --$$ AS note; SELECT 2"));
        assertEquals(List.of("SELECT $t_x$a;$$;'b$t_x$ AS s", "SELECT 3"),
                split("SELECT $t_x$a;$$;'b$t_x$ AS s; SELECT 3"));
        assertEquals(List.of("SELECT $1 AS a", "SELECT $2"), split("SELECT $1 AS a; SELECT $2"));
        assertFalse(Statements.split("SELECT $t$a;\nb$$;").ended());
        assertTrue(Statements.split("SELECT $t$a;\nb$t$;").ended());
    }
}

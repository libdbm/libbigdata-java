package com.libdbm.bigdata.sql.parser;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.Collections;
import java.util.List;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The work a parse may do is bounded by the length of its text, and a parse under a deadline ends at it, releasing
 * the engine for the next statement.
 */
@Tag("hostile")
@Timeout(value = 120, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class ParseBoundsTests {

    private static final String MESSAGE = "SQL Parse Error: SQL takes too much work to parse: more than ";

    /**
     * {@code count} groups, each {@code depth} parentheses round a 1, added together.
     */
    private static String groups(final int count, final int depth) {
        final var group = "(".repeat(depth) + "1" + ")".repeat(depth);
        return "SELECT " + String.join(" + ", Collections.nCopies(count, group)) + " AS v";
    }

    /**
     * A parse with no work allowed fails at its first expression, INVALID naming the budget; the default and no
     * limit read it. (A statement reads fewer expressions than it has characters, so only no work at all fails a
     * text that has no retries to make.)
     */
    @Test
    void testAParsePastItsBudgetIsInvalid() {
        final var sql = "SELECT " + "abs(".repeat(100) + "1" + ")".repeat(100) + " AS v";
        final var error = failsWith(new SQLParser(0L).parse(sql), Kind.INVALID);
        assertEquals(MESSAGE + "0 expressions and tables read", error.message());
        ok(new SQLParser().parse(sql));
        ok(new SQLParser(null).parse(sql));
    }

    /**
     * A budget too large to multiply out is no limit, and negative work is a programming error.
     */
    @Test
    void testAnOverflowingBudgetIsNoLimit() {
        ok(new SQLParser(Long.MAX_VALUE).parse("SELECT 1 AS one"));
        assertThrows(IllegalArgumentException.class, () -> new SQLParser(-1L));
    }

    /**
     * An expression read alone, as a DataFrame filter is, has the same budget.
     */
    @Test
    void testAnExpressionPastItsBudgetIsInvalid() {
        final var text = "abs(".repeat(100) + "1" + ")".repeat(100);
        failsWith(new SQLParser(0L).expression(text), Kind.INVALID);
        ok(new SQLParser().expression(text));
    }

    /**
     * 1,000 groups 200 parentheses deep, about 400 KB, parse within the default budget.
     */
    @Test
    void testDeepGroupsParseWithinTheDefaultBudget() {
        ok(new SQLParser().parse(groups(1000, 200)));
    }

    /**
     * The engine reads with its options' budget: {@code maxParseWork} 0 refuses calls nested 100 deep, which the
     * default reads, as an unbounded engine does.
     */
    @Test
    void testTheEngineReadsWithItsOptionsBudget() {
        final var sql = "SELECT " + "abs(".repeat(100) + "1" + ")".repeat(100) + " AS v";
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().maxParseWork(0L).build()))) {
            failsWith(engine.execute(sql), Kind.INVALID, "too much work to parse");
        }
        try (var engine = ok(SQLEngine.open(EngineOptions.defaults()))) {
            ok(engine.execute(sql));
        }
        try (var engine = ok(SQLEngine.open(EngineOptions.unbounded()))) {
            ok(engine.execute(sql));
        }
    }

    /**
     * A parse that runs past a 50 ms deadline ends with TIMEOUT naming the parse, and stops there: the engine runs
     * the next statement in under half the time the whole parse takes.
     */
    @Test
    void testAParsePastItsDeadlineEndsAndFreesTheEngine() {
        final var sql = groups(2500, 200);
        final var start = System.nanoTime();
        ok(new SQLParser(null).parse(sql));
        final var whole = Duration.ofNanos(System.nanoTime() - start);
        final var options = EngineOptions.builder().timeout(Duration.ofMillis(50)).build();
        try (var engine = ok(SQLEngine.open(options))) {
            failsWith(engine.execute(sql), Kind.TIMEOUT, "Query exceeded its deadline while parsing");
            final var next = System.nanoTime();
            ok(engine.execute("SELECT 1 AS one", ScanOptions.defaults(), Duration.ofSeconds(30)));
            final var waited = Duration.ofNanos(System.nanoTime() - next);
            assertTrue(waited.compareTo(whole.dividedBy(2)) < 0,
                    "the next statement waited " + waited + ", the whole parse takes " + whole);
        }
    }

    /**
     * {@code form} wrapped round {@code 1} {@code depth} times: {@code %s} marks where the inner one goes.
     */
    private static String nested(final String form, final int depth) {
        var text = "1";
        for (var i = 0; i < depth; i++) {
            text = form.replace("%s", text);
        }
        return "SELECT " + text + " AS v";
    }

    /**
     * How long parsing {@code sql} takes, asserting it parses.
     */
    private static Duration parsed(final String sql) {
        final var start = System.nanoTime();
        ok(new SQLParser().parse(sql));
        return Duration.ofNanos(System.nanoTime() - start);
    }

    /**
     * Each keyword-led function, nested 40 deep, parses in under 2 s: its argument is read once, not again for each
     * form the keyword may start.
     */
    @Test
    void testKeywordFunctionsNestLinearly() {
        for (final var form : List.of("TRIM(%s)", "TRIM(%s, 'x')", "TRIM(BOTH 'x' FROM %s)", "TRIM(LEADING FROM %s)",
                "SUBSTRING(%s, 1, 2)", "SUBSTRING(%s FROM 1 FOR 2)", "SUBSTR(%s, 1)", "POSITION(%s, 'a')",
                "POSITION('a' IN %s)", "CAST(%s AS VARCHAR)", "TRY_CAST(%s AS INTEGER)", "abs(%s)", "(%s)")) {
            final var took = parsed(nested(form, 40));
            assertTrue(took.compareTo(Duration.ofSeconds(2)) < 0, form + " nested 40 deep took " + took);
        }
    }

    /**
     * A CAST nested 40 deep with a stray argument instead of a type, which no CAST form reads, is read in under 2 s:
     * as calls named CAST, which planning refuses.
     */
    @Test
    void testANestedCastWithoutATypeIsReadFast() {
        final var sql = nested("CAST(%s, 1)", 40);
        final var start = System.nanoTime();
        ok(new SQLParser().parse(sql));
        final var took = Duration.ofNanos(System.nanoTime() - start);
        assertTrue(took.compareTo(Duration.ofSeconds(2)) < 0, "took " + took);
    }

    /**
     * The forms still read as before: a keyword form, and the same keyword read as a plain call.
     */
    @Test
    void testKeywordFormsKeepTheirTrees() {
        final var parser = new SQLParser();
        assertEquals(ok(parser.expression("LTRIM(a, 'x')")), ok(parser.expression("TRIM(LEADING 'x' FROM a)")));
        assertEquals(ok(parser.expression("SUBSTRING(a, 2, 3)")), ok(parser.expression("SUBSTRING(a FROM 2 FOR 3)")));
        assertEquals(ok(parser.expression("STRPOS(a, 'b')")), ok(parser.expression("POSITION('b' IN a)")));
        assertEquals("TRIM", ((Expression.Call) ok(parser.expression("TRIM(a, 'x')"))).name());
        assertEquals("POSITION", ((Expression.Call) ok(parser.expression("POSITION(a, 'x')"))).name());
        assertTrue(ok(parser.expression("CAST(a AS INTEGER)")) instanceof Expression.Cast);
    }
}

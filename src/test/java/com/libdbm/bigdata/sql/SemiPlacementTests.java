package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Semi and anti joins placed below the joins they filter. An IN, EXISTS,
 * NOT EXISTS or NOT IN conjunct filters the input that holds its outer columns, below an inner join and the
 * preserved side of an outer join, and stays above a join where moving it would change the answer.
 */
class SemiPlacementTests {

    private static final Pattern NOT_EXISTS = Pattern.compile("NOT EXISTS \\(SELECT 1 FROM s WHERE ([^)]*)\\)");

    private static final Pattern EXISTS = Pattern.compile("EXISTS \\(SELECT 1 FROM s WHERE ([^)]*)\\)");

    private SQLEngine engine;

    // The depth of the first plan line containing `text`.
    private static int depth(final String plan, final String text) {
        final var line = Arrays.stream(plan.split("\n")).filter(each -> each.contains(text)).findFirst()
                .orElseThrow();
        return line.length() - line.stripLeading().length();
    }

    static Stream<Arguments> forms() {
        return Stream.of(
                Arguments.of("EXISTS and NOT EXISTS under two inner joins", "SELECT c.n, o.k, x.k FROM c JOIN o "
                        + "ON c.id = o.c JOIN o x ON x.k = o.p / 10 WHERE EXISTS (SELECT 1 FROM s WHERE s.k = o.k) "
                        + "AND NOT EXISTS (SELECT 1 FROM s WHERE s.k = x.c)"),
                Arguments.of("NOT IN with a NULL in the subquery",
                        "SELECT c.n, o.k FROM c JOIN o ON c.id = o.c WHERE o.k NOT IN (SELECT k FROM s)"),
                Arguments.of("an IN on the preserved side of a LEFT join",
                        "SELECT o.k, c.n FROM o LEFT JOIN c ON c.id = o.c WHERE o.k IN (SELECT k FROM s)"),
                Arguments.of("an IN on the padded side of a LEFT join",
                        "SELECT o.k, c.n FROM o LEFT JOIN c ON c.id = o.c WHERE c.id IN (SELECT k FROM s)"),
                Arguments.of("a NOT EXISTS on the padded side of a LEFT join", "SELECT o.k, c.n FROM o LEFT JOIN c "
                        + "ON c.id = o.c WHERE NOT EXISTS (SELECT 1 FROM s WHERE s.k = c.id)"),
                Arguments.of("an IN on a FULL join",
                        "SELECT o.k, c.n FROM o FULL JOIN c ON c.id = o.c WHERE o.k IN (SELECT k FROM s)"),
                Arguments.of("a key from both sides",
                        "SELECT c.n, o.k FROM c JOIN o ON c.id = o.c WHERE o.k + c.id IN (SELECT k FROM s)"));
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        final var o = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 40; i++) {
            final var row = new LinkedHashMap<String, Object>();
            row.put("k", (long) i);
            row.put("c", (long) (i % 7));
            row.put("p", (long) (i * 10));
            o.add(row);
        }
        final var c = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 5; i++) {
            final var row = new LinkedHashMap<String, Object>();
            row.put("id", (long) i);
            row.put("n", "c" + i);
            c.add(row);
        }
        final var s = new ArrayList<Map<String, Object>>();
        for (final var k : Arrays.asList(1L, 3L, 5L, 6L, 8L, 13L, 21L, 34L, null)) {
            final var row = new LinkedHashMap<String, Object>();
            row.put("k", k);
            s.add(row);
        }
        ok(engine.register("o", ok(Table.rows("o", o))));
        ok(engine.register("c", ok(Table.rows("c", c))));
        ok(engine.register("s", ok(Table.rows("s", s))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private String plan(final String sql) {
        return ok(engine.execute("EXPLAIN " + sql)).rows().stream().filter(row -> "physical".equals(row.get("plan")))
                .map(row -> (String) row.get("step")).collect(Collectors.joining("\n"));
    }

    private List<String> rows(final String sql) {
        return ok(engine.execute(sql)).rows().stream().map(row -> row.values().stream().map(String::valueOf)
                .collect(Collectors.joining("|"))).sorted().toList();
    }

    @Test
    void testAnINMovesBelowAnInnerJoinToTheSideHoldingItsKey() {
        final var sql = "SELECT c.n, o.k FROM c, o WHERE o.k IN (SELECT k FROM s) AND c.id = o.c";
        final var text = plan(sql);
        // The semi join is under the inner join, over the scan of o.
        assertTrue(depth(text, "semi") > depth(text, "inner"), text);
        // o.c is k % 7; only c0 to c4 exist.
        assertEquals(List.of("c0|21", "c1|1", "c1|8", "c3|3"), rows(sql));
    }

    @ParameterizedTest(name = "{0} answers as the row-by-row filter does")
    @MethodSource("forms")
    void testAnswersAsTheRowByRowFilterDoes(final String label, final String sql) {
        // The same condition evaluated per row: EXISTS by a correlated count, IN against s's values written out.
        final var counted = EXISTS.matcher(NOT_EXISTS.matcher(sql).replaceAll(match -> Matcher.quoteReplacement(
                "(SELECT COUNT(*) FROM s WHERE " + match.group(1) + ") = 0")))
                .replaceAll(match -> Matcher.quoteReplacement("(SELECT COUNT(*) FROM s WHERE " + match.group(1)
                        + ") > 0"));
        // s's keys written out, its NULL with them.
        final var want = rows(counted.replace("(SELECT k FROM s)", "(1, 3, 5, 6, 8, 13, 21, 34, NULL)"));
        // NOT IN over a NULL keeps no row; every other case keeps some.
        assertEquals(sql.contains("NOT IN"), want.isEmpty(), label);
        assertEquals(want, rows(sql), sql);
    }

    @Test
    void testAPaddedOrFULLSideKeepsTheSemiJoinAbove() {
        for (final var form : List.of(
                List.of("SELECT o.k FROM o LEFT JOIN c ON c.id = o.c WHERE c.id IN (SELECT k FROM s)",
                        "HashJoin left"),
                List.of("SELECT o.k FROM o FULL JOIN c ON c.id = o.c WHERE o.k IN (SELECT k FROM s)",
                        "HashJoin full"))) {
            final var text = plan(form.getFirst());
            assertTrue(depth(text, "semi") < depth(text, form.get(1)), text);
        }
    }

    // An unqualified USING key reads the merged key, the left side's.
    @Test
    void testAnUnqualifiedUSINGKeyMovesBelowToTheLeftSide() {
        final var sql = "SELECT o.k FROM o JOIN s x USING (k) WHERE k IN (SELECT id FROM c)";
        final var text = plan(sql);
        assertTrue(depth(text, "semi") > depth(text, "inner"), text);
        assertEquals(List.of("1", "3"), rows(sql));
        final var right = "SELECT x.k FROM o RIGHT JOIN s x USING (k) WHERE k IN (SELECT id FROM c)";
        final var padded = plan(right);
        assertTrue(depth(padded, "semi") > depth(padded, "HashJoin right"), padded);
        assertEquals(List.of("1", "3"), rows(right));
    }

    // A semi join reading a column of each side stays above the join.
    @Test
    void testAnEXISTSCorrelatedToBothSidesStaysAbove() {
        final var sql = "SELECT c.n, o.k FROM c JOIN o ON c.id = o.c "
                + "WHERE EXISTS (SELECT 1 FROM s WHERE s.k = o.k AND s.k = c.id)";
        final var text = plan(sql);
        assertTrue(depth(text, "semi") < depth(text, "inner"), text);
        assertEquals(List.of("c1|1", "c3|3"), rows(sql));
    }
}

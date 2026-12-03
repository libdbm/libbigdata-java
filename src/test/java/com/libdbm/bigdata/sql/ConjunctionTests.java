package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.function.Predicate;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * AND evaluates its right side only on the rows its left does not make FALSE, and each row keeps its three-valued
 * result, seen through NOT, which turns UNKNOWN into UNKNOWN and FALSE into TRUE. A right side that would fail on a
 * row the left makes FALSE is not evaluated there, in every clause, in memory and spilled.
 */
class ConjunctionTests {

    private static final List<Map<String, Object>> ROWS = rows();

    private SQLEngine engine;

    private static List<Map<String, Object>> rows() {
        final var random = new Random(152);
        final var out = new ArrayList<Map<String, Object>>();
        final String[] texts = {"x", "X", "y", "xy"};
        for (var i = 0; i < 3000; i++) {
            final var row = new HashMap<String, Object>();
            row.put("a", random.nextInt(9) == 0 ? null : (long) random.nextInt(40));
            row.put("s", random.nextInt(9) == 0 ? null : texts[i % 4]);
            row.put("v", i * 0.5);
            out.add(row);
        }
        return out;
    }

    /**
     * {@code a < 4 AND UPPER(s) = 'X'} in three-valued logic.
     */
    private static Boolean both(final Map<String, Object> row) {
        final var a = (Long) row.get("a");
        final var s = (String) row.get("s");
        final Boolean left = a == null ? null : a < 4;
        final Boolean right = s == null ? null : s.equalsIgnoreCase("X");
        if (Boolean.FALSE.equals(left) || Boolean.FALSE.equals(right)) {
            return false;
        }
        if (left == null || right == null) {
            return null;
        }
        return true;
    }

    private static SQLEngine small(final long threshold) {
        final var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(threshold).build()));
        final var t = new ArrayList<Map<String, Object>>();
        final var u = new ArrayList<Map<String, Object>>();
        for (var i = 1L; i <= 6; i++) {
            t.add(Map.of("id", i, "g", i % 2));
            u.add(Map.of("tid", i));
        }
        ok(engine.register("t", ok(Table.rows("t", t))));
        ok(engine.register("u", ok(Table.rows("u", u))));
        return engine;
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", ok(Table.rows("t", ROWS))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    @Test
    void testANDGivesEveryRowItsThreeValuedResult() {
        final Map<String, Predicate<Boolean>> cases = Map.of("a < 4 AND UPPER(s) = 'X'", Boolean.TRUE::equals,
                "NOT (a < 4 AND UPPER(s) = 'X')", Boolean.FALSE::equals,
                "(a < 4 AND UPPER(s) = 'X') IS NULL", value -> value == null);
        for (final var each : cases.entrySet()) {
            final var table = ok(engine.execute("SELECT COUNT(*) AS c, SUM(v) AS t FROM t WHERE " + each.getKey()));
            final var kept = ROWS.stream().filter(row -> each.getValue().test(both(row))).toList();
            final var sum = kept.stream().mapToDouble(row -> (Double) row.get("v")).sum();
            assertEquals(Arrays.asList((long) kept.size(), kept.isEmpty() ? null : sum),
                    new ArrayList<>(table.row(0).values()), each.getKey());
        }
    }

    // The right side is not evaluated on a FALSE row.

    @Test
    void testAGroupedAggregateOverANarrowedFilter() {
        final var table = ok(engine.execute("SELECT a, COUNT(*) AS c FROM t WHERE a < 4 AND LOWER(s) = 'x' "
                + "GROUP BY a ORDER BY a"));
        final var want = new TreeMap<Long, Long>();
        for (final var row : ROWS) {
            final var a = (Long) row.get("a");
            final var s = (String) row.get("s");
            if (a != null && a < 4 && s != null && s.equalsIgnoreCase("x")) {
                want.merge(a, 1L, Long::sum);
            }
        }
        final var got = new TreeMap<Long, Long>();
        for (final var row : table.rows()) {
            got.put((Long) row.get("a"), (Long) row.get("c"));
        }
        assertEquals(want, got);
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1})
    void testTheRightSideIsNotEvaluatedWhereTheLeftIsFalseInEveryClause(final long threshold) {
        try (var fixture = small(threshold)) {
            assertEquals(List.of(List.of(1L), List.of(2L), List.of(3L), List.of(5L), List.of(6L)),
                    JoinTests.values(fixture, "SELECT id FROM t WHERE id <> 4 AND 1/(id-4) > -100 ORDER BY id"));
            assertEquals(List.of(List.of(true), List.of(true), List.of(true), List.of(false), List.of(true),
                    List.of(true)),
                    JoinTests.values(fixture, "SELECT id <> 4 AND 1/(id-4) > -100 AS a FROM t "
                            + "ORDER BY id"));
            assertEquals(List.of(List.of(1L), List.of(1L), List.of(1L), List.of(0L), List.of(1L), List.of(1L)),
                    JoinTests.values(fixture, "SELECT CASE WHEN id <> 4 AND 1/(id-4) > -100 THEN 1 ELSE 0 END AS a "
                            + "FROM t ORDER BY id"));
            assertEquals(List.of(List.of(1L, 3L)), JoinTests.values(fixture, "SELECT g, COUNT(*) AS c FROM t "
                    + "GROUP BY g HAVING g <> 0 AND 1/g > 0 ORDER BY g"));
            assertEquals(List.of(List.of(1L), List.of(2L), List.of(3L), List.of(5L), List.of(6L)),
                    JoinTests.values(fixture, "SELECT t.id FROM t JOIN u ON t.id = u.tid AND t.id <> 4 "
                            + "AND 1/(t.id-4) > -100 ORDER BY t.id"));
            assertEquals(List.of(List.of(5L)), JoinTests.values(fixture, "SELECT COUNT(*) FILTER (WHERE id <> 4 "
                    + "AND 1/(id-4) > -100) AS c FROM t"));
            assertEquals(List.of(List.of(4L)), JoinTests.values(fixture, "SELECT id FROM t "
                    + "WHERE NOT (id <> 4 AND 1/(id-4) > -100) ORDER BY id"));
        }
    }

    @Test
    void testARowTheLeftLeavesTRUEOrUNKNOWNStillEvaluatesTheRight() {
        try (var fixture = small(0)) {
            for (final var sql : List.of("SELECT id FROM t WHERE id = 4 AND 1/(id-4) > -100",
                    "SELECT (CASE WHEN id = 4 THEN NULL ELSE FALSE END) AND 1/(id-4) > -100 AS a FROM t")) {
                failsWith(fixture.execute(sql), Kind.INVALID, "division by zero");
            }
        }
    }
}

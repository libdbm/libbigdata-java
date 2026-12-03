package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Join conditions beyond the key equalities, in memory: a key equality plus a residual, a correlated subquery with a
 * non-equality condition and a join with no equality (nested loop), each join type checked against a nested-loop
 * oracle over random keys and values with NULLs. Each test loops over the join types (and conditions).
 */
class JoinResidualTests {

    private final Random keyed = new Random(7);
    private final Table kl = side("l", numbers(keyed, 600, 20, 8), numbers(keyed, 600, 50, 8), 0);
    private final Table kr = side("r", numbers(keyed, 500, 20, 8), numbers(keyed, 500, 50, 8), 1000);
    private final Random correlated = new Random(11);
    private final Table cl = side("l", numbers(correlated, 400, 15, 8), numbers(correlated, 400, 40, 8), 0);
    private final Table cr = side("r", numbers(correlated, 300, 15, 8), numbers(correlated, 300, 40, 8), 1000);
    private final Random looped = new Random(3);
    private final Table nl = side("l", numbers(looped, 150, 10, 9), numbers(looped, 150, 60, 9), 0);
    private final Table nr = side("r", numbers(looped, 120, 10, 9), numbers(looped, 120, 60, 9), 1000);
    private SQLEngine engine;

    /**
     * A table of {@code id} (unique from {@code start}), {@code k} (a key) and {@code v}, both nullable.
     */
    static Table side(final String name, final List<Long> keys, final List<Long> values, final long start) {
        final var ids = new ArrayList<Long>();
        for (var i = 0; i < keys.size(); i++) {
            ids.add(start + i);
        }
        return ok(Table.of(name, List.of(ok(IntegerColumn.of("id", DataType.INT64, ids, false)),
                ok(IntegerColumn.of("k", DataType.INT64, keys, true)),
                ok(IntegerColumn.of("v", DataType.INT64, values, true))),
                new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("k", DataType.INT64, true),
                        Field.of("v", DataType.INT64, true)))));
    }

    // a key equality plus a residual

    static List<Long> numbers(final Random random, final int n, final int range, final int odds) {
        final var out = new ArrayList<Long>(n);
        for (var i = 0; i < n; i++) {
            out.add(random.nextInt(odds) == 0 ? null : (long) random.nextInt(range));
        }
        return out;
    }

    /**
     * The pairs {@code l.id,r.id} of {@code type} over the two tables for ON {@code on}, by nested loop.
     */
    static List<String> brute(final String type, final Table l, final Table r, final On on) {
        final var out = new ArrayList<String>();
        final var matchedRight = new HashSet<Integer>();
        for (var i = 0; i < l.size(); i++) {
            var matched = false;
            for (var j = 0; j < r.size(); j++) {
                if (on.test(at(l, "k", i), at(l, "v", i), at(r, "k", j), at(r, "v", j))) {
                    matched = true;
                    matchedRight.add(j);
                    if (Set.of("INNER", "LEFT", "RIGHT", "FULL").contains(type)) {
                        out.add(at(l, "id", i) + "," + at(r, "id", j));
                    }
                }
            }
            if (!matched && (type.equals("LEFT") || type.equals("FULL"))) {
                out.add(at(l, "id", i) + ",null");
            }
            if (matched && type.equals("SEMI") || !matched && type.equals("ANTI")) {
                out.add(String.valueOf(at(l, "id", i)));
            }
        }
        if (type.equals("RIGHT") || type.equals("FULL")) {
            for (var j = 0; j < r.size(); j++) {
                if (!matchedRight.contains(j)) {
                    out.add("null," + at(r, "id", j));
                }
            }
        }
        out.sort(null);
        return out;
    }

    private static Long at(final Table table, final String column, final int row) {
        return (Long) table.column(column).value().orElseThrow().value(row);
    }

    /**
     * The pairs for {@code ON l.k = r.k AND keep}.
     */
    static List<String> expected(final String type, final Table l, final Table r, final On keep) {
        return brute(type, l, r, (lk, lv, rk, rv) -> lk != null && lk.equals(rk) && keep.test(lk, lv, rk, rv));
    }

    static List<String> pairs(final SQLEngine engine, final String type, final String on) {
        final var table = ok(engine.execute("SELECT l.id AS li, r.id AS ri FROM l " + type + " JOIN r ON " + on));
        final var out = new ArrayList<String>();
        for (final Map<String, Object> row : table.rows()) {
            out.add(row.get("li") + "," + row.get("ri"));
        }
        out.sort(null);
        return out;
    }

    static boolean less(final Long a, final Long b) {
        return a != null && b != null && a < b;
    }

    /**
     * The sorted ids of the rows of {@code l} that {@code where} keeps.
     */
    static List<String> ids(final SQLEngine engine, final String where) {
        final var table = ok(engine.execute("SELECT l.id AS li FROM l WHERE " + where));
        final var out = new ArrayList<String>();
        for (final Map<String, Object> row : table.rows()) {
            out.add(String.valueOf(row.get("li")));
        }
        out.sort(null);
        return out;
    }

    /**
     * {@code l.k NOT IN S}, S the k of the r rows with r.v > l.v, is TRUE for an empty S, else when l.k is not NULL,
     * not in S and S holds no NULL.
     *
     * @param l the outer rows
     * @param r the subquery's rows
     * @return the ids of the l rows it keeps, sorted
     */
    static List<String> notIn(final Table l, final Table r) {
        final var out = new ArrayList<String>();
        for (var i = 0; i < l.size(); i++) {
            final var k = at(l, "k", i);
            final var v = at(l, "v", i);
            final var values = new ArrayList<Long>();
            for (var j = 0; j < r.size(); j++) {
                if (less(v, at(r, "v", j))) {
                    values.add(at(r, "k", j));
                }
            }
            if (values.isEmpty() || k != null && !values.contains(k) && !values.contains(null)) {
                out.add(String.valueOf(at(l, "id", i)));
            }
        }
        out.sort(null);
        return out;
    }

    // a correlated subquery with a non-equality condition

    @AfterEach
    void teardown() {
        if (engine != null) {
            engine.close();
        }
    }

    private SQLEngine open(final Table l, final Table r, final EngineOptions options) {
        engine = ok(SQLEngine.open(options));
        ok(engine.register("l", l));
        ok(engine.register("r", r));
        return engine;
    }

    @Test
    void testEachTypeInMemory() {
        final var engine = open(kl, kr, EngineOptions.defaults());
        for (final var type : List.of("INNER", "LEFT", "RIGHT", "FULL")) {
            assertEquals(expected(type, kl, kr, (lk, lv, rk, rv) -> less(lv, rv)),
                    pairs(engine, type, "l.k = r.k AND l.v < r.v"), type);
        }
    }

    @Test
    void testAResidualEveryCandidateFailsLeavesOuterRowsPadded() {
        final var engine = open(kl, kr, EngineOptions.defaults());
        assertEquals(expected("LEFT", kl, kr, (lk, lv, rk, rv) -> false),
                pairs(engine, "LEFT", "l.k = r.k AND l.v > 1000"));
    }

    @Test
    void testAResidualOnOneSideOnly() {
        final var engine = open(kl, kr, EngineOptions.defaults());
        assertEquals(expected("FULL", kl, kr, (lk, lv, rk, rv) -> rv != null && rv > 25),
                pairs(engine, "FULL", "l.k = r.k AND r.v > 25"));
    }

    @Test
    void testAnInnerJoinWithAResidualMatchesItsFilterForm() {
        final var engine = open(kl, kr, EngineOptions.defaults());
        final var filtered = ok(engine.execute("SELECT l.id AS li, r.id AS ri FROM l JOIN r ON l.k = r.k "
                + "WHERE l.v < r.v"));
        final var expected = new ArrayList<String>();
        for (final var row : filtered.rows()) {
            expected.add(row.get("li") + "," + row.get("ri"));
        }
        expected.sort(null);
        assertEquals(expected, pairs(engine, "INNER", "l.k = r.k AND l.v < r.v"));
    }

    @Test
    void testEXISTSInMemory() {
        final var engine = open(cl, cr, EngineOptions.defaults());
        assertEquals(expected("SEMI", cl, cr, (lk, lv, rk, rv) -> less(lv, rv)),
                ids(engine, "EXISTS (SELECT 1 FROM r WHERE r.k = l.k AND r.v > l.v)"));
    }

    @Test
    void testNOTEXISTSInMemory() {
        final var engine = open(cl, cr, EngineOptions.defaults());
        assertEquals(expected("ANTI", cl, cr, (lk, lv, rk, rv) -> less(lv, rv)),
                ids(engine, "NOT EXISTS (SELECT 1 FROM r WHERE r.k = l.k AND r.v > l.v)"));
    }

    // a join with no equality (nested loop)

    @Test
    void testINInMemory() {
        final var engine = open(cl, cr, EngineOptions.defaults());
        assertEquals(expected("SEMI", cl, cr, (lk, lv, rk, rv) -> less(lv, rv)),
                ids(engine, "l.k IN (SELECT r.k FROM r WHERE r.v > l.v)"));
    }

    /**
     * NOT IN with such a condition, in memory, through a mark join.
     */
    @Test
    void testNOTINWithSuchAConditionInMemory() {
        final var engine = open(cl, cr, EngineOptions.defaults());
        assertEquals(notIn(cl, cr), ids(engine, "l.k NOT IN (SELECT r.k FROM r WHERE r.v > l.v)"));
    }

    @Test
    void testEachTypeOnEachConditionInMemory() {
        final var engine = open(nl, nr, EngineOptions.defaults());
        final Map<String, On> cases = Map.of(
                "l.v BETWEEN r.v - 2 AND r.v + 2", (lk, lv, rk, rv) -> lv != null && rv != null && lv >= rv - 2
                        && lv <= rv + 2,
                "l.v < r.v", (lk, lv, rk, rv) -> less(lv, rv),
                "l.k = r.k OR l.v = r.v", (lk, lv, rk, rv) -> lk != null && lk.equals(rk) || lv != null
                        && lv.equals(rv));
        for (final var entry : cases.entrySet()) {
            for (final var type : List.of("INNER", "LEFT", "RIGHT", "FULL")) {
                assertEquals(brute(type, nl, nr, entry.getValue()), pairs(engine, type, entry.getKey()),
                        type + " ON " + entry.getKey());
            }
        }
    }

    @Test
    void testEXISTSWithOnlyANonEquality() {
        final var engine = open(nl, nr, EngineOptions.defaults());
        assertEquals(brute("SEMI", nl, nr, (lk, lv, rk, rv) -> less(lv, rv)),
                ids(engine, "EXISTS (SELECT 1 FROM r WHERE r.v > l.v)"));
    }

    @Test
    void testNOTEXISTSWithOnlyANonEquality() {
        final var engine = open(nl, nr, EngineOptions.defaults());
        assertEquals(brute("ANTI", nl, nr, (lk, lv, rk, rv) -> less(lv, rv)),
                ids(engine, "NOT EXISTS (SELECT 1 FROM r WHERE r.v > l.v)"));
    }

    @Test
    void testComparingMoreThanMaxJoinPairsPairsIsALimit() {
        final var capped = open(nl, nr, EngineOptions.builder().maxJoinPairs(1000L).build());
        failsWith(capped.execute("SELECT * FROM l JOIN r ON l.v < r.v"), Kind.LIMIT, "maxJoinPairs");
        capped.close();
        final var open = open(nl, nr, EngineOptions.builder().unbounded(true).build());
        ok(open.execute("SELECT * FROM l JOIN r ON l.v < r.v"));
    }

    /**
     * A condition over each side's {@code k} and {@code v}, any of them null.
     */
    interface On {
        boolean test(Long lk, Long lv, Long rk, Long rv);
    }
}

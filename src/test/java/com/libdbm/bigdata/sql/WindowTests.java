package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;

import static com.libdbm.bigdata.sql.Results.err;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Ranking functions, aggregates over partitions and frames, and the value functions. The table is 400 rows of
 * partitions {@code k} (some NULL), orders {@code o} with ties and NULLs and values {@code v}, drawn from a generator
 * with a fixed seed; each test checks against what it computes from those rows.
 */
class WindowTests {

    /**
     * The table: {@code k} in 0 to 5 or NULL, {@code o} in 0 to 11 or NULL, {@code v} in 0 to 99 or NULL.
     */
    private static final List<Map<String, Object>> ROWS = rows();
    @TempDir
    Path directory;

    private static List<Map<String, Object>> rows() {
        final var random = new Random(133);
        final var out = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 400; i++) {
            final var row = new HashMap<String, Object>();
            row.put("id", (long) i);
            row.put("k", random.nextInt(9) == 0 ? null : (long) random.nextInt(6));
            row.put("o", random.nextInt(7) == 0 ? null : (long) random.nextInt(12));
            row.put("v", random.nextInt(5) == 0 ? null : (long) random.nextInt(100));
            out.add(row);
        }
        return out;
    }

    /**
     * A row's partition key.
     */
    private static Long k(final Map<String, Object> row) {
        return (Long) row.get("k");
    }

    /**
     * A row's order key.
     */
    private static Long o(final Map<String, Object> row) {
        return (Long) row.get("o");
    }

    /**
     * Two rows by their order key, NULLS LAST.
     */
    private static int order(final Map<String, Object> a, final Map<String, Object> b) {
        final var x = o(a);
        final var y = o(b);
        if (x == null || y == null) {
            return x == y ? 0 : x == null ? 1 : -1;
        }
        return x.compareTo(y);
    }

    /**
     * The rows of {@code row}'s partition, in table order.
     */
    private static List<Map<String, Object>> partition(final Map<String, Object> row) {
        return ROWS.stream().filter(other -> Objects.equals(k(other), k(row))).toList();
    }

    /**
     * Each row's values by their definition, by id.
     */
    private static Map<Long, List<Object>> expected() {
        final var out = new HashMap<Long, List<Object>>();
        for (final var row : ROWS) {
            final var part = partition(row);
            final var n = part.size();
            final var before = part.stream().filter(x -> order(x, row) < 0).count();
            final var peers = part.stream().filter(x -> order(x, row) == 0).count();
            final var distinct = part.stream().filter(x -> order(x, row) < 0).map(WindowTests::o).distinct().count();
            final var values = part.stream().filter(x -> order(x, row) <= 0).map(x -> (Long) x.get("v"))
                    .filter(Objects::nonNull).toList();
            final var whole = part.stream().map(x -> (Long) x.get("v")).filter(Objects::nonNull).toList();
            // Rows sorted by (o, id): ROW_NUMBER and NTILE need a total order.
            final var sorted = new ArrayList<>(part);
            sorted.sort((a, b) -> {
                final var c = order(a, b);
                return c != 0 ? c : Long.compare((Long) a.get("id"), (Long) b.get("id"));
            });
            final long index = sorted.indexOf(row);
            final long q = n / 3;
            final long larger = n % 3;
            final var cut = larger * (q + 1);
            final var ntile = q == 0 ? index + 1 : index < cut ? index / (q + 1) + 1 : (index - cut) / q + larger + 1;
            out.put((Long) row.get("id"), Arrays.asList(index + 1, before + 1, distinct + 1,
                    n > 1 ? (double) before / (n - 1) : 0.0, (double) (before + peers) / n, ntile,
                    values.isEmpty() ? null : values.stream().mapToLong(Long::longValue).sum(), (long) n,
                    whole.isEmpty() ? null : whole.stream().mapToLong(Long::longValue).max().getAsLong(),
                    (long) values.size()));
        }
        return out;
    }

    @Test
    void testEachFunctionMatchesItsDefinitionInMemoryAndSpilled() {
        final var query = "SELECT id, ROW_NUMBER() OVER (PARTITION BY k ORDER BY o, id) AS rn, RANK() OVER "
                + "(PARTITION BY k ORDER BY o) AS rk, DENSE_RANK() OVER (PARTITION BY k ORDER BY o) AS dr, "
                + "PERCENT_RANK() OVER (PARTITION BY k ORDER BY o) AS pr, CUME_DIST() OVER (PARTITION BY k ORDER BY "
                + "o) AS cd, NTILE(3) OVER (PARTITION BY k ORDER BY o, id) AS nt, SUM(v) OVER (PARTITION BY k ORDER "
                + "BY o) AS s, COUNT(*) OVER (PARTITION BY k) AS c, MAX(v) OVER (PARTITION BY k) AS m, COUNT(v) OVER "
                + "(PARTITION BY k ORDER BY o) AS cv FROM t ORDER BY id";
        final var want = expected();
        for (final var options : List.of(EngineOptions.defaults(),
                EngineOptions.builder().threshold(1024).directory(directory).build(),
                EngineOptions.builder().threshold(1024).memory(4096L).directory(directory).build())) {
            final var engine = ok(SQLEngine.open(options));
            try {
                ok(engine.register("t", ok(Table.rows("t", ROWS))));
                for (final var row : ok(engine.execute(query)).rows()) {
                    final var got = new ArrayList<Object>();
                    row.values().stream().skip(1).forEach(value -> got.add(value instanceof Decimal decimal
                            ? Math.round(decimal.toDouble()) : value));
                    assertEquals(want.get((Long) row.get("id")), got, "id " + row.get("id"));
                }
            } finally {
                engine.close();
            }
        }
    }

    @Test
    @Timeout(120)
    void testAPartitionPastItsBudgetSpillsAndAnswersTheSame() throws IOException {
        final var n = 150000L;
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0L; i < n; i++) {
            rows.add(Map.of("i", i, "g", i % 3));
        }
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(4096).directory(directory).build()))) {
            ok(engine.register("b", ok(Table.rows("b", rows))));
            final var row = ok(engine.execute("SELECT MAX(c) AS c, MAX(r) AS r, MAX(s) AS s, MIN(d) AS d FROM "
                    + "(SELECT COUNT(*) OVER () AS c, ROW_NUMBER() OVER (ORDER BY i) AS r, SUM(i) OVER (ORDER BY i) "
                    + "AS s, CUME_DIST() OVER (ORDER BY g) AS d FROM b) z")).rows().getFirst();
            assertEquals(n, row.get("c"));
            assertEquals(n, row.get("r"));
            assertEquals(String.valueOf(n * (n - 1) / 2), String.valueOf(row.get("s")));
            assertEquals(1.0 / 3, (Double) row.get("d"), 1e-9);
            assertEquals(0, SortSpillTests.files(directory));
        }
    }

    /**
     * A named window's expressions are bound, pre-evaluated and depth-checked as an inline window's are.
     */
    @Test
    void testANamedWindowIsWalkedAsAnInlineOneIs() {
        try (var engine = ok(SQLEngine.open(EngineOptions.defaults()))) {
            final var values = "(VALUES (1, 1), (2, 1), (3, 2)) v(x, g)";
            assertEquals("[1, 3, 3]", ok(engine.execute("SELECT SUM(x) OVER w AS s FROM " + values
                    + " WINDOW w AS (PARTITION BY g * $1 ORDER BY x) ORDER BY x", List.of(1), ScanOptions.defaults(),
                    null)).column(0).values().toString());
            assertEquals("[1, 3, 3]", ok(engine.execute("SELECT SUM(x) OVER w AS s FROM " + values
                    + " WINDOW w AS (PARTITION BY g * (SELECT 1) ORDER BY x) ORDER BY x")).column(0).values()
                    .toString());
            failsWith(engine.execute("SELECT SUM(x) OVER w AS s FROM " + values + " WINDOW w AS (PARTITION BY g"
                    + " + 1".repeat(5000) + " ORDER BY x)"), Kind.INVALID, "nests deeper than 4096 levels");
            // A DISTINCT ON key's uncorrelated subquery is evaluated once, before planning, not joined.
            final var plan = ok(engine.execute("EXPLAIN SELECT DISTINCT ON ((SELECT 1)) x FROM " + values)).rows()
                    .toString();
            assertFalse(plan.contains("__scalar"), plan);
        }
    }

    /**
     * How windows are planned.
     */
    @Nested
    class Planning {

        private SQLEngine engine;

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
        void testGroupsExcludeAndIgnoreNullsAreRejectedByName() {
            final var cases = List.of(
                    List.of("SELECT SUM(x) OVER (ORDER BY x GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM "
                            + "(VALUES (1)) v(x)", "GROUPS"),
                    List.of("SELECT SUM(x) OVER (ORDER BY x ROWS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE "
                            + "CURRENT ROW) FROM (VALUES (1)) v(x)", "EXCLUDE"),
                    List.of("SELECT FIRST_VALUE(x IGNORE NULLS) OVER (ORDER BY x) FROM (VALUES (1)) v(x)",
                            "IGNORE NULLS"));
            for (final var test : cases) {
                failsWith(engine.execute(test.getFirst()), Kind.INVALID, test.get(1));
            }
        }

        /**
         * The physical steps of {@code EXPLAIN sql}, each without its indent.
         */
        private List<String> physical(final String sql) {
            return ok(engine.execute("EXPLAIN " + sql)).rows().stream().filter(row -> row.get("plan").equals(
                    "physical")).map(row -> ((String) row.get("step")).stripLeading()).toList();
        }

        /**
         * Two windows over one partition share a sort; another partition, or an order no prefix of it, sorts again.
         */
        @Test
        void testTwoWindowsOverOnePartitionShareASort() {
            final var steps = physical("SELECT RANK() OVER (PARTITION BY k ORDER BY o), ROW_NUMBER() OVER "
                    + "(PARTITION BY k ORDER BY o, id) FROM t");
            assertEquals(2, steps.stream().filter(step -> step.startsWith("Window")).count());
            assertEquals(1, steps.stream().filter(step -> step.startsWith("Sort")).count());
            assertEquals(2, physical("SELECT RANK() OVER (PARTITION BY k ORDER BY o), ROW_NUMBER() OVER "
                    + "(PARTITION BY o ORDER BY id) FROM t").stream().filter(step -> step.startsWith("Sort")).count());
            assertEquals(2, physical("SELECT RANK() OVER (PARTITION BY k ORDER BY o DESC), ROW_NUMBER() OVER "
                    + "(PARTITION BY k ORDER BY o, id) FROM t").stream().filter(step -> step.startsWith("Sort"))
                    .count());
        }

        /**
         * A filter on another column has no step below the window, and the pushed filter keeps whole partitions, so
         * the numbers are those of the partition.
         */
        @Test
        void testAFilterOnThePartitionKeysAloneRunsBelow() {
            final var inner = "SELECT id, k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY id) AS rn FROM t";
            final var pushed = physical("SELECT id FROM (" + inner + ") s WHERE k = 1");
            final var window = pushed.indexOf(pushed.stream().filter(step -> step.startsWith("Window")).findFirst()
                    .orElseThrow());
            assertTrue(pushed.subList(window, pushed.size()).stream().anyMatch(step -> step.startsWith(
                    "Filter (t.k = 1)")));
            // A filter on any other column stays above: it changes the numbering.
            final var kept = physical("SELECT id FROM (" + inner + ") s WHERE v > 50");
            final var below = kept.indexOf(kept.stream().filter(step -> step.startsWith("Window")).findFirst()
                    .orElseThrow());
            assertTrue(kept.subList(below, kept.size()).stream().noneMatch(step -> step.startsWith("Filter")));
            final var numbers = new HashMap<Object, Object>();
            ok(engine.execute(inner + " ORDER BY id")).rows().forEach(row -> numbers.put(row.get("id"), row.get("rn")));
            for (final var row : ok(engine.execute("SELECT id, rn FROM (" + inner + ") s WHERE v > 50 ORDER BY id"))
                    .rows()) {
                assertEquals(numbers.get(row.get("id")), row.get("rn"));
            }
            for (final var row : ok(engine.execute("SELECT id, rn FROM (" + inner + ") s WHERE k = 1 ORDER BY id"))
                    .rows()) {
                assertEquals(numbers.get(row.get("id")), row.get("rn"));
            }
        }

        @Test
        void testAWindowOverAGroupedQuery() {
            final var result = ok(engine.execute("SELECT k, COUNT(*) AS n, RANK() OVER (ORDER BY COUNT(*) DESC) AS r "
                    + "FROM t WHERE k IS NOT NULL GROUP BY k ORDER BY r, k"));
            final var counts = new HashMap<Long, Long>();
            for (final var row : ROWS) {
                if (row.get("k") instanceof Long key) {
                    counts.merge(key, 1L, Long::sum);
                }
            }
            assertEquals(counts.size(), result.rows().size());
            for (final var row : result.rows()) {
                final var n = (Long) row.get("n");
                assertEquals(counts.values().stream().filter(count -> count > n).count() + 1, row.get("r"));
            }
        }

        @Test
        void testAWindowWhereItMayNotBeIsAnError() {
            final var cases = List.of(
                    List.of("SELECT id FROM t WHERE ROW_NUMBER() OVER () > 1", "not allowed here"),
                    List.of("SELECT SUM(ROW_NUMBER() OVER ()) OVER () FROM t", "nested"),
                    List.of("SELECT COUNT(DISTINCT v) OVER () FROM t", "DISTINCT"),
                    List.of("SELECT NTILE(0) OVER (ORDER BY id) FROM t", "above 0"));
            for (final var test : cases) {
                final var error = err(engine.execute(test.getFirst()));
                assertTrue(error.message().contains(test.get(1)),
                        () -> test.getFirst() + ": " + error);
            }
        }
    }

    /**
     * Frames, value functions, QUALIFY and WINDOW.
     */
    @Nested
    class FramesValueFunctionsQualifyAndWindow {

        private SQLEngine engine;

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
        void testROWSFramesAndTheValueFunctionsMatchTheirDefinition() {
            for (final var pair : List.of(List.of(1, 1), List.of(0, 2), List.of(3, 0), List.of(2, 5))) {
                final int p = pair.getFirst();
                final int f = pair.get(1);
                final var result = ok(engine.execute("SELECT id, SUM(v) OVER w AS s, MIN(v) OVER w AS lo, "
                        + "MAX(v) OVER w AS hi, COUNT(v) OVER w AS c, FIRST_VALUE(v) OVER w AS fv, "
                        + "LAST_VALUE(v) OVER w AS lv, NTH_VALUE(v, 2) OVER w AS nv, LAG(v, " + p + ", -1) OVER "
                        + "(PARTITION BY k ORDER BY id) AS lg, LEAD(v, " + f + ") OVER (PARTITION BY k ORDER BY id) "
                        + "AS ld FROM t WINDOW w AS (PARTITION BY k ORDER BY id ROWS BETWEEN " + p + " PRECEDING AND "
                        + f + " FOLLOWING) ORDER BY id"));
                final var got = new HashMap<Long, List<Object>>();
                for (final var row : result.rows()) {
                    final var values = new ArrayList<Object>();
                    row.values().stream().skip(1).forEach(value -> values.add(value instanceof Decimal decimal
                            ? Math.round(decimal.toDouble()) : value));
                    got.put((Long) row.get("id"), values);
                }
                for (final var row : ROWS) {
                    // The partition in id order, as the table holds it.
                    final var part = partition(row);
                    final var at = part.indexOf(row);
                    final var frame = part.subList(Math.max(0, at - p), Math.min(part.size(), at + f + 1));
                    final var values = frame.stream().map(x -> (Long) x.get("v")).toList();
                    final var present = values.stream().filter(Objects::nonNull).toList();
                    final var lag = at - p >= 0 ? part.get(at - p).get("v") : (Object) (-1L);
                    final var lead = at + f < part.size() ? part.get(at + f).get("v") : null;
                    assertEquals(Arrays.asList(
                            present.isEmpty() ? null : present.stream().mapToLong(Long::longValue).sum(),
                            present.isEmpty() ? null : present.stream().mapToLong(Long::longValue).min().getAsLong(),
                            present.isEmpty() ? null : present.stream().mapToLong(Long::longValue).max().getAsLong(),
                            (long) present.size(), values.getFirst(), values.getLast(),
                            values.size() > 1 ? values.get(1) : null, lag, lead), got.get((Long) row.get("id")),
                            "id " + row.get("id") + ", " + p + " PRECEDING, " + f + " FOLLOWING");
                }
            }
        }

        @Test
        void testQUALIFYFiltersByAWindowAndNamesSELECTAliases() {
            final var last = ok(engine.execute("SELECT k, id, ROW_NUMBER() OVER (PARTITION BY k ORDER BY id DESC) AS "
                    + "rn FROM t QUALIFY rn = 1 ORDER BY k NULLS LAST"));
            final var top = new HashMap<Long, Long>();
            for (final var row : ROWS) {
                top.merge(k(row), (Long) row.get("id"), Math::max);
            }
            final var want = new ArrayList<Object>();
            top.keySet().stream().filter(Objects::nonNull).sorted().forEach(key -> want.add(top.get(key)));
            want.add(top.get(null));
            final var got = new ArrayList<Object>();
            last.rows().forEach(row -> got.add(row.get("id")));
            assertEquals(want, got);
        }

        @Test
        @Timeout(120)
        void testAGeneralFrameOverASpilledPartition() {
            final var n = 150000L;
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = 0L; i < n; i++) {
                rows.add(Map.of("i", i));
            }
            try (var spilled = ok(SQLEngine.open(EngineOptions.builder().threshold(4096).directory(directory)
                    .build()))) {
                ok(spilled.register("b", ok(Table.rows("b", rows))));
                final var row = ok(spilled.execute("SELECT SUM(s) AS t, MAX(l) AS l FROM (SELECT SUM(i) OVER (ORDER "
                        + "BY i ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS s, LAG(i) OVER (ORDER BY i) AS l FROM b) "
                        + "z")).rows().getFirst();
                // Each i counts three times but the two ends twice.
                final var total = 3 * (n * (n - 1) / 2) - (n - 1);
                assertEquals(String.valueOf(total), String.valueOf(row.get("t")));
                assertEquals(n - 2, row.get("l"));
            }
        }

        /**
         * An alias inside a QUALIFY window's ORDER BY reads its item.
         */
        @Test
        void testQUALIFYNamesAnAliasInsideItsWindow() {
            final var result = ok(engine.execute("SELECT k, COUNT(*) AS n FROM t WHERE k IS NOT NULL GROUP BY k "
                    + "QUALIFY RANK() OVER (ORDER BY n DESC) = 1"));
            final var counts = new HashMap<Long, Long>();
            ROWS.stream().filter(row -> k(row) != null).forEach(row -> counts.merge(k(row), 1L, Long::sum));
            final var most = counts.values().stream().mapToLong(Long::longValue).max().getAsLong();
            assertEquals(counts.values().stream().filter(count -> count == most).count(), result.rows().size());
            result.rows().forEach(row -> assertEquals(most, row.get("n")));
        }

        @Test
        void testANamedWindowExtendsWithORDERBYNotPARTITIONBY() {
            final var named = ok(engine.execute("SELECT id, SUM(v) OVER (w ORDER BY id) AS s FROM t "
                    + "WINDOW w AS (PARTITION BY k) ORDER BY id"));
            final var written = ok(engine.execute("SELECT id, SUM(v) OVER (PARTITION BY k ORDER BY id) AS s FROM t "
                    + "ORDER BY id"));
            assertEquals(written.rows(), named.rows());
            final var cases = List.of(
                    List.of("SELECT SUM(v) OVER (w PARTITION BY id) FROM t WINDOW w AS (ORDER BY id)",
                            "cannot add a PARTITION BY"),
                    List.of("SELECT SUM(v) OVER w FROM t", "Unknown window"),
                    List.of("SELECT SUM(v) OVER (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 1 PRECEDING) FROM t",
                            "start after it ends"),
                    List.of("SELECT SUM(v) OVER (ORDER BY k, id RANGE 1 PRECEDING) FROM t", "exactly one ORDER BY key"),
                    List.of("SELECT NTH_VALUE(v, 0) OVER (ORDER BY id) FROM t", "1 or more"),
                    List.of("SELECT LAG(v, -1) OVER (ORDER BY id) FROM t", "0 or more"));
            for (final var test : cases) {
                final var error = err(engine.execute(test.getFirst()));
                assertTrue(error.message().contains(test.get(1)), () -> test.getFirst() + ": " + error);
            }
        }
    }
}

package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Kind;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The series {@code range} and {@code generate_series} give in {@code FROM}, as DuckDB 1.5.5 gives them. Ported from
 * the series groups of Dart 4.0.0's {@code unnest_test.dart} and {@code hostile_unnest_test.dart}.
 */
class SeriesTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).build()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private List<Object> column(final String sql) {
        return ok(engine.execute(sql)).rows().stream().map(row -> row.values().iterator().next()).toList();
    }

    private List<List<Object>> rows(final String sql) {
        return ok(engine.execute(sql)).rows().stream().map(row -> (List<Object>) new ArrayList<>(row.values()))
                .toList();
    }

    @Test
    void testRangeExcludesTheStop() {
        assertEquals(List.of(0L, 1L, 2L), column("SELECT * FROM range(3)"));
        assertEquals(List.of(1L, 2L, 3L), column("SELECT * FROM range(1, 4)"));
        assertEquals(List.of(1L, 4L, 7L), column("SELECT * FROM range(1, 10, 3)"));
        assertEquals(List.of(5L, 3L), column("SELECT * FROM range(5, 1, -2)"));
        assertEquals(List.of(5L, 3L, 1L), column("SELECT * FROM range(5, 0, -2)"));
    }

    @Test
    void testGenerateSeriesIncludesTheStop() {
        assertEquals(List.of(0L, 1L, 2L, 3L), column("SELECT * FROM generate_series(3)"));
        assertEquals(List.of(1L, 2L, 3L, 4L), column("SELECT * FROM generate_series(1, 4)"));
        assertEquals(List.of(1L, 4L, 7L, 10L), column("SELECT * FROM generate_series(1, 10, 3)"));
        assertEquals(List.of(5L, 3L, 1L), column("SELECT * FROM generate_series(5, 1, -2)"));
    }

    @Test
    void testAStepAwayFromTheStopGivesNoRows() {
        assertEquals(List.of(), column("SELECT * FROM range(1, 5, -1)"));
        assertEquals(List.of(), column("SELECT * FROM range(-1)"));
        assertEquals(List.of(), column("SELECT * FROM generate_series(5, 1)"));
        assertEquals(List.of(1L), column("SELECT * FROM generate_series(1, 1)"));
        assertEquals(List.of(), column("SELECT * FROM range(1, 1)"));
        assertEquals(List.of(), column("SELECT * FROM range(1, 2, -5)"));
        assertEquals(List.of(), column("SELECT * FROM generate_series(2, 1, 5)"));
    }

    @Test
    void testANullArgumentGivesNoRows() {
        assertEquals(List.of(), column("SELECT * FROM range(NULL)"));
        assertEquals(List.of(), column("SELECT * FROM range(1, NULL)"));
        assertEquals(List.of(), column("SELECT * FROM generate_series(1, 3, NULL)"));
    }

    @Test
    void testAStepOfZeroIsInvalid() {
        failsWith(engine.execute("SELECT * FROM range(1, 5, 0)"), Kind.INVALID, "interval cannot be 0");
        failsWith(engine.execute("SELECT * FROM generate_series(1, 5, 0)"), Kind.INVALID, "interval cannot be 0");
        // As DuckDB, which refuses it as it binds the call: refused beside an empty input.
        ok(engine.execute("CREATE TABLE e (n BIGINT)"));
        failsWith(engine.execute("SELECT * FROM e, range(1, 5, 0)"), Kind.INVALID, "interval cannot be 0");
    }

    @Test
    void testOnlyIntegerArgumentsAreTaken() {
        for (final var sql : List.of("SELECT * FROM range(2.5)", "SELECT * FROM range('3')",
                "SELECT * FROM range()", "SELECT * FROM range(1, 2, 3, 4)")) {
            final var result = engine.execute(sql);
            assertTrue(!result.ok() && result.error().kind() == Kind.INVALID
                    && result.error().message().startsWith("No function matches range("), sql);
        }
        failsWith(engine.execute("SELECT * FROM range(3, x := 1)"), Kind.INVALID, "range takes no named options");
    }

    @Test
    void testTheEndsOfBigint() {
        assertEquals(List.of(9223372036854775806L),
                column("SELECT * FROM range(9223372036854775806, 9223372036854775807)"));
        assertEquals(List.of(9223372036854775806L, 9223372036854775807L),
                column("SELECT * FROM generate_series(9223372036854775806, 9223372036854775807)"));
        assertEquals(List.of(-9223372036854775807L - 1, -1L, 9223372036854775806L),
                column("SELECT * FROM generate_series(-9223372036854775807 - 1, 9223372036854775807, "
                        + "9223372036854775807)"));
    }

    @Test
    void testTheNameIsTheFunctionsAndTheAliasRenamesIt() {
        assertEquals(List.of("range"), ok(engine.execute("SELECT * FROM range(2)")).schema().names());
        assertEquals(List.of(0L, 1L), column("SELECT r.range FROM range(2) r"));
        final var renamed = ok(engine.execute("SELECT * FROM range(2) AS r(x)"));
        assertEquals(List.of("x"), renamed.schema().names());
        assertEquals(DataType.INT64, renamed.schema().fields().getFirst().type());
        final var both = ok(engine.execute("SELECT * FROM range(2), generate_series(1)"));
        assertEquals(List.of("range", "generate_series"), both.schema().names());
        assertEquals(4, both.rows().size());
        assertEquals(6, ok(engine.execute("SELECT * FROM range(2) a, range(3)")).rows().size());
    }

    @Test
    void testTwoUnaliasedCallsOfOneFunctionAreAmbiguous() {
        ok(engine.execute("CREATE TABLE t AS SELECT 1 AS a"));
        for (final var sql : List.of("SELECT * FROM range(2), range(3)", "SELECT * FROM t, t",
                "SELECT * FROM t JOIN t ON true")) {
            final var result = engine.execute(sql);
            assertTrue(!result.ok() && result.error().kind() == Kind.INVALID
                    && result.error().message().contains("duplicate alias \""), sql + ": " + result);
        }
    }

    private static Instant day(final int month, final int day) {
        return Instant.parse(String.format("2024-%02d-%02dT00:00:00Z", month, day));
    }

    @Test
    void testATimestampSeriesStepsByAnInterval() {
        assertEquals(List.of(day(1, 1), day(1, 2)), column("SELECT * FROM range(TIMESTAMP '2024-01-01', "
                + "TIMESTAMP '2024-01-03', INTERVAL 1 DAY)"));
        assertEquals(List.of(day(1, 1), day(1, 2), day(1, 3)), column("SELECT * FROM generate_series("
                + "TIMESTAMP '2024-01-01', TIMESTAMP '2024-01-03', INTERVAL 1 DAY)"));
        assertEquals(List.of(day(1, 3), day(1, 2), day(1, 1)), column("SELECT * FROM generate_series("
                + "TIMESTAMP '2024-01-03', TIMESTAMP '2024-01-01', INTERVAL '-1 day')"));
    }

    @Test
    void testADateSeriesGivesTimestamps() {
        final var table = ok(engine.execute("SELECT * FROM generate_series(DATE '2024-01-01', DATE '2024-01-03', "
                + "INTERVAL 1 DAY)"));
        assertEquals(DataType.TIMESTAMP, table.schema().fields().getFirst().type());
        assertEquals(List.of(day(1, 1), day(1, 2), day(1, 3)),
                table.rows().stream().map(row -> row.get("generate_series")).toList());
    }

    @Test
    void testAMonthStepAddsToTheValueBefore() {
        assertEquals(List.of(day(1, 31), day(2, 29), day(3, 29), day(4, 29)), column("SELECT * FROM "
                + "generate_series(TIMESTAMP '2024-01-31', TIMESTAMP '2024-05-01', INTERVAL 1 MONTH)"));
    }

    @Test
    void testATimestampSeriesTakesThreeArguments() {
        for (final var sql : List.of("SELECT * FROM range(TIMESTAMP '2024-01-01')",
                "SELECT * FROM range(TIMESTAMP '2024-01-01', TIMESTAMP '2024-01-03')",
                "SELECT * FROM range(1, TIMESTAMP '2024-01-03', INTERVAL 1 DAY)",
                "SELECT * FROM range(TIMESTAMP '2024-01-01', TIMESTAMP '2024-01-03', 1)")) {
            final var result = engine.execute(sql);
            assertTrue(!result.ok() && result.error().kind() == Kind.INVALID
                    && result.error().message().startsWith("No function matches range("), sql + ": " + result);
        }
        failsWith(engine.execute("SELECT * FROM range(TIMESTAMP '2024-01-01')"), Kind.INVALID,
                "No function matches range(TIMESTAMP); range takes BIGINT arguments, (stop), (start, stop) or "
                        + "(start, stop, step), or TIMESTAMP (start, stop, step) with an INTERVAL step");
    }

    @Test
    void testATimestampStepOfZeroOrMixedSigns() {
        failsWith(engine.execute("SELECT * FROM range(TIMESTAMP '2024-01-01', TIMESTAMP '2024-01-03', "
                + "INTERVAL 0 DAY)"), Kind.INVALID, "interval cannot be 0");
        failsWith(engine.execute("SELECT * FROM range(TIMESTAMP '2024-01-01', TIMESTAMP '2024-01-02', "
                + "INTERVAL '1 day -1 hour')"), Kind.UNSUPPORTED,
                "RANGE with composite interval that has mixed signs is not supported");
        assertEquals(List.of(), column("SELECT * FROM range(TIMESTAMP '2024-01-01', NULL, INTERVAL 1 DAY)"));
    }

    private static final String LISTS = "(VALUES (1, [10, 20]), (2, []), (3, NULL), (0, [30])) t(n, l)";

    @Test
    void testASeriesOfAnEarlierEntrysColumn() {
        final var answer = List.of(List.of(1L, 0L), List.of(2L, 0L), List.of(2L, 1L), List.of(3L, 0L),
                List.of(3L, 1L), List.of(3L, 2L));
        for (final var join : List.of(", range(t.n) r", " CROSS JOIN range(t.n) r", " JOIN range(t.n) r ON TRUE")) {
            assertEquals(answer, rows("SELECT t.n, r.range FROM " + LISTS + join + " ORDER BY n, range"), join);
        }
        assertEquals(List.of(List.of(2L, 1L), List.of(3L, 1L), List.of(3L, 2L)), rows("SELECT t.n, r.range FROM "
                + LISTS + " JOIN range(t.n) r ON r.range > 0 ORDER BY n, range"));
        assertEquals(List.of(List.of(9L)), rows("SELECT count(*) FROM (VALUES (1), (2)) a(i), (VALUES (3)) b(j), "
                + "range(a.i + b.j) r"));
        assertEquals(List.of(List.of(3L, 2L), List.of(3L, 3L)), rows("SELECT n, x FROM " + LISTS
                + ", generate_series(n - 1, n) AS r(x) WHERE x > 0 AND n = 3 AND x < n + 1 ORDER BY x"));
    }

    @Test
    void testTheInputsColumnsComeFirst() {
        final var table = ok(engine.execute("SELECT * FROM " + LISTS + ", range(t.n) ORDER BY n, range"));
        assertEquals(List.of("n", "l", "range"), table.schema().names());
        assertEquals(List.of(0L, 0L, 1L, 0L, 1L, 2L), table.rows().stream().map(row -> row.get("range")).toList());
        assertEquals(List.of("n", "x"), ok(engine.execute("SELECT t.n, r.x FROM " + LISTS + ", range(t.n) AS r(x)"))
                .schema().names());
    }

    @Test
    void testAnEntryAfterItJoinsAsUsual() {
        assertEquals(List.of(List.of(2L, 0L, 2L), List.of(2L, 1L, 2L)), rows("SELECT t.n, r.range, v.y FROM " + LISTS
                + ", range(t.n) r, (VALUES (2), (5)) v(y) WHERE v.y = t.n ORDER BY n, range, y"));
    }

    @Test
    void testTheFoldKeepsTheWrittenOrderAroundTheCall() {
        // b and c are joined to a by WHERE equalities; the fold would take c before an unconnected entry, but never
        // across the call.
        final var query = "FROM (VALUES (1)) a(i), (VALUES (1)) b(j), range(a.i) r, (VALUES (1)) c(k), "
                + "(VALUES (1)) d(m) WHERE a.i = b.j AND c.k = a.i AND d.m = c.k";
        final var steps = ok(engine.execute("EXPLAIN SELECT * " + query)).rows().stream()
                .filter(row -> row.get("plan").equals("logical")).map(row -> (String) row.get("step")).toList();
        final var series = steps.stream().filter(step -> step.contains("Series")).findFirst().orElseThrow();
        final var depth = series.indexOf('S');
        final var under = new ArrayList<String>();
        for (final var step : steps.subList(steps.indexOf(series) + 1, steps.size())) {
            final var indent = step.length() - step.stripLeading().length();
            if (indent <= depth) {
                break;
            }
            if (step.strip().startsWith("Alias")) {
                under.add(step.strip().split(" ")[1]);
            }
        }
        assertEquals(List.of("a", "b"), under.stream().sorted().toList(), String.join("\n", steps));
        assertEquals(List.of(List.of(1L)), rows("SELECT count(*) " + query));
    }

    @Test
    void testAnOuterJoinToItIsUnsupported() {
        for (final var join : List.of("LEFT", "RIGHT", "FULL")) {
            final var result = engine.execute("SELECT * FROM " + LISTS + " " + join + " JOIN range(t.n) ON TRUE");
            assertTrue(!result.ok() && result.error().kind() == Kind.UNSUPPORTED, join + ": " + result);
        }
    }

    @Test
    void testASeriesOfAnUnknownColumnIsMissing() {
        final var result = engine.execute("SELECT * FROM range(t.n)");
        assertTrue(!result.ok(), String.valueOf(result));
    }

    @Test
    void testASeriesLongerThanABatchIsWhole() {
        assertEquals(List.of(List.of(5000L, 12497500L, 0L, 4999L)),
                rows("SELECT count(*), sum(range)::BIGINT, min(range), max(range) FROM range(5000)"));
    }

    @Test
    void testASeriesPastMaxOutputRowsIsALimit() {
        try (var capped = ok(SQLEngine.open(EngineOptions.builder().maxOutputRows(2000L).build()))) {
            failsWith(capped.execute("SELECT count(*) FROM range(5000)"), Kind.LIMIT,
                    "A table function produced more than maxOutputRows=2000 rows");
        }
    }

    @Test
    void testExplainNamesTheSeries() {
        final var text = String.join("\n", rows("EXPLAIN SELECT * FROM generate_series(3)").stream()
                .map(String::valueOf).toList());
        assertTrue(text.contains("[logical,   Series generate_series"), text);
        assertTrue(text.contains("[physical,   Series generate_series]"), text);
        assertTrue(text.contains("[physical,     Values 1 rows"), text);
    }

    @Test
    @Tag("hostile")
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void testAHugeSeriesUnderALimitReturnsAtOnce() {
        final var start = System.nanoTime();
        assertEquals(List.of(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L),
                column("SELECT * FROM range(1000000000000000) LIMIT 10"));
        assertTrue(System.nanoTime() - start < Duration.ofSeconds(2).toNanos());
    }

    @Test
    @Tag("hostile")
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void testAHugeSeriesWithoutALimitTimesOut() {
        final var options = EngineOptions.builder().timeout(Duration.ofMillis(200)).maxOutputRows(null).build();
        try (var timed = ok(SQLEngine.open(options))) {
            final var start = System.nanoTime();
            final var result = timed.execute("SELECT count(*) FROM generate_series(1000000000000000)");
            assertTrue(!result.ok() && result.error().kind() == Kind.TIMEOUT, String.valueOf(result));
            // One batch past the deadline, with room for a loaded machine.
            assertTrue(System.nanoTime() - start < Duration.ofMillis(2000).toNanos());
        }
    }
}

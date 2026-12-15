package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Mount;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code unnest}, in {@code FROM} and in the SELECT list, as DuckDB 1.5.5 gives it. Ported from the unnest groups of
 * Dart 4.0.0's {@code unnest_test.dart} and {@code hostile_unnest_test.dart}.
 */
class UnnestTests {

    /**
     * An earlier entry's lists: two elements, none, NULL and one.
     */
    private static final String LISTS = "(VALUES (1, [10, 20]), (2, []), (3, NULL), (0, [30])) t(n, l)";

    @TempDir
    private Path directory;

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
    void testUnnestGivesEachElement() {
        assertEquals(Arrays.asList(1L, 2L, null), column("SELECT * FROM unnest([1, 2, NULL])"));
        assertEquals(List.of(), column("SELECT * FROM unnest([])"));
        assertEquals(List.of(), column("SELECT * FROM unnest(CAST(NULL AS INT[]))"));
        assertEquals(List.of(List.of(1L, 2L), List.of(3L)), column("SELECT * FROM unnest([[1, 2], [3]])"));
        final var strings = ok(engine.execute("SELECT * FROM unnest(['a', 'b'])"));
        assertEquals(DataType.STRING, strings.schema().fields().getFirst().type());
        assertEquals(List.of("unnest"), strings.schema().names());
        assertEquals(List.of("a", "b"), column("SELECT * FROM unnest(['a', 'b'])"));
    }

    @Test
    void testUnnestTakesOnlyAList() {
        for (final var sql : List.of("SELECT * FROM unnest(3)", "SELECT * FROM unnest(NULL)",
                "SELECT * FROM unnest([1], [2])", "SELECT * FROM unnest()")) {
            assertEquals("unnest requires a single list as input", failsWith(engine.execute(sql), Kind.INVALID)
                    .message(), sql);
        }
        failsWith(engine.execute("SELECT * FROM unnest({'a': 1})"), Kind.UNSUPPORTED,
                "unnest of a STRUCT is not supported; it takes a LIST");
        failsWith(engine.execute("SELECT * FROM unnest(MAP {'a': 1})"), Kind.UNSUPPORTED,
                "unnest of a MAP is not supported; it takes a LIST");
    }

    @Test
    void testUnnestTakesRecursiveFalseAlone() {
        assertEquals(List.of(1L, 2L), column("SELECT * FROM unnest([1, 2], recursive := false)"));
        failsWith(engine.execute("SELECT * FROM unnest([1, 2], recursive := true)"), Kind.UNSUPPORTED,
                "unnest does not take recursive := true");
        failsWith(engine.execute("SELECT * FROM unnest([1, 2], max_depth := 2)"), Kind.INVALID,
                "unnest has no option max_depth; it takes recursive");
    }

    @Test
    void testTheNamesAreTheFunctions() {
        assertEquals(List.of(1L, 2L), column("SELECT u.unnest FROM unnest([1, 2]) u"));
        assertEquals(List.of("x"), ok(engine.execute("SELECT * FROM unnest([1, 2]) AS u(x)")).schema().names());
        assertEquals(List.of("a", "b"), column("SELECT u.x FROM unnest(['a', 'b']) AS u(x)"));
        failsWith(engine.execute("SELECT * FROM unnest([1]) AS u(x, y)"), Kind.INVALID,
                "Table u has 1 columns but 2 column aliases were given");
        failsWith(engine.execute("SELECT * FROM " + LISTS + ", unnest(t.l) AS u(x, y)"), Kind.INVALID,
                "Table u has 1 columns but 2 column aliases were given");
    }

    @Test
    void testTwoUnaliasedCallsOfOneFunctionAreAmbiguous() {
        failsWith(engine.execute("SELECT * FROM unnest([1]), unnest([2])"), Kind.INVALID, "duplicate alias \"unnest\"");
        assertEquals(List.of(List.of(1L, 2L)), rows("SELECT * FROM unnest([1]) a, unnest([2]) b"));
    }

    @Test
    void testExplainNamesTheUnnest() {
        final var text = String.join("\n", rows("EXPLAIN SELECT * FROM unnest([1, 2])").stream()
                .map(String::valueOf).toList());
        assertTrue(text.contains("[logical,   Unnest [unnest"), text);
        assertTrue(text.contains("[physical,   Unnest]"), text);
        assertTrue(text.contains("[physical,     Values 1 rows"), text);
    }

    @Test
    void testUnnestOfAnEarlierEntrysList() {
        final var answer = List.of(List.of(0L, 30L), List.of(1L, 10L), List.of(1L, 20L));
        for (final var join : List.of(", unnest(t.l) AS u(x)", " CROSS JOIN unnest(t.l) AS u(x)",
                " JOIN unnest(t.l) AS u(x) ON TRUE")) {
            assertEquals(answer, rows("SELECT t.n, u.x FROM " + LISTS + join + " ORDER BY n, x"), join);
        }
        assertEquals(List.of(List.of(0L, 30L), List.of(1L, 20L)), rows("SELECT t.n, u.x FROM " + LISTS
                + " JOIN unnest(t.l) AS u(x) ON u.x > 10 ORDER BY n, x"));
        assertEquals(List.of(List.of(1L, 10L, 5L), List.of(1L, 20L, 5L)), rows("SELECT t.n, u.x, v.k FROM " + LISTS
                + ", unnest(t.l) AS u(x), (VALUES (5)) v(k) WHERE t.n = 1 ORDER BY x"));
    }

    @Test
    void testElementsKeepingTheInputColumns() {
        final var table = ok(engine.execute("SELECT * FROM (VALUES (7, ['a', 'b'])) t(k, l), unnest(t.l) AS u(x)"));
        assertEquals(List.of("k", "l", "x"), table.schema().names());
        assertEquals(DataType.STRING, table.schema().fields().getLast().type());
        assertEquals(List.of(List.of(7L, List.of("a", "b"), "a"), List.of(7L, List.of("a", "b"), "b")), rows(
                "SELECT * FROM (VALUES (7, ['a', 'b'])) t(k, l), unnest(t.l) AS u(x)"));
    }

    @Test
    void testAFilterOnAGeneratedColumnStaysAbove() {
        final var sql = "SELECT * FROM " + LISTS + ", unnest(t.l) AS u(x) WHERE u.x > 10 AND t.n >= 0";
        final var text = String.join("\n", rows("EXPLAIN " + sql).stream().map(String::valueOf).toList());
        final var filter = text.indexOf("u.x > 10");
        final var unnest = text.indexOf("[physical,   Unnest");
        assertTrue(filter >= 0 && unnest > filter, text);
        assertEquals(List.of(List.of(1L, List.of(10L, 20L), 20L), List.of(0L, List.of(30L), 30L)), rows(sql));
    }

    @Test
    void testAnOuterJoinToItIsUnsupported() {
        for (final var join : List.of("LEFT", "RIGHT", "FULL")) {
            failsWith(engine.execute("SELECT * FROM " + LISTS + " " + join + " JOIN unnest(t.l) AS u(x) ON TRUE"),
                    Kind.UNSUPPORTED, "A table function reading the columns before it is joined");
        }
    }

    @Test
    void testUnnestOfAParquetFilesListColumn() {
        final var path = directory.resolve("lists.parquet");
        try (var mounted = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).mounts(List.of(new Mount(
                new LocalStorage(), Location.file(directory.toAbsolutePath().toString())))).build()))) {
            ok(mounted.execute("COPY (SELECT * FROM " + LISTS + ") TO '" + path + "'"));
            assertEquals(List.of(List.of(0L, 30L), List.of(1L, 10L), List.of(1L, 20L)), ok(mounted.execute(
                    "SELECT f.n, u.x FROM '" + path + "' f, unnest(f.l) AS u(x) ORDER BY n, x")).rows().stream()
                    .map(row -> (List<Object>) new ArrayList<>(row.values())).toList());
            // A filter on the file's column is pushed to its scan, under the unnest.
            assertEquals(List.of(List.of(1L, 10L), List.of(1L, 20L)), ok(mounted.execute(
                    "SELECT f.n, u.x FROM '" + path + "' f, unnest(f.l) AS u(x) WHERE f.n = 1 ORDER BY x")).rows()
                    .stream().map(row -> (List<Object>) new ArrayList<>(row.values())).toList());
        }
    }

    @Test
    void testUnnestPastMaxOutputRowsIsALimit() {
        try (var capped = ok(SQLEngine.open(EngineOptions.builder().maxOutputRows(2000L).build()))) {
            failsWith(capped.execute("SELECT count(*) FROM unnest(string_split(repeat('a,', 3000), ','))"),
                    Kind.LIMIT, "A table function produced more than maxOutputRows=2000 rows");
            failsWith(capped.execute("SELECT count(*) FROM range(3) t(i), unnest(string_split(repeat('a,', 1000 + "
                    + "t.i::INT), ','))"), Kind.LIMIT, "A table function produced more than maxOutputRows=2000 rows");
        }
    }

    @Test
    @Tag("hostile")
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void testUnnestingAListPastMaxOutputRowsIsALimit() {
        // Java has no default cap; Dart's is 10^7, set here.
        try (var capped = ok(SQLEngine.open(EngineOptions.builder().maxOutputRows(10_000_000L).build()))) {
            failsWith(capped.execute("SELECT count(*) FROM unnest(string_split(repeat('a,', 10000000), ','))"),
                    Kind.LIMIT, "A table function produced more than maxOutputRows=10000000 rows");
        }
    }

    /**
     * A query's lists in the SELECT-list tests: two elements and none.
     */
    private static final String TWO = "(VALUES (1, [10, 20]), (2, [])) t(n, l)";

    @Test
    void testEachElementWithItsRowsColumns() {
        assertEquals(List.of(List.of(10L, 1L), List.of(20L, 1L)), rows("SELECT unnest(l) AS x, n FROM " + TWO));
        assertEquals(List.of(List.of(11L), List.of(21L)), rows("SELECT unnest(l) + 1 AS y FROM " + TWO));
        assertEquals(List.of(), rows("SELECT unnest(l) AS x FROM (VALUES (1, CAST(NULL AS INT[]))) t(n, l)"));
    }

    @Test
    void testAnOutputBatchSpanningInputBatchesKeepsEachRowsColumns() {
        // Half the rows give one value, so an output batch holds rows from two input batches.
        assertEquals(List.of(List.of(0L)), rows("SELECT count(*) FROM (SELECT i, unnest(CASE WHEN i % 2 = 0 "
                + "THEN [i] ELSE [] END) AS x FROM range(5000) t(i)) WHERE i <> x"));
        assertEquals(List.of(List.of(2500L, 6247500L)), rows("SELECT count(*), sum(x)::BIGINT FROM (SELECT i, "
                + "unnest(CASE WHEN i % 2 = 0 THEN [i] ELSE [] END) AS x FROM range(5000) t(i))"));
    }

    @Test
    void testTwoCallsZipAndPadTheShorter() {
        assertEquals(List.of(List.of(1L, 1L), Arrays.asList(2L, 2L), Arrays.asList(null, 3L)), rows(
                "SELECT unnest([1, 2]) a, unnest([1, 2, 3]) b"));
        assertEquals(List.of(Arrays.asList(1L, 10L, "a"), Arrays.asList(1L, 20L, null), Arrays.asList(2L, null, "a")),
                rows(
                        "SELECT n, unnest(l) AS x, unnest(['a']) AS y FROM " + TWO));
    }

    @Test
    void testBesideAWindowDistinctOrderByAndLimit() {
        final var two = "(VALUES (1, [10, 20]), (2, [30])) t(n, l)";
        assertEquals(List.of(List.of(1L, 10L, 1L), List.of(1L, 20L, 1L), List.of(2L, 30L, 2L)), rows(
                "SELECT n, unnest(l) AS x, row_number() OVER (ORDER BY n) r FROM " + two + " ORDER BY n, x"));
        assertEquals(List.of(List.of(10L), List.of(20L)), rows("SELECT DISTINCT unnest(l) AS x FROM "
                + "(VALUES (1, [10, 20]), (2, [10])) t(n, l) ORDER BY x"));
        assertEquals(List.of(List.of(30L), List.of(20L)), rows("SELECT unnest(l) AS x FROM " + two
                + " ORDER BY x DESC LIMIT 2"));
        assertEquals(List.of(List.of(30L), List.of(20L), List.of(10L)), rows("SELECT unnest(l) FROM " + two
                + " ORDER BY unnest(l) DESC"));
        assertEquals(List.of(List.of(1L, 10L)), rows("SELECT n, unnest(l) AS x FROM " + two
                + " QUALIFY row_number() OVER (ORDER BY n) = 1 ORDER BY x LIMIT 1"));
    }

    @Test
    void testElsewhereIsInvalid() {
        for (final var sql : List.of("SELECT n FROM " + TWO + " WHERE unnest(l) > 1",
                "SELECT count(*) FROM " + TWO + " GROUP BY unnest(l)", "SELECT sum(unnest(l)) FROM " + TWO,
                "SELECT n FROM " + TWO + " GROUP BY n HAVING unnest([n]) > 0",
                "SELECT sum(n) OVER (PARTITION BY unnest(l)) FROM " + TWO,
                "SELECT * FROM " + TWO + " JOIN (VALUES (1)) v(k) ON unnest(t.l) = v.k")) {
            failsWith(engine.execute(sql), Kind.INVALID, "UNNEST not supported here");
        }
        assertEquals("unnest requires a single list as input", failsWith(engine.execute("SELECT unnest(3)"),
                Kind.INVALID).message());
        assertEquals("unnest requires a single list as input", failsWith(engine.execute(
                "SELECT unnest([1], recursive := true)"), Kind.INVALID).message());
    }

    @Test
    void testAStarDoesNotListTheLiftedColumns() {
        final var table = ok(engine.execute("SELECT *, unnest(l) AS x FROM " + TWO));
        assertEquals(List.of("n", "l", "x"), table.schema().names());
        assertEquals(2, table.rows().size());
    }

    @Test
    void testOfAnAggregate() {
        assertEquals(List.of(List.of(1L, 1L), List.of(2L, 2L)), rows("SELECT n, unnest(list(n)) AS x FROM "
                + "(VALUES (1), (2)) t(n) GROUP BY n ORDER BY n"));
        assertEquals(List.of(List.of(1L, 10L), List.of(1L, 20L), List.of(2L, 30L)), rows("SELECT g, unnest(list(v "
                + "ORDER BY v)) AS x FROM (VALUES (1, 20), (1, 10), (2, 30), (3, 40)) t(g, v) GROUP BY g "
                + "HAVING g < 3 ORDER BY g, x"));
        assertEquals(List.of(List.of(1L), List.of(2L), List.of(3L)), rows("SELECT unnest(list(n ORDER BY n)) AS x "
                + "FROM (VALUES (3), (1), (2)) t(n)"));
        // A list of a group key's expression and an aggregate, read over the groups.
        assertEquals(List.of(List.of(0L), List.of(1L), List.of(1L), List.of(2L)), rows("SELECT unnest([g % 2, "
                + "count(*)]) AS x FROM (VALUES (1), (2), (3)) t(g) GROUP BY g % 2 ORDER BY x"));
        failsWith(engine.execute("SELECT unnest([v]) FROM (VALUES (1, 2)) t(g, v) GROUP BY g"), Kind.INVALID,
                "Column \"v\" must appear in the GROUP BY clause or be used in an aggregate function");
        assertEquals(List.of(List.of(3L), List.of(2L), List.of(1L)), rows("SELECT unnest(list(n)) FROM (VALUES (3), "
                + "(1), (2)) t(n) ORDER BY unnest(list(n)) DESC"));
        assertEquals(List.of(List.of(1L, 2L, 1L), List.of(2L, 1L, 2L)), rows("SELECT g, unnest([count(*)]) AS c, "
                + "row_number() OVER (ORDER BY g) AS r FROM (VALUES (1), (1), (2)) t(g) GROUP BY g ORDER BY g"));
    }

    // 7000 groups under a 4 KiB memory budget partition the groups to disk; each group's list is unnested whole.
    @Test
    void testOfASpilledAggregate() throws IOException {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0L; i < 15000; i++) {
            rows.add(Map.of("k", i, "s", "v" + i % 7000));
        }
        try (var spilled = ok(SQLEngine.open(EngineOptions.builder().threshold(1L << 30).memory(4096L).directory(
                directory).build()))) {
            ok(spilled.register("t", ok(Table.rows("t", rows))));
            Files.delete(SortSpillTests.marker(directory));
            final var result = ok(spilled.execute("SELECT count(*) AS c, sum(x)::BIGINT AS s, count(DISTINCT g) AS g "
                    + "FROM (SELECT s AS g, unnest(LIST(k)) AS x FROM t GROUP BY s)"));
            assertTrue(Files.exists(SortSpillTests.marker(directory)), "the groups should have been partitioned");
            assertEquals(List.of(15000L, 112492500L, 7000L), new ArrayList<>(result.rows().getFirst().values()));
        }
    }
}

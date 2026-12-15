package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The LIST and ARRAY_AGG aggregates, from Dart's {@code list_aggregate_test.dart}: a group's values, NULLs kept, in
 * input order or by an ORDER BY inside the call, typed {@code T[]}. The corpus entries LST-B94 check them against DuckDB
 * 1.5.5; these check the same answers in memory and spilled (a threshold of 0 never spills), the order DISTINCT keeps
 * and the aggregate budget.
 */
class ListAggregateTests {

    @TempDir
    private Path directory;

    private static List<Object> nulled() {
        return Collections.singletonList(null);
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 4096, 1})
    void testByGroupNULLsKeptInInputOrderAndOrdered(final long threshold) {
        try (var engine = engine(threshold)) {
            assertEquals(List.of(Arrays.asList(null, List.of(4L), nulled(), nulled()), List.of("Eng", List.of(1L, 2L),
                    List.of("Bob", "Alice"), List.of(30L, 9L)),
                    List.of("HR", List.of(10L), List.of("Eve"), List.of(
                            29L)),
                    List.of("Sales", List.of(3L), List.of("Carol"), List.of(100L))),
                    JoinTests.values(
                            engine, "SELECT dept, LIST(id), ARRAY_AGG(name ORDER BY name DESC), "
                                    + "LIST(age ORDER BY age DESC NULLS FIRST) FROM t GROUP BY dept "
                                    + "ORDER BY dept NULLS FIRST"));
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 4096, 1})
    void testTheTypeIsAListOfTheArgument(final long threshold) {
        try (var engine = engine(threshold)) {
            final var fields = ok(engine.execute("SELECT LIST(age) AS a, LIST([id, age]) AS b FROM t")).schema()
                    .fields();
            assertEquals(DataType.LIST, fields.getFirst().type());
            assertEquals(DataType.INT32, fields.getFirst().children().getFirst().type());
            assertEquals(DataType.LIST, fields.get(1).children().getFirst().type());
            assertEquals(DataType.INT32, fields.get(1).children().getFirst().children().getFirst().type());
            assertEquals(List.of(List.of("INTEGER[][]")), JoinTests.values(engine,
                    "SELECT TYPEOF(LIST([id, age])) FROM t"));
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 4096, 1})
    void testNoRowsIsNULLGloballyAndUnderFILTER(final long threshold) {
        try (var engine = engine(threshold)) {
            assertEquals(List.of(Arrays.asList(null, 0L), Arrays.asList(null, 5L)), JoinTests.values(engine,
                    "SELECT LIST(id), COUNT(*) FROM t WHERE id > 100 UNION ALL "
                            + "SELECT LIST(id) FILTER (WHERE id > 100), COUNT(*) FROM t"));
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 4096, 1})
    void testFILTERAndDISTINCTByGroup(final long threshold) {
        try (var engine = engine(threshold)) {
            assertEquals(List.of(Arrays.asList(null, null, nulled()), List.of("Eng", List.of(1L), List.of("Eng")),
                    List.of("HR", List.of(10L), List.of("HR")), List.of("Sales", List.of(3L), List.of("Sales"))),
                    JoinTests.values(engine, "SELECT dept, LIST(id ORDER BY id DESC) FILTER (WHERE age > 20), "
                            + "LIST(DISTINCT dept ORDER BY dept) FROM t GROUP BY dept ORDER BY dept NULLS FIRST"));
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 4096, 1})
    void testBesideCOUNTDISTINCT(final long threshold) {
        try (var engine = engine(threshold)) {
            assertEquals(List.of(Arrays.asList(null, nulled(), 0L), List.of("Eng", List.of(30L, 9L), 2L), List.of("HR",
                    List.of(29L), 1L), List.of("Sales", List.of(100L), 1L)), JoinTests.values(engine,
                            "SELECT dept, LIST(age), COUNT(DISTINCT age) FROM t GROUP BY dept "
                                    + "ORDER BY dept NULLS FIRST"));
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 4096, 1})
    void testUnderGroupingSets(final long threshold) {
        try (var engine = engine(threshold)) {
            assertEquals(List.of(Arrays.asList(null, null, List.of(100L, 101L, 102L, 103L, 104L)), Arrays.asList(null,
                    null, List.of(102L)), Arrays.asList(null, null, List.of(103L)),
                    Arrays.asList(null, "x", List.of(
                            100L, 103L)),
                    Arrays.asList(null, "y", List.of(101L)), Arrays.asList(null, "z", List.of(
                            104L)),
                    Arrays.asList(1L, null, List.of(100L, 101L)), Arrays.asList(3L, null,
                            List.of(102L)),
                    Arrays.asList(99L, null, List.of(104L))),
                    JoinTests.values(
                            engine, "SELECT tid, tag, LIST(id ORDER BY id) AS l FROM u "
                                    + "GROUP BY GROUPING SETS ((tid), (tag), ()) "
                                    + "ORDER BY tid NULLS FIRST, tag NULLS FIRST, l"));
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 4096, 1})
    void testAsAWindowFunctionOverItsFrames(final long threshold) {
        try (var engine = engine(threshold)) {
            assertEquals(List.of(List.of(1L, List.of(30L, 9L), List.of(1L), List.of(1L)), List.of(2L, List.of(30L, 9L),
                    List.of(1L, 2L), List.of(1L, 2L)), List.of(3L, List.of(100L), List.of(1L, 2L, 3L), List.of(2L, 3L)),
                    List.of(4L, nulled(), List.of(1L, 2L, 3L, 4L), List.of(3L, 4L)), List.of(10L, List.of(29L), List.of(
                            1L, 2L, 3L, 4L, 10L), List.of(4L, 10L))),
                    JoinTests.values(engine, "SELECT id, "
                            + "LIST(age) OVER (PARTITION BY dept), LIST(id) OVER (ORDER BY id), "
                            + "LIST(id) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t "
                            + "ORDER BY id"));
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 4096, 1})
    void testOfNestedValues(final long threshold) {
        try (var engine = engine(threshold)) {
            assertEquals(List.of(List.of("Eng", List.of(List.of(1L, 30L), List.of(2L, 9L)), List.of(Map.of("n",
                    "Alice"), Map.of("n", "Bob")))),
                    JoinTests.values(engine, "SELECT dept, LIST([id, age] ORDER BY id), "
                            + "LIST({'n': name}) FROM t WHERE dept = 'Eng' GROUP BY dept"));
        }
    }

    @Test
    void testDistinctKeepsEachValueWhereItIsFirstMet() {
        try (var engine = ok(SQLEngine.open(EngineOptions.defaults()))) {
            assertEquals(List.of(List.of(Arrays.asList(3L, 1L, null, 2L))), JoinTests.values(engine,
                    "SELECT LIST(DISTINCT g) FROM (VALUES (3), (1), (NULL), (2), (1), (NULL), (3)) v(g)"));
        }
    }

    @Test
    void testTheHeldValuesAreChargedToTheAggregateBudget() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0L; i < 2000; i++) {
            rows.add(Map.of("i", i));
        }
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().maxOutputRows(10L).build()))) {
            ok(engine.register("t", ok(Table.rows("t", rows))));
            failsWith(engine.execute("SELECT LIST(i) FROM t"), Kind.LIMIT, "An aggregate holds more than "
                    + "maxOutputRows=10 values across all groups (DISTINCT, STRING_AGG, LIST, MEDIAN, a quantile or "
                    + "MODE)");
        }
    }

    // A partition's bytes, at least 1 MiB, bound the values a spilling aggregate holds, and the error names LIST.
    @Test
    void testTheHeldValuesPastThePartitionBytesNameLIST() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0L; i < 200000; i++) {
            rows.add(Map.of("i", i));
        }
        try (var engine = SortSpillTests.engine(4096, directory)) {
            ok(engine.register("t", ok(Table.rows("t", rows))));
            failsWith(engine.execute("SELECT LIST(i) FROM t"), Kind.LIMIT, "An aggregate holds more than its "
                    + "1048576-byte budget across all groups (DISTINCT, STRING_AGG, LIST, MEDIAN, a quantile or MODE)");
        }
    }

    // 7000 groups under a 4 KiB memory budget partition the groups to disk; each group's lists stay whole.
    @Test
    void testASpilledAggregateOfManyGroupsKeepsEachGroupWhole() throws IOException {
        final var count = 15000;
        final var groups = 7000;
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0L; i < count; i++) {
            rows.add(Map.of("k", i, "s", "v" + i % groups));
        }
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(1L << 30).memory(4096L).directory(
                directory).build()))) {
            ok(engine.register("t", ok(Table.rows("t", rows))));
            Files.delete(SortSpillTests.marker(directory));
            final var result = ok(engine.execute("SELECT s, LIST(k) AS a, LIST(k ORDER BY k DESC) AS d FROM t "
                    + "GROUP BY s"));
            assertTrue(Files.exists(SortSpillTests.marker(directory)), "the groups should have been partitioned");
            assertEquals(groups, result.rows().size());
            for (final var row : result.rows()) {
                final var group = Long.parseLong(((String) row.get("s")).substring(1));
                final var values = new ArrayList<Object>();
                for (var k = group; k < count; k += groups) {
                    values.add(k);
                }
                assertEquals(values, row.get("a"), () -> row.get("s").toString());
                assertEquals(values.reversed(), row.get("d"), () -> row.get("s").toString());
            }
        }
        assertEquals(0, SortSpillTests.files(directory));
    }

    // The correctness tables, spilling past `threshold` bytes (0 never).
    private static SQLEngine engine(final long threshold) {
        return JoinTests.correctness(EngineOptions.builder().threshold(threshold).build());
    }
}

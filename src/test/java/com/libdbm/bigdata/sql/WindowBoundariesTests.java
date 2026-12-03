package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigInteger;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Partition and peer boundaries found by typed comparisons after the sort, and
 * whole-partition aggregates, answer as the same values boxed do, in memory and with a small spill threshold, and a
 * partition past the budget spills; and a join chained on the key kernel answers as the boxed values do.
 */
class WindowBoundariesTests {

    private static final int N = 3000;

    private static final Schema SCHEMA = new Schema(List.of(Field.of("id", DataType.INT64),
            Field.of("g", DataType.INT64), Field.of("s", DataType.STRING), Field.of("d", DataType.DATE),
            Field.of("m", DataType.DECIMAL).withDecimal(9, 2), Field.of("f", DataType.FLOAT64),
            Field.of("b", DataType.BOOLEAN), Field.of("v", DataType.FLOAT64), Field.of("o", DataType.INT64)));

    @TempDir
    Path directory;

    private SQLEngine fast;
    private SQLEngine slow;
    private SQLEngine tight;

    /**
     * The rows, drawn from a generator with a fixed seed.
     */
    private static List<Map<String, Object>> rows() {
        final var random = new Random(200);
        final var day = Instant.parse("2024-02-01T00:00:00Z");
        final var specials = List.of(Double.NaN, -0.0, 0.0, 1.5);
        final var text = List.of("a", "é", "", "zz");
        final var out = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < N; i++) {
            final var row = new HashMap<String, Object>();
            row.put("id", (long) i);
            row.put("g", i % 17 == 0 ? null : (long) random.nextInt(25));
            row.put("s", i % 13 == 0 ? null : text.get(random.nextInt(4)));
            row.put("d", day.plus(Duration.ofDays(random.nextInt(9))));
            row.put("m", BigInteger.valueOf(random.nextInt(30) * 5L));
            row.put("f", i % 11 == 0 ? null : specials.get(random.nextInt(specials.size())));
            row.put("b", i % 7 == 0 ? null : random.nextBoolean());
            row.put("v", random.nextDouble() * 10);
            row.put("o", (long) random.nextInt(40));
            out.add(row);
        }
        return out;
    }

    /**
     * The rows, each its values joined by {@code |}, a double to six places, and sorted.
     */
    private static List<String> answer(final SQLEngine engine, final String sql) {
        return ok(engine.execute(sql)).rows().stream().map(row -> row.values().stream()
                .map(value -> value instanceof Double real ? String.format("%.6f", real) : String.valueOf(value))
                .collect(Collectors.joining("|"))).sorted().toList();
    }

    static Stream<Arguments> joins() {
        return Stream.of(Arguments.of("integers", "x.g = y.g"), Arguments.of("text", "x.s = y.s"),
                Arguments.of("doubles with NaN and -0.0", "x.f = y.f"),
                Arguments.of("a null-safe text", "x.s IS NOT DISTINCT FROM y.s"),
                Arguments.of("integers and text", "x.g = y.g AND x.s = y.s"),
                Arguments.of("dates and decimals", "x.d = y.d AND x.m = y.m"));
    }

    @BeforeEach
    void setup() {
        final var typed = ok(Table.rows("t", rows(), SCHEMA));
        final var columns = new ArrayList<Column>();
        for (final var field : SCHEMA.fields()) {
            final var values = typed.column(field.name()).value().orElseThrow().values();
            columns.add(ok(ListColumn.of(field.name(), field.type(), values)));
        }
        final var boxed = ok(Table.of("t", columns, SCHEMA));
        fast = ok(SQLEngine.open(EngineOptions.unbounded()));
        ok(fast.register("t", typed));
        slow = ok(SQLEngine.open(EngineOptions.unbounded()));
        ok(slow.register("t", boxed));
        // A small budget: the sort spills.
        tight = ok(SQLEngine.open(EngineOptions.builder().threshold(4096).directory(directory).build()));
        ok(tight.register("t", typed));
    }

    @AfterEach
    void teardown() {
        fast.close();
        slow.close();
        tight.close();
    }

    @ParameterizedTest(name = "PARTITION BY {0}")
    @ValueSource(strings = {"g", "s", "d", "m", "f", "b", "g, s", "d, m"})
    void testPARTITIONBYKeyAgreesWithTheBoxedValues(final String key) {
        for (final var sql : List.of(
                "SELECT id, SUM(v) OVER (PARTITION BY " + key + ") AS a, COUNT(*) OVER (PARTITION BY " + key
                        + ") AS c, MAX(o) OVER (PARTITION BY " + key + ") AS x FROM t",
                "SELECT id, ROW_NUMBER() OVER (PARTITION BY " + key + " ORDER BY id) AS r FROM t",
                "SELECT id, RANK() OVER (PARTITION BY " + key + " ORDER BY o) AS r, SUM(v) OVER (PARTITION BY " + key
                        + " ORDER BY o) AS a FROM t")) {
            final var want = answer(slow, sql);
            assertEquals(want, answer(fast, sql), sql);
            assertEquals(want, answer(tight, sql), "spilled: " + sql);
        }
    }

    @Test
    void testAWholeTableWindowAndAnEmptyInput() {
        for (final var sql : List.of("SELECT id, SUM(v) OVER () AS a, COUNT(*) OVER () AS c FROM t",
                "SELECT id, SUM(v) OVER (PARTITION BY g) AS a FROM t WHERE id < 0")) {
            final var want = answer(slow, sql);
            assertEquals(want, answer(fast, sql), sql);
            assertEquals(want, answer(tight, sql), "spilled: " + sql);
        }
    }

    @Test
    @Timeout(120)
    void testAPartitionPastTheBudgetGoesToTheGeneralPath() {
        // 1,000 rows of g = 0, then 200,000 of g = 1: the second partition passes the 1 MiB partition budget and
        // spills, and the test checks the spilled answer.
        final var rows = new ArrayList<Map<String, Object>>();
        var zero = 0L;
        var one = 0L;
        for (var i = 0; i < 201000; i++) {
            rows.add(Map.of("g", i < 1000 ? 0L : 1L, "v", (long) (i % 7)));
            if (i < 1000) {
                zero += i % 7;
            } else {
                one += i % 7;
            }
        }
        ok(tight.register("w", ok(Table.rows("w", rows))));
        final var groups = ok(tight.execute("SELECT g, COUNT(*) AS c, MIN(a) AS low, MAX(a) AS high FROM "
                + "(SELECT g, SUM(v) OVER (PARTITION BY g) AS a FROM w) q GROUP BY g ORDER BY g"));
        // A SUM of integers is a decimal: compared as text.
        assertEquals(List.of("0|1000|" + zero + "|" + zero, "1|200000|" + one + "|" + one), groups.rows().stream()
                .map(row -> row.values().stream().map(String::valueOf).collect(Collectors.joining("|"))).toList());
    }

    @ParameterizedTest(name = "a join on {0} agrees with the boxed values")
    @MethodSource("joins")
    void testAJoinOnLabelAgreesWithTheBoxedValues(final String label, final String on) {
        final var sql = "SELECT x.id AS a, y.id AS b FROM t x JOIN (SELECT * FROM t WHERE id < 300) y ON " + on;
        assertEquals(answer(slow, sql), answer(fast, sql), sql);
    }
}

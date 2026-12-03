package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigInteger;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A hash join chains its build rows by the hash of their keys and compares keys on the typed columns. Joins on every
 * kind of key it chains (integers, doubles with NaN and -0.0, text, composites,
 * NULL-safe keys), and on the keys it leaves to the map (an integer against a double, a decimal), give the pairs a
 * nested loop gives, for each join type, built on either side, in memory and spilled. The rows are drawn from a
 * generator with a fixed seed, and the reference is computed from them.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class JoinKeysTests {

    private static final Schema SCHEMA = new Schema(List.of(Field.of("rn", DataType.INT64),
            Field.of("i", DataType.INT64), Field.of("g", DataType.INT32), Field.of("d", DataType.FLOAT64),
            Field.of("t", DataType.STRING), Field.of("f", DataType.FLOAT64), Field.of("c", DataType.INT64),
            Field.of("m", DataType.DECIMAL).withDecimal(10, 2), Field.of("dd", DataType.DATE),
            Field.of("tt", DataType.TIMESTAMP)));

    private static final List<Map<String, Object>> SMALL;
    private static final List<Map<String, Object>> BIG;
    private static final Map<String, List<Equality>> CASES = cases();

    static {
        final var random = new Random(83);
        SMALL = rows(random, 150);
        BIG = rows(random, 700);
    }

    @TempDir
    Path directory;
    private List<SQLEngine> engines;

    private static Map<String, List<Equality>> cases() {
        final var out = new LinkedHashMap<String, List<Equality>>();
        out.put("integer", List.of(new Equality("i", "i", false)));
        out.put("int32 and int64", List.of(new Equality("g", "c", false)));
        out.put("double", List.of(new Equality("d", "d", false)));
        out.put("text", List.of(new Equality("t", "t", false)));
        out.put("composite", List.of(new Equality("i", "i", false), new Equality("t", "t", false),
                new Equality("d", "d", false)));
        out.put("null-safe", List.of(new Equality("g", "g", true), new Equality("t", "t", true)));
        out.put("integer against double", List.of(new Equality("c", "f", false)));
        out.put("decimal", List.of(new Equality("m", "m", false)));
        out.put("date", List.of(new Equality("dd", "dd", false)));
        out.put("timestamp and integer", List.of(new Equality("tt", "tt", false), new Equality("i", "i", false)));
        out.put("date against timestamp", List.of(new Equality("dd", "tt", false)));
        return out;
    }

    /**
     * One of {@code values}, or NULL one time in six.
     */
    private static Object some(final Random random, final List<?> values) {
        return random.nextInt(6) == 0 ? null : values.get(random.nextInt(values.size()));
    }

    private static List<Map<String, Object>> rows(final Random random, final int n) {
        final var doubles = List.of(Double.NaN, -0.0, 0.0, 1.5, -2.0, Double.POSITIVE_INFINITY);
        final var texts = List.of("", "a", "é", "😀", "ab", "A");
        final var spread = new ArrayList<Long>();
        for (var v = 0L; v < 40; v++) {
            spread.add(v * 1000003 - 7);
        }
        final var dates = new ArrayList<Instant>();
        final var times = new ArrayList<Instant>();
        final var first = Instant.parse("2024-01-01T00:00:00Z");
        for (var v = 0; v < 5; v++) {
            dates.add(first.plus(Duration.ofDays(v)));
            times.add(first.plus(Duration.ofDays(v)).plus(Duration.ofHours(v % 2 == 0 ? 0 : 6)));
        }
        final var out = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < n; i++) {
            final var row = new HashMap<String, Object>();
            row.put("rn", (long) i);
            row.put("i", some(random, spread));
            row.put("g", some(random, List.of(1L, 2L, 3L)));
            row.put("d", some(random, doubles));
            row.put("t", some(random, texts));
            row.put("f", some(random, List.of(1.0, 2.0, 3.5)));
            row.put("c", some(random, List.of(1L, 2L, 3L)));
            row.put("m", some(random, List.of(new Decimal(BigInteger.valueOf(150), 2),
                    new Decimal(BigInteger.TWO, 0))));
            row.put("dd", some(random, dates));
            row.put("tt", some(random, times));
            out.add(row);
        }
        return out;
    }

    /**
     * Whether {@code x} and {@code y} are equal join key values: NULL never (or, with {@code safe}, only NULL), NaN
     * equals NaN, -0.0 equals 0.0, an integer equals a double of its value, a decimal compares by value.
     */
    private static boolean equal(final Object x, final Object y, final boolean safe) {
        if (x == null || y == null) {
            return safe && x == null && y == null;
        }
        if (x instanceof Double a && y instanceof Double b) {
            return a.isNaN() && b.isNaN() || a.doubleValue() == b.doubleValue();
        }
        if (x instanceof Long a && y instanceof Double b) {
            return a.doubleValue() == b;
        }
        if (x instanceof Double a && y instanceof Long b) {
            return a == b.doubleValue();
        }
        return x.equals(y);
    }

    /**
     * The pairs {@code rn_a|rn_b} (with {@code -} for a padded side) of the join of {@code left} and {@code right}.
     */
    private static List<String> expected(final String type, final List<Map<String, Object>> left,
            final List<Map<String, Object>> right, final List<Equality> keys) {
        final var out = new ArrayList<String>();
        final var matched = new HashSet<Object>();
        for (final var x : left) {
            var hit = false;
            for (final var y : right) {
                if (keys.stream().allMatch(key -> equal(x.get(key.left()), y.get(key.right()), key.safe()))) {
                    out.add(x.get("rn") + "|" + y.get("rn"));
                    hit = true;
                    matched.add(y.get("rn"));
                }
            }
            if (!hit && (type.equals("LEFT") || type.equals("FULL"))) {
                out.add(x.get("rn") + "|-");
            }
        }
        if (type.equals("RIGHT") || type.equals("FULL")) {
            for (final var y : right) {
                if (!matched.contains(y.get("rn"))) {
                    out.add("-|" + y.get("rn"));
                }
            }
        }
        return out.stream().sorted().toList();
    }

    static Stream<Arguments> joins() {
        final var out = new ArrayList<Arguments>();
        for (final var name : CASES.keySet()) {
            for (final var type : List.of("INNER", "LEFT", "RIGHT", "FULL")) {
                out.add(Arguments.of(type, name, "a", "b"));
                out.add(Arguments.of(type, name, "b", "a"));
            }
        }
        return out.stream();
    }

    @BeforeEach
    void setup() {
        engines = List.of(ok(SQLEngine.open(EngineOptions.unbounded())),
                ok(SQLEngine.open(EngineOptions.builder().threshold(4096).directory(directory).build())));
        for (final var engine : engines) {
            ok(engine.register("a", ok(Table.rows("a", SMALL, SCHEMA))));
            ok(engine.register("b", ok(Table.rows("b", BIG, SCHEMA))));
        }
    }

    @AfterEach
    void teardown() {
        for (final var engine : engines) {
            engine.close();
        }
    }

    @ParameterizedTest(name = "{0} JOIN on {1}, {2} with {3}")
    @MethodSource("joins")
    void testTypeJOINOnNameFromWithOther(final String type, final String name, final String from,
            final String other) {
        final var keys = CASES.get(name);
        final var on = keys.stream().map(key -> "x." + key.left() + (key.safe() ? " IS NOT DISTINCT FROM " : " = ")
                + "y." + key.right()).collect(Collectors.joining(" AND "));
        final var sql = "SELECT x.rn AS l, y.rn AS r FROM " + from + " x " + type + " JOIN " + other + " y ON " + on;
        final var want = from.equals("a") ? expected(type, SMALL, BIG, keys) : expected(type, BIG, SMALL, keys);
        for (var index = 0; index < engines.size(); index++) {
            final var table = ok(engines.get(index).execute(sql));
            final var got = new ArrayList<String>();
            for (var k = 0; k < table.size(); k++) {
                got.add(Objects.toString(table.column(0).value(k), "-") + "|"
                        + Objects.toString(table.column(1).value(k), "-"));
            }
            assertEquals(want, got.stream().sorted().toList(), (index == 0 ? "in memory" : "spilled") + ": " + sql);
        }
    }

    /**
     * One key equality: the left column, the right column, and whether NULL matches NULL.
     */
    private record Equality(String left, String right, boolean safe) {
    }
}

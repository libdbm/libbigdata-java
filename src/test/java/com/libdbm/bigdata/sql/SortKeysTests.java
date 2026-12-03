package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Internals;
import org.junit.jupiter.api.Test;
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
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A sort orders its rows by comparators made for each key's storage, or by keys normalized to 64 bits with a radix
 * sort. The rows and the sort keys are drawn from a seeded generator, and the reference order is computed from them
 * directly.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class SortKeysTests {

    private static final int N = 3000;

    private static final List<String> COLUMNS = List.of("i", "w", "h", "d", "s", "b", "dt", "ts", "tm", "m");
    private static final Random RANDOM = new Random(82);
    private static final List<Map<String, Object>> ROWS = rows();
    private static final List<List<Order>> TRIALS = draw();
    private static final Table TABLE = ok(Table.rows("t", ROWS, new Schema(List.of(Field.of("rn", DataType.INT64),
            Field.of("i", DataType.INT64), Field.of("w", DataType.INT32), Field.of("h", DataType.INT16),
            Field.of("d", DataType.FLOAT64), Field.of("s", DataType.STRING), Field.of("b", DataType.BOOLEAN),
            Field.of("dt", DataType.DATE), Field.of("ts", DataType.TIMESTAMP), Field.of("tm", DataType.TIME),
            Field.of("m", DataType.DECIMAL).withDecimal(12, 2)))));
    @TempDir
    Path directory;

    /**
     * One of {@code values}, or NULL one time in eight.
     */
    private static Object some(final List<?> values) {
        return RANDOM.nextInt(8) == 0 ? null : values.get(RANDOM.nextInt(values.size()));
    }

    private static List<Map<String, Object>> rows() {
        final var doubles = List.of(Double.NaN, -0.0, 0.0, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, -1.5,
                2.25, 1e300, -1e-300);
        final var strings = List.of("", "a", "ab", "b", "é", "z", "😀", "Z", "aé", "a😀");
        final var integers = new ArrayList<Long>();
        for (var v = -20L; v < 20; v++) {
            integers.add(v * 1000000007L);
        }
        final var narrow = new ArrayList<Long>();
        for (var v = -50L; v < 50; v++) {
            narrow.add(v);
        }
        final var start = Instant.parse("2000-01-01T00:00:00Z");
        final var dates = new ArrayList<Instant>();
        final var stamps = new ArrayList<Instant>();
        for (var v = -5; v < 5; v++) {
            dates.add(start.plus(Duration.ofDays(v * 400L)));
            stamps.add(start.plus(Duration.ofNanos(v * 123456789011L * 1000)));
        }
        final var times = new ArrayList<Duration>();
        for (var v = 0; v < 8; v++) {
            times.add(Duration.ofMinutes(v * 97L));
        }
        final var decimals = new ArrayList<BigInteger>();
        for (var v = -6; v < 6; v++) {
            decimals.add(BigInteger.valueOf(v * 100003L));
        }
        final var out = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < N; i++) {
            final var row = new HashMap<String, Object>();
            row.put("rn", (long) i);
            row.put("i", some(integers));
            row.put("w", some(narrow));
            row.put("h", some(List.of(-32768L, -1L, 0L, 1L, 32767L)));
            row.put("d", some(doubles));
            row.put("s", some(strings));
            row.put("b", some(List.of(true, false)));
            row.put("dt", some(dates));
            row.put("ts", some(stamps));
            row.put("tm", some(times));
            row.put("m", some(decimals));
            out.add(row);
        }
        return out;
    }

    /**
     * The 40 random key lists, drawn after the rows, of 1 to 3 keys each.
     */
    private static List<List<Order>> draw() {
        final var out = new ArrayList<List<Order>>();
        for (var trial = 0; trial < 40; trial++) {
            final var keys = new ArrayList<Order>();
            for (int k = 0, count = 1 + RANDOM.nextInt(3); k < count; k++) {
                keys.add(new Order(COLUMNS.get(RANDOM.nextInt(COLUMNS.size())), RANDOM.nextBoolean(),
                        RANDOM.nextBoolean()));
            }
            out.add(keys);
        }
        return out;
    }

    /**
     * Code point order, as SQL compares text.
     */
    private static int text(final String a, final String b) {
        final var x = a.codePoints().toArray();
        final var y = b.codePoints().toArray();
        for (var i = 0; i < Math.min(x.length, y.length); i++) {
            if (x[i] != y[i]) {
                return x[i] - y[i];
            }
        }
        return x.length - y.length;
    }

    /**
     * Compares two non-null values of one column, NaN after every number and -0.0 equal to 0.0.
     */
    private static int value(final Object a, final Object b) {
        return switch (a) {
            case Double x when b instanceof Double y -> Double.isNaN(x) || Double.isNaN(y)
                    ? (Double.isNaN(x) == Double.isNaN(y) ? 0 : Double.isNaN(x) ? 1 : -1)
                    : (x < y ? -1 : x > y ? 1 : 0);
            case Long x when b instanceof Long y -> x.compareTo(y);
            case String x when b instanceof String y -> text(x, y);
            case Boolean x when b instanceof Boolean y -> x.equals(y) ? 0 : x ? 1 : -1;
            case Instant x when b instanceof Instant y -> x.compareTo(y);
            case Duration x when b instanceof Duration y -> x.compareTo(y);
            case BigInteger x when b instanceof BigInteger y -> x.compareTo(y);
            default -> throw new IllegalStateException(a + " " + b);
        };
    }

    /**
     * The row numbers in the order of {@code keys}, ties in row order.
     */
    private static List<Object> expected(final List<Order> keys) {
        final var sorted = new ArrayList<>(ROWS);
        sorted.sort((x, y) -> {
            for (final var key : keys) {
                final var a = x.get(key.column());
                final var b = y.get(key.column());
                if (a == null || b == null) {
                    if (a == b) {
                        continue;
                    }
                    return (a == null) == key.first() ? -1 : 1;
                }
                final var comparison = value(a, b);
                if (comparison != 0) {
                    return key.ascending() ? comparison : -comparison;
                }
            }
            return Long.compare((Long) x.get("rn"), (Long) y.get("rn"));
        });
        return sorted.stream().map(row -> row.get("rn")).toList();
    }

    static Stream<Arguments> trials() {
        return TRIALS.stream().map(keys -> Arguments.of(keys.stream().map(key -> key.column() + " "
                + (key.ascending() ? "ASC" : "DESC") + " NULLS " + (key.first() ? "FIRST" : "LAST"))
                .collect(Collectors.joining(", ")), keys));
    }

    /**
     * Whether row {@code i} is NULL by {@code nulls}.
     */
    private static boolean empty(final int i, final byte[] nulls) {
        return (nulls[i >> 3] & (1 << (i & 7))) != 0;
    }

    @ParameterizedTest(name = "ORDER BY {0}")
    @MethodSource("trials")
    void testORDERBYOrder(final String order, final List<Order> keys) {
        final var want = expected(keys);
        final var engines = List.of(ok(SQLEngine.open(EngineOptions.unbounded())),
                ok(SQLEngine.open(EngineOptions.builder().threshold(4096).directory(directory).build())));
        try {
            for (var index = 0; index < engines.size(); index++) {
                final var engine = engines.get(index);
                ok(engine.register("t", TABLE));
                for (final var limit : Arrays.asList(null, 37)) {
                    final var sql = "SELECT rn FROM t ORDER BY " + order + (limit == null ? "" : " LIMIT " + limit);
                    final var result = ok(engine.execute(sql));
                    assertEquals(limit == null ? want : want.subList(0, limit), result.column(0).values(),
                            (index == 0 ? "in memory" : "spilled") + ": " + sql);
                }
            }
        } finally {
            engines.forEach(SQLEngine::close);
        }
    }

    @Test
    void testNULLKeysWhoseSlotsHoldOtherValuesSortByTheNextKey() {
        // A computed column leaves whatever its loop left in a NULL slot.
        final var count = 500;
        final var values = new double[count];
        final var nulls = new byte[(count + 7) >> 3];
        for (var i = 0; i < count; i++) {
            values[i] = RANDOM.nextDouble() * 1000;
            if (i % 3 != 0) {
                nulls[i >> 3] |= (byte) (1 << (i & 7));
            }
        }
        final var names = new ArrayList<String>();
        final var numbers = new ArrayList<Long>();
        for (var i = 0; i < count; i++) {
            names.add("k" + RANDOM.nextInt(50));
            numbers.add((long) i);
        }
        final var schema = new Schema(List.of(Field.of("rn", DataType.INT64), Field.of("v", DataType.FLOAT64),
                Field.of("s", DataType.STRING)));
        final var table = ok(Table.of("g", List.of(ok(IntegerColumn.of("rn", DataType.INT64, numbers)),
                Internals.access().floats("v", DataType.FLOAT64, values, nulls), ok(StringColumn.of("s", names))),
                schema));
        try (var engine = ok(SQLEngine.open(EngineOptions.unbounded()))) {
            ok(engine.register("g", table));
            final var result = ok(engine.execute("SELECT rn FROM g ORDER BY v ASC NULLS LAST, s ASC, rn"));
            final var rows = new ArrayList<Integer>();
            for (var i = 0; i < count; i++) {
                rows.add(i);
            }
            rows.sort((a, b) -> {
                final var x = empty(a, nulls) ? null : values[a];
                final var y = empty(b, nulls) ? null : values[b];
                if (x != null || y != null) {
                    if (x == null) {
                        return 1;
                    }
                    if (y == null) {
                        return -1;
                    }
                    final var c = Double.compare(x, y);
                    if (c != 0) {
                        return c;
                    }
                }
                final var c = names.get(a).compareTo(names.get(b));
                return c != 0 ? c : a - b;
            });
            assertEquals(rows.stream().map(Integer::longValue).toList(), result.column(0).values());
        }
    }

    /**
     * One sort key: the column, ASC or DESC, and NULLS FIRST or LAST.
     */
    record Order(String column, boolean ascending, boolean first) {
    }
}

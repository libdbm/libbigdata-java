package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Internals;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.sql.internal.Kernels;
import com.libdbm.bigdata.sql.internal.expression.PhysicalColumnExpression;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The path the sort keys take. A key column of integers of any width,
 * floats, text, booleans, dates, timestamps, times or decimals held as integers is compared on its typed buffers by
 * the sort, the top-N, the spilled merge and the window's partitions; a boxed column, and a pair of two forms, compare
 * their boxed values. Each answer
 * is the one the boxed values give, NULL slots never read.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class OrderingTests {

    private static final int N = 3000;

    private static final List<DataType> TYPES = List.of(DataType.INT8, DataType.INT16, DataType.INT32,
            DataType.INT64, DataType.FLOAT32, DataType.FLOAT64, DataType.STRING, DataType.BOOLEAN, DataType.DATE,
            DataType.TIMESTAMP, DataType.TIME, DataType.DECIMAL);

    @TempDir
    Path directory;

    /**
     * A value of {@code type} drawn from {@code random}, NULL about one row in nine.
     */
    private static Object value(final DataType type, final Random random) {
        if (random.nextInt(9) == 0) {
            return null;
        }
        final var pick = random.nextInt(40);
        return switch (type) {
            case INT8, INT16, INT32, INT64 -> (long) pick - 12;
            case FLOAT32 -> List.of(Double.NaN, -0.0, 0.0, 1.5, -2.5, (double) pick).get(pick % 6);
            case FLOAT64 -> List.of(Double.NaN, -0.0, 0.0, Double.NEGATIVE_INFINITY, 1e300, (double) pick)
                    .get(pick % 6);
            case STRING -> List.of("a", "é", "", "zz", "😀", "A", "a😀", "aé").get(pick % 8);
            case BOOLEAN -> pick % 2 == 0;
            case DATE -> Instant.ofEpochSecond(86_400L * (pick - 20));
            case TIMESTAMP -> Instant.ofEpochSecond(86_400L * pick + 7, 1000);
            case TIME -> Duration.ofSeconds(pick, 5000);
            case DECIMAL -> BigInteger.valueOf(pick * 125L - 1000);
            default -> throw new IllegalArgumentException(type.toString());
        };
    }

    private static Field field(final DataType type) {
        return type == DataType.DECIMAL ? Field.of("k", type).withDecimal(12, 2) : Field.of("k", type);
    }

    /**
     * A table {@code t} of {@code rn} and a key column {@code k} of {@code type}, typed.
     */
    private static Table typed(final DataType type) {
        final var random = new Random(type.ordinal());
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < N; i++) {
            final var row = new HashMap<String, Object>();
            row.put("rn", (long) i);
            row.put("k", value(type, random));
            rows.add(row);
        }
        return ok(Table.rows("t", rows, new Schema(List.of(Field.of("rn", DataType.INT64), field(type)))));
    }

    /**
     * {@code table} with every column boxed.
     */
    private static Table boxed(final Table table) {
        final var columns = new ArrayList<Column>();
        for (final var field : table.schema().fields()) {
            columns.add(ok(ListColumn.of(field.name(), field.type(), table.column(field.name()).value().orElseThrow()
                    .values())));
        }
        return ok(Table.of("t", columns, table.schema()));
    }

    /**
     * The choices {@code operator} notes while {@code sql} runs on {@code engine}, and its result.
     */
    private static List<Choice> choices(final SQLEngine engine, final String sql, final String operator,
            final List<Table> out) {
        return Choice.watch(() -> out.add(ok(engine.execute(sql)))).stream()
                .filter(choice -> choice.operator().equals(operator)).toList();
    }

    /**
     * The values of {@code table}'s first column.
     */
    private static List<Object> values(final Table table) {
        return table.column(0).values();
    }

    /**
     * The boxed order of row {@code a} of {@code x} and row {@code b} of {@code y} under {@code key}.
     */
    private static int reference(final PhysicalSort.Key key, final Column x, final int a, final Column y,
            final int b) {
        final var l = x.value(a);
        final var r = y.value(b);
        if (l == null || r == null) {
            return l == r ? 0 : (l == null) == key.nullsFirst() ? -1 : 1;
        }
        final var order = Integer.signum(Kernels.compare(l, r));
        return key.ascending() ? order : -order;
    }

    @Test
    void testEachKeyTypeSortsOnTypedComparators() {
        for (final var type : TYPES) {
            final var table = typed(type);
            try (var fast = ok(SQLEngine.open(EngineOptions.unbounded()));
                    var slow = ok(SQLEngine.open(EngineOptions.unbounded()))) {
                ok(fast.register("t", table));
                ok(slow.register("t", boxed(table)));
                for (final var order : List.of("k ASC NULLS LAST, rn DESC", "k DESC NULLS FIRST, rn",
                        "k DESC NULLS LAST, rn", "k ASC NULLS FIRST, rn DESC")) {
                    final var sql = "SELECT rn FROM t ORDER BY " + order;
                    final var out = new ArrayList<Table>();
                    final var typed = choices(fast, sql, "sort", out);
                    final var reference = choices(slow, sql, "sort", out);
                    assertFalse(typed.isEmpty(), type + ": " + sql);
                    assertTrue(typed.stream().allMatch(Choice::typed), type + ": " + typed);
                    assertTrue(reference.stream().noneMatch(Choice::typed), type + ": " + reference);
                    assertEquals(values(out.get(1)), values(out.getFirst()), type + ": " + sql);
                }
            }
        }
    }

    @Test
    void testASortOfTypedKeysTakesTheRadixSort() {
        for (final var type : TYPES) {
            final var table = typed(type);
            try (var engine = ok(SQLEngine.open(EngineOptions.unbounded()))) {
                ok(engine.register("t", table));
                for (final var sql : List.of("SELECT rn FROM t ORDER BY k DESC NULLS FIRST, rn",
                        "SELECT rn FROM t ORDER BY k, rn DESC LIMIT 37")) {
                    final var seen = Choice.watch(() -> ok(engine.execute(sql))).stream()
                            .filter(choice -> choice.operator().equals("sort") || choice.operator().equals("top-n"))
                            .toList();
                    assertFalse(seen.isEmpty(), type + ": " + sql);
                    assertTrue(seen.stream().allMatch(choice -> choice.typed() && choice.reason().equals("radix")),
                            type + ": " + seen);
                }
            }
        }
    }

    @Test
    void testASortWithABoxedKeyTakesTheComparatorsAndRanksItsText() {
        try (var engine = ok(SQLEngine.open(EngineOptions.unbounded()))) {
            final var texts = List.of("b", "a😀", "aé", "", "Z");
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = 0; i < 60; i++) {
                final var row = new HashMap<String, Object>();
                row.put("rn", (long) i);
                row.put("l", List.of((long) (i % 2)));
                row.put("s", i % 7 == 0 ? null : texts.get(i % texts.size()));
                rows.add(row);
            }
            ok(engine.register("t", ok(Table.rows("t", rows, new Schema(List.of(Field.of("rn", DataType.INT64),
                    Field.of("l", DataType.LIST), Field.of("s", DataType.STRING)))))));
            final var out = new ArrayList<Table>();
            final var seen = choices(engine, "SELECT rn FROM t ORDER BY s DESC NULLS FIRST, l, rn DESC", "sort", out);
            assertEquals(1, seen.size());
            assertFalse(seen.getFirst().typed());
            final var order = new ArrayList<Long>();
            for (var i = 0L; i < 60; i++) {
                order.add(i);
            }
            order.sort((a, b) -> {
                final var x = a % 7 == 0 ? null : texts.get((int) (a % texts.size()));
                final var y = b % 7 == 0 ? null : texts.get((int) (b % texts.size()));
                if (x == null || y == null) {
                    if (x != y) {
                        return x == null ? -1 : 1;
                    }
                } else if (!x.equals(y)) {
                    return -Arrays.compare(x.codePoints().toArray(), y.codePoints().toArray());
                }
                return a % 2 != b % 2 ? Long.compare(a % 2, b % 2) : Long.compare(b, a);
            });
            assertEquals(order, values(out.getFirst()));
        }
    }

    @Test
    void testTheRadixSortOrdersAsTheComparatorsWithGarbageInNULLSlots() {
        final var access = Internals.access();
        final var random = new Random(159);
        final var n = 5000;
        final var nulls = new byte[(n + 7) >> 3];
        final var doubles = new double[n];
        final var floats = new float[n];
        final var longs = new long[n];
        final var shorts = new short[n];
        final var bits = new byte[(n + 7) >> 3];
        final var specials = new double[]{Double.NaN, -0.0, 0.0, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY,
                -1.5, 2.0, 1e300, -1e-300, Double.MIN_VALUE};
        final var texts = List.of("", "a", "ab", "é", "😀", "Z", "a😀", "aé");
        final var bytes = new StringBuilder();
        final var offsets = new int[n + 1];
        for (var i = 0; i < n; i++) {
            doubles[i] = specials[random.nextInt(specials.length)];
            floats[i] = (float) specials[random.nextInt(specials.length)];
            longs[i] = random.nextBoolean() ? random.nextLong() : random.nextInt(7) - 3;
            shorts[i] = (short) (random.nextInt(9) - 4);
            if (random.nextBoolean()) {
                bits[i >> 3] |= (byte) (1 << (i & 7));
            }
            if (random.nextInt(5) == 0) {
                nulls[i >> 3] |= (byte) (1 << (i & 7));
            }
            bytes.append(texts.get(random.nextInt(texts.size())));
            offsets[i + 1] = bytes.toString().getBytes(StandardCharsets.UTF_8).length;
        }
        final var columns = List.of(access.floats("d", DataType.FLOAT64, doubles, nulls),
                access.floats("f", DataType.FLOAT32, floats, null),
                access.integers("i", DataType.INT64, longs, nulls),
                access.integers("h", DataType.INT16, shorts, null),
                access.primitives("m", DataType.DECIMAL, longs.clone(), null),
                access.primitives("t", DataType.TIMESTAMP, longs.clone(), nulls),
                access.strings("s", offsets, bytes.toString().getBytes(StandardCharsets.UTF_8), nulls),
                access.booleans("b", n, bits, nulls));
        final var expression = new PhysicalColumnExpression("k", DataType.INT64, null, null, null, null);
        for (var trial = 0; trial < 60; trial++) {
            final var keys = new ArrayList<PhysicalSort.Key>();
            final var chosen = new ArrayList<Column>();
            for (int k = 0, count = 1 + random.nextInt(3); k < count; k++) {
                keys.add(new PhysicalSort.Key(expression, random.nextBoolean(), random.nextBoolean()));
                chosen.add(columns.get(random.nextInt(columns.size())));
            }
            final var seen = new ArrayList<int[]>();
            final var choices = Choice.watch(() -> seen.add(ok(Ordering.sorted(keys, chosen, n, "sort"))));
            assertEquals("radix", choices.getFirst().reason());
            final var want = new Integer[n];
            Arrays.setAll(want, i -> i);
            Arrays.sort(want, (a, b) -> {
                for (var k = 0; k < keys.size(); k++) {
                    final var order = reference(keys.get(k), chosen.get(k), a, chosen.get(k), b);
                    if (order != 0) {
                        return order;
                    }
                }
                return 0;
            });
            final var context = keys + " " + chosen.stream().map(Column::name).toList();
            assertEquals(Arrays.asList(want), Arrays.stream(seen.getFirst()).boxed().toList(), context);
        }
    }

    /**
     * The radix sort orders as the comparators at every size the digit width depends
     * on (from no rows to past 2^16), on keys whose varying bits span one to 64, rows already in order and in reverse,
     * and NULLs first or last.
     */
    @Test
    void testTheRadixSortOrdersAsTheComparatorsAtEverySize() {
        final var access = Internals.access();
        final var random = new Random(211);
        final var expression = new PhysicalColumnExpression("k", DataType.INT64, null, null, null, null);
        for (final var n : new int[]{0, 1, 2, 3, 17, 255, 4097, 70_000}) {
            final var nulls = new byte[(n + 7) >> 3];
            final var wide = new long[n];
            final var narrow = new long[n];
            final var ascending = new long[n];
            final var descending = new long[n];
            final var doubles = new double[n];
            final var bits = new byte[(n + 7) >> 3];
            for (var i = 0; i < n; i++) {
                wide[i] = random.nextLong();
                narrow[i] = random.nextInt(5) - 2;
                ascending[i] = i * 3L;
                descending[i] = -i;
                doubles[i] = random.nextInt(50) == 0 ? Double.NaN : random.nextGaussian() * 1e6;
                if (random.nextBoolean()) {
                    bits[i >> 3] |= (byte) (1 << (i & 7));
                }
                if (random.nextInt(7) == 0) {
                    nulls[i >> 3] |= (byte) (1 << (i & 7));
                }
            }
            final var columns = List.of(access.integers("w", DataType.INT64, wide, nulls),
                    access.integers("n", DataType.INT64, narrow, null),
                    access.integers("a", DataType.INT64, ascending, null),
                    access.integers("r", DataType.INT64, descending, null),
                    access.floats("d", DataType.FLOAT64, doubles, nulls),
                    access.booleans("b", n, bits, null));
            for (var trial = 0; trial < 12; trial++) {
                final var keys = new ArrayList<PhysicalSort.Key>();
                final var chosen = new ArrayList<Column>();
                for (int k = 0, count = 1 + random.nextInt(3); k < count; k++) {
                    keys.add(new PhysicalSort.Key(expression, random.nextBoolean(), random.nextBoolean()));
                    chosen.add(columns.get(random.nextInt(columns.size())));
                }
                final var want = new Integer[n];
                Arrays.setAll(want, i -> i);
                Arrays.sort(want, (a, b) -> {
                    for (var k = 0; k < keys.size(); k++) {
                        final var order = reference(keys.get(k), chosen.get(k), a, chosen.get(k), b);
                        if (order != 0) {
                            return order;
                        }
                    }
                    return 0;
                });
                final var context = n + " rows, " + keys + " " + chosen.stream().map(Column::name).toList();
                assertEquals(Arrays.asList(want), Arrays.stream(ok(Ordering.sorted(keys, chosen, n, "sort"))).boxed()
                        .toList(), context);
            }
        }
    }

    /**
     * A text key sorts by its first 8 bytes past those its rows share, and the rows tied on
     * them by their further bytes ({@code refine}, for runs of 64 or more) or the comparators, as the comparators order
     * them: texts sharing long prefixes, of 8 and 9 bytes, with NUL bytes, multi-byte letters, empty and NULL, alone
     * and before an integer key, ascending and descending.
     */
    @Test
    void testTheRadixSortOrdersTextsAsTheComparatorsPastTheirPrefixes() {
        final var access = Internals.access();
        final var random = new Random(223);
        final var stems = List.of("", "a", "abcdefgh", "abcdefghi", "abcdefgh\0", "abcdefg\0x", "/usr/local/lib/x",
                "/usr/local/lib/y", "/usr/local/lib/xx", "é", "😀", "aé😀", "z", "abcdefghabcdefgh1",
                "abcdefghabcdefgh2");
        final var expression = new PhysicalColumnExpression("k", DataType.INT64, null, null, null, null);
        for (final var n : new int[]{2, 63, 64, 65, 500, 5000}) {
            for (final var common : List.of("", "/data/2026/")) {
                final var nulls = new byte[(n + 7) >> 3];
                final var bytes = new StringBuilder();
                final var offsets = new int[n + 1];
                final var longs = new long[n];
                for (var i = 0; i < n; i++) {
                    bytes.append(common).append(stems.get(random.nextInt(stems.size())));
                    if (random.nextInt(4) == 0) {
                        bytes.append(random.nextInt(3));
                    }
                    offsets[i + 1] = bytes.toString().getBytes(StandardCharsets.UTF_8).length;
                    longs[i] = random.nextInt(4);
                    if (random.nextInt(9) == 0) {
                        nulls[i >> 3] |= (byte) (1 << (i & 7));
                    }
                }
                final var data = bytes.toString().getBytes(StandardCharsets.UTF_8);
                final var columns = List.of(access.strings("s", offsets, data, nulls),
                        access.strings("u", offsets, data, null), access.integers("i", DataType.INT64, longs, null));
                for (final var pair : List.of(List.of(0), List.of(1), List.of(0, 2), List.of(1, 2), List.of(2, 1))) {
                    final var keys = new ArrayList<PhysicalSort.Key>();
                    final var chosen = new ArrayList<Column>();
                    for (final var index : pair) {
                        keys.add(new PhysicalSort.Key(expression, random.nextBoolean(), random.nextBoolean()));
                        chosen.add(columns.get(index));
                    }
                    final var want = new Integer[n];
                    Arrays.setAll(want, i -> i);
                    Arrays.sort(want, (a, b) -> {
                        for (var k = 0; k < keys.size(); k++) {
                            final var order = reference(keys.get(k), chosen.get(k), a, chosen.get(k), b);
                            if (order != 0) {
                                return order;
                            }
                        }
                        return 0;
                    });
                    final var context = n + " rows, '" + common + "', " + keys + " " + chosen.stream()
                            .map(Column::name).toList();
                    final var seen = new ArrayList<int[]>();
                    final var choices = Choice.watch(() -> seen.add(ok(Ordering.sorted(keys, chosen, n, "sort"))));
                    assertEquals("radix", choices.getFirst().reason(), context);
                    assertEquals(Arrays.asList(want), Arrays.stream(seen.getFirst()).boxed().toList(), context);
                }
            }
        }
    }

    @Test
    void testATopNComparesItsCandidatesTyped() {
        for (final var type : TYPES) {
            final var table = typed(type);
            try (var fast = ok(SQLEngine.open(EngineOptions.unbounded()));
                    var slow = ok(SQLEngine.open(EngineOptions.unbounded()))) {
                ok(fast.register("t", table));
                ok(slow.register("t", boxed(table)));
                final var sql = "SELECT rn FROM t ORDER BY k DESC NULLS LAST, rn LIMIT 37";
                final var out = new ArrayList<Table>();
                final var typed = choices(fast, sql, "top-n", out);
                choices(slow, sql, "top-n", out);
                assertFalse(typed.isEmpty(), type.toString());
                assertTrue(typed.stream().allMatch(Choice::typed), type + ": " + typed);
                assertEquals(values(out.get(1)), values(out.getFirst()), type + ": " + sql);
            }
        }
    }

    @Test
    void testASpilledSortMergesItsRunsOnTypedParts() {
        for (final var type : TYPES) {
            final var table = typed(type);
            try (var fast = ok(SQLEngine.open(EngineOptions.builder().threshold(4096).directory(directory)
                    .build()));
                    var slow = ok(SQLEngine.open(EngineOptions.unbounded()))) {
                ok(fast.register("t", table));
                ok(slow.register("t", boxed(table)));
                final var sql = "SELECT rn FROM t ORDER BY k ASC NULLS FIRST, rn DESC";
                final var out = new ArrayList<Table>();
                final var typed = choices(fast, sql, "merge", out);
                choices(slow, sql, "merge", out);
                assertFalse(typed.isEmpty(), type.toString());
                assertTrue(typed.stream().allMatch(Choice::typed), type + ": " + typed);
                assertEquals(values(out.get(1)), values(out.getFirst()), type + ": " + sql);
            }
        }
    }

    @Test
    void testASpilledSortMergesItsRunsOnFlatWordsAsInMemory() {
        // Texts sharing long prefixes, past 8 bytes, with NUL bytes, multi-byte letters, empty and NULL; doubles
        // with NaN, -0.0 and 0.0 and NULL; every run's words taken from the text's first byte.
        final var random = new Random(31);
        final var stems = List.of("", "a", "abcdefgh", "abcdefghi", "abcdefgh\0", "abcdefg\0x", "/usr/local/lib/x",
                "/usr/local/lib/y", "/usr/local/lib/xx", "é", "😀", "aé😀", "z", "abcdefghabcdefgh1");
        final var doubles = List.of(Double.NaN, -0.0, 0.0, 1.5, -2.5, Double.NEGATIVE_INFINITY);
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 3000; i++) {
            final var row = new HashMap<String, Object>();
            row.put("rn", (long) i);
            row.put("s", random.nextInt(9) == 0 ? null : (random.nextBoolean() ? "/data/2026/" : "")
                    + stems.get(random.nextInt(stems.size())));
            row.put("f", random.nextInt(9) == 0 ? null : doubles.get(random.nextInt(doubles.size())));
            rows.add(row);
        }
        final var table = ok(Table.rows("t", rows, new Schema(List.of(Field.of("rn", DataType.INT64, false),
                Field.of("s", DataType.STRING), Field.of("f", DataType.FLOAT64)))));
        for (final var order : List.of("s ASC NULLS FIRST, f DESC, rn", "s DESC NULLS LAST, rn DESC",
                "f ASC NULLS LAST, s DESC NULLS FIRST, rn", "s, f NULLS FIRST")) {
            final var sql = "SELECT rn FROM t ORDER BY " + order;
            try (var spilled = ok(SQLEngine.open(EngineOptions.builder().threshold(4096).directory(directory)
                    .build()));
                    var memory = ok(SQLEngine.open(EngineOptions.unbounded()))) {
                ok(spilled.register("t", table));
                ok(memory.register("t", table));
                final var out = new ArrayList<Table>();
                final var merged = choices(spilled, sql, "merge", out);
                out.add(ok(memory.execute(sql)));
                assertEquals(List.of(new Choice("merge", true, "flat words")), merged, sql);
                // The last key is not unique in every query: ties keep the input's order in both.
                assertEquals(values(out.get(1)), values(out.getFirst()), sql);
            }
        }
    }

    @Test
    void testAWindowFindsItsPartitionsAndPeersTyped() {
        for (final var type : TYPES) {
            final var table = typed(type);
            try (var fast = ok(SQLEngine.open(EngineOptions.unbounded()));
                    var slow = ok(SQLEngine.open(EngineOptions.unbounded()))) {
                ok(fast.register("t", table));
                ok(slow.register("t", boxed(table)));
                final var sql = "SELECT rn, RANK() OVER (PARTITION BY k ORDER BY k) AS r, "
                        + "COUNT(*) OVER (PARTITION BY k ORDER BY k) AS c FROM t ORDER BY rn";
                final var out = new ArrayList<Table>();
                final var typed = choices(fast, sql, "window", out);
                final var reference = choices(slow, sql, "window", out);
                assertFalse(typed.isEmpty(), type.toString());
                assertTrue(typed.stream().allMatch(Choice::typed), type + ": " + typed);
                assertTrue(reference.stream().noneMatch(Choice::typed), type + ": " + reference);
                for (var c = 0; c < 3; c++) {
                    assertEquals(out.get(1).column(c).values(), out.getFirst().column(c).values(), type + ": " + sql);
                }
            }
        }
    }

    @Test
    void testAKeyWithNoTypedFormIsComparedBoxed() {
        try (var engine = ok(SQLEngine.open(EngineOptions.unbounded()))) {
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = 0; i < 50; i++) {
                rows.add(Map.of("rn", (long) i, "l", List.of((long) (i % 7), (long) i)));
            }
            ok(engine.register("t", ok(Table.rows("t", rows, new Schema(List.of(Field.of("rn", DataType.INT64),
                    Field.of("l", DataType.LIST)))))));
            final var out = new ArrayList<Table>();
            final var seen = choices(engine, "SELECT rn FROM t ORDER BY l DESC, rn", "sort", out);
            assertEquals(1, seen.size());
            assertFalse(seen.getFirst().typed());
            assertTrue(seen.getFirst().reason().contains("list"), seen.getFirst().reason());
            final var want = new ArrayList<Long>();
            for (var i = 0L; i < 50; i++) {
                want.add(i);
            }
            want.sort((a, b) -> a % 7 != b % 7 ? Long.compare(b % 7, a % 7) : Long.compare(b, a));
            assertEquals(want, values(out.getFirst()));
        }
    }

    @Test
    void testTheComparatorsOrderAsTheBoxedValuesWithGarbageInNULLSlots() {
        final var access = Internals.access();
        final var random = new Random(179);
        final var n = 64;
        final var nulls = new byte[(n + 7) >> 3];
        final var doubles = new double[n];
        final var longs = new long[n];
        final var ints = new int[n];
        final var floats = new float[n];
        final var specials = new double[]{Double.NaN, -0.0, 0.0, Double.POSITIVE_INFINITY, -1.5, 2.0};
        final var texts = List.of("", "a", "ab", "é", "😀", "Z", "a😀");
        final var bytes = new StringBuilder();
        final var offsets = new int[n + 1];
        final var bits = new byte[(n + 7) >> 3];
        for (var i = 0; i < n; i++) {
            doubles[i] = specials[random.nextInt(specials.length)];
            floats[i] = (float) specials[random.nextInt(specials.length)];
            longs[i] = random.nextInt(9) - 4;
            ints[i] = random.nextInt(9) - 4;
            if (random.nextInt(4) == 0) {
                nulls[i >> 3] |= (byte) (1 << (i & 7));
            }
            // A NULL row keeps its text and its bit too.
            bytes.append(texts.get(random.nextInt(texts.size())));
            offsets[i + 1] = bytes.toString().getBytes(StandardCharsets.UTF_8).length;
            if (random.nextBoolean()) {
                bits[i >> 3] |= (byte) (1 << (i & 7));
            }
        }
        final var utf8 = bytes.toString().getBytes(StandardCharsets.UTF_8);
        final var columns = List.of(access.floats("d", DataType.FLOAT64, doubles, nulls),
                access.floats("f", DataType.FLOAT32, floats, nulls),
                access.integers("i", DataType.INT64, longs, nulls),
                access.integers("w", DataType.INT32, ints, nulls),
                access.primitives("m", DataType.DECIMAL, longs.clone(), nulls),
                access.primitives("t", DataType.DATE, longs.clone(), nulls),
                access.strings("s", offsets, utf8, nulls), access.strings("u", offsets, utf8, null),
                access.booleans("b", n, bits, nulls));
        final var expression = new PhysicalColumnExpression("k", DataType.INT64, null, null, null, null);
        for (final var x : columns) {
            for (final var y : columns) {
                final var held = Set.of(DataType.DATE, DataType.DECIMAL, DataType.STRING, DataType.BOOLEAN);
                if ((held.contains(x.type()) || held.contains(y.type())) && x.type() != y.type()) {
                    continue; // a date or a decimal is only compared with its own kind
                }
                for (final var key : List.of(new PhysicalSort.Key(expression, true, false),
                        new PhysicalSort.Key(expression, false, true), new PhysicalSort.Key(expression, false, false),
                        new PhysicalSort.Key(expression, true, true))) {
                    final var parts = List.of(Ordering.part(x));
                    final var others = List.of(Ordering.part(y));
                    final var order = Ordering.rows(List.of(key), parts, others);
                    for (var a = 0; a < n; a++) {
                        for (var b = 0; b < n; b++) {
                            final var want = reference(key, x, a, y, b);
                            final var context = x.name() + " " + y.name() + " " + key + " " + a + " " + b;
                            assertEquals(want, Integer.signum(order.applyAsInt(a, b)), context);
                            assertEquals(want, Integer.signum(Ordering.compare(List.of(key), parts, a, others, b)),
                                    context);
                        }
                    }
                }
            }
        }
        // A sort of each column against itself gives the boxed order, stably.
        for (final var column : columns) {
            final var key = new PhysicalSort.Key(expression, false, true);
            final var sorted = ok(Ordering.sorted(List.of(key), List.of(column), n, "sort"));
            final var want = new Integer[n];
            Arrays.setAll(want, i -> i);
            Arrays.sort(want, (a, b) -> reference(key, column, a, column, b));
            assertEquals(Arrays.asList(want), Arrays.stream(sorted).boxed().toList(), column.name());
        }
    }
}

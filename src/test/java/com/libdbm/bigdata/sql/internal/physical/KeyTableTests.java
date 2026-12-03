package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.sql.internal.MemoryManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Collectors;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The aggregate groups integer, temporal, decimal and text keys in any combination on
 * one typed key table, which answers as the map of boxed keys does, NULL keys included, spreads keys that differ only
 * in high bits, and hands its groups to the map when a batch's key has no lane form. The mixer's spread is checked
 * through the package-private table, in its package. The rows are drawn from a seeded generator.
 */
class KeyTableTests {

    private static final int N = 4000;

    private static final Schema SCHEMA = new Schema(List.of(Field.of("g", DataType.INT64),
            Field.of("b", DataType.INT32), Field.of("s", DataType.STRING), Field.of("t", DataType.STRING),
            Field.of("d", DataType.DATE), Field.of("m", DataType.DECIMAL).withDecimal(9, 2),
            Field.of("v", DataType.FLOAT64)));

    private SQLEngine fast;
    private SQLEngine slow;

    private static List<Map<String, Object>> rows() {
        final var random = new Random(199);
        final var day = Instant.parse("2023-05-01T00:00:00Z");
        final var texts = List.of("a", "é", "", "zz", "😀");
        final var out = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < N; i++) {
            final var row = new HashMap<String, Object>();
            row.put("g", i % 13 == 0 ? null : (long) random.nextInt(40));
            row.put("b", (long) random.nextInt(3));
            row.put("s", i % 11 == 0 ? null : texts.get(random.nextInt(5)));
            row.put("t", "k" + random.nextInt(30));
            row.put("d", i % 17 == 0 ? null : day.plus(Duration.ofDays(random.nextInt(20))));
            row.put("m", BigInteger.valueOf(random.nextInt(50) * 25L));
            row.put("v", random.nextDouble());
            out.add(row);
        }
        return out;
    }

    /**
     * {@code table} with every column as a boxed {@link ListColumn} of its values.
     */
    private static Table boxed(final Table table) {
        final var columns = new ArrayList<Column>();
        for (final var field : table.schema().fields()) {
            columns.add(ok(ListColumn.of(field.name(), field.type(), table.column(field.name()).value().orElseThrow()
                    .values())));
        }
        return ok(Table.of(table.name(), columns, table.schema()));
    }

    /**
     * The rows, each its values joined by {@code |}, sorted.
     */
    private static List<String> answer(final SQLEngine engine, final String sql) {
        return ok(engine.execute(sql)).rows().stream().map(row -> row.values().stream().map(String::valueOf)
                .collect(Collectors.joining("|"))).sorted().toList();
    }

    @BeforeEach
    void setup() {
        final var typed = ok(Table.rows("t", rows(), SCHEMA));
        fast = ok(SQLEngine.open(EngineOptions.unbounded()));
        ok(fast.register("t", typed));
        slow = ok(SQLEngine.open(EngineOptions.unbounded()));
        ok(slow.register("t", boxed(typed)));
    }

    @AfterEach
    void teardown() {
        fast.close();
        slow.close();
    }

    @ParameterizedTest(name = "GROUP BY {0} and DISTINCT {0} agree with the boxed keys")
    @ValueSource(strings = {"g", "s", "d", "m", "g, s", "s, t", "b, d", "m, g", "d, s, g", "t, b, m"})
    void testGROUPBYKeysAndDISTINCTKeysAgreeWithTheBoxedKeys(final String keys) {
        for (final var sql : List.of("SELECT " + keys + ", COUNT(*) AS c, SUM(v) AS x FROM t GROUP BY " + keys,
                "SELECT DISTINCT " + keys + " FROM t")) {
            assertEquals(answer(slow, sql), answer(fast, sql), sql);
        }
    }

    /**
     * A one-part integer key, through the direct index and past it to the hash, numbers its
     * groups as first met, as a map does: sequential, sparse, negative and extreme values, NULLs, spans just inside
     * and outside max(2^17, 8 a group), moving low and high across batches, and a refused group left -1.
     */
    @Test
    void testAOnePartKeyNumbersItsGroupsAsAMapDoesThroughTheIndexAndPast() {
        final var random = new Random(307);
        final var spans = new long[]{1, 1000, (1L << 17) - 1, 1L << 17, (1L << 17) + 1, 1L << 40};
        for (final var span : spans) {
            for (final var origin : new long[]{0, -500, Long.MIN_VALUE + 1, (1L << 61) - 10, Long.MAX_VALUE - span}) {
                final var table = new KeyTable(List.of(Field.of("k", DataType.INT64)), MemoryManager.reservation());
                final var groups = new HashMap<Long, Integer>();
                var none = -1;
                var refused = 0;
                // Every 97th new group is refused, as a full budget refuses it.
                final var asked = new int[1];
                for (var batch = 0; batch < 6; batch++) {
                    final var n = 1 + random.nextInt(3000);
                    final var values = new ArrayList<Long>(n);
                    for (var i = 0; i < n; i++) {
                        // A batch's values drift up or down from the last, so the index grows both ways.
                        final var offset = batch % 2 == 0 ? random.nextLong(span) : span - 1 - random.nextLong(span);
                        values.add(random.nextInt(20) == 0 ? null : origin + offset);
                    }
                    final var ids = new int[n];
                    assertTrue(table.assign(List.of(ok(IntegerColumn.of("k", DataType.INT64, values))), n, ids,
                            bytes -> ++asked[0] % 97 != 0));
                    for (var i = 0; i < n; i++) {
                        final var value = values.get(i);
                        final var known = value == null ? (none < 0 ? null : none) : groups.get(value);
                        final var context = "span " + span + ", origin " + origin + ", batch " + batch + ", row " + i;
                        if (known != null) {
                            assertEquals(known.intValue(), ids[i], context);
                        } else if (ids[i] < 0) {
                            refused++;
                        } else {
                            assertEquals(groups.size() + (none < 0 ? 0 : 1), ids[i], context);
                            if (value == null) {
                                none = ids[i];
                            } else {
                                groups.put(value, ids[i]);
                            }
                        }
                    }
                }
                assertEquals(groups.size() + (none < 0 ? 0 : 1), table.length(), "span " + span);
                final var column = table.column(0, "k", table.length());
                for (final var entry : groups.entrySet()) {
                    assertEquals(entry.getKey(), column.value(entry.getValue()), "span " + span);
                }
                if (none >= 0) {
                    assertNull(column.value(none));
                }
                assertEquals(asked[0] >= 97, refused > 0, "span " + span);
            }
        }
    }

    /**
     * A one-part text key, short texts packed into their lanes and longer ones numbered,
     * numbers its groups as first met, as a map does, and gives its texts back: every length from 0 to 9 bytes, NUL
     * bytes, multi-byte letters, the empty text apart from NULL, texts differing only past their seventh byte.
     */
    @Test
    void testATextKeyNumbersItsGroupsAsAMapDoesAndGivesItsTextsBack() {
        final var random = new Random(311);
        final var pool = new ArrayList<String>();
        for (final var stem : List.of("", "a", "ab", "abcdefg", "abcdefgh", "abcdefghi", "a\0", "\0", "\0\0",
                "é", "éé", "😀", "a😀b", "1234567", "1234568", "12345678", "12345679")) {
            pool.add(stem);
        }
        final var table = new KeyTable(List.of(Field.of("s", DataType.STRING)), MemoryManager.reservation());
        final var groups = new HashMap<String, Integer>();
        var none = -1;
        for (var batch = 0; batch < 4; batch++) {
            final var n = 1 + random.nextInt(500);
            final var values = new ArrayList<String>(n);
            for (var i = 0; i < n; i++) {
                values.add(random.nextInt(15) == 0 ? null : pool.get(random.nextInt(pool.size())));
            }
            final var ids = new int[n];
            assertTrue(table.assign(List.of(ok(StringColumn.of("s", values))), n, ids, bytes -> true));
            for (var i = 0; i < n; i++) {
                final var value = values.get(i);
                final Integer known = value == null ? (none < 0 ? null : none) : groups.get(value);
                if (known != null) {
                    assertEquals(known.intValue(), ids[i], "row " + i + " " + value);
                    continue;
                }
                assertEquals(groups.size() + (none < 0 ? 0 : 1), ids[i], "row " + i + " " + value);
                if (value == null) {
                    none = ids[i];
                } else {
                    groups.put(value, ids[i]);
                }
            }
        }
        final var column = table.column(0, "s", table.length());
        for (final var entry : groups.entrySet()) {
            assertEquals(entry.getKey(), column.value(entry.getValue()));
        }
        if (none >= 0) {
            assertNull(column.value(none));
        }
    }

    /**
     * A key of two or three parts, packed into one lane while its values fit the fields the
     * first batch set, numbers its groups as a map of its parts does and gives each part back: integers and texts,
     * NULLs in each part, the packing kept across batches, given up when a later value falls outside its field, and
     * never made when the first batch's spans need more than 62 bits.
     */
    @Test
    void testASeveralPartKeyNumbersItsGroupsAsAMapDoesPackedAndPast() {
        final var random = new Random(313);
        final var texts = List.of("", "a", "bb", "abcdefgh", "abcdefghij", "é", "\0x");
        // Each case: the integer parts' span in the first batch, and in the later ones.
        final long[][] cases = {{50, 50}, {50, 1L << 20}, {1L << 31, 1L << 31}, {1L << 40, 1L << 40}};
        for (final var shape : List.of(List.of(DataType.INT64, DataType.STRING),
                List.of(DataType.INT32, DataType.INT64, DataType.STRING), List.of(DataType.INT64, DataType.INT64))) {
            for (final var range : cases) {
                final var fields = new ArrayList<Field>();
                for (var k = 0; k < shape.size(); k++) {
                    fields.add(Field.of("k" + k, shape.get(k)));
                }
                final var table = new KeyTable(fields, MemoryManager.reservation());
                final var groups = new HashMap<List<Object>, Integer>();
                for (var batch = 0; batch < 5; batch++) {
                    final var span = batch == 0 ? range[0] : range[1];
                    final var n = 1 + random.nextInt(800);
                    final var parts = new ArrayList<List<Object>>();
                    for (var k = 0; k < shape.size(); k++) {
                        final var values = new ArrayList<Object>(n);
                        for (var i = 0; i < n; i++) {
                            final Object value = switch (shape.get(k)) {
                                case STRING -> texts.get(random.nextInt(texts.size()));
                                case INT32 -> (long) random.nextInt((int) Math.min(span, 1 << 30)) - 7;
                                default -> random.nextLong(span) - span / 2;
                            };
                            values.add(random.nextInt(11) == 0 ? null : value);
                        }
                        parts.add(values);
                    }
                    final var columns = new ArrayList<Column>();
                    for (var k = 0; k < shape.size(); k++) {
                        final var values = parts.get(k);
                        columns.add(shape.get(k) == DataType.STRING
                                ? ok(StringColumn.of("k" + k, values.stream().map(v -> (String) v).toList()))
                                : ok(IntegerColumn.of("k" + k, shape.get(k), values.stream()
                                        .map(v -> (Long) v).toList())));
                    }
                    final var ids = new int[n];
                    assertTrue(table.assign(columns, n, ids, bytes -> true));
                    for (var i = 0; i < n; i++) {
                        final var key = new ArrayList<Object>();
                        for (final var values : parts) {
                            key.add(values.get(i));
                        }
                        final var known = groups.get(key);
                        final var context = shape + " " + Arrays.toString(range) + ", batch " + batch + ", row " + i;
                        if (known != null) {
                            assertEquals(known.intValue(), ids[i], context);
                        } else {
                            assertEquals(groups.size(), ids[i], context);
                            groups.put(key, ids[i]);
                        }
                    }
                }
                assertEquals(groups.size(), table.length());
                for (var k = 0; k < shape.size(); k++) {
                    final var column = table.column(k, "k" + k, table.length());
                    for (final var entry : groups.entrySet()) {
                        final var want = entry.getKey().get(k);
                        final var got = column.value(entry.getValue());
                        assertEquals(want == null ? null : want.toString(), got == null ? null : got.toString(),
                                shape + " part " + k);
                    }
                }
            }
        }
    }

    @Test
    void testKeysDifferingOnlyInHighBitsSpreadOverTheTable() {
        // Multiples of 2^40: a mixer that leaves the low bits empty puts them in one run of slots.
        final var table = new KeyTable(List.of(Field.of("k", DataType.INT64)), MemoryManager.reservation());
        final var values = new ArrayList<Long>();
        for (var i = 0L; i < 20000; i++) {
            values.add(i << 40);
        }
        final var ids = new int[values.size()];
        assertTrue(table.assign(List.of(ok(IntegerColumn.of("k", DataType.INT64, values))), values.size(), ids,
                bytes -> true));
        assertEquals(values.size(), table.length());
        final var low = new HashSet<Long>();
        for (final var value : values) {
            low.add(Lanes.mix(value) & 0xFFFF);
        }
        assertTrue(low.size() > 15000, "low bits: " + low.size());
    }

    @Test
    void testABatchWhoseKeyHasNoLaneFormMovesTheGroupsToTheMap() {
        // Typed rows, then boxed rows holding a decimal past 64 bits: the typed batches fill the key table; the
        // boxed batch has no lane form, so the groups move to the map, which keys it and the rest.
        final var keys = new Schema(List.of(Field.of("m", DataType.DECIMAL).withDecimal(9, 2)));
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 3000; i++) {
            final var row = new HashMap<String, Object>();
            row.put("m", i % 10 == 0 ? null : BigInteger.valueOf(i % 40));
            rows.add(row);
        }
        final var head = ok(Table.rows("h", rows, keys));
        final var data = new ArrayList<Object>();
        for (var i = 0; i < 40; i++) {
            data.add(i % 10 == 0 ? null : i == 7 ? BigInteger.TEN.pow(20) : BigInteger.valueOf(i));
        }
        final var tail = ok(ListColumn.of("m", DataType.DECIMAL, data));
        try (var engine = ok(SQLEngine.open(EngineOptions.unbounded()))) {
            ok(engine.register("h", head));
            ok(engine.register("b", ok(Table.of("b", List.of(tail), keys))));
            final var expected = new HashMap<String, Long>();
            final var values = new ArrayList<Object>(head.column("m").value().orElseThrow().values());
            values.addAll(tail.values());
            for (final var value : values) {
                final var key = value == null ? "null" : new Decimal((BigInteger) value, 2).toString();
                expected.merge(key, 1L, Long::sum);
            }
            final var groups = ok(engine.execute("SELECT m, COUNT(*) AS c FROM "
                    + "(SELECT m FROM h UNION ALL SELECT m FROM b) q GROUP BY m"));
            final var got = new HashMap<String, Long>();
            for (final var row : groups.rows()) {
                got.put(String.valueOf(row.get("m")), (Long) row.get("c"));
            }
            assertEquals(expected, got);
        }
    }
}

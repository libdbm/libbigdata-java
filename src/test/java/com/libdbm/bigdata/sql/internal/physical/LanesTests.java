package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Internals;
import com.libdbm.bigdata.core.internal.Key;
import com.libdbm.bigdata.sql.internal.MemoryManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Objects;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The key kernel's lanes for each type (NULL, NaN, -0.0, a date against a timestamp), its group table
 * against the boxed keys, and its join table and probe against a nested loop.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class LanesTests {

    private static Lanes.View view(final Field field, final Column column) {
        return new Lanes(List.of(field)).view(column, 0, true);
    }

    private static boolean empty(final Lanes.View view, final int i) {
        return view.empty(i);
    }

    /**
     * {@code text}'s lane packed: its length, then its UTF-8 bytes.
     */
    private static long packed(final String text) {
        final var bytes = text.getBytes(StandardCharsets.UTF_8);
        long lane = bytes.length;
        for (final var b : bytes) {
            lane = (lane << 8) | (b & 0xFF);
        }
        return lane;
    }

    /**
     * Each row's group by the boxed keys, numbered as first met: the table's reference.
     */
    private static int[] boxed(final List<Column> columns, final int n) {
        final var seen = new HashMap<Key, Integer>();
        final var out = new int[n];
        for (var i = 0; i < n; i++) {
            out[i] = seen.computeIfAbsent(Key.of(columns, i), key -> seen.size());
        }
        return out;
    }

    /**
     * Random key columns of {@code fields}, a NULL in about one row in seven.
     */
    private static List<Column> columns(final List<Field> fields, final int n, final Random random) {
        final var out = new ArrayList<Column>();
        final var texts = List.of("a", "é", "", "zz", "😀", "ab");
        for (final var field : fields) {
            final var values = new ArrayList<Object>();
            for (var i = 0; i < n; i++) {
                if (random.nextInt(7) == 0) {
                    values.add(null);
                    continue;
                }
                values.add(switch (field.type()) {
                    case STRING -> texts.get(random.nextInt(texts.size()));
                    case DATE -> Instant.ofEpochSecond(86_400L * random.nextInt(9));
                    case DECIMAL -> BigInteger.valueOf(random.nextInt(9) * 25L);
                    case INT32 -> (long) random.nextInt(9);
                    case FLOAT64 -> List.of(Double.NaN, -0.0, 0.0, 1.5).get(random.nextInt(4));
                    default -> (long) random.nextInt(9) << 40;
                });
            }
            out.add(ok(Columns.of(field, values)));
        }
        return out;
    }

    /**
     * The pairs of a nested loop: equal by the boxed keys, a NULL part matching only NULL where null-safe.
     */
    private static List<String> loop(final List<Column> probes, final List<Column> builds, final boolean[] skips) {
        final var out = new ArrayList<String>();
        for (var i = 0; i < probes.getFirst().size(); i++) {
            for (var j = 0; j < builds.getFirst().size(); j++) {
                var equal = true;
                for (var k = 0; k < skips.length && equal; k++) {
                    final var left = probes.get(k).value(i);
                    final var right = builds.get(k).value(j);
                    equal = left == null || right == null ? !skips[k] && left == right
                            : new Key(List.of(left)).equals(new Key(List.of(right)));
                }
                if (equal) {
                    out.add(i + "|" + j);
                }
            }
        }
        return out;
    }

    /**
     * Every pair of {@code probe}, filled a buffer of {@code size} at a time.
     */
    private static List<String> pairs(final ChainProbe probe, final int size) {
        final var out = new ArrayList<String>();
        final var probes = new int[size];
        final var builds = new int[size];
        while (!probe.done()) {
            final var count = probe.fill(probes, builds, 0);
            for (var p = 0; p < count; p++) {
                out.add(probes[p] + "|" + builds[p]);
            }
        }
        return out;
    }

    @Test
    void testIntegersReadAsTheirValuesWidened() {
        final var read = view(Field.of("k", DataType.INT32), ok(IntegerColumn.of("k", DataType.INT8,
                Arrays.asList(1L, null, -3L))));
        assertEquals(1, read.values()[0]);
        assertEquals(-3, read.values()[2]);
        assertTrue(empty(read, 1));
        assertFalse(empty(read, 0));
        final var none = view(Field.of("k", DataType.INT64), ok(IntegerColumn.of("k", DataType.INT64,
                List.of(5L, 6L))));
        assertNull(none.nulls());
    }

    @Test
    void testFloatsReadAsTheirBitsNaNOneValueAndNegativeZeroAsZero() {
        final var other = Double.longBitsToDouble(0x7ff8000000000001L);
        final var read = view(Field.of("f", DataType.FLOAT64), ok(FloatColumn.of("f", DataType.FLOAT64,
                List.of(Double.NaN, other, -0.0, 0.0, 1.5))));
        assertEquals(read.values()[0], read.values()[1]);
        assertEquals(read.values()[2], read.values()[3]);
        assertEquals(Double.doubleToLongBits(1.5), read.values()[4]);
        final var narrow = view(Field.of("f", DataType.FLOAT32), ok(FloatColumn.of("f", DataType.FLOAT32,
                List.of(1.5, -0.0))));
        assertEquals(Double.doubleToLongBits(1.5), narrow.values()[0]);
        assertEquals(0, narrow.values()[1]);
    }

    @Test
    void testTextsAreNumberedAsFirstMetAndAnUnseenTextMatchesNothing() {
        // A text of at most 7 bytes is its packed lane; a longer one its number under TAG.
        final var lanes = new Lanes(List.of(Field.of("s", DataType.STRING)));
        final var first = lanes.view(ok(StringColumn.of("s", Arrays.asList("bbbbbbbbb", "a", "bbbbbbbbb", null, "é",
                "", "aaaaaaaaa", "1234567"))), 0, true);
        assertArrayEquals(new long[]{Texts.TAG, packed("a"), Texts.TAG, 0, packed("é"), 0, Texts.TAG | 1,
                packed("1234567")}, first.values());
        assertEquals(2, first.length(4));
        assertTrue(empty(first, 3));
        assertFalse(empty(first, 5));
        final var probe = lanes.view(ok(StringColumn.of("s", List.of("a", "zzzzzzzzz", "aaaaaaaaa"))), 0, false);
        assertArrayEquals(new long[]{packed("a"), -2, Texts.TAG | 1}, probe.values());
        // Past the first slots and bytes: the dictionary grows and keeps every number.
        final var many = new ArrayList<String>();
        for (var i = 0; i < 5000; i++) {
            many.add("long text " + i + "x".repeat(i % 7));
        }
        final var grown = lanes.view(ok(StringColumn.of("s", many)), 0, true);
        final var again = lanes.view(ok(StringColumn.of("s", many)), 0, false);
        assertArrayEquals(grown.values(), again.values());
        assertEquals(Texts.TAG | 2, grown.values()[0]);
    }

    @Test
    void testADateNeverMeetsATimestamp() {
        final var midnight = Instant.parse("1970-01-02T00:00:00Z");
        final var dates = ok(Columns.of(Field.of("d", DataType.DATE), List.of(midnight)));
        final var stamps = ok(Columns.of(Field.of("t", DataType.TIMESTAMP), List.of(midnight)));
        // Each reads on its own type: a day against microseconds.
        assertEquals(1, view(Field.of("d", DataType.DATE), dates).values()[0]);
        assertEquals(86_400_000_000L, view(Field.of("t", DataType.TIMESTAMP), stamps).values()[0]);
        // A timestamp under a date key is retyped, which a midnight survives and a later instant does not.
        assertEquals(1, view(Field.of("d", DataType.DATE), stamps).values()[0]);
        final var later = ok(Columns.of(Field.of("t", DataType.TIMESTAMP), List.of(midnight.plusSeconds(1))));
        assertNull(view(Field.of("d", DataType.DATE), later));
        final var times = ok(Columns.of(Field.of("t", DataType.TIME), List.of(Duration.ofSeconds(2))));
        assertEquals(2_000_000, view(Field.of("t", DataType.TIME), times).values()[0]);
    }

    @Test
    void testADecimalReadsAsItsUnscaledValueAndOnePast64BitsHasNoLaneForm() {
        final var field = Field.of("m", DataType.DECIMAL).withDecimal(9, 2);
        final var typed = ok(Columns.of(field, Arrays.asList(BigInteger.valueOf(125), null)));
        final var read = view(field, typed);
        assertEquals(125, read.values()[0]);
        assertTrue(empty(read, 1));
        final var boxed = ok(ListColumn.of("m", DataType.DECIMAL, List.of(BigInteger.valueOf(7),
                BigInteger.TEN.pow(20))));
        assertNull(view(field, boxed));
        final var small = ok(ListColumn.of("m", DataType.DECIMAL, List.of(BigInteger.valueOf(7))));
        assertEquals(7, view(field, small).values()[0]);
    }

    @Test
    void testABoxedColumnIsRetypedAndABooleanHasNoLaneForm() {
        final var boxed = ok(ListColumn.of("k", DataType.INT64, Arrays.asList(4L, null)));
        final var read = view(Field.of("k", DataType.INT64), boxed);
        assertEquals(4, read.values()[0]);
        assertTrue(empty(read, 1));
        final var text = ok(ListColumn.of("s", DataType.STRING, List.of("x", "y", "x")));
        assertArrayEquals(new long[]{packed("x"), packed("y"), packed("x")}, view(Field.of("s", DataType.STRING),
                text).values());
        assertNull(view(Field.of("k", DataType.INT64), ok(BoolColumn.of("b", List.of(true)))));
    }

    @Test
    void testTheTableHoldsTheExpectedTypes() {
        for (final var type : List.of(DataType.INT8, DataType.INT16, DataType.INT32, DataType.INT64, DataType.STRING,
                DataType.DATE, DataType.TIMESTAMP, DataType.TIME)) {
            assertTrue(KeyTable.holds(type, null), type.toString());
            assertTrue(KeyTable.joins(type, null), type.toString());
        }
        assertTrue(KeyTable.holds(DataType.DECIMAL, 18));
        assertFalse(KeyTable.holds(DataType.DECIMAL, 19));
        assertFalse(KeyTable.holds(DataType.DECIMAL, null));
        assertFalse(KeyTable.joins(DataType.DECIMAL, null));
        for (final var type : List.of(DataType.FLOAT32, DataType.FLOAT64)) {
            assertFalse(KeyTable.holds(type, null));
            assertTrue(KeyTable.joins(type, null));
        }
        for (final var type : List.of(DataType.BOOLEAN, DataType.BINARY, DataType.LIST, DataType.STRUCT,
                DataType.MAP, DataType.INTERVAL, DataType.NULL)) {
            assertFalse(KeyTable.joins(type, null), type.toString());
        }
    }

    @Test
    void testTheTableGroupsAsTheBoxedKeysNullAGroupOfItsOwn() {
        final var random = new Random(7);
        final var decimal = Field.of("m", DataType.DECIMAL).withDecimal(9, 2);
        for (final var fields : List.of(List.of(Field.of("g", DataType.INT64)), List.of(Field.of("s",
                DataType.STRING)), List.of(Field.of("g", DataType.INT32), Field.of("s", DataType.STRING)),
                List.of(Field.of("d", DataType.DATE), decimal, Field.of("s", DataType.STRING)))) {
            final var table = new KeyTable(fields, MemoryManager.reservation());
            final var reference = new ArrayList<Column>();
            final var all = new ArrayList<int[]>();
            // Batches past the first slots, so the table grows and rehashes.
            for (var batch = 0; batch < 4; batch++) {
                final var columns = columns(fields, 3000, random);
                final var ids = new int[3000];
                assertTrue(table.assign(columns, 3000, ids, bytes -> true));
                all.add(ids);
                if (reference.isEmpty()) {
                    reference.addAll(columns);
                } else {
                    for (var k = 0; k < columns.size(); k++) {
                        final var values = new ArrayList<Object>(reference.get(k).values());
                        values.addAll(columns.get(k).values());
                        reference.set(k, ok(Columns.of(fields.get(k), values)));
                    }
                }
            }
            final var want = boxed(reference, 12000);
            final var got = new int[12000];
            for (var batch = 0; batch < 4; batch++) {
                System.arraycopy(all.get(batch), 0, got, batch * 3000, 3000);
            }
            assertArrayEquals(want, got, fields.toString());
            // The groups' keys come back typed, as their values boxed would.
            final var groups = table.length();
            for (var k = 0; k < fields.size(); k++) {
                final var column = table.column(k, "k", groups);
                final var values = new ArrayList<Object>();
                for (var g = 0; g < groups; g++) {
                    values.add(null);
                }
                for (var i = 0; i < 12000; i++) {
                    values.set(got[i], reference.get(k).value(i));
                }
                final var boxedColumn = ok(Columns.values("k", fields.get(k).type(), values));
                assertEquals(boxedColumn.getClass(), column.getClass());
                assertEquals(boxedColumn.type(), column.type());
                assertEquals(boxedColumn.nullable(), column.nullable());
                assertEquals(values, column.values());
            }
        }
    }

    @Test
    void testANullKeyIsNotTheValueItsSlotHolds() {
        // A value whose hash takes the slot a NULL's hash takes first, and a NULL row holding that value beneath its
        // NULL: the NULL is still a group of its own.
        final var mask = 4 * 1024 - 1;
        var value = 0L;
        while ((Lanes.mix(value) & mask) != (Lanes.mix(Lanes.NULL) & mask)) {
            value++;
        }
        final var column = Internals.access().integers("k", DataType.INT64, new long[]{value, value},
                new byte[]{2});
        final var table = new KeyTable(List.of(Field.of("k", DataType.INT64)), MemoryManager.reservation());
        final var ids = new int[2];
        assertTrue(table.assign(List.of(column), 2, ids, bytes -> true));
        assertArrayEquals(new int[]{0, 1}, ids);
        assertEquals(Arrays.asList(value, null), table.column(0, "k", 2).values());
    }

    @Test
    void testAGroupLeftOutByAdmitGetsNoId() {
        final var table = new KeyTable(List.of(Field.of("s", DataType.STRING)), MemoryManager.reservation());
        final var ids = new int[4];
        final var sizes = new ArrayList<Integer>();
        assertTrue(table.assign(List.of(ok(StringColumn.of("s", Arrays.asList("ab", null, "é", "ab")))), 4, ids,
                bytes -> {
                    sizes.add(bytes);
                    return sizes.size() != 3;
                }));
        assertArrayEquals(new int[]{0, 1, -1, 0}, ids);
        // A key's weight: 48, and 16 and two a byte per part.
        assertEquals(List.of(68, 64, 68), sizes);
        final var integers = new KeyTable(List.of(Field.of("k", DataType.INT64)), MemoryManager.reservation());
        assertFalse(integers.assign(List.of(ok(BoolColumn.of("k", List.of(true)))), 1, new int[1], bytes -> true));
    }

    @Test
    void testTheJoinTablePairsAsANestedLoopResumingMidRow() {
        final var random = new Random(11);
        for (final var fields : List.of(List.of(Field.of("g", DataType.INT64)), List.of(Field.of("f",
                DataType.FLOAT64)), List.of(Field.of("s", DataType.STRING)), List.of(Field.of("g", DataType.INT64),
                        Field.of("s", DataType.STRING)),
                List.of(Field.of("d", DataType.DATE)))) {
            for (final var safe : List.of(false, true)) {
                final var skips = new boolean[fields.size()];
                Arrays.fill(skips, !safe);
                final var builds = columns(fields, 300, random);
                final var probes = columns(fields, 200, random);
                final var table = Objects.requireNonNull(ChainTable.of(builds, skips));
                final var want = loop(probes, builds, skips);
                for (final var size : List.of(1, 7, 1024)) {
                    assertEquals(want, pairs(Objects.requireNonNull(table.probe(probes)), size),
                            fields + " null-safe " + safe + " buffer " + size);
                }
            }
        }
    }

    @Test
    void testOnePartWithNoNullsWalksItsChainsByValue() {
        final var builds = ok(IntegerColumn.of("k", DataType.INT64, List.of(1L, 2L, 1L, 3L, 1L)));
        final var probes = ok(IntegerColumn.of("k", DataType.INT32, List.of(1L, 4L, 3L)));
        final var table = Objects.requireNonNull(ChainTable.of(List.of(builds), new boolean[]{true}));
        assertEquals(List.of("0|0", "0|2", "0|4", "2|3"), pairs(Objects.requireNonNull(table.probe(List.of(
                probes))), 2));
    }

    @Test
    void testTheJoinTableRefusesADecimalABooleanAndAProbeWithNoLaneForm() {
        final var decimal = ok(Columns.of(Field.of("m", DataType.DECIMAL).withDecimal(9, 2), List.of(
                BigInteger.ONE)));
        assertNull(ChainTable.of(List.of(decimal), new boolean[]{true}));
        assertNull(ChainTable.of(List.of(ok(BoolColumn.of("b", List.of(true)))), new boolean[]{true}));
        final var key = ok(IntegerColumn.of("k", DataType.INT64, List.of(1L)));
        final var table = Objects.requireNonNull(ChainTable.of(List.of(key), new boolean[]{true}));
        assertNull(table.probe(List.of(ok(BoolColumn.of("b", List.of(true))))));
        assertNotEquals(null, table.probe(List.of(ok(ListColumn.of("k", DataType.INT64, List.of(1L))))));
    }
}

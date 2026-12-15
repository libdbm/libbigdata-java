package com.libdbm.bigdata.core;

import com.libdbm.bigdata.core.internal.Key;
import com.libdbm.bigdata.scan.internal.Rows;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the composite, content and binary keys, and the row keys {@link Rows#keys} builds from them.
 */
class KeyTests {

    private static Key key(final Object... parts) {
        return new Key(Arrays.asList(parts));
    }

    @Test
    void testTuplesAStringJoinWouldCollideStayDistinct() {
        // ("1", "23") and ("12", "3") are "123" under a naive join.
        assertNotEquals(key("1", "23"), key("12", "3"));
        assertNotEquals(key(1L, 23L), key(12L, 3L));
    }

    /**
     * Two entries that box alike match one of the other map's; equality holds both ways or not.
     */
    @Test
    void testMapEqualityIsSymmetric() {
        final var twice = new HashMap<Object, Object>();
        twice.put(1, "a");
        twice.put(1L, "a");
        final var other = new HashMap<Object, Object>();
        other.put(1L, "a");
        other.put(2L, "a");
        assertEquals(key(twice).equals(key(other)), key(other).equals(key(twice)));
        assertNotEquals(key(twice), key(other));
    }

    /**
     * A null map key is looked for in a map that refuses null lookups without a throw.
     */
    @Test
    void testANullMapKeyIsLookedUpInANullHostileMap() {
        final var nulled = new HashMap<Object, Object>();
        nulled.put(null, "a");
        assertNotEquals(key(nulled), key(Map.of(1L, "a")));
        final var held = new HashMap<Object, Object>();
        held.put(null, "a");
        assertEquals(key(nulled), key(held));
    }

    @Test
    void testARealNullIsDistinctFromTheStringNull() {
        assertNotEquals(key(null, "x"), key("null", "x"));
        assertEquals(key(null, "x"), key(null, "x"));
    }

    @Test
    void testNaNKeysAreEqual() {
        assertEquals(key(Double.NaN), key(Double.NaN));
        assertEquals(key(Double.NaN).hashCode(), key(Double.NaN).hashCode());
    }

    @Test
    void testNumbersCompareByValueAcrossBoxes() {
        // A key compares 1 and 1.0, and 0.0 and -0.0, as equal; Java boxes do not.
        for (final var pair : List.of(List.<Object>of(1L, 1.0), List.<Object>of(0.0, -0.0), List.<Object>of(7, 7L),
                List.<Object>of((short) 3, 3.0))) {
            final var a = key(pair.getFirst());
            final var b = key(pair.get(1));
            assertEquals(a, b, pair.toString());
            assertEquals(a.hashCode(), b.hashCode(), pair.toString());
        }
        assertNotEquals(key(1L), key(1.5));
    }

    @Test
    void testKeyComparesBinaryPartsByContent() {
        final var a = key((Object) new byte[]{1, 2, 3});
        final var b = key((Object) new byte[]{1, 2, 3});
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
        assertTrue(Objects.equals(a, b));
        assertNotEquals(a, key((Object) new byte[]{1, 2}));
    }

    @Test
    void testCanonicalLetsEqualBinaryValuesCollideInAMap() {
        final var map = new HashMap<Object, Integer>();
        map.put(Key.canonical(new byte[]{9, 9}, null), 1);
        assertEquals(1, map.get(Key.canonical(new byte[]{9, 9}, null)));
        assertEquals(Key.canonical(new byte[]{1, 2, 3}, null).hashCode(),
                Key.canonical(new byte[]{1, 2, 3}, null).hashCode());
    }

    // Maps compare entry by entry in order, as DuckDB compares them.
    @Test
    void testKeyComparesMapsByValueInOrder() {
        final var first = new LinkedHashMap<String, Object>();
        first.put("a", 1L);
        first.put("b", 2L);
        final var again = new LinkedHashMap<String, Object>();
        again.put("a", 1L);
        again.put("b", 2L);
        final var second = new LinkedHashMap<String, Object>();
        second.put("b", 2L);
        second.put("a", 1L);
        assertEquals(key(first), key(again));
        assertEquals(key(first).hashCode(), key(again).hashCode());
        assertNotEquals(key(first), key(second));
        assertFalse(Objects.equals(key(first), key(second)));
        assertEquals(Key.canonical(Map.of("x", 1L), null), Key.canonical(Map.of("x", 1L), null));
        assertNotEquals(key(Map.of("a", 1L)), key(Map.of("a", 2L)));
    }

    // A map key is found by content, as its hash is. A Parquet map<binary,_> holds raw byte[] keys, and an integer
    // key may come in any box.
    @Test
    void testMapsWithEqualKeysOfOtherIdentityOrBoxAreOneKey() {
        final var binary = key(Map.of(new byte[]{1, 2}, 7L));
        final var same = key(Map.of(new byte[]{1, 2}, 7L));
        assertEquals(binary.hashCode(), same.hashCode());
        assertEquals(binary, same);
        assertEquals(key(Map.of(1, "a")), key(Map.of(1L, "a")));
        assertEquals(key(Map.of(List.of(new byte[]{3}), "a")), key(Map.of(List.of(new byte[]{3}), "a")));
        assertNotEquals(key(Map.of(new byte[]{1, 2}, 7L)), key(Map.of(new byte[]{1, 3}, 7L)));
        assertNotEquals(key(Map.of(new byte[]{1, 2}, 7L)), key(Map.of(new byte[]{1, 2}, 8L)));
    }

    @Test
    void testNestedListsWithBinaryCompareByContent() {
        assertEquals(key(List.of(new byte[]{1}, 2L)), key(List.of(new byte[]{1}, 2.0)));
    }

    @Test
    void testScaledKeysCompareDecimalsByValue() {
        // 2.5 at scale 1 and 0.25 at scale 2 are both unscaled 25: raw keys would falsely match.
        final var a = Key.canonical(BigInteger.valueOf(25), 1);
        final var b = Key.canonical(BigInteger.valueOf(25), 2);
        assertNotEquals(a, b);
        // 1.5 at scale 1 and 1.50 at scale 2 are the same value.
        assertEquals(Key.canonical(BigInteger.valueOf(15), 1), Key.canonical(BigInteger.valueOf(150), 2));
        // An integer key reconciled against a decimal side: 5 matches 5.00.
        assertEquals(Key.canonical(5L, 0), Key.canonical(BigInteger.valueOf(500), 2));
        assertEquals(Key.canonical(12.34, 0), Key.canonical(BigInteger.valueOf(1234), 2));
        assertEquals(BigInteger.valueOf(25), Key.canonical(BigInteger.valueOf(25), null));
    }

    @Test
    void testPartitionRoutesEqualContentToOnePartition() {
        for (var salt = 0; salt < 3; salt++) {
            final var a = Key.partition(new byte[]{1, 2, 3}, 8, salt, null);
            final var b = Key.partition(new byte[]{1, 2, 3}, 8, salt, null);
            assertEquals(a, b);
            assertTrue(a >= 0 && a < 8);
            assertEquals(Key.partition(BigInteger.valueOf(15), 7, salt, 1),
                    Key.partition(BigInteger.valueOf(150), 7, salt, 2));
        }
    }

    // The row keys, through Rows.keys

    @Test
    void testANULLPartGivesNoKey() {
        final var table = Table.of("t", List.of(FloatColumn.of("f", DataType.FLOAT64, Arrays.asList(1.0, null), true)
                .value()), new Schema(List.of(Field.of("f", DataType.FLOAT64, true)))).value();
        assertNull(Rows.keys(table, List.of("f")).get(1));
        assertNull(Rows.keys(table, List.of("f", "f")).get(1));
        assertNotNull(Rows.keys(table, List.of("f", "f")).getFirst());
    }

    @Test
    void testBytesWeighThePayload() {
        assertEquals(8, Key.bytes(null));
        assertEquals(2 * 5 + 16, Key.bytes("hello"));
        assertEquals(16 + 16 + 8, Key.bytes(Arrays.asList(1L, null)));
        assertEquals(24, Key.bytes(BigInteger.ONE));
        assertEquals(48 + 16 + 26, key(1L, "hello").bytes());
        // A byte[] is its header and one byte a byte.
        assertEquals(16 + 1000, Key.bytes(new byte[1000]));
    }
}

package com.libdbm.bigdata.core.internal;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.Decimal;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * A composite key with structural equality over its {@code parts}: the key for grouping, joins, DISTINCT, MERGE and
 * equality deletes.
 *
 * <p>Use it instead of joining key columns into a string: a string join collides when different tuples concatenate
 * to the same text ({@code (1, 23)} and {@code (12, 3)} are both "123") and makes a null the string "null". Parts
 * compare deeply: {@code byte[]} by content, lists element-wise, maps by key in any order. Numbers compare by value
 * across boxes ({@code 1} equals {@code 1.0}, {@code 0.0} equals {@code -0.0}), and NaN equals NaN, the
 * SQL grouping convention.
 *
 * @param parts the key's values, in order; may hold nulls
 */
public record Key(List<Object> parts) {

    public Key {
        parts = Collections.unmodifiableList(Arrays.asList(parts.toArray()));
    }

    /**
     * The key of row {@code row} over {@code columns}, a part per column: a group's key, or a whole row's.
     *
     * @param columns the key columns
     * @param row     the row
     * @return the key
     */
    public static Key of(final List<Column> columns, final int row) {
        final var parts = new ArrayList<Object>(columns.size());
        for (final var column : columns) {
            parts.add(column.value(row));
        }
        return new Key(parts);
    }

    /**
     * {@code value} as a number of one box per value: every integral box, and a double holding an integral value
     * within the long range, becomes a {@link Long}; other floats a {@link Double}; anything else is unchanged.
     */
    private static Object normal(final Object value) {
        return switch (value) {
            case Long number -> number;
            case Integer number -> (long) number;
            case Short number -> (long) number;
            case Byte number -> (long) number;
            case Float number -> normal(number.doubleValue());
            case Double number when number == Math.rint(number) && Math.abs(number) < 0x1p63 -> (long) (double) number;
            default -> value;
        };
    }

    /**
     * Deep value equality, mirroring {@link #hash}.
     */
    private static boolean equal(final Object a, final Object b) {
        if (a == b) {
            return true;
        }
        if (a == null || b == null) {
            return false;
        }
        if (a instanceof byte[] x && b instanceof byte[] y) {
            return Arrays.equals(x, y);
        }
        if (a instanceof List<?> x && b instanceof List<?> y) {
            if (x.size() != y.size()) {
                return false;
            }
            for (var i = 0; i < x.size(); i++) {
                if (!equal(x.get(i), y.get(i))) {
                    return false;
                }
            }
            return true;
        }
        if (a instanceof Map<?, ?> x && b instanceof Map<?, ?> y) {
            if (x.size() != y.size()) {
                return false;
            }
            // Each way: two entries of one map that box alike can both match one entry of the other.
            return within(x, y) && within(y, x);
        }
        return normal(a).equals(normal(b));
    }

    /**
     * Whether every entry of {@code x} is in {@code y}, by {@link #lookup}.
     */
    private static boolean within(final Map<?, ?> x, final Map<?, ?> y) {
        for (final var entry : x.entrySet()) {
            if (!lookup(y, entry.getKey(), entry.getValue())) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether {@code map} holds {@code key}, compared by value as {@link #hash} hashes it, with a value equal to
     * {@code value}. A map read from a file or built by a caller finds a key by
     * {@code equals}, so a {@code byte[]}, a list or map holding one, or an integer in another box is looked for entry
     * by entry when the map does not find it. The maps of one key are small, and the scan runs only on that miss. A
     * null key is only ever scanned for, as some maps ({@code Map.of}) throw on a null lookup.
     */
    private static boolean lookup(final Map<?, ?> map, final Object key, final Object value) {
        if (key != null && map.containsKey(key)) {
            return equal(value, map.get(key));
        }
        for (final var entry : map.entrySet()) {
            if (equal(entry.getKey(), key)) {
                return equal(value, entry.getValue());
            }
        }
        return false;
    }

    /**
     * A content hash mirroring {@link #equal}: maps hash their pairs order-independently.
     */
    private static int hash(final Object value) {
        return switch (value) {
            case null -> 0;
            case byte[] bytes -> Arrays.hashCode(bytes);
            case List<?> list -> combine(list);
            case Map<?, ?> map -> {
                var total = 0;
                for (final var entry : map.entrySet()) {
                    total = 0x3fffffff & (total + (hash(entry.getKey()) ^ hash(entry.getValue())));
                }
                yield total;
            }
            default -> normal(value).hashCode();
        };
    }

    private static int combine(final List<?> values) {
        var total = 0;
        for (final var value : values) {
            total = 0x1fffffff & (total + hash(value));
            total = 0x1fffffff & (total + ((0x0007ffff & total) << 10));
            total ^= total >> 6;
        }
        return total;
    }

    /**
     * {@code value} ready to key a collection by value: a {@code byte[]}, list or map is wrapped in a one-part
     * {@link Key}, a number is put in one box per value, and a decimal is scaled by {@link #scaled}. {@code scale}
     * follows the {@link #scaled} contract.
     */
    public static Object canonical(final Object value, final Integer scale) {
        if (value instanceof byte[] || value instanceof List<?> || value instanceof Map<?, ?>) {
            return new Key(List.of(value));
        }
        final var scaled = scaled(value, scale);
        return scaled instanceof Decimal ? scaled : normal(scaled);
    }

    /**
     * A decimal column value wrapped so it keys a collection by value. {@code scale} must be the scale of the
     * decimal field the value came from, and null for every other type: an unscaled 25 is 2.5 at scale 1 but 0.25 at
     * scale 2, so keying on the raw integer both misses equal values and matches unequal ones. Take the scale from the
     * plan's schema, never a batch's, which may have lost it.
     *
     * <p>An integer with a non-null {@code scale} is an integer key reconciled against a decimal key on the other side
     * of a join or set operation, and becomes {@code Decimal(value, scale)}; a finite double becomes the exact decimal
     * its shortest form represents.
     */
    public static Object scaled(final Object value, final Integer scale) {
        if (scale == null) {
            return value;
        }
        return switch (value) {
            case BigInteger integer -> new Decimal(integer, scale);
            case Long number -> new Decimal(BigInteger.valueOf(number), scale);
            case Integer number -> new Decimal(BigInteger.valueOf(number), scale);
            case Short number -> new Decimal(BigInteger.valueOf(number), scale);
            case Byte number -> new Decimal(BigInteger.valueOf(number), scale);
            case Double number when Double.isFinite(number) -> Decimal.of(number);
            case null, default -> value;
        };
    }

    /**
     * The one of {@code parts} hash partitions {@code key} belongs to, salted so a recursive re-partition
     * redistributes keys that collided in the parent. Hashes the canonical key, so a binary, list or map value routes
     * by content. {@code scale} must match the scale used when the key is compared, or equal values land in
     * different partitions and are never compared.
     *
     * <p>Each part's hash and the salt are mixed so every bit of the result depends on all of them: {@link #hashCode}
     * adds the parts' hashes, so distinct keys share it often (a short text and a small integer), and
     * {@code Objects.hash(base, salt)} would move keys that share a partition together, so a salted re-partition
     * would never separate them.
     */
    public static int partition(final Object key, final int parts, final int salt, final Integer scale) {
        final var canonical = canonical(key, scale);
        var hash = 0;
        if (canonical instanceof Key(List<Object> parts1)) {
            for (final var part : parts1) {
                hash = 31 * hash + mix(hash(part));
            }
        } else {
            hash = mix(Objects.hashCode(canonical));
        }
        return Math.floorMod(mix(hash ^ salt * 0x9E3779B9), parts);
    }

    /**
     * MurmurHash3's finalizer: every bit of {@code value} reaches every bit of the result.
     */
    private static int mix(final int value) {
        var hash = value;
        hash ^= hash >>> 16;
        hash *= 0x85EBCA6B;
        hash ^= hash >>> 13;
        hash *= 0xC2B2AE35;
        return hash ^ hash >>> 16;
    }

    /**
     * A conservative resident-byte estimate for one key value: a string, binary value or nested tuple costs far more
     * than a fixed slot, so memory budgeting weighs the payload, not the count.
     */
    public static long bytes(final Object value) {
        return switch (value) {
            case null -> 8;
            case String text -> text.length() * 2L + 16;
            case byte[] array -> 16L + array.length;
            case List<?> list -> {
                var total = 16L;
                for (final var element : list) {
                    total += bytes(element);
                }
                yield total;
            }
            case Map<?, ?> map -> {
                var total = 16L;
                for (final var entry : map.entrySet()) {
                    total += bytes(entry.getKey()) + bytes(entry.getValue());
                }
                yield total;
            }
            case BigInteger ignored -> 24;
            default -> 16;
        };
    }

    @Override
    public boolean equals(final Object other) {
        if (!(other instanceof Key(List<Object> parts1)) || parts1.size() != parts.size()) {
            return false;
        }
        for (var i = 0; i < parts.size(); i++) {
            if (!equal(parts.get(i), parts1.get(i))) {
                return false;
            }
        }
        return true;
    }

    @Override
    public int hashCode() {
        return combine(parts);
    }

    /**
     * The resident-byte estimate of this key: the key, its list and set slot, and each part's payload.
     */
    public long bytes() {
        var total = 48L;
        for (final var part : parts) {
            total += bytes(part);
        }
        return total;
    }
}

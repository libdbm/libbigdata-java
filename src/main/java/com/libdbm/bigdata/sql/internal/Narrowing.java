package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.PrimitiveColumn;
import com.libdbm.bigdata.core.RowFilter;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * A runtime join filter on one column: the values a hash join's build side holds for one key,
 * as their min and max and, when there are at most {@link #KEYS} distinct, the values themselves. A probe row whose
 * key falls outside it has no match.
 *
 * @param low  the least value: a Long, a Double, a String, an Instant (a date or timestamp) or a Decimal
 * @param high the greatest value, of the same kind
 * @param keys the distinct values, in the order they were added, or null when there are more than {@link #KEYS}
 */
public record Narrowing(Object low, Object high, Set<Object> keys) {

    /**
     * The most distinct values a narrowing lists.
     */
    public static final int KEYS = 1024;

    /**
     * Copies the keys, once, into the set each batch's {@link #holds} looks them up in.
     *
     * @param low  the least value
     * @param high the greatest value
     * @param keys the distinct values, or null
     */
    public Narrowing {
        keys = keys == null ? null : Collections.unmodifiableSet(new LinkedHashSet<>(keys));
    }

    /**
     * Whether keys of {@code a} and {@code b} can build a narrowing: both integers, both floats, or both text, dates,
     * timestamps or decimals, whose values a {@link RowFilter} orders exactly as the join compares them (decimals of one
     * scale, which the caller checks).
     *
     * @param a one side's type
     * @param b the other's
     * @return whether they can
     */
    public static boolean kind(final DataType a, final DataType b) {
        if (a.integer() || b.integer()) {
            return a.integer() && b.integer();
        }
        if (a.floating() || b.floating()) {
            return a.floating() && b.floating();
        }
        return a == b && (a == DataType.STRING || a == DataType.DATE || a == DataType.TIMESTAMP
                || a == DataType.DECIMAL);
    }

    /**
     * {@code value} as a narrowing holds it: an integer a Long, a float a Double ({@code -0.0} as {@code 0.0}, which
     * the join matches), a decimal's unscaled value a {@link Decimal} of {@code scale}; anything else as it is.
     *
     * @param value a key's value, not null
     * @param scale the key's decimal scale, or null
     * @return the value
     */
    static Object normal(final Object value, final Integer scale) {
        return switch (value) {
            case Long number -> number;
            case Double number -> number == 0.0 ? 0.0 : number;
            case Float number -> number == 0.0f ? 0.0 : number.doubleValue();
            case BigInteger unscaled when scale != null -> new Decimal(unscaled, scale);
            case Number number when !(value instanceof BigInteger) -> number.longValue();
            default -> value;
        };
    }

    /**
     * The narrowing as a pruning filter on {@code column}: its range, and its keys when it lists them.
     *
     * @param column the column's name in the scan
     * @return the filter
     */
    public RowFilter filter(final String column) {
        final var range = List.of(RowFilter.compare(column, FilterOp.GE, low),
                RowFilter.compare(column, FilterOp.LE, high));
        if (keys == null) {
            return RowFilter.and(range);
        }
        final var equal = new ArrayList<RowFilter>(keys.size());
        for (final var key : keys) {
            equal.add(RowFilter.compare(column, FilterOp.EQ, key));
        }
        return RowFilter.and(List.of(range.getFirst(), range.get(1), RowFilter.or(equal)));
    }

    /**
     * The rows of {@code column} whose value the narrowing holds: within its range and, when it lists its keys, one
     * of them; never a NULL or a NaN.
     *
     * @param column the probe key's values in one batch
     * @return a mask of the rows held
     */
    public boolean[] holds(final Column column) {
        final var rows = column.size();
        final var out = new boolean[rows];
        if (low instanceof Long least) {
            final long greatest = (Long) high;
            for (var i = 0; i < rows; i++) {
                if (column.value(i) instanceof Number number) {
                    final var value = number.longValue();
                    out[i] = value >= least && value <= greatest && (keys == null || keys.contains(value));
                }
            }
            return out;
        }
        @SuppressWarnings("unchecked")
        final var least = (Comparable<Object>) low;
        // A decimal probe key is of the build key's scale, which the join checks.
        final var scale = low instanceof Decimal decimal ? (Integer) decimal.scale() : null;
        for (var i = 0; i < rows; i++) {
            final var raw = column.value(i);
            if (raw == null || raw instanceof Double number && number.isNaN()) {
                continue;
            }
            final var value = normal(raw, scale);
            out[i] = least.compareTo(value) <= 0 && ((Comparable<Object>) value).compareTo(high) <= 0
                    && (keys == null || keys.contains(value));
        }
        return out;
    }

    /**
     * Gathers a build key's values, batch by batch, into a {@link Narrowing}: none when a value is a NaN, which the
     * join matches with the probe's NaNs and no range holds.
     */
    public static final class Gather {

        private final Integer scale;
        private Object low;
        private Object high;
        private Set<Object> keys = new LinkedHashSet<>();
        private boolean nan;

        /**
         * A gatherer of keys without a decimal scale.
         */
        public Gather() {
            this(null);
        }

        /**
         * A gatherer of keys whose decimal values are of {@code scale}.
         *
         * @param scale the key's decimal scale, or null
         */
        public Gather(final Integer scale) {
            this.scale = scale;
        }

        /**
         * Adds the non-null values of {@code column}, of a type {@link #kind} allows.
         *
         * @param column the build key's values in one batch
         */
        public void add(final Column column) {
            final var rows = column.size();
            if (column instanceof IntegerColumn integers) {
                for (var i = 0; i < rows; i++) {
                    if (!integers.isNull(i)) {
                        put(integers.toLong(i));
                    }
                }
            } else if (column instanceof PrimitiveColumn primitives && column.type().integer()) {
                for (var i = 0; i < rows; i++) {
                    if (!primitives.isNull(i)) {
                        put(primitives.toLong(i));
                    }
                }
            } else {
                for (var i = 0; i < rows; i++) {
                    final var value = column.value(i);
                    if (value instanceof Double number && number.isNaN()
                            || value instanceof Float single && single.isNaN()) {
                        nan = true;
                    } else if (value != null) {
                        final var normal = normal(value, scale);
                        if (normal instanceof Long number) {
                            put((long) number);
                        } else {
                            put(normal);
                        }
                    }
                }
            }
        }

        private void put(final long value) {
            if (low == null || value < (Long) low) {
                low = value;
            }
            if (high == null || value > (Long) high) {
                high = value;
            }
            list(value);
        }

        @SuppressWarnings("unchecked")
        private void put(final Object value) {
            final var comparable = (Comparable<Object>) value;
            if (low == null || comparable.compareTo(low) < 0) {
                low = value;
            }
            if (high == null || comparable.compareTo(high) > 0) {
                high = value;
            }
            list(value);
        }

        private void list(final Object value) {
            if (keys != null && keys.add(value) && keys.size() > KEYS) {
                keys = null;
            }
        }

        /**
         * The narrowing of the values added, or null when there were none or a NaN among them.
         *
         * @return the narrowing
         */
        public Narrowing narrowing() {
            return low == null || nan ? null : new Narrowing(low, high, keys);
        }
    }
}

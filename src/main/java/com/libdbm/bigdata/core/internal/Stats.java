package com.libdbm.bigdata.core.internal;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.UUID;

/**
 * Mergeable per-column statistics: the total {@code count} (nulls and NaN included), {@code nulls}, {@code nans}, and
 * {@code min} and {@code max}. {@link #add} folds in one column's values and returns the merged statistics, so a
 * streaming writer accumulates across batches. min and max exclude only NaN, which has no place in an order;
 * infinities are valid bounds. Numbers are ordered by value, strings by code point, and timestamps and dates by time;
 * booleans (false first), binary values (as unsigned bytes) and times of day are ordered too, for Iceberg's bounds.
 * Shared by the Delta and Iceberg writers, which render these differently.
 *
 * @param count the number of values seen
 * @param nulls the number of nulls
 * @param nans  the number of NaN values
 * @param min   the smallest orderable value, or null when none was seen
 * @param max   the largest orderable value, or null when none was seen
 */
public record Stats(long count, long nulls, long nans, Object min, Object max) {

    /**
     * The statistics of no values.
     */
    public static final Stats EMPTY = new Stats(0, 0, 0, null, null);

    /**
     * Compare two strings by Unicode code point, which is UTF-8 byte order and the order Parquet, Delta and Iceberg
     * string statistics use. {@link String#compareTo} orders by UTF-16 unit, which puts U+1F600 (a surrogate pair)
     * below U+FF01, so an external engine would prune a file that does match.
     */
    public static int compare(final String a, final String b) {
        final var x = a.codePoints().iterator();
        final var y = b.codePoints().iterator();
        while (true) {
            final var more = x.hasNext();
            final var other = y.hasNext();
            if (!more || !other) {
                return more ? 1 : (other ? -1 : 0);
            }
            final var difference = x.nextInt() - y.nextInt();
            if (difference != 0) {
                return difference;
            }
        }
    }

    /**
     * Compare two numbers exactly across integers and doubles (a double
     * would round a 64-bit integer), -0.0 equal to 0.0, and NaN equal to NaN and above every number. Statistics
     * pruning ties a -0.0 bound with a 0.0 literal through it; {@link #add} still keeps -0.0 below 0.0.
     *
     * @param a one number: a {@code Long}, {@code Integer}, {@code Short}, {@code Byte}, {@code Double} or
     *          {@code Float}
     * @param b the other number
     * @return negative, zero or positive as {@code a} is below, equal to or above {@code b}
     */
    public static int compare(final Number a, final Number b) {
        final var left = a instanceof Double || a instanceof Float;
        final var right = b instanceof Double || b instanceof Float;
        if (!left && !right) {
            return Long.compare(a.longValue(), b.longValue());
        }
        final var x = a.doubleValue();
        final var y = b.doubleValue();
        if ((left && right) || !Double.isFinite(left ? x : y)) {
            return x == y ? 0 : Double.compare(x, y);
        }
        return exact(a, left).compareTo(exact(b, right));
    }

    private static BigDecimal exact(final Number value, final boolean floating) {
        return floating ? new BigDecimal(value.doubleValue()) : BigDecimal.valueOf(value.longValue());
    }

    /**
     * Order two non-null stat values of the same kind.
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    private static int order(final Object a, final Object b) {
        if (a instanceof String x && b instanceof String y) {
            return compare(x, y);
        }
        if (a instanceof byte[] x && b instanceof byte[] y) {
            return Arrays.compareUnsigned(x, y);
        }
        if (a instanceof UUID x && b instanceof UUID y) {
            return Conversions.compare(x, y);
        }
        return ((Comparable) a).compareTo(b);
    }

    /**
     * {@code value} in Iceberg's single-value binary form for {@code type}, or null for a type that has none (a
     * nested type, NULL): integers and floats little-endian (4 bytes for INT8 to INT32 and FLOAT32, 8 for INT64 and
     * FLOAT64), a string its UTF-8 bytes, a date its days since the epoch as a
     * 4-byte little-endian int, a time and a timestamp their microseconds as an 8-byte little-endian long, a decimal
     * its unscaled value as minimal big-endian two's complement, a binary value its bytes, and a boolean one byte, 0
     * or 1. Only Iceberg calls it.
     *
     * @param value the value, in core's form for {@code type}
     * @param type  the column type
     * @return the bytes, or null
     */
    public static byte[] bound(final Object value, final DataType type) {
        return switch (type) {
            case DATE -> ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN)
                    .putInt(Math.toIntExact(Conversions.days((Instant) value))).array();
            case TIMESTAMP -> ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN)
                    .putLong(Conversions.micros((Instant) value)).array();
            case TIME -> ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN)
                    .putLong(Conversions.micros((Duration) value)).array();
            case DECIMAL -> ((BigInteger) value).toByteArray();
            case BINARY -> ((byte[]) value).clone();
            case BOOLEAN -> new byte[]{(byte) ((Boolean) value ? 1 : 0)};
            case INT8, INT16, INT32 -> ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN)
                    .putInt(((Number) value).intValue()).array();
            case INT64 -> ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN)
                    .putLong(((Number) value).longValue()).array();
            case FLOAT32 -> ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN)
                    .putFloat(((Number) value).floatValue()).array();
            case FLOAT64 -> ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN)
                    .putDouble(((Number) value).doubleValue()).array();
            case STRING -> ((String) value).getBytes(StandardCharsets.UTF_8);
            default -> null;
        };
    }

    /**
     * These statistics with every value of {@code column} folded in.
     */
    public Stats add(final Column column) {
        final var size = column.size();
        var none = nulls;
        var nan = nans;
        var low = min;
        var high = max;
        switch (column) {
            case IntegerColumn integers -> {
                for (var i = 0; i < size; i++) {
                    if (integers.isNull(i)) {
                        none++;
                        continue;
                    }
                    final var value = integers.toLong(i);
                    if (low == null || value < (Long) low) {
                        low = value;
                    }
                    if (high == null || value > (Long) high) {
                        high = value;
                    }
                }
            }
            case FloatColumn floats -> {
                for (var i = 0; i < size; i++) {
                    if (floats.isNull(i)) {
                        none++;
                        continue;
                    }
                    final var value = floats.toDouble(i);
                    if (Double.isNaN(value)) {
                        nan++;
                        continue;
                    }
                    // Ordered as the boxed path below: -0.0 below 0.0.
                    if (low == null || Double.compare(value, (Double) low) < 0) {
                        low = value;
                    }
                    if (high == null || Double.compare(value, (Double) high) > 0) {
                        high = value;
                    }
                }
            }
            default -> {
                for (var i = 0; i < size; i++) {
                    final var value = column.value(i);
                    if (value == null) {
                        none++;
                    } else if (value instanceof Number || value instanceof String || value instanceof Instant
                            || value instanceof Boolean || value instanceof byte[] || value instanceof Duration) {
                        if (value instanceof Double number && number.isNaN()) {
                            nan++;
                            continue;
                        }
                        if (low == null || order(value, low) < 0) {
                            low = value;
                        }
                        if (high == null || order(value, high) > 0) {
                            high = value;
                        }
                    }
                }
            }
        }
        return new Stats(count + size, none, nan, low, high);
    }
}

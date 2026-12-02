package com.libdbm.bigdata.format.parquet.internal;

import com.libdbm.bigdata.core.ColumnBounds;
import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.format.parquet.internal.schema.Converter;
import com.libdbm.bigdata.format.parquet.internal.thrift.*;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.TimestampType;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.DateTimeException;
import java.time.Instant;

/**
 * A column chunk's Parquet {@link Statistics} as core {@link ColumnBounds}: the Parquet adapter onto the format-neutral
 * bounds that core {@code RowFilter} judges. Both this library's encoding (integers and doubles as 8 little-endian
 * bytes) and the format's native widths decode. The deprecated {@code min} and {@code max} are used only for types
 * whose order is signed: older writers (PARQUET-686) filled them in signed byte order, which is wrong for strings,
 * binary and unsigned integers and would prune row groups that match.
 */
public final class Bounds {

    private Bounds() {
    }

    /**
     * The bounds {@code stats} give a column of {@code type} in a row group of {@code rows} rows.
     *
     * @param stats    the chunk's statistics, or null when it has none
     * @param type     the type the column reads as
     * @param rows     the row group's row count
     * @param unsigned the width of an unsigned integer column (8, 16, 32 or 64), or null for any other column
     * @return the bounds, without statistics when {@code stats} is null; a min or max that cannot be decoded is null
     */
    public static ColumnBounds of(final Statistics stats, final DataType type, final long rows,
                                  final Integer unsigned) {
        return of(stats, type, rows, unsigned, false);
    }

    /**
     * The bounds {@code stats} give a column of {@code type} in a row group of {@code rows} rows. A {@code uuid}
     * column's statistic is its 16 bytes, read as the canonical text the column reads as, whose order is theirs; any
     * other length is no bound.
     *
     * @param stats    the chunk's statistics, or null when it has none
     * @param type     the type the column reads as
     * @param rows     the row group's row count
     * @param unsigned the width of an unsigned integer column (8, 16, 32 or 64), or null for any other column
     * @param uuid     whether the column is a UUID ({@link Converter#uuid(SchemaElement)})
     * @return the bounds, without statistics when {@code stats} is null; a min or max that cannot be decoded is null
     */
    public static ColumnBounds of(final Statistics stats, final DataType type, final long rows,
                                  final Integer unsigned, final boolean uuid) {
        if (stats == null) {
            return new ColumnBounds(null, null, null, null, rows, false);
        }
        if (uuid) {
            return new ColumnBounds(text(stats.minValue()), text(stats.maxValue()), stats.nulls(), null, rows, true);
        }
        final var signed = unsigned == null && (type.integer() || type.floating() || type == DataType.BOOLEAN
                || type == DataType.DATE || type == DataType.TIMESTAMP);
        final var low = stats.minValue() != null ? stats.minValue() : signed ? stats.min() : null;
        final var high = stats.maxValue() != null ? stats.maxValue() : signed ? stats.max() : null;
        return new ColumnBounds(low == null ? null : decode(low, type, unsigned),
                high == null ? null : decode(high, type, unsigned), stats.nulls(), null, rows, true);
    }

    /**
     * The canonical text of a 16-byte UUID statistic, or null for any other.
     */
    private static String text(final byte[] bytes) {
        return bytes != null && bytes.length == 16 ? Converter.canonical(bytes) : null;
    }

    /**
     * {@link ColumnBounds#decode}, then an unsigned column's statistic reinterpreted: the format stores an unsigned
     * min or max in unsigned order but as raw physical bytes, so a UINT32 value of 2^31 or more decoded signed reads
     * back negative, and a filter on that range would prune a row group that matches.
     */
    private static Object decode(final byte[] bytes, final DataType type, final Integer unsigned) {
        final var value = ColumnBounds.decode(bytes, type);
        if (unsigned == null || !(value instanceof Long number)) {
            return value;
        }
        return Converter.reinterpret(number, unsigned);
    }

    /**
     * {@link #of(Statistics, DataType, long, Integer, boolean)}, a date's and a timestamp's bounds as the
     * {@link Instant} a filter on them compares with: a DATE's days the instant its day starts, a TIMESTAMP's
     * milliseconds, microseconds or nanoseconds (by {@code element}'s annotations) its instant, a nanosecond count
     * truncated toward zero as its values are read; and a decimal's as the {@link Decimal} of its scale, from its
     * {@code min_value} and {@code max_value} (an INT32's or INT64's little-endian unscaled value, a byte array's
     * big-endian two's complement), which writers order as signed decimals; the legacy min and max, which some order by
     * their bytes, are not read. An INT96 timestamp's statistics, which writers order by their bytes, bound
     * nothing.
     *
     * @param stats    the chunk's or page's statistics, or null when it has none
     * @param type     the type the column reads as
     * @param rows     the rows they cover
     * @param unsigned the width of an unsigned integer column, or null
     * @param uuid     whether the column is a UUID
     * @param element  the column's schema element
     * @return the bounds
     */
    public static ColumnBounds of(final Statistics stats, final DataType type, final long rows,
                                  final Integer unsigned, final boolean uuid, final SchemaElement element) {
        final var bounds = of(stats, type, rows, unsigned, uuid);
        if (type == DataType.DECIMAL && bounds.stats()) {
            return new ColumnBounds(decimal(stats.minValue(), element), decimal(stats.maxValue(), element),
                    bounds.nulls(), bounds.nans(), bounds.rows(), true);
        }
        if (type != DataType.DATE && type != DataType.TIMESTAMP || !bounds.stats()) {
            return bounds;
        }
        if (element.type() == ParquetType.INT96) {
            return new ColumnBounds(null, null, bounds.nulls(), bounds.nans(), bounds.rows(), true);
        }
        return new ColumnBounds(instant(bounds.min(), type, element), instant(bounds.max(), type, element),
                bounds.nulls(), bounds.nans(), bounds.rows(), true);
    }

    /**
     * A decimal statistic of {@code element} as a {@link Decimal}, or null for none or no scale.
     */
    private static Decimal decimal(final byte[] bytes, final SchemaElement element) {
        if (bytes == null || bytes.length == 0 || element.scale() == null) {
            return null;
        }
        final var data = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        final var unscaled = switch (element.type()) {
            case INT32 -> bytes.length == 4 ? BigInteger.valueOf(data.getInt(0)) : null;
            case INT64 -> bytes.length == 8 ? BigInteger.valueOf(data.getLong(0)) : null;
            case FIXED_LEN_BYTE_ARRAY, BYTE_ARRAY -> new BigInteger(bytes);
            default -> null;
        };
        return unscaled == null ? null : new Decimal(unscaled, element.scale());
    }

    /**
     * A date's or timestamp's bound as an {@link Instant}, or null for none or one past what an instant holds.
     */
    private static Instant instant(final Object bound, final DataType type, final SchemaElement element) {
        if (!(bound instanceof Long count)) {
            return null;
        }
        try {
            if (type == DataType.DATE) {
                return Instant.ofEpochSecond(Math.multiplyExact(count, 86_400L));
            }
            final var unit = element.logical() instanceof TimestampType stamp ? stamp.unit() : null;
            final long micros;
            if (element.converted() == ConvertedType.TIMESTAMP_MILLIS || unit == TimeUnit.MILLIS) {
                micros = Math.multiplyExact(count, 1000L);
            } else if (unit == TimeUnit.NANOS) {
                micros = count / 1000;
            } else {
                micros = count;
            }
            return Conversions.timestamp(micros);
        } catch (final ArithmeticException | DateTimeException error) {
            return null;
        }
    }
}

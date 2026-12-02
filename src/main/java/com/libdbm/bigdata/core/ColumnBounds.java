package com.libdbm.bigdata.core;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Decoded per-column statistics for one scan unit (a Parquet row group, a partition file).
 *
 * @param min   the smallest non-null value, or null when unknown or there is none
 * @param max   the largest non-null value, or null when unknown or there is none
 * @param nulls the number of nulls, or null when unknown
 * @param nans  the number of NaN values, or null when unknown; statistics leave NaN out of min and max, so a
 *              floating-point unit needs this to prove it is uniform
 * @param rows  the total rows in the unit
 * @param stats whether statistics were present at all
 */
public record ColumnBounds(Object min, Object max, Long nulls, Long nans, long rows, boolean stats) {

    /**
     * The decimal text a writer gives ({@code -12.50}).
     */
    private static final Pattern DECIMAL = Pattern.compile("^(-?)(\\d+)(?:\\.(\\d+))?$");

    /**
     * A date's text, and nothing more.
     */
    private static final Pattern DATE = Pattern.compile("^-?\\d{4,}-\\d{2}-\\d{2}$");

    /**
     * A timestamp's fraction.
     */
    private static final Pattern FRACTION = Pattern.compile("[.,](\\d+)");

    /**
     * The bounds of a unit whose every row holds {@code value} (a partition value): all null when it is.
     *
     * @param value the value every row holds, or null for an all-null unit
     * @param rows  the unit's row count, or null when unknown, which counts as 1
     * @return bounds with min and max both {@code value} and statistics present
     */
    public static ColumnBounds exact(final Object value, final Long rows) {
        final var count = rows == null ? 1L : rows;
        return new ColumnBounds(value, value, value == null ? count : 0L, 0L, count, true);
    }

    /**
     * Whether bounds of {@code type} are judged by the lake formats: numeric, decimal, string, boolean, date,
     * timestamp and UUID. {@link #typed} reads each from the form a format writes it in, and
     * a filter on one compares as a value of its type ({@link Instant}, {@link Decimal}).
     *
     * @param type the column type
     * @return true for integer, float, decimal, string, boolean, date, timestamp and UUID types
     */
    public static boolean judged(final DataType type) {
        return type.integer() || type.floating() || type == DataType.DECIMAL || type == DataType.STRING
                || type == DataType.BOOLEAN || type == DataType.DATE || type == DataType.TIMESTAMP
                || type == DataType.UUID;
    }

    /**
     * As {@link #typed(Object, DataType, int, boolean)}, a decimal's unscaled value at scale 0 and a timestamp at the
     * start of its millisecond.
     *
     * @param value the raw statistic or partition value, possibly null
     * @param type  the column type to read it as
     * @return the value, or null when {@code value} does not fit {@code type}
     */
    public static Object typed(final Object value, final DataType type) {
        return typed(value, type, 0, false);
    }

    /**
     * {@code value} (a JSON statistic or a partition value) as a value of {@code type}, or null when it is not one:
     * A decimal is a {@link Decimal}, from a decimal, an unscaled
     * {@link BigInteger} at {@code scale}, decimal text ({@code -12.50}), an integer or a finite double; a date is the
     * {@link Instant} of {@code yyyy-MM-dd} text (or an instant), and a timestamp the instant of its text. A timestamp
     * written with no more than milliseconds is the start of its millisecond; {@code upper} widens it to the end, as
     * Delta truncates its statistics to milliseconds.
     *
     * @param value the raw statistic or partition value, possibly null
     * @param type  the column type to read it as
     * @param scale the scale of a decimal's unscaled {@link BigInteger}
     * @param upper whether {@code value} is an upper bound
     * @return a Long, Double, Decimal, String, Boolean, Instant or UUID (from a UUID or its text), or null when
     * {@code value} does not fit {@code type}
     */
    public static Object typed(final Object value, final DataType type, final int scale, final boolean upper) {
        return switch (type) {
            case DECIMAL -> switch (value) {
                case Decimal decimal -> decimal;
                case BigInteger unscaled -> new Decimal(unscaled, scale);
                case String text -> decimal(text);
                case Long number -> Decimal.of(number);
                case Integer number -> Decimal.of(number);
                case Double number when Double.isFinite(number) -> Decimal.of(number);
                case null, default -> null;
            };
            case FLOAT32, FLOAT64 -> value instanceof Number number ? number.doubleValue() : null;
            case STRING -> value instanceof String ? value : null;
            case BOOLEAN -> value instanceof Boolean ? value : null;
            case UUID -> switch (value) {
                case UUID uuid -> uuid;
                case String text -> Conversions.uuid(text).orElse(null);
                case null, default -> null;
            };
            case DATE -> switch (value) {
                case Instant at -> at;
                case String text when DATE.matcher(text).matches() -> Conversions.parse(text).orElse(null);
                case null, default -> null;
            };
            case TIMESTAMP -> switch (value) {
                case Instant at -> at;
                case String text -> instant(text, upper);
                case null, default -> null;
            };
            default -> type.integer() && (value instanceof Long || value instanceof Integer || value instanceof Short
                    || value instanceof Byte) ? ((Number) value).longValue() : null;
        };
    }

    /**
     * The decimal {@code text} writes ({@code -12.50}), or null when it is none.
     */
    private static Decimal decimal(final String text) {
        final var match = DECIMAL.matcher(text.trim());
        if (!match.matches()) {
            return null;
        }
        final var fraction = match.group(3) == null ? "" : match.group(3);
        return new Decimal(new BigInteger(match.group(1) + match.group(2) + fraction), fraction.length());
    }

    /**
     * The instant {@code text} writes, or null; with {@code upper}, the last microsecond of one in milliseconds.
     */
    private static Instant instant(final String text, final boolean upper) {
        final var at = Conversions.parse(text).orElse(null);
        if (at == null || !upper) {
            return at;
        }
        final var fraction = FRACTION.matcher(text);
        final var digits = fraction.find() ? fraction.group(1).length() : 0;
        return digits > 3 ? at : at.plus(Duration.ofNanos(999_000));
    }

    /**
     * Decode a min or max statistic for {@code type}, tolerating both this library's encoding (integers and doubles
     * as 8 little-endian bytes) and the native widths. Null, meaning no bounds and no pruning, for types whose
     * statistics cannot be decoded safely (a decimal is unscaled two's complement), for widths the type cannot have,
     * and for text that is not valid UTF-8 (a truncated bound decoded with replacement characters could rank above
     * real values).
     *
     * @param bytes the encoded statistic, little-endian for numbers; empty means absent
     * @param type  the column type
     * @return a Long (also for date and timestamp), Double, String, Boolean, for a binary column a copy of the
     * bytes, or for a UUID column the {@link UUID} of its 16 bytes; null when it cannot be decoded
     */
    public static Object decode(final byte[] bytes, final DataType type) {
        if (bytes.length == 0) {
            return null;
        }
        final var data = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        return switch (type) {
            case INT8, INT16, INT32, INT64, DATE, TIMESTAMP -> switch (bytes.length) {
                case 1 -> (long) bytes[0];
                case 2 -> (long) data.getShort(0);
                case 4 -> (long) data.getInt(0);
                case 8 -> data.getLong(0);
                default -> null;
            };
            case FLOAT32, FLOAT64 -> switch (bytes.length) {
                case 4 -> (double) data.getFloat(0);
                case 8 -> data.getDouble(0);
                default -> null;
            };
            case STRING -> utf8(bytes);
            case BOOLEAN -> bytes[0] != 0;
            case BINARY -> bytes.clone();
            case UUID -> bytes.length == 16 ? Conversions.uuid(bytes) : null;
            default -> null;
        };
    }

    private static String utf8(final byte[] bytes) {
        try {
            final CharBuffer chars = StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes));
            return chars.toString();
        } catch (final CharacterCodingException error) {
            return null;
        }
    }
}

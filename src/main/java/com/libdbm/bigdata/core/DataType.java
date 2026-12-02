package com.libdbm.bigdata.core;

import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * The data types the library supports. Each carries the Java type a value of it has: every integer width is a
 * {@link Long}, both floats a {@link Double}, a decimal its unscaled {@link BigInteger} (the scale is on the
 * {@link Field}), {@code date} and {@code timestamp} an {@link Instant} and {@code time} a {@link Duration} since
 * midnight, {@code interval} an {@link Interval} and {@code uuid} a {@link java.util.UUID}.
 */
public enum DataType {
    /**
     * True or false.
     */
    BOOLEAN("boolean", Boolean.class, 1, false, false, false),
    /**
     * A signed 8-bit integer.
     */
    INT8("int8", Long.class, 1, true, false, false),
    /**
     * A signed 16-bit integer.
     */
    INT16("int16", Long.class, 2, true, false, false),
    /**
     * A signed 32-bit integer.
     */
    INT32("int32", Long.class, 4, true, false, false),
    /**
     * A signed 64-bit integer.
     */
    INT64("int64", Long.class, 8, true, false, false),
    /**
     * A 32-bit IEEE 754 float.
     */
    FLOAT32("float32", Double.class, 4, true, false, false),
    /**
     * A 64-bit IEEE 754 float.
     */
    FLOAT64("float64", Double.class, 8, true, false, false),
    /**
     * UTF-8 text.
     */
    STRING("string", String.class, -1, false, false, false),
    /**
     * Raw bytes.
     */
    BINARY("binary", byte[].class, -1, false, false, false),
    /**
     * A calendar day, held as an {@link Instant} at UTC midnight.
     */
    DATE("date", Instant.class, 4, false, true, false),
    /**
     * An instant, held as an {@link Instant} with microsecond precision.
     */
    TIMESTAMP("timestamp", Instant.class, 8, false, true, false),
    /**
     * A time of day, held as a {@link Duration} since midnight (zero up to, not including, a day).
     */
    TIME("time", Duration.class, 8, false, false, false),
    /**
     * A span of months, days and microseconds, held as an {@link Interval}: a value of SQL's INTERVAL type.
     */
    INTERVAL("interval", Interval.class, 16, false, false, false),
    /**
     * A UUID, held as a {@link java.util.UUID} and stored as its 16 bytes, most significant first. UUIDs order as
     * those bytes compared unsigned, the order of their text ({@link Conversions#compare(java.util.UUID,
     * java.util.UUID)}), never by {@link java.util.UUID#compareTo}, which compares signed.
     */
    // Qualified: the constant's own name hides the class here.
    UUID("uuid", java.util.UUID.class, 16, false, false, false),
    /**
     * An exact decimal, held as an unscaled {@link BigInteger}; precision and scale are on the {@link Field}.
     */
    DECIMAL("decimal", BigInteger.class, 16, true, false, false),
    /**
     * A list of values of one element type (the field's single child).
     */
    LIST("list", List.class, -1, false, false, true),
    /**
     * A map from keys to values (the field's key and value children).
     */
    MAP("map", Map.class, -1, false, false, true),
    /**
     * A record of named fields (the field's children).
     */
    STRUCT("struct", Map.class, -1, false, false, true),
    /**
     * The type of a column whose values are all null; it widens to the other side's type when combined.
     */
    NULL("null", Void.class, 0, false, false, false);

    private static final List<DataType> LADDER = List.of(INT8, INT16, INT32, INT64, DECIMAL, FLOAT32, FLOAT64);

    private final String label;
    private final Class<?> type;
    private final int size;
    private final boolean numeric;
    private final boolean temporal;
    private final boolean nested;

    DataType(final String label, final Class<?> type, final int size, final boolean numeric, final boolean temporal,
             final boolean nested) {
        this.label = label;
        this.type = type;
        this.size = size;
        this.numeric = numeric;
        this.temporal = temporal;
        this.nested = nested;
    }

    /**
     * The type named {@code label}, or {@link Kind#INVALID} for an unknown name.
     *
     * @param label the type's name, such as {@code int64}, matched exactly
     * @return the type, or an Err of kind INVALID for an unknown label
     */
    public static Result<DataType, ErrorDetails> parse(final String label) {
        for (final var value : values()) {
            if (value.label.equals(label)) {
                return Result.ok(value);
            }
        }
        return Result.fail(Kind.INVALID, "Unknown data type: " + label);
    }

    /**
     * The type inferred from a Java value.
     *
     * @param value the value to classify, or null
     * @return {@link #NULL} for null, the narrowest integer type for a whole number, or {@link #STRING} for an
     * unrecognized class
     */
    public static DataType of(final Object value) {
        return switch (value) {
            case null -> NULL;
            case Boolean ignored -> BOOLEAN;
            case Long number -> width(number);
            case Integer number -> width(number);
            case Short number -> width(number);
            case Byte number -> width(number);
            case Double ignored -> FLOAT64;
            case Float ignored -> FLOAT64;
            case String ignored -> STRING;
            case Instant ignored -> TIMESTAMP;
            case Duration ignored -> TIME;
            case Interval ignored -> INTERVAL;
            case java.util.UUID ignored -> UUID;
            // What Table.row returns for a decimal column, so rows round-trip.
            case Decimal ignored -> DECIMAL;
            case BigInteger ignored -> DECIMAL;
            case byte[] ignored -> BINARY;
            case List<?> ignored -> LIST;
            case Map<?, ?> ignored -> MAP;
            default -> STRING;
        };
    }

    /**
     * The narrowest integer type that holds {@code value}.
     *
     * @param value the integer to fit
     * @return {@link #INT8}, {@link #INT16}, {@link #INT32} or {@link #INT64}
     */
    public static DataType width(final long value) {
        if (value >= Byte.MIN_VALUE && value <= Byte.MAX_VALUE) {
            return INT8;
        }
        if (value >= Short.MIN_VALUE && value <= Short.MAX_VALUE) {
            return INT16;
        }
        if (value >= Integer.MIN_VALUE && value <= Integer.MAX_VALUE) {
            return INT32;
        }
        return INT64;
    }

    /**
     * The common type both types promote to, if there is one: the type of a SQL result that may
     * come from either (CASE and COALESCE branches, set-operation columns, VALUES rows, comparison operands). Numbers
     * widen integers, then decimal, then float: an exact number beside an approximate one is the approximate type, as
     * standard SQL and DuckDB have it. A date with a timestamp is a timestamp. Anything else, a string beside a
     * number or a date among them, has none, as standard SQL has no implicit conversion between those families.
     *
     * @param a the first type; the order does not matter
     * @param b the second type
     * @return the wider numeric type, timestamp for a date and a timestamp, or the other type beside {@link #NULL};
     * empty when they do not combine
     */
    public static Optional<DataType> common(final DataType a, final DataType b) {
        if (a == b) {
            return Optional.of(a);
        }
        if (a == NULL) {
            return Optional.of(b);
        }
        if (b == NULL) {
            return Optional.of(a);
        }
        if (a.numeric && b.numeric) {
            final var left = LADDER.indexOf(a);
            final var right = LADDER.indexOf(b);
            if (left >= 0 && right >= 0) {
                return Optional.of(LADDER.get(Math.max(left, right)));
            }
        }
        if (a.temporal && b.temporal) {
            return Optional.of(TIMESTAMP);
        }
        return Optional.empty();
    }

    /**
     * As {@link #common}, but lossless for data inference: an integer or decimal mixed with a floating-point value
     * promotes to {@link #DECIMAL} (which holds both exactly) instead of a float that would silently round a large
     * integer, and a string beside any other non-nested type is a string. Used
     * only by value inference ({@link Schema#infer}); SQL expression typing keeps {@link #common}.
     *
     * @param a the first type; the order does not matter
     * @param b the second type
     * @return {@link #DECIMAL} for an integer or decimal and a float, string beside a non-nested type, otherwise as
     * {@link #common}; empty when they do not combine
     */
    public static Optional<DataType> inferred(final DataType a, final DataType b) {
        final var exact = a.integer() || a == DECIMAL;
        if ((exact && b.floating()) || (a.floating() && (b.integer() || b == DECIMAL))) {
            return Optional.of(DECIMAL);
        }
        final var common = common(a, b);
        if (common.isPresent()) {
            return common;
        }
        if ((a == STRING || b == STRING) && !a.nested && !b.nested) {
            return Optional.of(STRING);
        }
        return Optional.empty();
    }

    /**
     * The type's name, as written in schemas and messages ({@code int64}, {@code string}).
     *
     * @return the lower-case name, as {@link #parse} accepts it
     */
    public String label() {
        return label;
    }

    /**
     * The Java type a value of this type has.
     *
     * @return the class of a value, such as {@link Long} for every integer width
     */
    public Class<?> type() {
        return type;
    }

    /**
     * Bytes per value in a fixed-width layout, or -1 for a variable-width type.
     *
     * @return the width in bytes, 0 for {@link #NULL}, or -1 for a variable-width type
     */
    public int size() {
        return size;
    }

    /**
     * Whether this is an integer, float or decimal type.
     *
     * @return true for int8 to int64, float32, float64 and decimal
     */
    public boolean numeric() {
        return numeric;
    }

    /**
     * Whether this is {@link #DATE} or {@link #TIMESTAMP}.
     *
     * @return true for date and timestamp only
     */
    public boolean temporal() {
        return temporal;
    }

    /**
     * Whether this is {@link #LIST}, {@link #MAP} or {@link #STRUCT}.
     *
     * @return true for list, map and struct
     */
    public boolean nested() {
        return nested;
    }

    /**
     * An integer type (int8/16/32/64), as opposed to the floats and the decimal.
     *
     * @return true for int8, int16, int32 and int64
     */
    public boolean integer() {
        return this == INT8 || this == INT16 || this == INT32 || this == INT64;
    }

    /**
     * A floating-point type (float32/64).
     *
     * @return true for float32 and float64
     */
    public boolean floating() {
        return this == FLOAT32 || this == FLOAT64;
    }

    @Override
    public String toString() {
        return label;
    }
}

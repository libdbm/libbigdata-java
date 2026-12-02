package com.libdbm.bigdata.format.parquet.internal.thrift;

/**
 * A legacy type annotation.
 */
public enum ConvertedType {
    /**
     * Text.
     */
    UTF8,
    /**
     * A map group.
     */
    MAP,
    /**
     * A map's key-value group.
     */
    MAP_KEY_VALUE,
    /**
     * A list group.
     */
    LIST,
    /**
     * An enum, as text.
     */
    ENUM,
    /**
     * A decimal.
     */
    DECIMAL,
    /**
     * A date.
     */
    DATE,
    /**
     * A time in milliseconds.
     */
    TIME_MILLIS,
    /**
     * A time in microseconds.
     */
    TIME_MICROS,
    /**
     * A timestamp in milliseconds.
     */
    TIMESTAMP_MILLIS,
    /**
     * A timestamp in microseconds.
     */
    TIMESTAMP_MICROS,
    /**
     * An unsigned 8-bit integer.
     */
    UINT8,
    /**
     * An unsigned 16-bit integer.
     */
    UINT16,
    /**
     * An unsigned 32-bit integer.
     */
    UINT32,
    /**
     * An unsigned 64-bit integer.
     */
    UINT64,
    /**
     * A signed 8-bit integer.
     */
    INT8,
    /**
     * A signed 16-bit integer.
     */
    INT16,
    /**
     * A signed 32-bit integer.
     */
    INT32,
    /**
     * A signed 64-bit integer.
     */
    INT64,
    /**
     * JSON text.
     */
    JSON,
    /**
     * BSON bytes.
     */
    BSON,
    /**
     * An interval.
     */
    INTERVAL;

    private static final ConvertedType[] VALUES = values();

    /**
     * The ConvertedType of {@code raw}, or null for a value this reader does not know: it is treated as absent, as
     * parquet-mr does, so the logical or physical type still applies.
     *
     * @param raw the value on the wire
     * @return the ConvertedType, or null
     */
    public static ConvertedType of(final int raw) {
        return raw >= 0 && raw < VALUES.length ? VALUES[raw] : null;
    }

    /**
     * The value written on the wire.
     *
     * @return the value
     */
    public int value() {
        return ordinal();
    }
}

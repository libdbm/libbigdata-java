package com.libdbm.bigdata.format.parquet.internal.thrift;

import com.libdbm.bigdata.core.internal.Malformed;

/**
 * A column's physical type.
 */
public enum ParquetType {
    /**
     * A boolean.
     */
    BOOLEAN,
    /**
     * A 32-bit integer.
     */
    INT32,
    /**
     * A 64-bit integer.
     */
    INT64,
    /**
     * A 96-bit integer, a legacy timestamp.
     */
    INT96,
    /**
     * A 32-bit float.
     */
    FLOAT,
    /**
     * A 64-bit float.
     */
    DOUBLE,
    /**
     * Bytes of any length.
     */
    BYTE_ARRAY,
    /**
     * Bytes of a fixed length.
     */
    FIXED_LEN_BYTE_ARRAY;

    private static final ParquetType[] VALUES = values();

    /**
     * The ParquetType of {@code raw}; another value is corrupt.
     *
     * @param raw the value on the wire
     * @return the ParquetType
     */
    public static ParquetType of(final int raw) {
        if (raw < 0 || raw >= VALUES.length) {
            throw Malformed.corrupt("Invalid ParquetType value: " + raw);
        }
        return VALUES[raw];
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

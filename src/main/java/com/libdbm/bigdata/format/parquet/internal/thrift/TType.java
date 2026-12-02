package com.libdbm.bigdata.format.parquet.internal.thrift;

/**
 * The abstract Thrift type ids, with the canonical Thrift values.
 */
public final class TType {

    /**
     * The end of a struct's fields.
     */
    public static final int STOP = 0;
    /**
     * A boolean.
     */
    public static final int BOOL = 2;
    /**
     * An 8-bit integer.
     */
    public static final int BYTE = 3;
    /**
     * A 64-bit float.
     */
    public static final int DOUBLE = 4;
    /**
     * A 16-bit integer.
     */
    public static final int I16 = 6;
    /**
     * A 32-bit integer.
     */
    public static final int I32 = 8;
    /**
     * A 64-bit integer.
     */
    public static final int I64 = 10;
    /**
     * A string or binary.
     */
    public static final int STRING = 11;
    /**
     * A struct.
     */
    public static final int STRUCT = 12;
    /**
     * A map.
     */
    public static final int MAP = 13;
    /**
     * A set.
     */
    public static final int SET = 14;
    /**
     * A list.
     */
    public static final int LIST = 15;

    private TType() {
    }
}

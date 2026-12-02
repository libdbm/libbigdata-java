package com.libdbm.bigdata.format.arrow.internal;

import com.libdbm.bigdata.core.Field;

import java.util.List;

/**
 * A field parsed from an Arrow schema, with what its core {@link Field} does not carry: the Arrow type code, unit
 * and width the decoder reads its buffers by, so core fields carry no Arrow keys.
 *
 * @param field    the core field; its children are the {@code children}'s fields
 * @param code     the Arrow {@code Type} union code, such as {@link #LARGE_UTF8}, which tells the widened forms apart
 * @param width    the bit width of an Int, FloatingPoint (16, 32 or 64), Time or Decimal; the byte width of a
 *                 FixedSizeBinary; the list size of a FixedSizeList; 0 otherwise
 * @param unit     the {@code DateUnit} of a Date or the {@code TimeUnit} of a Time or Timestamp; -1 for a Date that
 *                 declares none, and for every other type
 * @param signed   whether an Int is signed; false for every other type
 * @param children the parsed children, in order
 * @param encoding the field's dictionary encoding, or null when its batches hold its values
 */
public record Declared(Field field, int code, int width, int unit, boolean signed, List<Declared> children,
                       Encoding encoding) {

    /**
     * The {@code Null} type code.
     */
    public static final int NULL = 1;
    /**
     * The {@code Int} type code.
     */
    public static final int INT = 2;
    /**
     * The {@code FloatingPoint} type code.
     */
    public static final int FLOAT = 3;
    /**
     * The {@code Binary} type code.
     */
    public static final int BINARY = 4;
    /**
     * The {@code Utf8} type code.
     */
    public static final int UTF8 = 5;
    /**
     * The {@code Bool} type code.
     */
    public static final int BOOL = 6;
    /**
     * The {@code Decimal} type code.
     */
    public static final int DECIMAL = 7;
    /**
     * The {@code Date} type code.
     */
    public static final int DATE = 8;
    /**
     * The {@code Time} type code.
     */
    public static final int TIME = 9;
    /**
     * The {@code Timestamp} type code.
     */
    public static final int TIMESTAMP = 10;
    /**
     * The {@code Interval} type code.
     */
    public static final int INTERVAL = 11;
    /**
     * The {@code List} type code.
     */
    public static final int LIST = 12;
    /**
     * The {@code Struct_} type code.
     */
    public static final int STRUCT = 13;
    /**
     * The {@code FixedSizeBinary} type code.
     */
    public static final int FIXED_BINARY = 15;
    /**
     * The {@code FixedSizeList} type code.
     */
    public static final int FIXED_LIST = 16;
    /**
     * The {@code Map} type code.
     */
    public static final int MAP = 17;
    /**
     * The {@code LargeBinary} type code.
     */
    public static final int LARGE_BINARY = 19;
    /**
     * The {@code LargeUtf8} type code.
     */
    public static final int LARGE_UTF8 = 20;
    /**
     * The {@code LargeList} type code.
     */
    public static final int LARGE_LIST = 21;

    /**
     * The {@code DateUnit} of days.
     */
    public static final int DAY = 0;
    /**
     * The {@code TimeUnit} of seconds.
     */
    public static final int SECOND = 0;
    /**
     * The {@code TimeUnit} of milliseconds, and the {@code DateUnit} of milliseconds.
     */
    public static final int MILLISECOND = 1;
    /**
     * The {@code TimeUnit} of microseconds.
     */
    public static final int MICROSECOND = 2;
    /**
     * The {@code TimeUnit} of nanoseconds.
     */
    public static final int NANOSECOND = 3;
    /**
     * The {@code IntervalUnit} of months, days and nanoseconds, the one an interval is read and written in.
     */
    public static final int MONTH_DAY_NANO = 2;

    /**
     * Copies the children.
     *
     * @param field    the core field; for a dictionary-encoded field, of its values' type
     * @param code     the Arrow type code; for a dictionary-encoded field, its values'
     * @param width    the declared width, or 0
     * @param unit     the declared unit, or -1
     * @param signed   whether an Int is signed
     * @param children the parsed children, copied
     * @param encoding the dictionary encoding, or null
     */
    public Declared {
        children = List.copyOf(children);
    }

    /**
     * A field that is not dictionary-encoded.
     *
     * @param field    the core field
     * @param code     the Arrow type code
     * @param width    the declared width, or 0
     * @param unit     the declared unit, or -1
     * @param signed   whether an Int is signed
     * @param children the parsed children, copied
     */
    public Declared(final Field field, final int code, final int width, final int unit, final boolean signed,
                    final List<Declared> children) {
        this(field, code, width, unit, signed, children, null);
    }

    /**
     * A field's {@code DictionaryEncoding}: its values arrive in the dictionary batches of {@code id}, and its record
     * batches hold indices into them, integers of {@code width} bits.
     *
     * @param id     the dictionary's id
     * @param width  the bit width of an index: 8, 16, 32 or 64
     * @param signed whether an index is signed
     */
    public record Encoding(long id, int width, boolean signed) {
    }
}

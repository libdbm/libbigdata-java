package org.libdbm.bigdata.format.delta;

/**
 * How a Delta table stores a {@code TIME} column. The open Delta protocol has no time type,
 * so the column is a Delta {@code long} or {@code string}, and its field metadata records
 * {@code "extended.type": "time"}, which this library reads back as {@code TIME} and every other engine reads as the
 * plain stored type.
 */
public enum TimeForm {
    /**
     * A {@code long}: microseconds since midnight. Sorts and compares as time does, and has numeric statistics.
     */
    MICROS,
    /**
     * A {@code string}: {@code HH:MM:SS.ffffff}, always six fractional digits, so the text order is the time order.
     */
    TEXT
}

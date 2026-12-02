package com.libdbm.bigdata.format.parquet.internal.thrift;

/**
 * The unit of a time or timestamp, a union whose members have no fields.
 */
public enum TimeUnit implements Struct {
    /**
     * Milliseconds.
     */
    MILLIS,
    /**
     * Microseconds.
     */
    MICROS,
    /**
     * Nanoseconds.
     */
    NANOS;

    /**
     * Read the union: the last member this reader knows, or null when there is none.
     *
     * @param reader the reader
     * @return the unit, or null
     */
    public static TimeUnit read(final CompactReader reader) {
        TimeUnit unit = null;
        reader.begin();
        for (var field = reader.field(); field.type() != TType.STOP; field = reader.field()) {
            final var id = field.id();
            if (id >= 1 && id <= 3) {
                reader.empty();
                unit = values()[id - 1];
            } else {
                reader.skip(field.type());
            }
        }
        reader.end();
        return unit;
    }

    @Override
    public void fields(final CompactWriter writer) {
        writer.empty(ordinal() + 1);
    }
}

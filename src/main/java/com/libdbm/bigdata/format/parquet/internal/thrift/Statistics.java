package com.libdbm.bigdata.format.parquet.internal.thrift;

/**
 * A column chunk's or page's statistics. The byte arrays are plain values, compared by
 * identity in {@code equals}.
 *
 * @param max      the legacy maximum, in the column's signed order, or null
 * @param min      the legacy minimum, or null
 * @param nulls    the count of nulls, or null
 * @param distinct the count of distinct values, or null
 * @param maxValue the maximum in the column's defined order, or null
 * @param minValue the minimum in the column's defined order, or null
 */
public record Statistics(byte[] max, byte[] min, Long nulls, Long distinct, byte[] maxValue, byte[] minValue)
        implements
            Struct {

    /**
     * Read the struct.
     *
     * @param reader the reader
     * @return the statistics
     */
    public static Statistics read(final CompactReader reader) {
        byte[] max = null;
        byte[] min = null;
        Long nulls = null;
        Long distinct = null;
        byte[] maxValue = null;
        byte[] minValue = null;
        reader.begin();
        for (var field = reader.field(); field.type() != TType.STOP; field = reader.field()) {
            switch (field.id()) {
                case 1 -> max = reader.binary();
                case 2 -> min = reader.binary();
                case 3 -> nulls = reader.i64();
                case 4 -> distinct = reader.i64();
                case 5 -> maxValue = reader.binary();
                case 6 -> minValue = reader.binary();
                default -> reader.skip(field.type());
            }
        }
        reader.end();
        return new Statistics(max, min, nulls, distinct, maxValue, minValue);
    }

    @Override
    public void fields(final CompactWriter writer) {
        writer.binary(1, max);
        writer.binary(2, min);
        writer.i64(3, nulls);
        writer.i64(4, distinct);
        writer.binary(5, maxValue);
        writer.binary(6, minValue);
    }
}

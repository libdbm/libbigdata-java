package com.libdbm.bigdata.format.parquet.internal.thrift;

/**
 * The header of a version 2 data page. The counts and lengths are 0, and the
 * encoding {@code PLAIN}, when a file omits them.
 *
 * @param values           the number of values, nulls included
 * @param nulls            the number of nulls
 * @param rows             the number of rows
 * @param encoding         the values' encoding
 * @param definitionLength the byte length of the definition levels
 * @param repetitionLength the byte length of the repetition levels
 * @param compressed       whether the values are compressed, or null (compressed, by the format)
 * @param statistics       the page's statistics, or null
 */
public record DataPageHeaderV2(int values, int nulls, int rows, Encoding encoding, int definitionLength,
                               int repetitionLength, Boolean compressed, Statistics statistics) implements Struct {

    /**
     * Read the struct.
     *
     * @param reader the reader
     * @return the header
     */
    public static DataPageHeaderV2 read(final CompactReader reader) {
        var values = 0;
        var nulls = 0;
        var rows = 0;
        var encoding = Encoding.PLAIN;
        var definition = 0;
        var repetition = 0;
        Boolean compressed = null;
        Statistics statistics = null;
        reader.begin();
        for (var field = reader.field(); field.type() != TType.STOP; field = reader.field()) {
            switch (field.id()) {
                case 1 -> values = reader.i32();
                case 2 -> nulls = reader.i32();
                case 3 -> rows = reader.i32();
                case 4 -> encoding = Encoding.of(reader.i32(), "Encoding value");
                case 5 -> definition = reader.i32();
                case 6 -> repetition = reader.i32();
                case 7 -> compressed = reader.bool();
                case 8 -> statistics = Statistics.read(reader);
                default -> reader.skip(field.type());
            }
        }
        reader.end();
        return new DataPageHeaderV2(values, nulls, rows, encoding, definition, repetition, compressed, statistics);
    }

    @Override
    public void fields(final CompactWriter writer) {
        writer.i32(1, values);
        writer.i32(2, nulls);
        writer.i32(3, rows);
        writer.i32(4, encoding.value());
        writer.i32(5, definitionLength);
        writer.i32(6, repetitionLength);
        writer.bool(7, compressed);
        writer.struct(8, statistics);
    }
}

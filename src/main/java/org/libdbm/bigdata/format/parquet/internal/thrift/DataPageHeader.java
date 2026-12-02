package org.libdbm.bigdata.format.parquet.internal.thrift;

/**
 * The header of a version 1 data page.
 *
 * @param values             the number of values, nulls included (0 when a file omits it)
 * @param encoding           the values' encoding ({@code PLAIN} when a file omits it)
 * @param definitionEncoding the definition levels' encoding ({@code PLAIN} when a file omits it)
 * @param repetitionEncoding the repetition levels' encoding ({@code PLAIN} when a file omits it)
 * @param statistics         the page's statistics, or null
 */
public record DataPageHeader(int values, Encoding encoding, Encoding definitionEncoding,
                             Encoding repetitionEncoding, Statistics statistics) implements Struct {

    /**
     * Read the struct.
     *
     * @param reader the reader
     * @return the header
     */
    public static DataPageHeader read(final CompactReader reader) {
        var values = 0;
        var encoding = Encoding.PLAIN;
        var definition = Encoding.PLAIN;
        var repetition = Encoding.PLAIN;
        Statistics statistics = null;
        reader.begin();
        for (var field = reader.field(); field.type() != TType.STOP; field = reader.field()) {
            switch (field.id()) {
                case 1 -> values = reader.i32();
                case 2 -> encoding = Encoding.of(reader.i32(), "Encoding value");
                case 3 -> definition = Encoding.of(reader.i32(), "Encoding value for definition level");
                case 4 -> repetition = Encoding.of(reader.i32(), "Encoding value for repetition level");
                case 5 -> statistics = Statistics.read(reader);
                default -> reader.skip(field.type());
            }
        }
        reader.end();
        return new DataPageHeader(values, encoding, definition, repetition, statistics);
    }

    @Override
    public void fields(final CompactWriter writer) {
        writer.i32(1, values);
        writer.i32(2, encoding.value());
        writer.i32(3, definitionEncoding.value());
        writer.i32(4, repetitionEncoding.value());
        writer.struct(5, statistics);
    }
}

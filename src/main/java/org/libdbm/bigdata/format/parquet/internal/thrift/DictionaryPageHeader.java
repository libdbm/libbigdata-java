package org.libdbm.bigdata.format.parquet.internal.thrift;

/**
 * The header of a dictionary page.
 *
 * @param values   the number of entries (0 when a file omits it)
 * @param encoding the entries' encoding ({@code PLAIN} when a file omits it)
 * @param sorted   whether the entries are sorted, or null
 */
public record DictionaryPageHeader(int values, Encoding encoding, Boolean sorted) implements Struct {

    /**
     * Read the struct.
     *
     * @param reader the reader
     * @return the header
     */
    public static DictionaryPageHeader read(final CompactReader reader) {
        var values = 0;
        var encoding = Encoding.PLAIN;
        Boolean sorted = null;
        reader.begin();
        for (var field = reader.field(); field.type() != TType.STOP; field = reader.field()) {
            switch (field.id()) {
                case 1 -> values = reader.i32();
                case 2 -> encoding = Encoding.of(reader.i32(), "Encoding value");
                case 3 -> sorted = reader.bool();
                default -> reader.skip(field.type());
            }
        }
        reader.end();
        return new DictionaryPageHeader(values, encoding, sorted);
    }

    @Override
    public void fields(final CompactWriter writer) {
        writer.i32(1, values);
        writer.i32(2, encoding.value());
        writer.bool(3, sorted);
    }
}

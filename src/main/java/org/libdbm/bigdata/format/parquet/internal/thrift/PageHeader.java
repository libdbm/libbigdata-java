package org.libdbm.bigdata.format.parquet.internal.thrift;

/**
 * The header before each page.
 *
 * @param type         the page's type ({@code DATA_PAGE} when a file omits it)
 * @param uncompressed the page's size before compression (0 when a file omits it)
 * @param compressed   the page's size as stored (0 when a file omits it)
 * @param crc          the CRC32 of the stored page as a signed 32-bit value, or null
 * @param data         the header of a version 1 data page, or null
 * @param v2           the header of a version 2 data page, or null
 * @param dictionary   the header of a dictionary page, or null
 */
public record PageHeader(PageType type, int uncompressed, int compressed, Integer crc, DataPageHeader data,
                         DataPageHeaderV2 v2, DictionaryPageHeader dictionary) implements Struct {

    /**
     * Read the struct.
     *
     * @param reader the reader
     * @return the header
     */
    public static PageHeader read(final CompactReader reader) {
        var type = PageType.DATA_PAGE;
        var uncompressed = 0;
        var compressed = 0;
        Integer crc = null;
        DataPageHeader data = null;
        DataPageHeaderV2 v2 = null;
        DictionaryPageHeader dictionary = null;
        reader.begin();
        for (var field = reader.field(); field.type() != TType.STOP; field = reader.field()) {
            switch (field.id()) {
                case 1 -> type = PageType.of(reader.i32());
                case 2 -> uncompressed = reader.i32();
                case 3 -> compressed = reader.i32();
                case 4 -> crc = reader.i32();
                case 5 -> data = DataPageHeader.read(reader);
                case 7 -> dictionary = DictionaryPageHeader.read(reader);
                case 8 -> v2 = DataPageHeaderV2.read(reader);
                default -> reader.skip(field.type());
            }
        }
        reader.end();
        return new PageHeader(type, uncompressed, compressed, crc, data, v2, dictionary);
    }

    @Override
    public void fields(final CompactWriter writer) {
        writer.i32(1, type.value());
        writer.i32(2, uncompressed);
        writer.i32(3, compressed);
        writer.i32(4, crc);
        writer.struct(5, data);
        writer.struct(7, dictionary);
        writer.struct(8, v2);
    }
}

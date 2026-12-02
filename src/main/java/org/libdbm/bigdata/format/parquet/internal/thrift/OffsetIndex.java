package org.libdbm.bigdata.format.parquet.internal.thrift;

import java.util.List;

/**
 * A column chunk's page index of places (parquet-format {@code OffsetIndex}): each data page's offset, stored size and
 * first row within the row group, in order. The unencoded byte array sizes are skipped.
 *
 * @param pages the data pages
 */
public record OffsetIndex(List<Location> pages) implements Struct {

    /**
     * Read the index; one without its pages is {@code Malformed} (CORRUPT).
     *
     * @param reader the reader
     * @return the index
     */
    public static OffsetIndex read(final CompactReader reader) {
        List<Location> pages = List.of();
        var seen = 0L;
        reader.begin();
        for (var field = reader.field(); field.type() != TType.STOP; field = reader.field()) {
            seen = Required.mark(seen, field.id());
            if (field.id() == 1) {
                pages = reader.list(Location::read);
            } else {
                reader.skip(field.type());
            }
        }
        reader.end();
        Required.check("offset index", seen, new int[]{1}, "page_locations");
        return new OffsetIndex(pages);
    }

    @Override
    public void fields(final CompactWriter writer) {
        writer.structs(1, pages);
    }

    /**
     * One data page's place (parquet-format {@code PageLocation}).
     *
     * @param offset the page's offset in the file, its header's first byte
     * @param size   the page's stored bytes, its header included
     * @param first  the page's first row within the row group
     */
    public record Location(long offset, int size, long first) implements Struct {

        /**
         * Read the location; one without a required field is {@code Malformed} (CORRUPT).
         *
         * @param reader the reader
         * @return the location
         */
        public static Location read(final CompactReader reader) {
            var offset = 0L;
            var size = 0;
            var first = 0L;
            var seen = 0L;
            reader.begin();
            for (var field = reader.field(); field.type() != TType.STOP; field = reader.field()) {
                seen = Required.mark(seen, field.id());
                switch (field.id()) {
                    case 1 -> offset = reader.i64();
                    case 2 -> size = reader.i32();
                    case 3 -> first = reader.i64();
                    default -> reader.skip(field.type());
                }
            }
            reader.end();
            Required.check("page location", seen, new int[]{1, 2, 3}, "offset", "compressed_page_size",
                    "first_row_index");
            return new Location(offset, size, first);
        }

        @Override
        public void fields(final CompactWriter writer) {
            writer.i64(1, offset);
            writer.i32(2, size);
            writer.i64(3, first);
        }
    }
}

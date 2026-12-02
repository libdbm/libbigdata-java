package com.libdbm.bigdata.format.parquet.internal.thrift;

/**
 * How many pages of a type use an encoding. Written only; a footer's are skipped
 * on read, so a page type or encoding from a newer writer cannot fail it.
 *
 * @param type     the pages' type
 * @param encoding their encoding
 * @param count    the number of pages
 */
public record PageEncodingStats(PageType type, Encoding encoding, int count) implements Struct {

    @Override
    public void fields(final CompactWriter writer) {
        writer.i32(1, type == null ? null : type.value());
        writer.i32(2, encoding.value());
        writer.i32(3, count);
    }
}

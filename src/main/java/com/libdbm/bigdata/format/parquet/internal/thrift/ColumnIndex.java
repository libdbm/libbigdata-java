package com.libdbm.bigdata.format.parquet.internal.thrift;

import java.util.List;

/**
 * A column chunk's page index of values (parquet-format {@code ColumnIndex}): for each page, whether it holds only
 * NULLs, its min and max in the column's physical encoding, and its NULL count when written. The repetition and
 * definition level histograms are skipped.
 *
 * @param nulls  whether each page holds only NULLs
 * @param mins   each page's min, empty for a page of NULLs
 * @param maxes  each page's max, empty for a page of NULLs
 * @param order  the order of the pages' bounds: 0 unordered, 1 ascending, 2 descending
 * @param counts each page's NULL count, or null when not written
 */
public record ColumnIndex(List<Boolean> nulls, List<byte[]> mins, List<byte[]> maxes, int order, List<Long> counts)
        implements
            Struct {

    /**
     * Read the index; one without a required field is {@code Malformed} (CORRUPT), naming those it lacks.
     *
     * @param reader the reader
     * @return the index
     */
    public static ColumnIndex read(final CompactReader reader) {
        List<Boolean> nulls = List.of();
        List<byte[]> mins = List.of();
        List<byte[]> maxes = List.of();
        var order = 0;
        List<Long> counts = null;
        var seen = 0L;
        reader.begin();
        for (var field = reader.field(); field.type() != TType.STOP; field = reader.field()) {
            seen = Required.mark(seen, field.id());
            switch (field.id()) {
                case 1 -> nulls = reader.list(CompactReader::bool);
                case 2 -> mins = reader.list(CompactReader::binary);
                case 3 -> maxes = reader.list(CompactReader::binary);
                case 4 -> order = reader.i32();
                case 5 -> counts = reader.list(CompactReader::i64);
                default -> reader.skip(field.type());
            }
        }
        reader.end();
        Required.check("column index", seen, new int[]{1, 2, 3, 4}, "null_pages", "min_values", "max_values",
                "boundary_order");
        return new ColumnIndex(nulls, mins, maxes, order, counts);
    }

    @Override
    public void fields(final CompactWriter writer) {
        writer.list(1, TType.BOOL, nulls, CompactWriter::bool);
        writer.list(2, TType.STRING, mins, CompactWriter::binary);
        writer.list(3, TType.STRING, maxes, CompactWriter::binary);
        writer.i32(4, order);
        writer.list(5, TType.I64, counts, CompactWriter::i64);
    }
}

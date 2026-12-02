package org.libdbm.bigdata.format.parquet.internal.thrift;

import java.util.List;

/**
 * A row group.
 *
 * @param columns    the column chunks
 * @param bytes      the total byte size of the uncompressed column data
 * @param rows       the number of rows
 * @param sorting    the columns the rows are sorted by, or null
 * @param offset     the offset of the first page, or null
 * @param compressed the total size of the stored column data, or null
 * @param ordinal    the row group's position in the file, or null
 */
public record RowGroup(List<ColumnChunk> columns, long bytes, long rows, List<SortingColumn> sorting, Long offset,
                       Long compressed, Integer ordinal) implements Struct {

    /**
     * Read the struct; one without columns, total_byte_size or num_rows is {@code Malformed} (CORRUPT).
     *
     * @param reader the reader
     * @return the row group
     */
    public static RowGroup read(final CompactReader reader) {
        List<ColumnChunk> columns = List.of();
        var bytes = 0L;
        var rows = 0L;
        List<SortingColumn> sorting = null;
        Long offset = null;
        Long compressed = null;
        Integer ordinal = null;
        var seen = 0L;
        reader.begin();
        for (var field = reader.field(); field.type() != TType.STOP; field = reader.field()) {
            seen = Required.mark(seen, field.id());
            switch (field.id()) {
                case 1 -> columns = reader.list(ColumnChunk::read);
                case 2 -> bytes = reader.i64();
                case 3 -> rows = reader.i64();
                case 4 -> sorting = reader.list(SortingColumn::read);
                case 5 -> offset = reader.i64();
                case 6 -> compressed = reader.i64();
                case 7 -> ordinal = reader.i16();
                default -> reader.skip(field.type());
            }
        }
        reader.end();
        Required.check("row group", seen, new int[]{1, 2, 3}, "columns", "total_byte_size", "num_rows");
        return new RowGroup(columns, bytes, rows, sorting, offset, compressed, ordinal);
    }

    @Override
    public void fields(final CompactWriter writer) {
        writer.structs(1, columns);
        writer.i64(2, bytes);
        writer.i64(3, rows);
        writer.structs(4, sorting);
        writer.i64(5, offset);
        writer.i64(6, compressed);
        writer.i16(7, ordinal);
    }
}

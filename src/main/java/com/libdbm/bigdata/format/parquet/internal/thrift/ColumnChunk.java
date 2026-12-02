package com.libdbm.bigdata.format.parquet.internal.thrift;

/**
 * A column chunk of a row group.
 *
 * @param path              the file holding the chunk, or null for this file
 * @param offset            the chunk's offset
 * @param metadata          the chunk's metadata, or null
 * @param offsetIndexOffset the offset of the offset index, or null
 * @param offsetIndexLength the length of the offset index, or null
 * @param columnIndexOffset the offset of the column index, or null
 * @param columnIndexLength the length of the column index, or null
 * @param encrypted         the encrypted column metadata, or null; read, never written
 */
public record ColumnChunk(String path, long offset, ColumnMetaData metadata, Long offsetIndexOffset,
                          Integer offsetIndexLength, Long columnIndexOffset, Integer columnIndexLength,
                          byte[] encrypted)
        implements Struct {

    /**
     * Read the struct. Field 8, the column's crypto metadata, is skipped: encrypted columns are unsupported. One
     * without file_offset is {@code Malformed} (CORRUPT).
     *
     * @param reader the reader
     * @return the chunk
     */
    public static ColumnChunk read(final CompactReader reader) {
        String path = null;
        var offset = 0L;
        ColumnMetaData metadata = null;
        Long offsetIndexOffset = null;
        Integer offsetIndexLength = null;
        Long columnIndexOffset = null;
        Integer columnIndexLength = null;
        byte[] encrypted = null;
        var seen = 0L;
        reader.begin();
        for (var field = reader.field(); field.type() != TType.STOP; field = reader.field()) {
            seen = Required.mark(seen, field.id());
            switch (field.id()) {
                case 1 -> path = reader.string();
                case 2 -> offset = reader.i64();
                case 3 -> metadata = ColumnMetaData.read(reader);
                case 4 -> offsetIndexOffset = reader.i64();
                case 5 -> offsetIndexLength = reader.i32();
                case 6 -> columnIndexOffset = reader.i64();
                case 7 -> columnIndexLength = reader.i32();
                case 9 -> encrypted = reader.binary();
                default -> reader.skip(field.type());
            }
        }
        reader.end();
        Required.check("column chunk", seen, new int[]{2}, "file_offset");
        return new ColumnChunk(path, offset, metadata, offsetIndexOffset, offsetIndexLength, columnIndexOffset,
                columnIndexLength, encrypted);
    }

    @Override
    public void fields(final CompactWriter writer) {
        writer.string(1, path);
        writer.i64(2, offset);
        writer.struct(3, metadata);
        writer.i64(4, offsetIndexOffset);
        writer.i32(5, offsetIndexLength);
        writer.i64(6, columnIndexOffset);
        writer.i32(7, columnIndexLength);
    }
}

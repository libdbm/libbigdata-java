package com.libdbm.bigdata.format.parquet.internal.thrift;

import java.util.List;

/**
 * A column chunk's metadata. Its required fields are checked when it is read. The
 * {@code encodings} and {@code encoding_stats} are written for other readers and skipped on read: nothing here reads
 * them back, and an encoding a newer writer adds cannot fail the footer.
 *
 * @param type             the physical type
 * @param encodings        the encodings the chunk's pages use; empty when read
 * @param path             the column's path in the schema
 * @param codec            the codec
 * @param values           the number of values
 * @param uncompressed     the chunk's total size before compression
 * @param compressed       the chunk's total size as stored
 * @param metadata         key-value metadata, or null
 * @param dataOffset       the offset of the first data page
 * @param indexOffset      the offset of the index page, or null
 * @param dictionaryOffset the offset of the dictionary page, or null
 * @param statistics       the chunk's statistics, or null
 * @param encodingStats    the count of pages per type and encoding, or null; null when read
 * @param bloomOffset      the offset of the bloom filter, or null
 * @param bloomLength      the bytes of the bloom filter, its header included, or null when the writer gave none
 */
public record ColumnMetaData(ParquetType type, List<Encoding> encodings, List<String> path, CompressionCodec codec,
                             long values, long uncompressed, long compressed, List<KeyValue> metadata, long dataOffset,
                             Long indexOffset,
                             Long dictionaryOffset, Statistics statistics, List<PageEncodingStats> encodingStats,
                             Long bloomOffset,
                             Integer bloomLength)
        implements Struct {

    /**
     * Read the struct; one without a required field is {@code Malformed} (CORRUPT), naming those it lacks.
     *
     * @param reader the reader
     * @return the metadata
     */
    public static ColumnMetaData read(final CompactReader reader) {
        var type = ParquetType.BOOLEAN;
        List<String> path = List.of();
        var codec = CompressionCodec.UNCOMPRESSED;
        var values = 0L;
        var uncompressed = 0L;
        var compressed = 0L;
        List<KeyValue> metadata = null;
        var dataOffset = 0L;
        Long indexOffset = null;
        Long dictionaryOffset = null;
        Statistics statistics = null;
        Long bloomOffset = null;
        Integer bloomLength = null;
        var seen = 0L;
        reader.begin();
        for (var field = reader.field(); field.type() != TType.STOP; field = reader.field()) {
            seen = Required.mark(seen, field.id());
            switch (field.id()) {
                case 1 -> type = ParquetType.of(reader.i32());
                case 3 -> path = reader.list(CompactReader::string);
                case 4 -> codec = CompressionCodec.of(reader.i32());
                case 5 -> values = reader.i64();
                case 6 -> uncompressed = reader.i64();
                case 7 -> compressed = reader.i64();
                case 8 -> metadata = reader.list(KeyValue::read);
                case 9 -> dataOffset = reader.i64();
                case 10 -> indexOffset = reader.i64();
                case 11 -> dictionaryOffset = reader.i64();
                case 12 -> statistics = Statistics.read(reader);
                // Read only in the types the format defines: an older writer's field of another type is skipped.
                case 14 -> {
                    if (field.type() == TType.I64) {
                        bloomOffset = reader.i64();
                    } else {
                        reader.skip(field.type());
                    }
                }
                case 15 -> {
                    if (field.type() == TType.I32) {
                        bloomLength = reader.i32();
                    } else {
                        reader.skip(field.type());
                    }
                }
                default -> reader.skip(field.type());
            }
        }
        reader.end();
        Required.check("column metadata", seen, new int[]{1, 2, 3, 4, 5, 6, 7, 9}, "type", "encodings",
                "path_in_schema", "codec", "num_values", "total_uncompressed_size", "total_compressed_size",
                "data_page_offset");
        return new ColumnMetaData(type, List.of(), path, codec, values, uncompressed, compressed, metadata,
                dataOffset, indexOffset, dictionaryOffset, statistics, null, bloomOffset, bloomLength);
    }

    @Override
    public void fields(final CompactWriter writer) {
        writer.i32(1, type.value());
        writer.list(2, TType.I32, encodings, (out, encoding) -> out.i32(encoding.value()));
        writer.list(3, TType.STRING, path, CompactWriter::string);
        writer.i32(4, codec.value());
        writer.i64(5, values);
        writer.i64(6, uncompressed);
        writer.i64(7, compressed);
        writer.structs(8, metadata);
        writer.i64(9, dataOffset);
        writer.i64(10, indexOffset);
        writer.i64(11, dictionaryOffset);
        writer.struct(12, statistics);
        writer.structs(13, encodingStats);
        writer.i64(14, bloomOffset);
        writer.i32(15, bloomLength);
    }
}

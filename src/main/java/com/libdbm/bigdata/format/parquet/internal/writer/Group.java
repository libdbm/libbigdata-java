package com.libdbm.bigdata.format.parquet.internal.writer;

import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnChunk;
import com.libdbm.bigdata.format.parquet.internal.thrift.Encoding;
import com.libdbm.bigdata.format.parquet.internal.thrift.RowGroup;
import com.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;
import com.libdbm.bigdata.format.parquet.internal.thrift.SortingColumn;
import com.libdbm.bigdata.storage.Output;

import java.util.ArrayList;
import java.util.List;

/**
 * Writes one row group. A flat column's repetition comes from the file's schema, the
 * one source of truth, so its encoder writes exactly the definition levels a reader expects. A nested column is
 * shredded into its leaves, each written PLAIN with its repetition and definition levels.
 */
final class Group {

    private Group() {
    }

    /**
     * Writes a chunk for each flat column and each nested leaf and describes the group: its sizes sum those of its
     * chunks.
     *
     * @param output  where the chunks go
     * @param fields  the file's top-level fields, in column order
     * @param tops    each field's top-level element
     * @param values  each field's values for the group: physical for a flat field, as they are for a nested one
     * @param rows    the group's row count
     * @param options the codec, checksums and statistics
     * @param sorting the order the rows are written in, or null for none
     * @param sink    where each chunk's page indexes, or null, go, in chunk order
     * @return the row group's metadata
     */
    static RowGroup write(final Output output, final List<Field> fields, final List<SchemaElement> tops,
            final List<List<Object>> values, final int rows, final ParquetOptions options,
            final List<SortingColumn> sorting, final List<Indexes> sink) {
        final var offset = output.position();
        final var chunks = new ArrayList<ColumnChunk>();
        for (var i = 0; i < fields.size(); i++) {
            if (fields.get(i).type().nested()) {
                for (final var leaf : Shredder.shred(fields.get(i), values.get(i))) {
                    chunks.add(leaf(output, leaf, options, sink));
                }
            } else {
                chunks.add(Chunk.write(output, tops.get(i), values.get(i), options, sink));
            }
        }
        var total = 0L;
        var compressed = 0L;
        for (final var chunk : chunks) {
            total += chunk.metadata().uncompressed();
            compressed += chunk.metadata().compressed();
        }
        return new RowGroup(List.copyOf(chunks), total, rows, sorting, offset, compressed, null);
    }

    /**
     * Writes one shredded nested leaf, PLAIN with its levels.
     */
    private static ColumnChunk leaf(final Output output, final Shredder.Leaf leaf, final ParquetOptions options,
            final List<Indexes> sink) {
        final var offset = output.position();
        final var pages = new Pages(output, options);
        final var metadata = pages.write(leaf.path(), leaf.type(), leaf.values(), Encoding.PLAIN, leaf.repetitions(),
                leaf.repeat(), leaf.definitions(), leaf.width(), leaf.signed());
        sink.add(pages.indexes());
        return new ColumnChunk(null, offset, metadata, null, null, null, null, null);
    }
}

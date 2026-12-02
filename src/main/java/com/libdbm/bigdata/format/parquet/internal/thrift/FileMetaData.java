package com.libdbm.bigdata.format.parquet.internal.thrift;

import com.libdbm.bigdata.core.internal.Malformed;

import java.util.List;

/**
 * The footer's metadata. A footer without one of its required fields (version, schema,
 * num_rows and row_groups) is CORRUPT, naming those it lacks, since it would read as an empty file.
 *
 * @param version  the format version
 * @param schema   the flattened schema, root first
 * @param rows     the number of rows
 * @param groups   the row groups
 * @param metadata key-value metadata, or null
 * @param creator  the application that wrote the file, or null
 * @param orders   the column orders, one per leaf, or null
 */
public record FileMetaData(int version, List<SchemaElement> schema, long rows, List<RowGroup> groups,
                           List<KeyValue> metadata, String creator, List<ColumnOrder> orders) implements Struct {

    /**
     * Read the struct; a footer without one of its required fields is {@link Malformed} (CORRUPT).
     *
     * @param reader the reader
     * @return the metadata
     */
    public static FileMetaData read(final CompactReader reader) {
        var version = 0;
        List<SchemaElement> schema = List.of();
        var rows = 0L;
        List<RowGroup> groups = List.of();
        List<KeyValue> metadata = null;
        String creator = null;
        List<ColumnOrder> orders = null;
        var seen = 0L;
        reader.begin();
        for (var field = reader.field(); field.type() != TType.STOP; field = reader.field()) {
            seen = Required.mark(seen, field.id());
            switch (field.id()) {
                case 1 -> version = reader.i32();
                case 2 -> schema = reader.list(SchemaElement::read);
                case 3 -> rows = reader.i64();
                case 4 -> groups = reader.list(RowGroup::read);
                case 5 -> metadata = reader.list(KeyValue::read);
                case 6 -> creator = reader.string();
                case 7 -> orders = reader.list(ColumnOrder::read);
                default -> reader.skip(field.type());
            }
        }
        reader.end();
        // A footer without its required fields would read as an empty file.
        Required.check("footer", seen, new int[]{1, 2, 3, 4}, "version", "schema", "num_rows", "row_groups");
        return new FileMetaData(version, schema, rows, groups, metadata, creator, orders);
    }

    @Override
    public void fields(final CompactWriter writer) {
        writer.i32(1, version);
        writer.structs(2, schema);
        writer.i64(3, rows);
        writer.structs(4, groups);
        writer.structs(5, metadata);
        writer.string(6, creator);
        writer.structs(7, orders);
    }
}

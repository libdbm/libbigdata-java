package org.libdbm.bigdata.format.parquet.internal.thrift;

/**
 * The order a column's {@code min_value} and {@code max_value} follow: a union whose only
 * member, {@code TYPE_ORDER}, is the order the format defines for the column's type. Here a record of whether that
 * member is present: a column order without it is one this reader does not know.
 *
 * @param typed whether the order is the type-defined order
 */
public record ColumnOrder(boolean typed) implements Struct {

    /**
     * Read the struct.
     *
     * @param reader the reader
     * @return the order
     */
    public static ColumnOrder read(final CompactReader reader) {
        var typed = false;
        reader.begin();
        for (var field = reader.field(); field.type() != TType.STOP; field = reader.field()) {
            if (field.id() == 1 && field.type() == TType.STRUCT) {
                reader.empty();
                typed = true;
            } else {
                reader.skip(field.type());
            }
        }
        reader.end();
        return new ColumnOrder(typed);
    }

    @Override
    public void fields(final CompactWriter writer) {
        if (typed) {
            writer.empty(1);
        }
    }
}

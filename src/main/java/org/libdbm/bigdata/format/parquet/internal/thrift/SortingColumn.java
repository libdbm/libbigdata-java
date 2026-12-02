package org.libdbm.bigdata.format.parquet.internal.thrift;

/**
 * A column a row group is sorted by. Each field is 0 or false when a file omits it.
 *
 * @param column     the column's index
 * @param descending whether the order is descending
 * @param nullsFirst whether nulls come first
 */
public record SortingColumn(int column, boolean descending, boolean nullsFirst) implements Struct {

    /**
     * Read the struct.
     *
     * @param reader the reader
     * @return the column
     */
    public static SortingColumn read(final CompactReader reader) {
        var column = 0;
        var descending = false;
        var nullsFirst = false;
        reader.begin();
        for (var field = reader.field(); field.type() != TType.STOP; field = reader.field()) {
            switch (field.id()) {
                case 1 -> column = reader.i32();
                case 2 -> descending = reader.bool();
                case 3 -> nullsFirst = reader.bool();
                default -> reader.skip(field.type());
            }
        }
        reader.end();
        return new SortingColumn(column, descending, nullsFirst);
    }

    @Override
    public void fields(final CompactWriter writer) {
        writer.i32(1, column);
        writer.bool(2, descending);
        writer.bool(3, nullsFirst);
    }
}

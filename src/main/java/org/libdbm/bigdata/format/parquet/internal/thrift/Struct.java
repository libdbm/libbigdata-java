package org.libdbm.bigdata.format.parquet.internal.thrift;

/**
 * A Thrift struct the compact protocol writes. Each struct also has a static
 * {@code read(CompactReader)}.
 */
@FunctionalInterface
public interface Struct {

    /**
     * Write the struct's fields, between its begin and its stop.
     *
     * @param writer the writer
     */
    void fields(CompactWriter writer);

    /**
     * Write the struct: its fields and the stop that ends them.
     *
     * @param writer the writer
     */
    default void write(final CompactWriter writer) {
        writer.begin();
        fields(writer);
        writer.stop();
        writer.end();
    }
}

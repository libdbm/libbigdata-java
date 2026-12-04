package com.libdbm.bigdata.format.parquet.internal.schema;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.format.parquet.ParquetWriter;

import java.util.Map;

/**
 * A column of a Parquet schema as the reader sees it.
 *
 * @param name      the column's dotted path from the root
 * @param type      the type the column reads as
 * @param nullable  whether the column may hold nulls; every nested (dotted) column is
 * @param precision a decimal's precision, or null
 * @param scale     a decimal's scale, or null
 * @param id        the Parquet field id, or null; Iceberg and Spark resolve a renamed column by it
 * @param local     whether the column is a timestamp not adjusted to UTC, a wall-clock time
 */
public record Leaf(String name, DataType type, boolean nullable, Integer precision, Integer scale, Integer id,
        boolean local) {

    /**
     * The metadata of the column's field: {@link ParquetWriter#LOCAL} mapped to true for a local timestamp, so that
     * writing the field again keeps it local; none for any other column.
     *
     * @return the metadata
     */
    public Map<String, Object> metadata() {
        return local ? Map.of(ParquetWriter.LOCAL, true) : Map.of();
    }
}

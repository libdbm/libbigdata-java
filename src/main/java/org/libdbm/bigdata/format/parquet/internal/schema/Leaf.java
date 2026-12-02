package org.libdbm.bigdata.format.parquet.internal.schema;

import org.libdbm.bigdata.core.DataType;

/**
 * A column of a Parquet schema as the reader sees it.
 *
 * @param name      the column's dotted path from the root
 * @param type      the type the column reads as
 * @param nullable  whether the column may hold nulls; every nested (dotted) column is
 * @param precision a decimal's precision, or null
 * @param scale     a decimal's scale, or null
 * @param id        the Parquet field id, or null; Iceberg and Spark resolve a renamed column by it
 */
public record Leaf(String name, DataType type, boolean nullable, Integer precision, Integer scale, Integer id) {
}

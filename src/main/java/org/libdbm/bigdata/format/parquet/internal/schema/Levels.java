package org.libdbm.bigdata.format.parquet.internal.schema;

/**
 * The largest definition and repetition levels of a column.
 *
 * @param definition the largest definition level
 * @param repetition the largest repetition level
 */
public record Levels(int definition, int repetition) {
}

package com.libdbm.bigdata.format.parquet;

import java.util.Objects;

/**
 * One column of the order a file's rows are written in, recorded in each row group's {@code sorting_columns} so a
 * reader can rely on it. The writer records the order as given and does not sort or check the rows.
 *
 * @param column     the column, by its dotted path, as {@link ParquetOptions#blooms} names one: a leaf of the file
 * @param descending whether the column is in descending order
 * @param first      whether NULLs come before the values
 */
public record ParquetSort(String column, boolean descending, boolean first) {

    /**
     * Throws {@link NullPointerException} for a missing column.
     *
     * @param column     the column's dotted path
     * @param descending whether the order is descending
     * @param first      whether NULLs come first
     */
    public ParquetSort {
        Objects.requireNonNull(column, "column");
    }
}

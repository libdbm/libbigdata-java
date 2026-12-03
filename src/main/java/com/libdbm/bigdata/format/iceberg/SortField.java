package com.libdbm.bigdata.format.iceberg;

import java.util.Objects;

/**
 * One field of an Iceberg table's sort order ({@link IcebergOptions#sort}): a top-level column, by name, sorted by its
 * own values (the identity transform).
 *
 * @param column     the column's name
 * @param descending whether the values sort high to low ({@code desc}), else low to high ({@code asc})
 * @param nullsFirst whether NULLs sort before the values ({@code nulls-first}), else after them ({@code nulls-last})
 */
public record SortField(String column, boolean descending, boolean nullsFirst) {

    /**
     * Throws {@link NullPointerException} for a missing column.
     *
     * @param column     the column's name
     * @param descending whether the values sort high to low
     * @param nullsFirst whether NULLs sort first
     */
    public SortField {
        Objects.requireNonNull(column, "column");
    }

    /**
     * Ascending, NULLs first: Iceberg's default for an ascending field.
     *
     * @param column the column's name
     * @return the field
     */
    public static SortField ascending(final String column) {
        return new SortField(column, false, true);
    }
}

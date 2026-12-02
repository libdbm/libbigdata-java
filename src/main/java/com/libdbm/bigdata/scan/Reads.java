package com.libdbm.bigdata.scan;

import com.libdbm.bigdata.core.RowFilter;

import java.util.Objects;
import java.util.Set;

/**
 * What a predicate reads, so files can be skipped or decided without reading them. Optional: without it, every file
 * is read.
 *
 * @param columns every column the predicate reads
 * @param filter  a filter the predicate implies, for skipping files by statistics; null for none
 */
public record Reads(Set<String> columns, RowFilter filter) {

    /**
     * Copies the columns. Throws {@link NullPointerException} for null columns.
     *
     * @param columns every column the predicate reads
     * @param filter  a filter the predicate implies; null for none
     */
    public Reads {
        columns = Set.copyOf(Objects.requireNonNull(columns, "columns"));
    }

    /**
     * What a predicate reads that implies no filter.
     *
     * @param columns every column the predicate reads
     * @return the reads, with no filter
     */
    public static Reads of(final String... columns) {
        return new Reads(Set.of(columns), null);
    }
}

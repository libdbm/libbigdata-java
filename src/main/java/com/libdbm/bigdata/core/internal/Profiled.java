package com.libdbm.bigdata.core.internal;

/**
 * A scan that can profile a column from its metadata, reading no rows: a Parquet scan from its
 * footer's statistics.
 */
public interface Profiled {

    /**
     * What the metadata says of {@code column}.
     *
     * @param column the column's name
     * @return the profile, {@link Profile#NONE} when the metadata says nothing or cannot be read
     */
    Profile profile(String column);
}

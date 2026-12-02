package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.storage.Location;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * A Parquet data file to register in a table with {@link IcebergWriter#append}, where it is.
 *
 * @param location  the file
 * @param partition the file's value of each identity partition field of the table's current spec, by its source
 *                  column's name; empty for an unpartitioned table
 */
public record IcebergFile(Location location, Map<String, Object> partition) {

    /**
     * Throws {@link NullPointerException} for a missing location, and copies the partition values, a NULL one
     * included.
     *
     * @param location  the file
     * @param partition the partition values; null for none
     */
    public IcebergFile {
        Objects.requireNonNull(location, "location");
        partition = partition == null ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(partition));
    }
}

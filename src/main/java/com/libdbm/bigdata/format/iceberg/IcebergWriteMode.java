package com.libdbm.bigdata.format.iceberg;

/**
 * How an Iceberg write treats the data already in the table.
 */
public enum IcebergWriteMode {
    /**
     * The new data files are added to the snapshot's; on an empty location the table is created.
     */
    APPEND,
    /**
     * The new snapshot holds only the new data files, under a new schema; earlier snapshots are kept.
     */
    OVERWRITE
}

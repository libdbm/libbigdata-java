package com.libdbm.bigdata.format.delta;

/**
 * How a Delta write treats the data already in the table.
 */
public enum DeltaWriteMode {
    /**
     * The new files are added to the live ones; on an empty location the table is created.
     */
    APPEND,
    /**
     * Every live file is removed in the same commit as the new files are added.
     */
    OVERWRITE
}

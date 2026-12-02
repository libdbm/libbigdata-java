package com.libdbm.bigdata.scan;

/**
 * A {@link Context} value that lets a table format follow a path out of the table root: a Delta log's data and
 * deletion vector paths, an Iceberg table's manifest, data and delete paths. The SQL engine passes it to its scans and
 * mutations when it is opened with external paths allowed. Without it, each format's own options decide.
 */
public record External() {
}

package org.libdbm.bigdata.scan.internal;

/**
 * A scan that keeps what it read between its calls, such as a Parquet scan's parsed footer and tail, and can say
 * about how much heap that holds, so a cache of scans can be bounded in bytes. Users: the dataset reader's footer
 * cache, and the Parquet scan.
 */
public interface Sized {

    /**
     * An estimate of the heap the scan keeps between its calls.
     *
     * @return the bytes, 0 when it keeps nothing
     */
    long memory();
}

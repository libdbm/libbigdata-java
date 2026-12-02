package org.libdbm.bigdata.format.parquet;

/**
 * The codecs the Parquet writer compresses pages with. The legacy Hadoop-framed
 * LZ4 is read but never written; its replacement is {@link #LZ4_RAW}.
 */
public enum ParquetCompression {
    /**
     * Pages stored as they are.
     */
    NONE,
    /**
     * Snappy.
     */
    SNAPPY,
    /**
     * GZIP.
     */
    GZIP,
    /**
     * Zstandard.
     */
    ZSTD,
    /**
     * LZ4 blocks without framing.
     */
    LZ4_RAW
}

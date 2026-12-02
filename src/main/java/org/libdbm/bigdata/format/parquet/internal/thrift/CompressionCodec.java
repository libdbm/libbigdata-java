package org.libdbm.bigdata.format.parquet.internal.thrift;

import org.libdbm.bigdata.core.internal.Malformed;

/**
 * A column chunk's codec.
 */
public enum CompressionCodec {
    /**
     * None.
     */
    UNCOMPRESSED,
    /**
     * Snappy.
     */
    SNAPPY,
    /**
     * GZIP.
     */
    GZIP,
    /**
     * LZO.
     */
    LZO,
    /**
     * Brotli.
     */
    BROTLI,
    /**
     * LZ4 with Hadoop framing.
     */
    LZ4,
    /**
     * Zstandard.
     */
    ZSTD,
    /**
     * Raw LZ4 blocks.
     */
    LZ4_RAW;

    private static final CompressionCodec[] VALUES = values();

    /**
     * The CompressionCodec of {@code raw}; another value is corrupt.
     *
     * @param raw the value on the wire
     * @return the CompressionCodec
     */
    public static CompressionCodec of(final int raw) {
        if (raw < 0 || raw >= VALUES.length) {
            throw Malformed.corrupt("Invalid CompressionCodec value: " + raw);
        }
        return VALUES[raw];
    }

    /**
     * The value written on the wire.
     *
     * @return the value
     */
    public int value() {
        return ordinal();
    }
}

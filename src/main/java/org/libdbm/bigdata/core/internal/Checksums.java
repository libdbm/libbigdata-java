package org.libdbm.bigdata.core.internal;

import java.util.zip.CRC32;

/**
 * The CRC32 the formats share: Parquet's page checksums and Avro's Snappy trailer.
 */
public final class Checksums {

    private Checksums() {
    }

    /**
     * The CRC32 of {@code data}.
     *
     * @param data the bytes to hash
     * @return the checksum, an unsigned 32-bit value
     */
    public static long crc32(final byte[] data) {
        final var crc = new CRC32();
        crc.update(data);
        return crc.getValue();
    }
}

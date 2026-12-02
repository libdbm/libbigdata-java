package org.libdbm.bigdata.format.arrow;

/**
 * The body compression the Arrow writer applies to each record batch buffer. Each
 * codec carries its Arrow {@code BodyCompression} code, the {@code CompressionType} of the IPC metadata.
 */
public enum ArrowCompression {
    /**
     * Buffers stored as they are, with no {@code BodyCompression} written.
     */
    NONE(-1),
    /**
     * LZ4 frames: {@code LZ4_FRAME}, code 0.
     */
    LZ4(0),
    /**
     * Zstandard frames: {@code ZSTD}, code 1.
     */
    ZSTD(1);

    private final int code;

    ArrowCompression(final int code) {
        this.code = code;
    }

    /**
     * The {@code CompressionType} code written in a record batch's {@code BodyCompression}.
     *
     * @return 0 for LZ4, 1 for ZSTD, and -1 for {@link #NONE}, which writes no code
     */
    public int code() {
        return code;
    }
}

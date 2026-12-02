package com.libdbm.bigdata.format.avro;

/**
 * The codecs of an Avro object container file, as its {@code avro.codec} metadata names them: all four are read, and
 * the writer writes any of them.
 */
public enum AvroCodec {
    /**
     * Blocks stored as they are: {@code null}.
     */
    NULL("null"),
    /**
     * Raw deflate, with no zlib header: {@code deflate}.
     */
    DEFLATE("deflate"),
    /**
     * A raw Snappy block and a big-endian CRC32 of the decoded bytes: {@code snappy}.
     */
    SNAPPY("snappy"),
    /**
     * One Zstandard frame: {@code zstandard}.
     */
    ZSTANDARD("zstandard");

    private final String label;

    AvroCodec(final String label) {
        this.label = label;
    }

    /**
     * The codec's name in the {@code avro.codec} metadata.
     *
     * @return the name, such as {@code deflate}
     */
    public String label() {
        return label;
    }
}

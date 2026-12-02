package com.libdbm.bigdata.format.arrow.internal;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;

/**
 * The framing of the Arrow IPC formats: the file's padded {@code ARROW1} magic,
 * each message behind its continuation marker and metadata length with its metadata padded to 8 bytes, the stream's end
 * marker (which also ends a file's messages), and the file's footer, footer length and trailing magic.
 */
public final class Frames {

    private static final byte[] MAGIC = {'A', 'R', 'R', 'O', 'W', '1'};

    private Frames() {
    }

    /**
     * The start of a file: the magic, padded to 8 bytes.
     *
     * @return the 8 bytes
     */
    public static byte[] head() {
        return Arrays.copyOf(MAGIC, 8);
    }

    /**
     * The end-of-stream marker: a continuation marker and a metadata length of 0.
     *
     * @return the 8 bytes
     */
    public static byte[] end() {
        return new byte[]{-1, -1, -1, -1, 0, 0, 0, 0};
    }

    /**
     * Writes an encapsulated message: the continuation marker, the padded metadata's
     * length, the metadata padded with zeros to 8 bytes, and the body, whose buffers are already padded.
     *
     * @param out      where the message is written
     * @param metadata the message's FlatBuffer
     * @param body     the message's body
     * @return the framed metadata's length: the 8-byte prefix and the padded metadata, a footer block's
     * {@code metaDataLength}
     */
    public static int message(final ByteArrayOutputStream out, final byte[] metadata, final byte[] body) {
        final var padded = (metadata.length + 7) & ~7;
        out.writeBytes(ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putInt(-1).putInt(padded).array());
        out.writeBytes(metadata);
        out.writeBytes(new byte[padded - metadata.length]);
        out.writeBytes(body);
        return 8 + padded;
    }

    /**
     * The end of a file: the end-of-stream marker, which Arrow's file format requires after the last message (readers
     * that walk the messages, as DuckDB's {@code nanoarrow} does, fail without it), the footer, its length and the
     * magic.
     *
     * @param footer the footer's FlatBuffer
     * @return the bytes
     */
    public static byte[] tail(final byte[] footer) {
        return ByteBuffer.allocate(footer.length + 18).order(ByteOrder.LITTLE_ENDIAN).put(end()).put(footer)
                .putInt(footer.length).put(MAGIC).array();
    }
}

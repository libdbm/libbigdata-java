package com.libdbm.bigdata.format.avro.internal;

import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.util.Varint;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * A cursor over Avro binary data. Every read that runs past the end, an unterminated or
 * over-long varint, a negative length and invalid UTF-8 throw a CORRUPT {@link Malformed}.
 */
public final class Cursor {

    private final byte[] bytes;
    private final ByteBuffer view;
    private int position;

    /**
     * A cursor at the start of {@code bytes}.
     *
     * @param bytes the encoded data, not copied
     */
    public Cursor(final byte[] bytes) {
        this.bytes = bytes;
        this.view = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
    }

    /**
     * {@code data} decoded as UTF-8, as {@link #readString} decodes a string: also how the OCF header's metadata
     * values are read.
     *
     * @param data the encoded text
     * @return the text
     */
    public static String text(final byte[] data) {
        try {
            return StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(data)).toString();
        } catch (final CharacterCodingException error) {
            throw Malformed.corrupt("Invalid UTF-8 in an Avro string");
        }
    }

    /**
     * Whether every byte has been read.
     *
     * @return true at the end
     */
    public boolean atEnd() {
        return position >= bytes.length;
    }

    /**
     * The offset of the next byte to read.
     *
     * @return the position
     */
    public int position() {
        return position;
    }

    /**
     * A zigzag-encoded varint: Avro's {@code int} and {@code long}.
     *
     * @return the value
     */
    public long readLong() {
        final var read = Malformed.unwrap(Varint.read(bytes, position, 10, "Avro"));
        position = read.next();
        return Varint.unzigzag(read.value());
    }

    /**
     * A boolean: one byte, any value but zero true.
     *
     * @return the value
     */
    public boolean readBoolean() {
        need(1);
        return bytes[position++] != 0;
    }

    /**
     * A little-endian IEEE 754 single.
     *
     * @return the value
     */
    public float readFloat() {
        need(4);
        final var value = view.getFloat(position);
        position += 4;
        return value;
    }

    /**
     * A little-endian IEEE 754 double.
     *
     * @return the value
     */
    public double readDouble() {
        need(8);
        final var value = view.getDouble(position);
        position += 8;
        return value;
    }

    /**
     * Length-prefixed bytes.
     *
     * @return a copy of the bytes
     */
    public byte[] readBytes() {
        return readFixed(readLong());
    }

    /**
     * {@code size} bytes with no prefix: Avro's {@code fixed}.
     *
     * @param size the number of bytes
     * @return a copy of the bytes
     */
    public byte[] readFixed(final long size) {
        need(size);
        final var start = position;
        position += (int) size;
        return Arrays.copyOfRange(bytes, start, position);
    }

    /**
     * Read past {@code size} bytes with no prefix, copying none.
     *
     * @param size the number of bytes
     */
    public void skip(final long size) {
        need(size);
        position += (int) size;
    }

    /**
     * Read past length-prefixed bytes or a string, copying and decoding none.
     */
    public void skipBytes() {
        skip(readLong());
    }

    /**
     * A length-prefixed UTF-8 string.
     *
     * @return the text
     */
    public String readString() {
        return text(readBytes());
    }

    // A truncated or negative read fails as CORRUPT rather than as an index exception.
    private void need(final long count) {
        if (count < 0 || count > bytes.length - position) {
            throw Malformed.corrupt("Truncated Avro data");
        }
    }
}

package com.libdbm.bigdata.format.avro.internal;

import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.util.Varint;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;

/**
 * A growable buffer of Avro binary data, the mirror of {@link Cursor}.
 */
public final class Sink {

    private final ByteArrayOutputStream out = new ByteArrayOutputStream();

    /**
     * An empty sink.
     */
    public Sink() {
    }

    /**
     * Append {@code value} as a zigzag varint: Avro's {@code int} and {@code long}.
     *
     * @param value the value
     */
    public void writeLong(final long value) {
        Varint.write(out, Varint.zigzag(value));
    }

    /**
     * Append {@code value} as one byte, 1 or 0.
     *
     * @param value the value
     */
    public void writeBoolean(final boolean value) {
        out.write(value ? 1 : 0);
    }

    /**
     * Append {@code value} as a little-endian IEEE 754 single.
     *
     * @param value the value
     */
    public void writeFloat(final float value) {
        final var bits = Float.floatToRawIntBits(value);
        for (var shift = 0; shift < 32; shift += 8) {
            out.write(bits >>> shift);
        }
    }

    /**
     * Append {@code value} as a little-endian IEEE 754 double.
     *
     * @param value the value
     */
    public void writeDouble(final double value) {
        final var bits = Double.doubleToRawLongBits(value);
        for (var shift = 0; shift < 64; shift += 8) {
            out.write((int) (bits >>> shift));
        }
    }

    /**
     * Append {@code value} prefixed by its length.
     *
     * @param value the bytes
     */
    public void writeBytes(final byte[] value) {
        writeLong(value.length);
        out.writeBytes(value);
    }

    /**
     * Append {@code value} with no prefix: Avro's {@code fixed}.
     *
     * @param value the bytes
     */
    public void writeFixed(final byte[] value) {
        out.writeBytes(value);
    }

    /**
     * Append {@code value} as length-prefixed UTF-8. An unpaired surrogate throws an INVALID {@link Malformed}
     * (Java's encoder would write {@code ?}), so no text is silently changed.
     *
     * @param value the text
     */
    public void writeString(final String value) {
        for (var index = 0; index < value.length(); index++) {
            final var unit = value.charAt(index);
            if (Character.isHighSurrogate(unit) && index + 1 < value.length()
                    && Character.isLowSurrogate(value.charAt(index + 1))) {
                index++;
            } else if (Character.isSurrogate(unit)) {
                throw Malformed.invalid("Avro string is not valid UTF-16: an unpaired surrogate at index " + index);
            }
        }
        writeBytes(value.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * The number of bytes appended so far.
     *
     * @return the count
     */
    public int size() {
        return out.size();
    }

    /**
     * The bytes appended so far.
     *
     * @return a copy of the bytes
     */
    public byte[] bytes() {
        return out.toByteArray();
    }
}

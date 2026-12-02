package org.libdbm.bigdata.format.parquet.internal.thrift;

import org.libdbm.bigdata.core.internal.Malformed;

/**
 * A page's encoding.
 */
public enum Encoding {
    /**
     * Values as they are.
     */
    PLAIN(0),
    /**
     * The legacy dictionary encoding.
     */
    PLAIN_DICTIONARY(2),
    /**
     * The RLE and bit-packed hybrid.
     */
    RLE(3),
    /**
     * The deprecated bit-packed levels.
     */
    BIT_PACKED(4),
    /**
     * Delta-encoded integers.
     */
    DELTA_BINARY_PACKED(5),
    /**
     * Delta-encoded lengths, then the bytes.
     */
    DELTA_LENGTH_BYTE_ARRAY(6),
    /**
     * Shared prefixes and suffixes.
     */
    DELTA_BYTE_ARRAY(7),
    /**
     * Dictionary indices.
     */
    RLE_DICTIONARY(8),
    /**
     * The bytes of each value split into streams.
     */
    BYTE_STREAM_SPLIT(9);

    private final int value;

    Encoding(final int value) {
        this.value = value;
    }

    /**
     * The Encoding of {@code raw}; another value is corrupt, its message naming {@code label}.
     *
     * @param raw   the value on the wire
     * @param label what is invalid, such as {@code "Encoding value"}
     * @return the Encoding
     */
    public static Encoding of(final int raw, final String label) {
        for (final var encoding : values()) {
            if (encoding.value == raw) {
                return encoding;
            }
        }
        throw Malformed.corrupt("Invalid " + label + ": " + raw);
    }

    /**
     * The value written on the wire.
     *
     * @return the value
     */
    public int value() {
        return value;
    }
}

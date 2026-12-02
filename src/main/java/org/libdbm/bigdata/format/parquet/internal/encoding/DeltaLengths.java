package org.libdbm.bigdata.format.parquet.internal.encoding;

import org.libdbm.bigdata.core.internal.Malformed;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * The DELTA_LENGTH_BYTE_ARRAY encoding of byte arrays. A page is a
 * DELTA_BINARY_PACKED stream of the lengths, followed by the values end to end. A negative length, a value past the
 * page, or a length stream shorter than the count, is {@link Malformed} ({@code CORRUPT}).
 */
public final class DeltaLengths {

    private DeltaLengths() {
    }

    /**
     * Decode {@code count} values from the {@code length} bytes of {@code data} at {@code offset}.
     *
     * @param data   the buffer
     * @param offset the first byte of the page's values
     * @param length the number of bytes of values
     * @param count  the number of values
     * @return the values, none for an empty page or a count of 0
     */
    public static List<byte[]> decode(final byte[] data, final int offset, final int length, final int count) {
        final var values = new ArrayList<byte[]>();
        if (length == 0 || count == 0) {
            return values;
        }
        // The stream is labelled DELTA_BYTE_ARRAY in messages.
        final var reader = new ByteReader(data, offset, length, "DELTA_BYTE_ARRAY stream");
        final var sizes = Delta.decode(reader, count, 64);
        if (sizes.length < count) {
            throw Malformed.corrupt("Delta length byte array: length stream shorter than " + count + " values");
        }
        for (var i = 0; i < count; i++) {
            final var size = sizes[i];
            if (size < 0) {
                throw Malformed.corrupt("Invalid negative length: " + size);
            }
            if (size > reader.end() - reader.position()) {
                throw Malformed.corrupt("Delta length byte array: value of " + size + " bytes runs past the page");
            }
            final var start = reader.take((int) size);
            values.add(Arrays.copyOfRange(data, start, start + (int) size));
        }
        return values;
    }
}

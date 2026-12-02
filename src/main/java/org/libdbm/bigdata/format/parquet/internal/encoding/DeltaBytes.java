package org.libdbm.bigdata.format.parquet.internal.encoding;

import org.libdbm.bigdata.core.internal.Malformed;

import java.util.ArrayList;
import java.util.List;

/**
 * The DELTA_BYTE_ARRAY encoding of byte arrays with common prefixes. A page is
 * two DELTA_BINARY_PACKED streams, the prefix lengths and then the suffix lengths, followed by the suffixes end to
 * end; each value is the first {@code prefix} bytes of the value before it, then its suffix.
 *
 * <p>Prefix reuse lets a small page claim far more output than it holds, so the total decoded size is bounded. A
 * negative length, a prefix longer than the value before it, a suffix past the page, a length stream shorter than the
 * count, or output past the bound, is {@link Malformed} ({@code CORRUPT}), checked before allocating.
 */
public final class DeltaBytes {

    private DeltaBytes() {
    }

    /**
     * Decode {@code count} values from the {@code length} bytes of {@code data} at {@code offset}, at most
     * {@code limit} bytes of them in all.
     *
     * @param data   the buffer
     * @param offset the first byte of the page's values
     * @param length the number of bytes of values
     * @param count  the number of values
     * @param limit  the most bytes the values may hold in all (the default page cap is 256 MiB)
     * @return the values, none for an empty page or a count of 0
     */
    public static List<byte[]> decode(final byte[] data, final int offset, final int length, final int count,
                                      final long limit) {
        final var values = new ArrayList<byte[]>();
        if (length == 0 || count == 0) {
            return values;
        }
        final var reader = new ByteReader(data, offset, length, "DELTA_BYTE_ARRAY stream");
        final var prefixes = Delta.decode(reader, count, 64);
        final var suffixes = Delta.decode(reader, count, 64);
        if (prefixes.length < count || suffixes.length < count) {
            throw Malformed.corrupt("Delta byte array: length stream shorter than " + count + " values");
        }
        var previous = new byte[0];
        var total = 0L;
        for (var i = 0; i < count; i++) {
            final var prefix = prefixes[i];
            final var suffix = suffixes[i];
            // Every length is checked before allocating; a prefix longer than the previous value is a structural
            // violation, not something to zero-fill.
            if (prefix < 0 || suffix < 0) {
                throw Malformed.corrupt("Delta byte array: negative length (prefix " + prefix + ", suffix " + suffix
                        + ")");
            }
            if (previous.length < prefix) {
                throw Malformed.corrupt("Delta prefix length " + prefix + " exceeds previous value length "
                        + previous.length);
            }
            if (suffix > reader.end() - reader.position()) {
                throw Malformed.corrupt("Delta byte array: suffix of " + suffix + " bytes runs past the page");
            }
            total += prefix + suffix;
            if (total > limit) {
                throw Malformed.corrupt("Delta byte array: decoded size exceeds the " + limit + "-byte limit");
            }
            // Within int: the prefix is at most the previous value and the suffix at most the bytes left.
            final var value = new byte[(int) (prefix + suffix)];
            System.arraycopy(previous, 0, value, 0, (int) prefix);
            System.arraycopy(data, reader.take((int) suffix), value, (int) prefix, (int) suffix);
            values.add(value);
            previous = value;
        }
        return values;
    }
}

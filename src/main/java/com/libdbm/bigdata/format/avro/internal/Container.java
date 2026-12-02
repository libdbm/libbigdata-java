package com.libdbm.bigdata.format.avro.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.util.Varint;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

/**
 * An Avro object container file read record by record through an {@link Input}.
 * The header is read in a window that starts at 64 KiB and grows fourfold to 4 MiB until it parses; each block is
 * charged against the compressed-input cap before it is read, through a buffered cursor, so the varints of the block
 * framing do not each cost a storage read. One decoder reads the whole file, its value budget renewed for each
 * block, so a block holds at most the budget's items at once. Failures
 * throw a {@link Malformed}; the caller closes the input.
 */
public final class Container {

    /**
     * The first window the header is read in.
     */
    private static final int WINDOW = 64 << 10;

    /**
     * The most a header may take.
     */
    private static final int HEADER = 4 << 20;

    private final long length;
    private final Header header;
    private final long least;
    private final Decoder decoder;
    private final Blocks blocks;
    private final Buffered file;
    private Cursor block;
    private long remaining;

    /**
     * The file in {@code input}, its header read, under the decompressed and compressed caps.
     *
     * @param input      the open file
     * @param bytes      the most decompressed block bytes, or null for no cap
     * @param compressed the most compressed block bytes, or null for no cap
     */
    public Container(final Input input, final Long bytes, final Long compressed) {
        this.length = input.length();
        final var start = start(input, length);
        this.header = start.header();
        this.file = new Buffered(input, start.position());
        this.decoder = new Decoder(header.definition());
        this.least = header.definition().least();
        this.blocks = new Blocks(bytes, compressed);
    }

    // The header is not length-prefixed, so a window that cannot hold it grows and retries.
    private static Start start(final Input input, final long length) {
        final var cap = (int) Math.min(length, HEADER);
        var window = Math.min(cap, WINDOW);
        while (true) {
            final var cursor = new Cursor(Malformed.unwrap(input.read(0, window)));
            try {
                return new Start(Header.read(cursor), cursor.position());
            } catch (final Malformed error) {
                if (error.details().kind() != Kind.CORRUPT || window >= cap) {
                    throw error;
                }
                window = (int) Math.min((long) window * 4, cap);
            }
        }
    }

    // The caller checked the root is a record or a map, so the decoder gives a map with string keys.
    @SuppressWarnings("unchecked")
    private static Map<String, Object> record(final Object value) {
        return (Map<String, Object>) value;
    }

    /**
     * The file's header. The constructor does not check its root: a record read checks it with
     * {@link Header#check}, a table read with {@link Tables#of}.
     *
     * @return the header
     */
    public Header header() {
        return header;
    }

    /**
     * The next record, or null at the end of the file.
     *
     * @return the record, an unmodifiable map in the schema's field order
     */
    public Map<String, Object> next() {
        if (!more()) {
            return null;
        }
        remaining--;
        return record(decoder.decode(block));
    }

    /**
     * The next record decoded into {@code places}, as {@link Decoder#into} decodes it: no map is built. The caller
     * checked the root is a record.
     *
     * @param places a list or null for each field of the root record, in its order
     * @return whether there was a record, false at the end of the file
     */
    public boolean next(final List<List<Object>> places) {
        if (!more()) {
            return false;
        }
        remaining--;
        decoder.into(block, places);
        return true;
    }

    // Whether a record is left, loading blocks until one holds one or the file ends.
    private boolean more() {
        while (block == null || remaining == 0) {
            if (block != null) {
                // Leftover bytes mean the declared count under-reads, which would lose records silently.
                if (!block.atEnd()) {
                    throw Malformed.corrupt("Avro OCF block not fully consumed: declared record count too small");
                }
                block = null;
            }
            if (file.position >= length) {
                return false;
            }
            load();
        }
        return true;
    }

    // The next block: its count and size, its data charged against the caps and decompressed, and its sync marker.
    private void load() {
        final var count = file.readLong();
        final var size = file.readLong();
        Blocks.count(count);
        blocks.reserve(size, length);
        if (size > Limits.ARRAY) {
            throw new Malformed(new ErrorDetails(Kind.LIMIT, "Avro block of " + size
                    + " bytes is over the largest block a read holds"));
        }
        final var raw = file.read((int) size);
        if (raw.length != size) {
            throw Malformed.corrupt("Truncated Avro block");
        }
        final var data = blocks.inflate(header.codec(), raw);
        if (!Arrays.equals(file.read(16), header.sync())) {
            throw Malformed.corrupt("Avro block sync mismatch (corrupt or spliced OCF)");
        }
        Blocks.holds(count, data.length, least);
        block = new Cursor(data);
        remaining = count;
        decoder.renew();
    }

    /**
     * A header read, and the offset of the first block after it.
     */
    private record Start(Header header, long position) {
    }

    /**
     * A sequential read position over an {@link Input}, buffered in 64 KiB windows.
     */
    private static final class Buffered {

        private final Input input;
        private long position;
        private byte[] buffer = new byte[0];
        private long start;

        Buffered(final Input input, final long position) {
            this.input = input;
            this.position = position;
        }

        /**
         * Up to {@code count} bytes from the position; fewer at the end of the input.
         */
        byte[] read(final int count) {
            final var end = Math.min(position + count, input.length());
            if (position < start || end > start + buffer.length) {
                if (end - position >= WINDOW) {
                    final var bytes = Malformed.unwrap(input.read(position, (int) (end - position)));
                    position += bytes.length;
                    return bytes;
                }
                buffer = Malformed.unwrap(input.read(position, WINDOW));
                start = position;
            }
            final var bytes = Arrays.copyOfRange(buffer, (int) (position - start), (int) (end - start));
            position = end;
            return bytes;
        }

        /**
         * One zigzag varint, a byte at a time.
         */
        long readLong() {
            var result = 0L;
            var shift = 0;
            for (var index = 0; index < 10; index++) {
                final var bytes = read(1);
                if (bytes.length == 0) {
                    throw Malformed.corrupt("Truncated Avro varint");
                }
                result |= (long) (bytes[0] & 0x7F) << shift;
                if ((bytes[0] & 0x80) == 0) {
                    return Varint.unzigzag(result);
                }
                shift += 7;
            }
            throw Malformed.corrupt("Avro varint exceeds 64 bits");
        }
    }
}

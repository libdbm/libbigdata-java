package com.libdbm.bigdata.format.parquet.internal.reader;

import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Checksums;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.internal.Codecs;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompactReader;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompressionCodec;
import com.libdbm.bigdata.format.parquet.internal.thrift.PageHeader;
import com.libdbm.bigdata.format.parquet.internal.thrift.PageType;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.util.Varint;

import java.util.Arrays;
import java.util.Map;

/**
 * The pages of one column chunk, read in order. Each page's header is parsed from a
 * growing window, its compressed bytes are bounded by the page cap before they are read, its CRC32 is verified when
 * asked, and it is decompressed under the size its header declares. Reads go to the {@link Input} by absolute offset,
 * so one input serves several readers at once; a reader itself is used by one thread.
 *
 * <p>The chunk is read whole, in one read, the first time a page is needed, when it is no larger than the page cap
 * and an {@code int}, and the reader's {@link Budget} takes its bytes. Its headers are then
 * parsed in place and its pages cut from it, and its bytes are given back when the last page is read or the reader is
 * closed ({@link #close}). A chunk in a file's held {@link Tail} is served from the tail, with no read and nothing
 * taken from the budget. Any other chunk, and one read short (a truncated file, whose short page is then reported
 * where it falls), costs a header window read and a body read a page, as before.
 *
 * <p>Every failure is {@link Malformed}: CORRUPT for a header, size, checksum or bound that is wrong, and the codec's
 * own kind (CORRUPT or LIMIT) for a payload it cannot decode.
 */
public final class Pages {

    /**
     * The largest ratio of declared to compressed size tolerated above {@link #FLOOR}: with the page cap it bounds
     * what a tiny page may claim to expand to. Small pages, which legitimately reach very high ratios, are exempt.
     */
    private static final long RATIO = 1000;

    /**
     * The declared size above which {@link #RATIO} applies, 64 MiB.
     */
    private static final long FLOOR = 64L << 20;

    /**
     * How far {@link #header} widens its window before the header is deemed corrupt, 8 MiB.
     */
    private static final int HEADER = 8 << 20;

    /**
     * The window {@link #header} starts with.
     */
    private static final int WINDOW = 1024;

    private final Input input;
    private final long offset;
    private final long size;
    private final CompressionCodec codec;
    private final boolean verify;
    private final long cap;
    private final Budget budget;
    // The data pages to pass over: each one's stored bytes, its header's included, by its file offset.
    private final Map<Long, Integer> skipped;
    private long position;

    /**
     * Whether the first page has been asked for, and the chunk read whole if it is to be.
     */
    private boolean loaded;

    /**
     * The bytes holding the chunk, read whole or the tail's, or null when its pages are read one at a time.
     */
    private byte[] chunk;

    /**
     * Where in {@link #chunk} the chunk starts.
     */
    private int base;

    /**
     * Whether {@link #chunk}'s bytes were taken from {@link #budget}.
     */
    private boolean taken;

    /**
     * Whether the chunk's use of its merged block has ended.
     */
    private boolean released;

    /**
     * The pages of the chunk of {@code size} bytes at {@code offset}.
     *
     * @param input  the file
     * @param offset where the chunk starts
     * @param size   the chunk's compressed size
     * @param codec  the chunk's codec
     * @param verify whether a page's CRC32, when present, is checked
     * @param cap    the most bytes a page may hold, compressed and decompressed
     */
    public Pages(final Input input, final long offset, final long size, final CompressionCodec codec,
            final boolean verify, final long cap) {
        this(input, offset, size, codec, verify, cap, new Budget(cap));
    }

    /**
     * The pages of the chunk of {@code size} bytes at {@code offset}, its whole-chunk buffer taken from
     * {@code budget}.
     *
     * @param input  the file
     * @param offset where the chunk starts
     * @param size   the chunk's compressed size
     * @param codec  the chunk's codec
     * @param verify whether a page's CRC32, when present, is checked
     * @param cap    the most bytes a page may hold, compressed and decompressed, and a chunk read whole
     * @param budget the bytes the whole-chunk buffers of the read may hold at once
     */
    Pages(final Input input, final long offset, final long size, final CompressionCodec codec, final boolean verify,
            final long cap, final Budget budget) {
        this(input, offset, size, codec, verify, cap, budget, Map.of());
    }

    /**
     * The pages of the chunk, but for the data pages at {@code skipped}, passed over unread and undecoded: those a
     * page index proves hold no row a read keeps.
     *
     * @param input   the file
     * @param offset  where the chunk starts
     * @param size    the chunk's compressed size
     * @param codec   the chunk's codec
     * @param verify  whether page checksums are verified
     * @param cap     the most bytes a page may hold
     * @param budget  the bytes whole-chunk buffers may hold at once
     * @param skipped the data pages to pass over: each one's stored bytes, its header's included, as its offset index
     *                states them, by its file offset
     */
    public Pages(final Input input, final long offset, final long size, final CompressionCodec codec,
            final boolean verify, final long cap, final Budget budget, final Map<Long, Integer> skipped) {
        this.skipped = skipped;
        this.input = input;
        this.offset = offset;
        this.size = size;
        this.codec = codec;
        this.verify = verify;
        this.cap = cap;
        this.budget = budget;
    }

    /**
     * The codec's output. The codec is capped at the page's declared size, so its LIMIT is output past that size,
     * which is CORRUPT as any other length is.
     */
    private static byte[] decoded(final Result<byte[], ErrorDetails> result) {
        if (result instanceof Err<byte[], ErrorDetails>(var error) && error.kind() == Kind.LIMIT) {
            throw Malformed.corrupt(error.message());
        }
        return Malformed.unwrap(result);
    }

    /**
     * Output past the declared size is corruption or a bomb, and output short of it truncation: both CORRUPT.
     */
    private static void sized(final long length, final int declared) {
        if (length > declared) {
            throw Malformed.corrupt("Decompressed page " + length + " bytes exceeds declared " + declared);
        }
        if (length < declared) {
            throw Malformed.corrupt("Decompressed page " + length + " bytes, fewer than declared " + declared);
        }
    }

    /**
     * Reads the chunk whole the first time a page is needed, when it fits. A read that fails
     * fails here, its bytes given back; a short one is given back and the chunk read page by page.
     */
    private void load() {
        if (loaded) {
            return;
        }
        loaded = true;
        if (input instanceof Blocks blocks) {
            final var slice = blocks.slice(offset, size);
            if (slice != null) {
                chunk = slice.bytes();
                base = slice.base();
                return;
            }
        }
        if (input instanceof Tail tail && tail.holds(offset, size)) {
            chunk = tail.bytes();
            base = tail.index(offset);
            return;
        }
        if (size > cap || size > Columns.LONGEST || !budget.take(size)) {
            return;
        }
        final var read = input.read(offset, (int) size);
        if (read instanceof Ok<byte[], ErrorDetails>(var bytes) && bytes.length == size) {
            chunk = bytes;
            taken = true;
            return;
        }
        budget.give(size);
        Malformed.unwrap(read);
    }

    /**
     * Drops the chunk's buffer and gives its bytes back to the budget, once, and ends its use of its merged block.
     */
    public void close() {
        chunk = null;
        if (taken) {
            taken = false;
            budget.give(size);
        }
        if (!released && input instanceof Blocks blocks) {
            released = true;
            blocks.release(offset);
        }
    }

    /**
     * The next page.
     *
     * @return the page, or null at the end of the chunk
     */
    public Page next() {
        while (true) {
            if (position >= size) {
                close();
                return null;
            }
            final var start = offset + position;
            final var result = header();
            if (result == null) {
                close();
                return null;
            }
            final var header = result.header();
            final var consumed = result.consumed();
            position += consumed;
            // Bounded before it is skipped or read: a negative size or one past the chunk never moves the position.
            bound(header);
            final var stored = skipped.get(start);
            if (stored == null || header.type() == PageType.DICTIONARY_PAGE) {
                return read(header, start, consumed);
            }
            // A page the index proves holds no kept row: passed over, unread, if it is the page the index places.
            if (stored != consumed + (long) header.compressed()) {
                throw Malformed.corrupt("Parquet page at offset " + start + " is " + (consumed
                        + (long) header.compressed()) + " bytes, not the " + stored + " its offset index states");
            }
            position += header.compressed();
            Counters.skip();
        }
    }

    /**
     * The page {@code header} heads, its {@code consumed} header bytes read at {@code start}, read and checked.
     */
    private Page read(final PageHeader header, final long start, final int consumed) {
        // A chunk can be gigabytes, so its bound does not stop one huge page being read whole: bound the compressed
        // page before reading it. The decompressed size is bounded in decompress. A skipped page is never read.
        if (header.compressed() > cap) {
            throw Malformed.corrupt("Compressed Parquet page is " + header.compressed() + " bytes, over the " + cap
                    + "-byte ceiling");
        }
        final var compressed = chunk != null
                ? Arrays.copyOfRange(chunk, base + (int) position, base + (int) position + header.compressed())
                : Malformed.unwrap(input.read(start + consumed, header.compressed()));
        // A short read means the file is shorter than its metadata claims: decoding it would fabricate data.
        if (compressed.length != header.compressed()) {
            throw Malformed.corrupt("Truncated Parquet page at offset " + start + ": expected "
                    + header.compressed() + " bytes, got " + compressed.length);
        }
        position += header.compressed();
        // CRC32 over the compressed bytes; the Thrift i32 is signed, so both sides are read as unsigned.
        if (verify && header.crc() != null
                && Checksums.crc32(compressed) != Integer.toUnsignedLong(header.crc())) {
            throw Malformed.corrupt("Parquet page CRC mismatch at offset " + (offset + position));
        }
        return new Page(header, decompress(header, compressed));
    }

    /**
     * Fails unless the page {@code header} describes, at the reader's position, lies in the chunk.
     */
    private void bound(final PageHeader header) {
        if (position + header.compressed() > size) {
            throw Malformed.corrupt("Page data exceeds column chunk bounds: position=" + position + ", pageSize="
                    + header.compressed() + ", chunkSize=" + size);
        }
        if (header.compressed() < 0) {
            throw Malformed.corrupt("Compressed Parquet page is " + header.compressed() + " bytes, a negative size");
        }
    }

    /**
     * Decompress a page's {@code payload}. A V2 page keeps its levels uncompressed ahead
     * of its values, so only the values pass through the codec. The declared size is checked before decoding, the
     * codec is capped at it, and output of any other length is CORRUPT.
     *
     * @param header  the page's header
     * @param payload the page's bytes as stored
     * @return the decompressed bytes
     */
    public byte[] decompress(final PageHeader header, final byte[] payload) {
        final var declared = header.uncompressed();
        guard(declared, payload.length);
        final var v2 = header.type() == PageType.DATA_PAGE_V2 ? header.v2() : null;
        if (v2 == null) {
            // An uncompressed page of its declared size is its own bytes: the no-op codec would only copy them.
            if (codec == CompressionCodec.UNCOMPRESSED && payload.length == declared) {
                return payload;
            }
            claimed(declared, payload, 0);
            // Capped at this page's declared size, so a ZSTD or LZ4_RAW bomb stops before it allocates.
            final var out = decoded(Codecs.decompress(codec, declared, payload));
            sized(out.length, declared);
            return out;
        }
        if (v2.repetitionLength() < 0 || v2.definitionLength() < 0) {
            throw Malformed.corrupt("Corrupt V2 page: negative level length");
        }
        final var levels = (long) v2.repetitionLength() + v2.definitionLength();
        if (levels > declared) {
            throw Malformed.corrupt("Corrupt V2 page: " + levels + " bytes of levels in a " + declared
                    + "-byte page");
        }
        if (Boolean.FALSE.equals(v2.compressed()) || levels >= payload.length) {
            sized(payload.length, declared);
            return payload;
        }
        final var start = (int) levels;
        final var budget = declared - start;
        claimed(budget, payload, start);
        final var values = decoded(
                Codecs.decompress(codec, budget, Arrays.copyOfRange(payload, start, payload.length)));
        sized((long) start + values.length, declared);
        final var data = Arrays.copyOf(payload, start + values.length);
        System.arraycopy(values, 0, data, start, values.length);
        return data;
    }

    /**
     * The header at the reader's position and the bytes it took. Headers carry
     * no length, so a growing window is parsed until the header parses, up to 8 MiB or the rest of the chunk; past
     * that the header is CORRUPT.
     *
     * @return the header, or null at the end of the chunk
     */
    public Header header() {
        final var available = size - position;
        if (available <= 0) {
            return null;
        }
        load();
        final var start = offset + position;
        final var limit = (int) Math.min(available, HEADER);
        var window = Math.min(limit, WINDOW);
        while (true) {
            // A window of the chunk read whole is parsed in place.
            final var bytes = chunk != null ? chunk : Malformed.unwrap(input.read(start, window));
            if (bytes.length == 0) {
                return null;
            }
            try {
                final var reader = chunk != null ? new CompactReader(chunk, base + (int) position, window)
                        : new CompactReader(bytes);
                final var header = PageHeader.read(reader);
                return new Header(header, reader.consumed());
            } catch (final Malformed error) {
                // Running out of bytes mid-parse means the window is too small: widen it while it can grow.
                if (window < limit) {
                    window = (int) Math.min(window * 4L, limit);
                    continue;
                }
                throw Malformed.corrupt("Parquet page header at offset " + start + " is corrupt or truncated (read "
                        + window + " of " + available + " bytes remaining, header cap " + HEADER + ")");
            }
        }
    }

    /**
     * Rejects an implausible declared size before anything is allocated for it.
     */
    private void guard(final int declared, final int compressed) {
        if (declared < 0 || declared > cap
                || compressed > 0 && declared > FLOOR && declared > compressed * RATIO) {
            throw Malformed.corrupt("Implausible uncompressed page size " + declared + " for " + compressed
                    + " compressed bytes");
        }
    }

    /**
     * Rejects a payload whose codec declares more output than the page: Snappy's leading varint and GZIP's trailing
     * size are cheap to read, and the codec would allocate to them before checking. The other codecs rely on the cap.
     */
    private void claimed(final long declared, final byte[] payload, final int from) {
        Long claimed = null;
        if (codec == CompressionCodec.SNAPPY) {
            final var length = Varint.read(payload, from, payload.length, 5, "Snappy length");
            if (length instanceof Ok<Varint.Read, ErrorDetails>(var read)) {
                claimed = read.value();
            }
        } else if (codec == CompressionCodec.GZIP && payload.length - from >= 4) {
            // ISIZE: the decoded size mod 2^32, little-endian.
            final var at = payload.length - 4;
            claimed = (payload[at] & 0xFFL) | (payload[at + 1] & 0xFFL) << 8 | (payload[at + 2] & 0xFFL) << 16
                    | (payload[at + 3] & 0xFFL) << 24;
        }
        if (claimed != null && claimed > declared) {
            throw Malformed.corrupt("Codec self-declared output " + claimed + " exceeds the declared page size "
                    + declared + " (decompression bomb)");
        }
    }

    /**
     * A page header and the bytes it took.
     *
     * @param header   the header
     * @param consumed its length in bytes
     */
    public record Header(PageHeader header, int consumed) {
    }

    /**
     * A page: its header and its decompressed bytes.
     *
     * @param header the header
     * @param data   the bytes, decompressed; a V2 page's levels are kept ahead of its values
     */
    public record Page(PageHeader header, byte[] data) {
    }
}

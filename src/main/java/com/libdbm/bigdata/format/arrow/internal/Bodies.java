package com.libdbm.bigdata.format.arrow.internal;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.arrow.internal.Messages.Batch;
import com.libdbm.bigdata.format.arrow.internal.Messages.Block;
import com.libdbm.bigdata.format.arrow.internal.Messages.Node;
import com.libdbm.bigdata.format.arrow.internal.Messages.Slice;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.compress.Codec;
import com.libdbm.compress.lz4.LZ4Codec;
import com.libdbm.compress.lz4.LZ4Options;
import com.libdbm.compress.zstd.ZSTDCodec;
import com.libdbm.compress.zstd.ZSTDOptions;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Decodes the record batches of an Arrow IPC file. A dictionary batch is decoded as a record batch of one column, its
 * field's values, which go into the dictionaries the later batches' indices read. Every part of the untrusted metadata
 * (the framing, each buffer, the values the nodes declare, the node and buffer counts the schema needs) is checked
 * before anything is decoded or allocated.
 */
public final class Bodies {

    // The longest block a byte array holds, as avro's reader has it.
    private static final long LONGEST = Limits.ARRAY;

    // The most one compressed buffer may declare: 2 GiB.
    private static final long CEILING = 1L << 31;

    private Bodies() {
    }

    /**
     * The columns of the record batch at {@code block} of the file {@code input} reads. The
     * block is bounded by {@code cap} and checked against the file before it is read, so an oversized
     * batch fails before it is allocated; {@code cap} is also the budget of a compressed body, decompressed.
     *
     * @param input        the file
     * @param block        the footer's block
     * @param fields       the schema's fields
     * @param keep         the names of the fields to decode, or null for every field
     * @param cap          the most bytes the block may hold and its body may decompress to, or null for no cap
     * @param dictionaries the values of each dictionary by its id, which a dictionary batch updates
     * @return the decoded columns, in file order, or null for a dictionary batch
     * @throws Malformed LIMIT for a block over {@code cap} or over what a byte array holds; CORRUPT
     *                   for a block outside the file, and as {@link #batch}; the storage's failure for a read that fails
     */
    public static List<Column> read(final Input input, final Block block, final List<Declared> fields,
            final Set<String> keep, final Long cap, final Map<Long, Column> dictionaries) {
        final var length = block.metadata() + block.body();
        if (cap != null && length > cap) {
            throw new Malformed(new ErrorDetails(Kind.LIMIT, "Arrow record batch is " + length + " bytes, exceeds "
                    + "maxBytes=" + cap + "; pass ScanOptions.builder().maxBytes(null), or an ArrowScan's "
                    + "block(null), to allow it"));
        }
        range(block.offset(), length, input.length(), "footer block");
        if (length > LONGEST) {
            throw new Malformed(new ErrorDetails(Kind.LIMIT, "Arrow record batch of " + length
                    + " bytes is over the largest block a read holds"));
        }
        return batch(Malformed.unwrap(input.read(block.offset(), (int) length)), 0, block.body(), fields, keep, cap,
                dictionaries);
    }

    /**
     * The columns of the record batch whose framed message starts at {@code offset} of {@code bytes}.
     * {@code bytes} may be the whole file or the block alone, with {@code offset} 0. The fields
     * not in {@code keep} are skipped by their node and buffer counts and never decoded. A compressed body is
     * decompressed first, under {@code budget}, as {@link #decompress}. A dictionary batch's values, decoded whatever
     * {@code keep} holds, are added to the earlier values of its id in {@code dictionaries} when it is a delta, and
     * replace them otherwise.
     *
     * @param bytes        the bytes holding the block
     * @param offset       where the block's continuation marker is
     * @param body         the length of the block's body, from the footer
     * @param fields       the schema's fields
     * @param keep         the names of the fields to decode, or null for every field
     * @param budget       the most bytes the body may decompress to, or null for no budget
     * @param dictionaries the values of each dictionary by its id, which a dictionary batch updates
     * @return the decoded columns, in file order, or null for a dictionary batch
     * @throws Malformed CORRUPT for bad framing or metadata, a message other than a RecordBatch or a
     *                   DictionaryBatch, a dictionary batch whose id no field is encoded with, a buffer outside the body, more
     *                   values than the body can hold, too few nodes or buffers for the schema, or a bad buffer; CORRUPT and
     *                   LIMIT as {@link Decoder#tree} and {@link #decompress}
     */
    public static List<Column> batch(final byte[] bytes, final int offset, final long body,
            final List<Declared> fields, final Set<String> keep, final Long budget,
            final Map<Long, Column> dictionaries) {
        range(offset, 8, bytes.length, "batch header");
        final var view = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        if (view.getInt(offset) != -1) {
            throw Malformed.corrupt("Invalid record batch (missing continuation marker)");
        }
        final var size = view.getInt(offset + 4);
        final var start = offset + 8;
        range(start, size, bytes.length, "batch metadata");
        final var flat = new Flat(bytes, start, size);
        final var message = Messages.message(flat);
        // A dictionary batch holds the values of one dictionary: a record batch of one column, of the encoded
        // field's values' type.
        final var dictionary = message.type() == Messages.DICTIONARY ? Messages.dictionary(flat, message.header())
                : null;
        if (message.type() != Messages.RECORD && dictionary == null) {
            throw Malformed.corrupt("Expected a RecordBatch message in a record batch block");
        }
        final var decoding = dictionary == null ? fields : List.of(value(fields, dictionary.id()));
        final var kept = dictionary == null ? keep : null;
        final var batch = Messages.batch(flat, dictionary == null ? message.header() : dictionary.data());
        final var base = start + size;
        range(base, body, bytes.length, "batch body");
        validate(batch, body);
        // The buffers are rebased onto the bytes decoded: a raw body where it lies, with no copy, or the body
        // decompressed.
        final Body decoded = batch.codec() < 0
                ? new Body(bytes, batch.slices().stream().map(slice -> new Slice(base + slice.offset(),
                        slice.length())).toList())
                : decompress(bytes, base, body, batch.slices(), batch.codec(), budget);
        rows(batch.nodes(), batch.codec() < 0 ? body : decoded.bytes().length);
        // The schema decides how many nodes and buffers the decode walks; a batch declaring fewer would index past
        // its vectors.
        final var need = new Position();
        for (final var field : decoding) {
            Decoder.skip(field, need);
        }
        if (need.node() > batch.nodes().size() || need.buffer() > batch.slices().size()) {
            throw Malformed.corrupt("Arrow record batch has " + batch.nodes().size() + " nodes and "
                    + batch.slices().size() + " buffers; the schema needs " + need.node() + " and " + need.buffer());
        }
        final var position = new Position();
        final var out = new ArrayList<Column>();
        for (final var field : decoding) {
            if (kept == null || kept.contains(field.field().name())) {
                out.add(Decoder.tree(field, batch.nodes(), decoded.slices(), decoded.bytes(), position,
                        dictionaries));
            } else {
                Decoder.skip(field, position);
            }
        }
        if (dictionary != null) {
            // A delta adds to the dictionary's earlier values; another replaces them.
            final var values = out.getFirst();
            final var earlier = dictionaries.get(dictionary.id());
            dictionaries.put(dictionary.id(), dictionary.delta() && earlier != null
                    ? Malformed.unwrap(Column.concat(List.of(earlier, values))) : values);
            return null;
        }
        return out;
    }

    // The field of fields, at any depth, encoded with the dictionary id, as its values' field.
    private static Declared value(final List<Declared> fields, final long id) {
        final var found = encoded(fields, id);
        if (found == null) {
            throw Malformed.corrupt("Arrow dictionary batch " + id + " names no field");
        }
        return found;
    }

    private static Declared encoded(final List<Declared> fields, final long id) {
        for (final var field : fields) {
            if (field.encoding() != null && field.encoding().id() == id) {
                return new Declared(field.field().withNullable(true), field.code(), field.width(), field.unit(),
                        field.signed(), field.children());
            }
            final var found = encoded(field.children(), id);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    /**
     * The compressed body at {@code base} of {@code bytes} decompressed buffer by buffer. An
     * empty buffer has no prefix; any other starts with its uncompressed length, {@code -1}
     * for a payload stored raw. Each buffer is decoded under the smaller of its length and what is left of
     * {@code budget}, so a bomb stops before it allocates, and the body is rebuilt with each buffer at an 8-byte
     * boundary.
     *
     * @param bytes  the bytes holding the body
     * @param base   where the body starts
     * @param body   the body's length
     * @param slices the buffers, relative to the body and within it
     * @param code   the {@code BodyCompression} code: 0 for LZ4_FRAME, 1 for ZSTD
     * @param budget the most bytes the buffers may decompress to together, or null for no budget
     * @return the decompressed body and its buffers
     * @throws Malformed CORRUPT for a buffer shorter than its prefix, a prefix below -1 or past 2 GiB, a payload the
     *                   codec cannot decode or that decodes past its prefix or the budget (the codec's message), output
     *                   short of its prefix, or buffers that together pass the budget; LIMIT for a
     *                   body past what a byte array holds
     */
    public static Body decompress(final byte[] bytes, final int base, final long body, final List<Slice> slices,
            final int code, final Long budget) {
        final var view = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        // Each buffer decompressed, then the body assembled in one array of its known size, rather than a growing
        // stream copied as it grows and once more at its end.
        final var pieces = new ArrayList<byte[]>(slices.size());
        final var rebased = new ArrayList<Slice>(slices.size());
        var size = 0;
        for (final var slice : slices) {
            final var offset = size;
            var decompressed = new byte[0];
            if (slice.length() > 0) {
                range(slice.offset(), 8, body, "compression prefix");
                if (slice.length() < 8) {
                    throw Malformed.corrupt("Arrow compressed buffer of " + slice.length()
                            + " bytes is shorter than its 8-byte length prefix");
                }
                final var at = (int) (base + slice.offset());
                final var prefix = view.getLong(at);
                if (prefix < -1 || prefix > CEILING) {
                    throw Malformed.corrupt("Implausible Arrow buffer length: " + prefix);
                }
                final var payload = Arrays.copyOfRange(bytes, at + 8, (int) (at + slice.length()));
                if (prefix == -1) {
                    decompressed = payload;
                } else {
                    // The tightest of the declared length and the budget left, which padding can take below 0.
                    final var remaining = budget == null ? null : Math.max(0, budget - offset);
                    final long cap = remaining == null || remaining >= prefix ? prefix : remaining;
                    if (cap > LONGEST - offset) {
                        throw longest();
                    }
                    final Codec codec = code == 1 ? new ZSTDCodec(ZSTDOptions.defaults().withLimit(cap))
                            : new LZ4Codec(LZ4Options.defaults().withLimit(cap));
                    decompressed = switch (Malformed.result(codec.decompress(payload))) {
                        case Ok<byte[], ErrorDetails>(var value) -> value;
                        // Past the cap is CORRUPT.
                        case Err<byte[], ErrorDetails>(var error) -> throw Malformed.corrupt(error.message());
                    };
                }
                if (prefix >= 0 && decompressed.length != prefix) {
                    throw Malformed.corrupt("Arrow buffer decompressed to " + decompressed.length + ", declared "
                            + prefix);
                }
            }
            // The per-buffer bound does not bound the sum: buffers stored raw count against the budget too.
            if (budget != null && (long) offset + decompressed.length > budget) {
                throw Malformed.corrupt("Arrow batch decompresses to more than " + budget + " bytes (compression "
                        + "bomb); pass ScanOptions.builder().maxBytes(null), or an ArrowScan's block(null), to "
                        + "allow it");
            }
            if (decompressed.length > LONGEST - offset - 8) {
                throw longest();
            }
            pieces.add(decompressed);
            rebased.add(new Slice(offset, decompressed.length));
            size = offset + decompressed.length;
            size += -size & 7;
        }
        final var out = new byte[size];
        for (var i = 0; i < pieces.size(); i++) {
            final var piece = pieces.get(i);
            System.arraycopy(piece, 0, out, (int) rebased.get(i).offset(), piece.length);
        }
        return new Body(out, rebased);
    }

    // A decompressed body past what a byte array holds, LIMIT as for Avro.
    private static Malformed longest() {
        return new Malformed(new ErrorDetails(Kind.LIMIT, "Arrow record batch decompresses past " + LONGEST
                + " bytes, the largest body a read holds"));
    }

    /**
     * Rejects a range that a corrupt block would drive out of bounds.
     *
     * @param start  where the range starts
     * @param length the range's length
     * @param limit  the length of what holds it
     * @param what   what the range is, for the failure
     * @throws Malformed CORRUPT for a negative start or length, or a range past {@code limit}
     */
    public static void range(final long start, final long length, final long limit, final String what) {
        if (start < 0 || length < 0 || length > limit - start) {
            throw Malformed.corrupt("Corrupt Arrow " + what + ": bytes [" + start + ", " + (start + length)
                    + ") exceed the " + limit + "-byte buffer");
        }
    }

    // Each buffer within the body: the compression code and the nodes are checked as the batch parses.
    private static void validate(final Batch batch, final long body) {
        for (final var slice : batch.slices()) {
            if (slice.offset() < 0 || slice.length() < 0 || slice.length() > body - slice.offset()) {
                throw Malformed.corrupt("Arrow buffer out of body bounds (offset=" + slice.offset() + ", length="
                        + slice.length() + ", body=" + body + ")");
            }
        }
    }

    // A Null node, or one without a validity buffer, is backed by no bytes, so the values across
    // the nodes may not pass the row cap or one value per bit of the body, whichever is larger.
    private static void rows(final List<Node> nodes, final long body) {
        final var limit = Math.max(Limits.ROWS, body * 8);
        var total = 0L;
        for (final var node : nodes) {
            if (node.length() > limit - total) {
                throw Malformed.corrupt("Arrow record batch declares more than " + limit
                        + " values across its field nodes for a " + body + "-byte body");
            }
            total += node.length();
        }
    }

    /**
     * A body to decode and its buffers within it.
     *
     * @param bytes  the bytes holding the body
     * @param slices the buffers, each at its place in {@code bytes}
     */
    public record Body(byte[] bytes, List<Slice> slices) {

        /**
         * Copies the buffers.
         *
         * @param bytes  the bytes holding the body
         * @param slices the buffers, copied
         */
        public Body {
            slices = List.copyOf(slices);
        }
    }
}

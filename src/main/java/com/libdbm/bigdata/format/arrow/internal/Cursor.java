package com.libdbm.bigdata.format.arrow.internal;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.storage.Input;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.*;

/**
 * Walks the messages of an Arrow IPC stream: each message behind its continuation marker and metadata length, the
 * Schema first, then record and dictionary batches, read one at a time, to the end-of-stream marker or the end of the
 * bytes (fewer than 8 bytes left over are ignored). A dictionary batch updates the dictionaries the later record
 * batches read. A message's metadata is bounded by {@link Limits#FOOTER}, and a batch is checked against the stream and
 * the block cap before it is read.
 */
public final class Cursor {

    // The longest block a byte array holds, as avro's reader has it.
    private static final long LONGEST = Limits.ARRAY;
    private final Source source;
    private final long length;
    private final List<Declared> fields;
    private final Map<Long, Column> dictionaries = new HashMap<>();
    private long position;
    private boolean ended;

    private Cursor(final Source source, final long length) {
        this.source = source;
        this.length = length;
        final var first = frame();
        if (first == null) {
            throw Malformed.corrupt("Arrow IPC stream has no Schema message");
        }
        if (first.message().type() != Messages.SCHEMA) {
            throw Malformed.corrupt("An Arrow IPC stream must begin with a Schema message");
        }
        this.fields = Messages.schema(new Flat(first.metadata()), first.message().header());
        skip(first);
    }

    /**
     * The stream {@code input} reads, its Schema message read.
     *
     * @param input the stream
     * @return the cursor, at the first message after the Schema
     * @throws Malformed CORRUPT for a stream with no Schema message or that does not begin with one, a message
     *                   without its continuation marker, a metadata length below 0 or past the cap, or bad metadata; UNSUPPORTED
     *                   as {@link Messages#schema(Flat, long)}; the storage's failure for a read that fails
     */
    public static Cursor open(final Input input) {
        return new Cursor((offset, count) -> Malformed.unwrap(input.read(offset, count)), input.length());
    }

    /**
     * The stream held in {@code bytes}, its Schema message read.
     *
     * @param bytes the stream
     * @return the cursor, at the first message after the Schema
     * @throws Malformed as {@link #open}
     */
    public static Cursor of(final byte[] bytes) {
        return new Cursor((offset, count) -> Arrays.copyOfRange(bytes, (int) offset, (int) offset + count),
                bytes.length);
    }

    /**
     * The fields of the stream's schema.
     *
     * @return the fields, in order
     */
    public List<Declared> fields() {
        return fields;
    }

    /**
     * The columns of the next record batch, or null at the end of the stream, each dictionary batch before it read
     * into the dictionaries. A batch is bounded by {@code cap} before it is read, and its body, decompressed, by the
     * same {@code cap}.
     *
     * @param keep the names of the fields to decode, or null for every field
     * @param cap  the most bytes the batch and its decompressed body may hold, or null for no cap
     * @return the decoded columns, in schema order, or null at the end
     * @throws Malformed CORRUPT as {@link #open}, and for a negative body length, a message other than a
     *                   RecordBatch or a DictionaryBatch, a batch past the end of the stream, and as {@link Bodies#batch}; LIMIT
     *                   for a batch over {@code cap} or over what a byte array holds
     */
    public List<Column> next(final Set<String> keep, final Long cap) {
        for (; ; ) {
            final var framed = frame();
            if (framed == null) {
                return null;
            }
            Messages.record(framed.message(), framed.position());
            final var body = framed.message().body();
            final var block = 8L + framed.size() + body;
            if (cap != null && block > cap) {
                throw new Malformed(new ErrorDetails(Kind.LIMIT, "Arrow record batch is " + block + " bytes, exceeds "
                        + "maxBytes=" + cap + "; pass maxBytes: null to allow it"));
            }
            Bodies.range(framed.position(), block, length, "stream record batch");
            if (block > LONGEST) {
                throw new Malformed(new ErrorDetails(Kind.LIMIT, "Arrow record batch of " + block
                        + " bytes is over the largest block a read holds"));
            }
            final var columns = Bodies.batch(source.read(framed.position(), (int) block), 0, body, fields, keep, cap,
                    dictionaries);
            position = framed.position() + block;
            // A dictionary batch gives no columns.
            if (columns != null) {
                return columns;
            }
        }
    }

    // The message at the position, or null at the end marker or with fewer than 8 bytes left.
    private Framed frame() {
        if (ended || position > length - 8) {
            ended = true;
            return null;
        }
        final var head = ByteBuffer.wrap(source.read(position, 8)).order(ByteOrder.LITTLE_ENDIAN);
        if (head.getInt(0) != -1) {
            throw Malformed.corrupt("Arrow IPC stream message at byte " + position + " has no continuation marker");
        }
        final var size = head.getInt(4);
        if (size == 0) {
            ended = true;
            return null;
        }
        if (size < 0 || size > Limits.FOOTER) {
            throw Malformed.corrupt("Invalid Arrow message length: " + size);
        }
        Bodies.range(position + 8, size, length, "stream message");
        final var metadata = source.read(position + 8, size);
        final var message = Messages.message(new Flat(metadata));
        if (message.body() < 0) {
            throw Malformed.corrupt("Invalid Arrow body length: " + message.body());
        }
        return new Framed(position, size, message, metadata);
    }

    // Moves past a message that is not decoded: the Schema's body, if it declares one, is skipped. A body past the
    // end of the stream ends it.
    private void skip(final Framed framed) {
        final var body = framed.message().body();
        position = body > length ? length : framed.position() + 8 + framed.size() + body;
    }

    /**
     * Reads {@code count} bytes at {@code offset} of the stream.
     */
    private interface Source {
        byte[] read(long offset, int count);
    }

    /**
     * A message's place, its metadata's length and its parse.
     */
    private record Framed(long position, int size, Messages.Message message, byte[] metadata) {
    }
}

package org.libdbm.bigdata.format.parquet.internal.reader;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Result;
import org.libdbm.bigdata.core.internal.Malformed;
import org.libdbm.bigdata.storage.Input;

import java.util.Arrays;
import java.util.stream.Stream;

/**
 * A file whose last {@link #SIZE} bytes, or all of it when it is smaller, are read once and held. A read wholly inside
 * them is served from memory, so the magic, the footer's length and, in most files, the footer cost no read of their
 * own, and a small file's pages none either; any other read goes to the file. Reads are safe from several threads at
 * once, as the file's are. A footer parsed once keeps the tail it was read from ({@link Reader.Parsed}), and a later
 * read of the same file takes it over its own open file ({@link #on}), so its chunks inside the tail cost no read
 * either.
 */
public final class Tail implements Input {

    /**
     * The bytes held, 64 KiB.
     */
    static final int SIZE = 64 << 10;

    private final Input input;
    private final long length;
    private final long from;
    private final byte[] bytes;

    private Tail(final Input input, final long from, final byte[] bytes) {
        this.input = input;
        this.length = input.length();
        this.from = from;
        this.bytes = bytes;
    }

    /**
     * {@code input} with its last {@link #SIZE} bytes read, in one read. Throws {@link Malformed} when the read fails.
     *
     * @param input the open file, which the tail closes
     * @return the tail
     */
    static Tail of(final Input input) {
        final var count = (int) Math.min(SIZE, input.length());
        final var from = input.length() - count;
        return new Tail(input, from, Malformed.unwrap(input.read(from, count)));
    }

    /**
     * The bytes held over {@code input}, a later opening of the same file (a Parquet file is not changed once
     * published), which the result closes.
     */
    Tail on(final Input input) {
        return new Tail(input, from, bytes);
    }

    /**
     * Whether the {@code size} bytes at {@code offset} are all held.
     */
    boolean holds(final long offset, final long size) {
        return offset >= from && size >= 0 && offset + size <= from + bytes.length;
    }

    /**
     * The bytes held, which the caller does not change.
     */
    byte[] bytes() {
        return bytes;
    }

    /**
     * Where in {@link #bytes} the file's byte at {@code offset}, one {@link #holds} holds, is.
     */
    int index(final long offset) {
        return (int) (offset - from);
    }

    @Override
    public long length() {
        return length;
    }

    @Override
    public Result<byte[], ErrorDetails> read(final long offset, final int count) {
        if (offset >= from && offset <= length && count >= 0) {
            final var end = Math.min(offset + count, length);
            if (end <= from + bytes.length) {
                return Result.ok(Arrays.copyOfRange(bytes, (int) (offset - from), (int) (end - from)));
            }
        }
        return input.read(offset, count);
    }

    @Override
    public Stream<Result<byte[], ErrorDetails>> stream(final long offset) {
        return input.stream(offset);
    }

    @Override
    public void close() {
        input.close();
    }
}

package com.libdbm.bigdata.storage;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;

import java.util.stream.Stream;

/**
 * A read handle on one object. Reads are safe to make from several threads at once.
 */
public interface Input extends AutoCloseable {

    /**
     * The object's size.
     *
     * @return the size in bytes
     */
    long length();

    /**
     * Up to {@code count} bytes at {@code offset}: fewer at the end of the object, none at {@link #length}.
     *
     * @param offset where to start, from 0 to {@link #length}
     * @param count  the most bytes to read, at least 0
     * @return the bytes, or an Err of kind INVALID for a negative {@code offset} or {@code count}, or an
     * {@code offset} past {@link #length}
     */
    Result<byte[], ErrorDetails> read(long offset, int count);

    /**
     * The bytes from {@code offset} to the end, in chunks. Lazy: chunks are read as the stream is consumed.
     *
     * @param offset where to start
     * @return the chunks; a failure ends the stream with an Err
     */
    Stream<Result<byte[], ErrorDetails>> stream(long offset);

    /**
     * The whole object, in chunks, as {@link #stream(long)} from 0.
     *
     * @return the chunks; a failure ends the stream with an Err
     */
    default Stream<Result<byte[], ErrorDetails>> stream() {
        return stream(0);
    }

    /**
     * Releases the handle.
     */
    @Override
    void close();
}

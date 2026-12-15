package com.libdbm.bigdata.storage;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;

/**
 * A write staged by {@link Storage#prepare}, before it is staged in full. {@link #stage} makes the content durable
 * beside the target and gives the {@link Prepared} write to commit or abort; nothing is visible at the target until
 * that commits. {@link #close} abandons a write that was never staged, as {@link #abort} does.
 */
public interface Pending extends AutoCloseable {

    /**
     * Appends {@code bytes} to the write.
     *
     * @param bytes the bytes to append
     * @return Ok, or the failure, which a later {@link #stage} reports again
     */
    Result<Void, ErrorDetails> write(byte[] bytes);

    /**
     * How much has been written.
     *
     * @return the number of bytes written so far
     */
    long position();

    /**
     * Stages the content, durable on Ok.
     *
     * @return the write to commit or abort, or the failure
     */
    Result<Prepared, ErrorDetails> stage();

    /**
     * Discards the write, staging nothing. Does nothing after {@link #stage}, or when repeated.
     */
    void abort();

    /**
     * Aborts a write that has been neither staged nor aborted; otherwise does nothing.
     */
    @Override
    void close();
}

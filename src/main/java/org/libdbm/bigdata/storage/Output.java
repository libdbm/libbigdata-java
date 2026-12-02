package org.libdbm.bigdata.storage;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Result;

/**
 * A streaming write to one object; see {@link Storage#create}. Nothing is visible until {@link #commit} returns Ok,
 * and only {@link #commit} publishes. {@link #close} abandons a write that was never committed, as {@link #abort}
 * does, so an exception thrown inside try-with-resources publishes nothing:
 *
 * <pre>{@code
 * try (var output = storage.create(location).value()) {
 *     output.write(header);
 *     return output.commit();   // close() then does nothing; without the commit it would abort
 * }
 * }</pre>
 */
public interface Output extends AutoCloseable {

    /**
     * Appends {@code bytes} to the write.
     *
     * @param bytes the bytes to append
     * @return Ok, or an Err for a write after {@link #commit} or {@link #abort} (kind INVALID) or a failure, which
     * marks the output failed so that a later {@link #commit} reports it and publishes nothing
     */
    Result<Void, ErrorDetails> write(byte[] bytes);

    /**
     * How much has been written.
     *
     * @return the number of bytes written so far
     */
    long position();

    /**
     * Publishes the object. A failure is kept, so a repeated call reports it again rather than reporting an
     * unpublished write as done; after an Ok, a repeated call is Ok. After {@link #abort} nothing is published and
     * it is INVALID {@code Close after abort: <location>}.
     *
     * @return Ok when the object is visible and durable, or the failure: of kind INDETERMINATE when the storage cannot
     * tell whether the object was published (a lost reply it could not check), so the caller inspects it
     */
    Result<Void, ErrorDetails> commit();

    /**
     * Abandons an uncommitted write, leaving the location unchanged. Does nothing after a commit, or when repeated.
     */
    void abort();

    /**
     * Aborts an output that has been neither committed nor aborted; otherwise does nothing.
     */
    @Override
    void close();
}

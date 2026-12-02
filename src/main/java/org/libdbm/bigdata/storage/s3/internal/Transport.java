package org.libdbm.bigdata.storage.s3.internal;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.Result;

import java.time.Duration;

/**
 * Sends one request and reads its response, up to the request's limit: the boundary between {@code S3Storage} and
 * the network, which tests fill with an in-process store. Safe to call from several threads.
 */
public interface Transport {

    /**
     * The failure for a reply of {@code status} to {@code request} whose body holds more than its bound.
     *
     * @param request the request
     * @param status  the reply's status
     * @return an Err of kind LIMIT naming the bound
     */
    static Result<Reply, ErrorDetails> over(final Request request, final int status) {
        return Result.fail(Kind.LIMIT, "the reply's body holds more than the " + request.bound(status)
                + " bytes the request may receive");
    }

    /**
     * Sends {@code request}.
     *
     * @param request the request
     * @param timeout how long the whole exchange may take, the response body included
     * @return the response, whatever its status; or an Err of kind TIMEOUT when the deadline passed, of kind LIMIT
     * ({@link #over}) when its body holds more than {@link Request#bound} bytes, the exchange ended there, or
     * of kind IO, whose message is the reason, when no response came
     */
    Result<Reply, ErrorDetails> send(Request request, Duration timeout);

    /**
     * Releases what the transport holds, its connections; the default holds nothing. Idempotent.
     */
    default void close() {
    }
}

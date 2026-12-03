package com.libdbm.bigdata.core.internal;

import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;

import java.util.function.Supplier;

/**
 * A failure found deep inside the library: bad input in a format's decoder or writer, including a limit passed or a
 * feature not supported, or any failure inside the SQL engine and the DataFrame's internals. The code throws it
 * rather than return a {@code Result} at every level; {@link #capture} or {@link #caught} at each entry point turns it
 * into an {@link Err}, so it never reaches a caller of the public API. One class for the whole library, so a failure
 * thrown by one part's code inside another's is captured by the other's entry point too.
 */
public final class Malformed extends RuntimeException {

    private static final long serialVersionUID = 1L;

    private final transient ErrorDetails details;

    /**
     * The failure {@code details} describe.
     *
     * @param details the kind and message of the failure
     */
    public Malformed(final ErrorDetails details) {
        super(details.message(), null, false, false);
        this.details = details;
    }

    /**
     * A {@link Kind#CORRUPT} failure.
     *
     * @param message why the input is corrupt
     * @return the failure, to throw
     */
    public static Malformed corrupt(final String message) {
        return new Malformed(new ErrorDetails(Kind.CORRUPT, message));
    }

    /**
     * A {@link Kind#INVALID} failure: a value a writer cannot write.
     *
     * @param message why the value cannot be written
     * @return the failure, to throw
     */
    public static Malformed invalid(final String message) {
        return new Malformed(new ErrorDetails(Kind.INVALID, message));
    }

    /**
     * A {@link Kind#UNSUPPORTED} failure: a form the format reads but this library does not.
     *
     * @param message what is not supported
     * @return the failure, to throw
     */
    public static Malformed unsupported(final String message) {
        return new Malformed(new ErrorDetails(Kind.UNSUPPORTED, message));
    }

    /**
     * The value of {@code result}, or, for an {@link Err}, its details thrown as a {@link Malformed}: how a decoder
     * uses a library call that returns a {@code Result}.
     *
     * @param <T>    the value type
     * @param result the result
     * @return the value
     */
    public static <T> T unwrap(final Result<T, ErrorDetails> result) {
        return switch (result) {
            case Ok<T, ErrorDetails>(var value) -> value;
            case Err<T, ErrorDetails>(var error) -> throw new Malformed(error);
        };
    }

    /**
     * The value of a {@code libcompress} codec's {@code result}, or its failure thrown as a {@link Malformed}: how a
     * format uses a codec.
     *
     * @param <T>    the value type
     * @param result what the codec returned
     * @return the value
     */
    public static <T> T unwrap(final com.libdbm.compress.Result<T, com.libdbm.compress.ErrorDetails> result) {
        return unwrap(result(result));
    }

    /**
     * A {@code libcompress} codec's {@code result} as this library's: its failure under {@link #details}.
     *
     * @param <T>    the value type
     * @param result what the codec returned
     * @return the same value, or the same failure
     */
    public static <T> Result<T, ErrorDetails> result(
            final com.libdbm.compress.Result<T, com.libdbm.compress.ErrorDetails> result) {
        return switch (result) {
            case com.libdbm.compress.Ok<T, com.libdbm.compress.ErrorDetails>(var value) -> Result.ok(value);
            case com.libdbm.compress.Err<T, com.libdbm.compress.ErrorDetails>(var error) -> Result.err(details(error));
        };
    }

    /**
     * A {@code libcompress} failure as this library's, its message as the codec wrote it: {@code FORMAT} is
     * {@link Kind#CORRUPT}, and {@code LIMIT} and {@code UNSUPPORTED} keep their names.
     * The codecs' types share their simple names with this library's, so they are written in full here, and only here.
     *
     * @param error the codec's failure
     * @return the failure's details
     */
    public static ErrorDetails details(final com.libdbm.compress.ErrorDetails error) {
        final var kind = switch (error.kind()) {
            case FORMAT -> Kind.CORRUPT;
            case LIMIT -> Kind.LIMIT;
            case UNSUPPORTED -> Kind.UNSUPPORTED;
        };
        return new ErrorDetails(kind, error.message());
    }

    /**
     * The value {@code body} returns, or the {@link Err} of the {@link Malformed} it throws: the boundary between a
     * format's decoders and its public entry points.
     *
     * @param <T>  the value type
     * @param body the decoding to run
     * @return Ok with the value, or the failure as an Err
     */
    public static <T> Result<T, ErrorDetails> capture(final Supplier<T> body) {
        try {
            return Result.ok(body.get());
        } catch (final Malformed error) {
            return Result.err(error.details());
        }
    }

    /**
     * The result {@code body} returns, or the {@link Err} of the {@link Malformed} it throws: for a caller that tests a
     * failure rather than passing it on, whether the code it calls returns its failures or throws them.
     *
     * @param <T>  the value type
     * @param body the call
     * @return what {@code body} returns, or the failure it threw as an Err
     */
    public static <T> Result<T, ErrorDetails> caught(final Supplier<Result<T, ErrorDetails>> body) {
        try {
            return body.get();
        } catch (final Malformed error) {
            return Result.err(error.details());
        }
    }

    /**
     * The kind and message of the failure.
     *
     * @return the details
     */
    public ErrorDetails details() {
        return details;
    }
}

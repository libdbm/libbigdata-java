package org.libdbm.bigdata.core;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.AccessDeniedException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.NoSuchFileException;
import java.util.Objects;
import java.util.concurrent.TimeoutException;

/**
 * Why an operation failed: its {@code kind}, a human-readable {@code message}, and the underlying {@code cause}
 * (often the exception that was converted), if any. Two details are equal when their kind and message are, whatever
 * their causes.
 *
 * @param kind    what kind of failure
 * @param message why it failed
 * @param cause   the underlying cause, or null
 */
public record ErrorDetails(Kind kind, String message, Object cause) {

    /**
     * Details of {@code kind} described by {@code message}, with no cause.
     *
     * @param kind    the category of failure
     * @param message a human-readable reason for the failure
     */
    public ErrorDetails(final Kind kind, final String message) {
        this(kind, message, null);
    }

    /**
     * The details for a JDK exception caught at the boundary where it arises: I/O exceptions map by type, a timeout
     * to {@link Kind#TIMEOUT}, and anything else to {@code fallback}.
     *
     * @param error    the caught exception; an {@link UncheckedIOException} is unwrapped to its I/O cause
     * @param fallback the kind for an exception that maps to no specific kind
     * @return details whose message is the exception's message (or its class name when it has none) and whose cause
     * is the exception
     */
    public static ErrorDetails of(final Throwable error, final Kind fallback) {
        final var cause = error instanceof UncheckedIOException unchecked ? unchecked.getCause() : error;
        return switch (cause) {
            case NoSuchFileException missing -> new ErrorDetails(Kind.MISSING, describe(missing), cause);
            case FileNotFoundException missing -> new ErrorDetails(Kind.MISSING, describe(missing), cause);
            case AccessDeniedException denied -> new ErrorDetails(Kind.IO, describe(denied), cause);
            case FileAlreadyExistsException exists -> new ErrorDetails(Kind.IO, describe(exists), cause);
            case IOException io -> new ErrorDetails(Kind.IO, describe(io), cause);
            case TimeoutException timeout -> new ErrorDetails(Kind.TIMEOUT, describe(timeout), cause);
            case UnsupportedOperationException unsupported ->
                    new ErrorDetails(Kind.UNSUPPORTED, describe(unsupported), cause);
            default -> new ErrorDetails(fallback, describe(cause), cause);
        };
    }

    private static String describe(final Throwable error) {
        final var message = error.getMessage();
        return message == null ? error.getClass().getSimpleName() : message;
    }

    /**
     * Whether {@code other} is details of the same kind and message; the cause is left out.
     *
     * @param other the object to compare against
     * @return whether the two are equal
     */
    @Override
    public boolean equals(final Object other) {
        return other instanceof ErrorDetails details && kind == details.kind && Objects.equals(message,
                details.message);
    }

    @Override
    public int hashCode() {
        return Objects.hash(kind, message);
    }

    @Override
    public String toString() {
        return kind + ": " + message;
    }
}

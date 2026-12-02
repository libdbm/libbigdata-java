package org.libdbm.bigdata.sql;

import org.libdbm.bigdata.core.*;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unwrap a library {@link Result} in a test, failing it on the other case.
 */
public final class Results {

    private Results() {
    }

    /**
     * The value of an {@link Ok}; an {@link Err} fails the test with its details.
     *
     * @param <T>    the value type
     * @param result the result
     * @return the value
     */
    public static <T> T ok(final Result<T, ErrorDetails> result) {
        return switch (result) {
            case Ok<T, ErrorDetails>(var value) -> value;
            case Err<T, ErrorDetails>(var error) -> fail("expected Ok, got " + error);
        };
    }

    /**
     * The details of an {@link Err}; an {@link Ok} fails the test.
     *
     * @param result the result
     * @return the details
     */
    public static ErrorDetails err(final Result<?, ErrorDetails> result) {
        return switch (result) {
            case Ok<?, ErrorDetails>(var value) -> fail("expected Err, got Ok(" + value + ")");
            case Err<?, ErrorDetails>(var error) -> error;
        };
    }

    /**
     * Assert {@code result} is an {@link Err} of {@code kind}, with any message.
     *
     * @param result the result
     * @param kind   the expected kind
     * @return the details
     */
    public static ErrorDetails failsWith(final Result<?, ErrorDetails> result, final Kind kind) {
        final var error = err(result);
        assertEquals(kind, error.kind(), () -> "kind of " + error);
        return error;
    }

    /**
     * Assert {@code result} is an {@link Err} of {@code kind} whose message contains {@code message}.
     *
     * @param result  the result
     * @param kind    the expected kind
     * @param message a substring of the expected message
     * @return the details
     */
    public static ErrorDetails failsWith(final Result<?, ErrorDetails> result, final Kind kind,
                                         final String message) {
        final var error = failsWith(result, kind);
        assertTrue(error.message().contains(message), () -> "message of " + error + " lacks: " + message);
        return error;
    }
}

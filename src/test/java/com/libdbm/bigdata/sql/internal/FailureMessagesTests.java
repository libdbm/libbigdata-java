package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.util.Parallel;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.List;
import java.util.function.Supplier;

import static com.libdbm.bigdata.sql.Results.err;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * An exception the library does not raise for a caller (a {@link ClassCastException}, an
 * {@link ArithmeticException}) is reported under a fixed message naming the operation, the exception kept as the
 * cause; the library's own messages keep their text. The boundary is {@link Runner#report}, which every statement and
 * DataFrame execution runs under.
 */
class FailureMessagesTests {

    private static ErrorDetails failure(final Supplier<Result<Object, ErrorDetails>> body) {
        return err(Runner.report(body));
    }

    private static Result<Object, ErrorDetails> cast(final Object value) {
        return Result.ok((Integer) value);
    }

    @Test
    void testATypeErrorIsAnInternalErrorWithTheErrorAsCause() {
        final var error = failure(() -> cast("x"));
        assertEquals(Kind.INVALID, error.kind());
        assertTrue(error.message().startsWith("internal error in "), error.message());
        assertFalse(error.message().contains("cannot be cast"), error.message());
        assertInstanceOf(ClassCastException.class, error.cause());
    }

    @Test
    void testAnUnknownExceptionIsAnInternalErrorToo() {
        final var error = failure(() -> {
            throw new ArithmeticException("raw text");
        });
        assertTrue(error.message().startsWith("internal error in "), error.message());
        assertInstanceOf(ArithmeticException.class, error.cause());
    }

    @Test
    void testTheBoundaryThatCaughtItIsNotTheOperation() {
        // Raised with no frame of the library but the boundary's.
        final var raised = new ClassCastException("x");
        raised.setStackTrace(new StackTraceElement[0]);
        assertEquals("internal error in libbigdata", failure(() -> {
            throw raised;
        }).message());
    }

    @Test
    void testTheLibrarysOwnMessagesKeepTheirText() {
        assertEquals("bad width", failure(() -> {
            throw new IllegalArgumentException("bad width");
        }).message());
        assertEquals("closed", failure(() -> {
            throw new IllegalStateException("closed");
        }).message());
    }

    // The operation is the first library frame, and an unsupported feature keeps its kind and text.

    @Test
    void testTheOperationIsTheFirstFrameOfTheLibrary() {
        assertEquals("internal error in FailureMessagesTests.cast", failure(() -> cast("x")).message());
    }

    /**
     * A failure internal code throws as a {@link Malformed} is an answer, reported under its own kind and text.
     */
    @Test
    void testAThrownFailureKeepsItsKindAndText() {
        final var limit = new ErrorDetails(Kind.LIMIT, "too many");
        final var error = failure(() -> {
            throw new Malformed(limit);
        });
        assertEquals(limit, error);
        assertNull(error.cause());
    }

    @Test
    void testAThrownFailureOnAWorkerKeepsItsKindAndText() {
        final var limit = new ErrorDetails(Kind.LIMIT, "too many");
        assertEquals(limit, err(Runner.deep("test", () -> {
            throw new Malformed(limit);
        })));
    }

    @Test
    void testAThrownFailureInAParallelTaskKeepsItsKindAndText() {
        final var limit = new ErrorDetails(Kind.LIMIT, "too many");
        assertEquals(limit, failure(() -> Parallel.<Integer, Object>map(List.of(1, 2, 3), item -> {
            throw new Malformed(limit);
        }, 2, null).map(Object.class::cast)));
    }

    @Test
    void testAnUnsupportedOperationKeepsItsKindAndText() {
        final var error = failure(() -> {
            throw new UnsupportedOperationException("not here");
        });
        assertEquals(Kind.UNSUPPORTED, error.kind());
        assertEquals("not here", error.message());
    }

    /**
     * A missing file is Kind.MISSING with a plain message: a storage maps the JDK's NoSuchFileException itself, under
     * the boundary.
     */
    @Test
    void testAMissingFileIsKindMissingWithAPlainMessage() {
        final var missing = Location.file(Path.of(System.getProperty("java.io.tmpdir"), "no-such-file.csv")
                .toString());
        final var error = failure(() -> new LocalStorage().open(missing).map(Object.class::cast));
        assertEquals(Kind.MISSING, error.kind());
        assertFalse(error.message().contains("NoSuchFileException"), error.message());
        assertTrue(error.message().contains("no-such-file.csv"), error.message());
    }
}

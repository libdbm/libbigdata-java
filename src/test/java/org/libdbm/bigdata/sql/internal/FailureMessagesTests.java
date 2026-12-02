package org.libdbm.bigdata.sql.internal;

import org.junit.jupiter.api.Test;
import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.Result;
import org.libdbm.bigdata.storage.LocalStorage;
import org.libdbm.bigdata.storage.Location;

import java.nio.file.Path;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.*;
import static org.libdbm.bigdata.sql.Results.err;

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

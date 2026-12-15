package com.libdbm.bigdata.core;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link Result}.
 */
class ResultTests {

    // A switch over the sealed Result needs no default: a missing case is a compile error, so this compiling is half
    // the check.
    private static String describe(final Result<Integer, ErrorDetails> result) {
        return switch (result) {
            case Ok<Integer, ErrorDetails>(var value) -> "ok " + value;
            case Err<Integer, ErrorDetails>(var error) -> "err " + error.kind() + ": " + error.message();
        };
    }

    @Test
    void testOkAndErrCompareByValue() {
        assertEquals(new Ok<Integer, String>(1), new Ok<Integer, String>(1));
        assertEquals(new Ok<Integer, String>(1).hashCode(), new Ok<Integer, String>(1).hashCode());
        assertNotEquals(new Ok<Integer, String>(1), new Ok<Integer, String>(2));
        assertEquals(new Err<Integer, String>("a"), new Err<Integer, String>("a"));
        assertNotEquals(new Ok<Integer, Integer>(1), new Err<Integer, Integer>(1));
    }

    @Test
    void testMapTransformsAnOkAndPassesAnErrThrough() {
        final Result<Integer, String> ok = Result.ok(2);
        final Result<Integer, String> err = Result.err("bad");
        assertEquals(Result.ok("2!"), ok.map(value -> value + "!"));
        assertEquals(Result.err("bad"), err.map(value -> value + "!"));
    }

    @Test
    void testOkCarriesAValueAndErrCarriesErrorDetails() {
        assertEquals("ok 3", describe(Result.ok(3)));
        assertEquals("err conflict: version 4 already claimed",
                describe(Result.fail(Kind.CONFLICT, "version 4 already claimed")));
    }

    @Test
    void testErrorDetailsKeepsItsCause() {
        final var cause = new IllegalStateException("underlying");
        final var details = new ErrorDetails(Kind.IO, "read failed", cause);
        assertSame(cause, details.cause());
        assertTrue(details.toString().contains("io"));
        assertTrue(details.toString().contains("read failed"));
    }

    @Test
    void testKindCoversEveryCategoryOfExpectedFailure() {
        assertEquals(List.of("conflict", "indeterminate", "blocked", "limit", "schema", "corrupt", "denied", "invalid",
                "missing", "unsupported", "io", "timeout", "cancelled"),
                Arrays.stream(Kind.values()).map(Kind::toString).toList());
    }

    @Test
    void testThenOrPeekAndCast() {
        final Result<Integer, String> ok = Result.ok(2);
        final Result<Integer, String> err = Result.err("bad");
        assertEquals(Result.ok(4), ok.then(value -> Result.ok(value * 2)));
        assertEquals(Result.err("bad"), err.then(value -> Result.ok(value * 2)));
        assertEquals(2, ok.or(9));
        assertEquals(9, err.or(9));
        assertEquals(3, err.orElse(String::length));
        final var seen = new ArrayList<Integer>();
        ok.peek(seen::add);
        err.peek(seen::add);
        assertEquals(List.of(2), seen);
        final Result<String, String> cast = err.cast();
        assertEquals("bad", cast.error());
        assertThrows(IllegalStateException.class, ok::cast);
        assertThrows(IllegalStateException.class, ok::error);
        assertThrows(IllegalStateException.class, err::value);
    }

    @Test
    void testAllStopsAtTheFirstErr() {
        final var ran = new ArrayList<String>();
        final var result = Result.all(() -> {
            ran.add("a");
            return Result.ok(1);
        }, () -> {
            ran.add("b");
            return Result.err("stop");
        }, () -> {
            ran.add("c");
            return Result.ok(3);
        });
        assertEquals(Result.err("stop"), result);
        assertEquals(List.of("a", "b"), ran);
    }

    @Test
    void testErrorDetailsOfMapsJDKExceptions() {
        assertEquals(Kind.MISSING, ErrorDetails.of(new NoSuchFileException("/x"), Kind.INVALID).kind());
        assertEquals(Kind.IO, ErrorDetails.of(new IOException("disk"), Kind.INVALID).kind());
        assertEquals(Kind.TIMEOUT, ErrorDetails.of(new TimeoutException(), Kind.INVALID).kind());
        assertEquals(Kind.UNSUPPORTED, ErrorDetails.of(new UnsupportedOperationException("x"), Kind.IO).kind());
        assertEquals(Kind.CORRUPT, ErrorDetails.of(new IllegalStateException("x"), Kind.CORRUPT).kind());
    }

    @Test
    void testErrorDetailsAndErrCompareByKindAndMessage() {
        final var a = new ErrorDetails(Kind.INVALID, "x", "one cause");
        final var b = new ErrorDetails(Kind.INVALID, "x", "another");
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
        assertEquals(new Err<Integer, ErrorDetails>(a), new Err<Integer, ErrorDetails>(b));
        assertNotEquals(a, new ErrorDetails(Kind.CORRUPT, "x"));
    }
}

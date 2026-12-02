package org.libdbm.bigdata.format.arrow;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.Result;
import org.libdbm.bigdata.core.internal.Malformed;

import static org.junit.jupiter.api.Assertions.*;
import static org.libdbm.bigdata.sql.Results.failsWith;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * {@link ArrowOptions}, {@link ArrowCompression} and the failure style: the defaults, the builder, and
 * {@link ArrowOptions#check}, which returns INVALID for invalid sizes rather than letting a read hang.
 */
class OptionsTests {

    @Test
    void testTheDefaults() {
        final var options = ArrowOptions.defaults();
        assertFalse(options.stream());
        assertEquals(65_536, options.rows());
        assertEquals(ArrowCompression.NONE, options.compression());
        ok(options.check());
    }

    @Test
    void testToBuilderKeepsEveryOption() {
        final var options = ArrowOptions.builder().stream(true).rows(10).compression(ArrowCompression.ZSTD).build();
        assertTrue(options.stream());
        assertEquals(10, options.rows());
        assertEquals(options, options.toBuilder().build());
        assertEquals(ArrowCompression.LZ4, options.toBuilder().compression(ArrowCompression.LZ4).build()
                .compression());
    }

    @Test
    void testAMissingCompressionThrows() {
        assertThrows(NullPointerException.class, () -> ArrowOptions.builder().compression(null).build());
    }

    @Test
    void testTheCompressionCodesAreArrows() {
        assertEquals(0, ArrowCompression.LZ4.code());
        assertEquals(1, ArrowCompression.ZSTD.code());
        assertEquals(-1, ArrowCompression.NONE.code());
    }

    @Test
    void testCaptureTurnsMalformedIntoAnErr() {
        final Result<Integer, ErrorDetails> failed = Malformed.capture(() -> {
            throw Malformed.corrupt("bad");
        });
        failsWith(failed, Kind.CORRUPT, "bad");
        assertEquals(3, ok(Malformed.capture(() -> 3)));
        final var error = assertThrows(Malformed.class,
                () -> Malformed.unwrap(Result.fail(Kind.INVALID, "no")));
        assertEquals(Kind.INVALID, error.details().kind());
        assertEquals(0, error.getStackTrace().length);
    }

    @Nested
    class Contracts {

        @Test
        void testArrowWriterBatchSize0ThrowsAtConstruction() {
            failsWith(ArrowOptions.builder().rows(0).build().check(), Kind.INVALID,
                    "ArrowOptions.rows must be at least 1 (got 0)");
            failsWith(ArrowOptions.builder().rows(-1).build().check(), Kind.INVALID);
            ok(ArrowOptions.builder().rows(1).build().check());
        }
    }
}

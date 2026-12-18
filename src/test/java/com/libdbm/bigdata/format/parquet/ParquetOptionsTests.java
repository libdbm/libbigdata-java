package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.Kind;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link ParquetOptions}: the defaults, the builder, and {@link ParquetOptions#check}, which returns INVALID for
 * invalid writer options and sizes rather than hanging.
 */
class ParquetOptionsTests {

    @Test
    void testTheDefaults() {
        final var options = ParquetOptions.defaults();
        assertTrue(options.verify());
        assertFalse(options.tolerate());
        assertEquals(256L << 20, options.page());
        assertEquals(1, options.concurrency());
        assertEquals(1, options.version());
        assertEquals(100_000, options.rows());
        assertEquals(ParquetCompression.SNAPPY, options.compression());
        assertTrue(options.statistics());
        assertTrue(options.checksums());
        assertNull(options.creator());
        assertEquals(Map.of(), options.metadata());
        assertEquals(64L << 10, options.gap());
        assertEquals(64L << 20, options.span());
        assertEquals(3, options.level());
        assertEquals(List.of(), options.sorting());
        ok(options.check());
    }

    @Test
    void testToBuilderKeepsEveryOption() {
        final var options = ParquetOptions.builder().verify(false).tolerate(true).page(8).concurrency(4).version(2)
                .rows(10).compression(ParquetCompression.ZSTD).statistics(false).checksums(false).creator("me")
                .metadata(Map.of("app.version", "1")).gap(-1).span(5).level(19)
                .sorting(List.of(new ParquetSort("id", true, false))).build();
        assertEquals(options, options.toBuilder().build());
        assertEquals(ParquetCompression.GZIP, options.toBuilder().compression(ParquetCompression.GZIP).build()
                .compression());
    }

    @Test
    void testAMetadataKeyTheWriterSetsIsInvalid() {
        for (final var key : List.of("writer", "writer.version", "libbigdata.interval")) {
            failsWith(ParquetOptions.builder().metadata(Map.of(key, "x")).build().check(), Kind.INVALID,
                    "ParquetOptions.metadata cannot set \"" + key + "\", which the writer sets");
        }
    }

    @Test
    void testTheMetadataIsCopied() {
        final var pairs = new HashMap<String, String>();
        pairs.put("a", "1");
        final var options = ParquetOptions.builder().metadata(pairs).build();
        pairs.put("b", "2");
        assertEquals(Map.of("a", "1"), options.metadata());
    }

    @Test
    void testAMissingCompressionThrows() {
        assertThrows(NullPointerException.class, () -> ParquetOptions.builder().compression(null).build());
    }

    @Test
    void testAPageCapOrConcurrencyBelowOneIsInvalid() {
        failsWith(ParquetOptions.builder().page(0).build().check(), Kind.INVALID,
                "ParquetOptions.page must be at least 1 (got 0)");
        failsWith(ParquetOptions.builder().concurrency(0).build().check(), Kind.INVALID,
                "ParquetOptions.concurrency must be at least 1 (got 0)");
    }

    @Test
    void testAGapBelowMinusOneOrANegativeSpanIsInvalid() {
        failsWith(ParquetOptions.builder().gap(-2).build().check(), Kind.INVALID,
                "ParquetOptions.gap must be at least -1 (got -2)");
        failsWith(ParquetOptions.builder().span(-1).build().check(), Kind.INVALID,
                "ParquetOptions.span must be at least 0 (got -1)");
        ok(ParquetOptions.builder().gap(-1).span(0).build().check());
    }

    @Test
    void testALevelOutsideOneToTwentyTwoIsInvalid() {
        for (final var level : List.of(0, 23, -1)) {
            failsWith(ParquetOptions.builder().level(level).build().check(), Kind.INVALID,
                    "ParquetOptions.level must be 1 to 22 (got " + level + ")");
        }
        ok(ParquetOptions.builder().level(1).build().check());
        ok(ParquetOptions.builder().level(22).build().check());
    }

    @Test
    void testTheOneZeroConstructorTakesTheDefaultLevelAndNoSorting() {
        final var options = ParquetOptions.defaults();
        assertEquals(options, new ParquetOptions(options.optional(), options.verify(), options.tolerate(),
                options.page(), options.concurrency(), options.version(), options.rows(), options.compression(),
                options.statistics(), options.checksums(), options.creator(), options.blooms(), options.indexes(),
                options.metadata(), options.gap(), options.span(), options.split()));
    }

    @Nested
    class WriterOptionsValidation {

        @Test
        void testAnUnsupportedMetadataVersionIsRejected() {
            failsWith(ParquetOptions.builder().version(3).build().check(), Kind.INVALID,
                    "ParquetOptions.version must be 1 or 2 (got 3)");
            failsWith(ParquetOptions.builder().version(0).build().check(), Kind.INVALID);
            ok(ParquetOptions.builder().version(2).build().check());
        }
    }

    @Nested
    class Contracts {

        @Test
        void testParquetWriterOptionsRowGroupSize0Throws() {
            failsWith(ParquetOptions.builder().rows(0).build().check(), Kind.INVALID,
                    "ParquetOptions.rows must be at least 1 (got 0)");
            failsWith(ParquetOptions.builder().rows(-1).build().check(), Kind.INVALID);
        }
    }
}

package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.avro.AvroCodec;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link IcebergOptions}, {@link IcebergWriteMode}, the failure style and the fixtures: the defaults, the builder
 * and {@link IcebergOptions#check}.
 */
class OptionsTests {

    @Test
    void testTheDefaults() {
        final var options = IcebergOptions.defaults();
        assertNull(options.snapshot());
        assertNull(options.asOf());
        assertFalse(options.external());
        assertEquals(IcebergWriteMode.APPEND, options.mode());
        assertEquals(List.of(), options.partitions());
        assertEquals(10_000, options.maxPartitions());
        assertEquals(10_000_000L, options.entries());
        assertEquals(256L << 20, options.budget());
        assertEquals(128L << 20, options.ceiling());
        assertFalse(options.oversized());
        assertNull(options.backend());
        assertEquals(ParquetOptions.defaults(), options.parquet());
        assertEquals(AvroOptions.defaults(), options.avro());
        assertEquals(AvroCodec.DEFLATE, options.avro().codec());
        ok(options.check());
    }

    @Test
    void testToBuilderKeepsEveryOption() {
        final var parquet = ParquetOptions.builder().rows(7).build();
        final var avro = AvroOptions.builder().codec(AvroCodec.NULL).build();
        final var backend = IcebergBackend.filesystem();
        final var options = IcebergOptions.builder().asOf(Instant.ofEpochMilli(5)).external(true)
                .mode(IcebergWriteMode.OVERWRITE).partitions(List.of("p", "q")).maxPartitions(null).entries(null)
                .budget(9).ceiling(11).oversized(true).backend(backend).parquet(parquet).avro(avro).build();
        assertEquals(Instant.ofEpochMilli(5), options.asOf());
        assertTrue(options.external());
        assertEquals(IcebergWriteMode.OVERWRITE, options.mode());
        assertEquals(List.of("p", "q"), options.partitions());
        assertNull(options.maxPartitions());
        assertNull(options.entries());
        assertEquals(9, options.budget());
        assertEquals(11, options.ceiling());
        assertTrue(options.oversized());
        assertSame(backend, options.backend());
        assertSame(parquet, options.parquet());
        assertSame(avro, options.avro());
        assertEquals(options, options.toBuilder().build());
        assertEquals(9L, options.toBuilder().asOf(null).snapshot(9L).build().snapshot());
        ok(options.check());
    }

    @Test
    void testThePartitionListIsCopied() {
        final var partitions = new ArrayList<>(List.of("p"));
        final var options = IcebergOptions.builder().partitions(partitions).build();
        partitions.add("q");
        assertEquals(List.of("p"), options.partitions());
        assertThrows(UnsupportedOperationException.class, () -> options.partitions().add("r"));
    }

    @Test
    void testAMissingComponentThrows() {
        assertThrows(NullPointerException.class, () -> IcebergOptions.builder().mode(null).build());
        assertThrows(NullPointerException.class, () -> IcebergOptions.builder().partitions(null).build());
        assertThrows(NullPointerException.class, () -> IcebergOptions.builder().parquet(null).build());
        assertThrows(NullPointerException.class, () -> IcebergOptions.builder().avro(null).build());
    }

    @Test
    void testSnapshotAndAsOfBothSetTakeTheSnapshot() {
        // Both selectors are taken, the snapshot id winning.
        ok(IcebergOptions.builder().snapshot(1L).asOf(Instant.ofEpochMilli(0)).build().check());
        ok(IcebergOptions.builder().snapshot(-3L).build().check());
        ok(IcebergOptions.builder().asOf(Instant.ofEpochMilli(0)).build().check());
    }

    @Test
    void testEntriesBelowOneIsInvalid() {
        failsWith(IcebergOptions.builder().entries(0L).build().check(), Kind.INVALID,
                "IcebergOptions.entries must be at least 1 (got 0)");
        ok(IcebergOptions.builder().entries(1L).build().check());
    }

    @Test
    void testBudgetBelowOneIsInvalid() {
        failsWith(IcebergOptions.builder().budget(0L).build().check(), Kind.INVALID,
                "IcebergOptions.budget must be at least 1 (got 0)");
        ok(IcebergOptions.builder().budget(1).build().check());
    }

    @Test
    void testCeilingBelowOneIsInvalid() {
        failsWith(IcebergOptions.builder().ceiling(0).build().check(), Kind.INVALID,
                "IcebergOptions.ceiling must be at least 1 (got 0)");
        ok(IcebergOptions.builder().ceiling(1).build().check());
    }

    @Test
    void testMaxPartitionsBelowOneIsInvalid() {
        failsWith(IcebergOptions.builder().maxPartitions(0).build().check(), Kind.INVALID,
                "IcebergOptions.maxPartitions must be at least 1 (got 0)");
        ok(IcebergOptions.builder().maxPartitions(1).build().check());
    }

    @Test
    void testTheWriteModes() {
        assertEquals(List.of(IcebergWriteMode.APPEND, IcebergWriteMode.OVERWRITE),
                List.of(IcebergWriteMode.values()));
    }

    @Test
    void testCaptureTurnsMalformedIntoAnErr() {
        final Result<Integer, ErrorDetails> failed = Malformed.capture(() -> {
            throw Malformed.corrupt("bad");
        });
        failsWith(failed, Kind.CORRUPT, "bad");
        failsWith(Malformed.capture(() -> {
            throw Malformed.unsupported("no");
        }), Kind.UNSUPPORTED, "no");
        assertEquals(3, ok(Malformed.capture(() -> 3)));
        final var error = assertThrows(Malformed.class,
                () -> Malformed.unwrap(Result.fail(Kind.INVALID, "no")));
        assertEquals(Kind.INVALID, error.details().kind());
        assertEquals(0, error.getStackTrace().length);
    }

    @Test
    void testTheFixturesAreOnTheClassPath() throws IOException {
        for (final var name : List.of("README.md", "pyiceberg_written/metadata/00002-8dde982a-9ed0-4db0-9ca2-"
                + "f9515bb62f64.metadata.json", "spark_deletes/metadata/version-hint.text",
                "spark_deletes/metadata/.v4.metadata.json.crc")) {
            try (InputStream input = OptionsTests.class.getResourceAsStream(name)) {
                assertTrue(input != null && input.readAllBytes().length > 0, name);
            }
        }
    }
}

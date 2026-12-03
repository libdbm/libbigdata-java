package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.scan.InvariantEvaluator;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link DeltaOptions}, {@link DeltaWriteMode}, {@link TimeForm} and the failure style: the defaults, the builder
 * and {@link DeltaOptions#check}.
 */
class OptionsTests {

    @Test
    void testTheDefaults() {
        final var options = DeltaOptions.defaults();
        assertNull(options.version());
        assertNull(options.asOf());
        assertEquals(1, options.concurrency());
        assertFalse(options.external());
        assertEquals(DeltaWriteMode.APPEND, options.mode());
        assertEquals(List.of(), options.partitions());
        assertEquals(10_000, options.maxPartitions());
        assertEquals(TimeForm.MICROS, options.time());
        assertEquals(16, options.retries());
        assertNull(options.coordinator());
        assertNull(options.invariants());
        assertNull(options.orphans());
        assertEquals(ParquetOptions.defaults(), options.parquet());
        ok(options.check());
    }

    @Test
    void testToBuilderKeepsEveryOption() {
        final InvariantEvaluator invariants = (table, predicate) -> Result.ok(0L);
        final Consumer<List<Location>> orphans = locations -> {
        };
        final var parquet = ParquetOptions.builder().rows(7).build();
        final var coordinator = DeltaCoordinator.filesystem(3);
        final var options = DeltaOptions.builder().asOf(Instant.ofEpochMilli(5)).concurrency(4).external(true)
                .mode(DeltaWriteMode.OVERWRITE).partitions(List.of("p", "q")).maxPartitions(null)
                .time(TimeForm.TEXT).retries(3).coordinator(coordinator).invariants(invariants).orphans(orphans)
                .parquet(parquet).build();
        assertEquals(Instant.ofEpochMilli(5), options.asOf());
        assertEquals(4, options.concurrency());
        assertTrue(options.external());
        assertEquals(DeltaWriteMode.OVERWRITE, options.mode());
        assertEquals(List.of("p", "q"), options.partitions());
        assertNull(options.maxPartitions());
        assertEquals(TimeForm.TEXT, options.time());
        assertEquals(3, options.retries());
        assertSame(coordinator, options.coordinator());
        assertSame(invariants, options.invariants());
        assertSame(orphans, options.orphans());
        assertSame(parquet, options.parquet());
        assertEquals(options, options.toBuilder().build());
        assertEquals(9L, options.toBuilder().asOf(null).version(9L).build().version());
        ok(options.check());
    }

    @Test
    void testThePartitionListIsCopied() {
        final var partitions = new ArrayList<>(List.of("p"));
        final var options = DeltaOptions.builder().partitions(partitions).build();
        partitions.add("q");
        assertEquals(List.of("p"), options.partitions());
        assertThrows(UnsupportedOperationException.class, () -> options.partitions().add("r"));
    }

    @Test
    void testAMissingComponentThrows() {
        assertThrows(NullPointerException.class, () -> DeltaOptions.builder().mode(null).build());
        assertThrows(NullPointerException.class, () -> DeltaOptions.builder().partitions(null).build());
        assertThrows(NullPointerException.class, () -> DeltaOptions.builder().time(null).build());
        assertThrows(NullPointerException.class, () -> DeltaOptions.builder().parquet(null).build());
    }

    @Test
    void testVersionAndAsOfBothSetTakeTheVersion() {
        // Both selectors are taken, the version winning.
        ok(DeltaOptions.builder().version(1L).asOf(Instant.ofEpochMilli(0)).build().check());
        ok(DeltaOptions.builder().version(0L).build().check());
        ok(DeltaOptions.builder().asOf(Instant.ofEpochMilli(0)).build().check());
    }

    @Test
    void testANegativeVersionIsInvalid() {
        failsWith(DeltaOptions.builder().version(-1L).build().check(), Kind.INVALID,
                "DeltaOptions.version must not be negative (got -1)");
    }

    @Test
    void testConcurrencyBelowOneIsInvalid() {
        failsWith(DeltaOptions.builder().concurrency(0).build().check(), Kind.INVALID,
                "DeltaOptions.concurrency must be at least 1 (got 0)");
        ok(DeltaOptions.builder().concurrency(1).build().check());
    }

    @Test
    void testRetriesBelowOneIsInvalid() {
        failsWith(DeltaOptions.builder().retries(0).build().check(), Kind.INVALID,
                "DeltaOptions.retries must be at least 1 (got 0)");
        ok(DeltaOptions.builder().retries(1).build().check());
    }

    @Test
    void testMaxPartitionsBelowOneIsInvalid() {
        failsWith(DeltaOptions.builder().maxPartitions(0).build().check(), Kind.INVALID,
                "DeltaOptions.maxPartitions must be at least 1 (got 0)");
        ok(DeltaOptions.builder().maxPartitions(1).build().check());
    }

    @Test
    void testTheEnums() {
        assertEquals(List.of(DeltaWriteMode.APPEND, DeltaWriteMode.OVERWRITE), List.of(DeltaWriteMode.values()));
        assertEquals(List.of(TimeForm.MICROS, TimeForm.TEXT), List.of(TimeForm.values()));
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
}

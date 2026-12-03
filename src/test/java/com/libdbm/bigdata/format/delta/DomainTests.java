package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaLog.Domain;
import com.libdbm.bigdata.format.delta.DeltaLog.Protocol;
import com.libdbm.bigdata.format.delta.DeltaLog.Transaction;
import com.libdbm.bigdata.format.delta.internal.Actions;
import com.libdbm.bigdata.format.delta.internal.Replay;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.format.delta.ReplayTests.ROOT;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The {@code txn} and {@code domainMetadata} actions committed through {@link DeltaLog#commit}: each read back
 * through the snapshot and through a checkpoint with the commits before it deleted, a removed domain dropped, and a
 * domain refused, nothing written, on a table without the {@code domainMetadata} writer feature or under a reserved
 * name.
 */
class DomainTests {

    private static final Schema SCHEMA = new Schema(List.of(Field.of("id", DataType.INT64)));

    private static final Protocol FEATURED = new Protocol(1, 7, null, List.of("appendOnly", "invariants",
            "domainMetadata"));

    private MemoryStorage storage;

    private DeltaLog log;

    private static Table rows(final long id) {
        return ok(Table.rows("t", List.of(Map.of("id", id)), SCHEMA));
    }

    @BeforeEach
    void setup() {
        storage = new MemoryStorage();
        log = new DeltaLog(storage, ROOT);
        ok(new DeltaWriter(DeltaOptions.defaults()).write(storage, ROOT, rows(0)));
    }

    /**
     * A log read from the checkpoint at {@code version}, after a row appended at it, the commits before it deleted:
     * only the checkpoint holds what they committed.
     */
    private DeltaLog checkpointed(final long version) {
        ok(new DeltaWriter(DeltaOptions.defaults()).write(storage, ROOT, rows(version)));
        log.refresh();
        ok(log.checkpoint(version));
        for (var value = 0L; value < version; value++) {
            ok(storage.delete(ROOT.child("_delta_log/" + Replay.name(value)).value()));
        }
        return new DeltaLog(storage, ROOT);
    }

    @Test
    void testATransactionReadsBackAndSurvivesACheckpoint() {
        final var transaction = new Transaction("app", 7, 100L);
        assertEquals("{\"txn\":{\"appId\":\"app\",\"version\":7,\"lastUpdated\":100}}", Actions.write(transaction));
        ok(log.commit(1, List.of(transaction)));
        assertEquals(Map.of("app", transaction), ok(log.snapshot(null, null)).transactions());
        assertEquals(Map.of("app", transaction), ok(checkpointed(2).snapshot(null, null)).transactions());
    }

    @Test
    void testADomainReadsBackSurvivesACheckpointAndARemovedOneDrops() {
        final var domain = new Domain("app.index", "{\"files\":[]}", false);
        assertEquals("{\"domainMetadata\":{\"domain\":\"app.index\",\"configuration\":\"{\\\"files\\\":[]}\","
                + "\"removed\":false}}", Actions.write(domain));
        ok(log.commit(1, List.of(FEATURED, domain)));
        final var expected = Map.of("app.index", Map.<String, Object>of("domain", "app.index", "configuration",
                "{\"files\":[]}", "removed", false));
        assertEquals(expected, ok(log.snapshot(null, null)).domains());
        // The writer appends to a table with the feature, and keeps its domain.
        final var read = checkpointed(2);
        assertEquals(expected, ok(read.snapshot(null, null)).domains());
        // A domain with the feature from the table's protocol, not the commit's own.
        ok(read.commit(3, List.of(new Domain("app.index", "", true))));
        assertEquals(Map.of(), ok(read.snapshot(null, null)).domains());
    }

    @Test
    void testADomainWithoutTheFeatureIsUnsupportedAndNothingIsWritten() {
        failsWith(log.commit(1, List.of(new Domain("app.index", "{}", false))), Kind.UNSUPPORTED,
                "Delta commit 1 writes a domainMetadata action, but the table's protocol does not list the "
                        + "domainMetadata writer feature");
        failsWith(log.commit(1, List.of(new Protocol(1, 7, null, List.of("appendOnly")),
                new Domain("app.index", "{}", false))), Kind.UNSUPPORTED);
        assertEquals(List.of(0L), ok(log.versions()));
    }

    @Test
    void testAReservedDomainIsInvalid() {
        failsWith(log.commit(1, List.of(FEATURED, new Domain("Delta.rowTracking", "{}", false))), Kind.INVALID,
                "Delta domain \"Delta.rowTracking\" is reserved for the protocol");
        assertEquals(List.of(0L), ok(log.versions()));
    }
}

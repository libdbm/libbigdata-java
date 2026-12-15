package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Mount;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A stream belongs to the transaction it was opened in, and a session's calls run one at a time in the order they
 * arrive, ported from the Dart library's {@code session_test.dart} and {@code session_order_test.dart}: a failed batch
 * aborts its own transaction alone; a stream open across its transaction's end gives one INVALID Err and ends; one
 * opened outside a transaction reads on.
 */
@Timeout(60)
class SessionStreamTests {

    private static final String ABORTED = "Current transaction is aborted (please ROLLBACK)";
    private static final String ENDED = "the transaction this stream was opened in has ended";

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).build()));
        ok(engine.execute("CREATE TABLE t (k INTEGER)"));
        ok(engine.execute("CREATE TABLE ten AS SELECT 0 AS i UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 "
                + "UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 "
                + "UNION ALL SELECT 9"));
        // Many batches' worth of rows.
        ok(engine.execute("CREATE TABLE big AS SELECT a.i * 100000 + b.i * 10000 + c.i * 1000 + d.i * 100 + e.i * 10 "
                + "+ f.i AS i FROM ten a, ten b, ten c, ten d, ten e, ten f"));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private long count() {
        return ((Number) ok(engine.execute("SELECT count(*) AS n FROM t")).rows().getFirst().get("n")).longValue();
    }

    @Test
    void testAStreamedFailureAbortsTheTransaction() {
        try (var session = engine.session()) {
            ok(session.execute("BEGIN"));
            final List<Result<Table, ErrorDetails>> streamed;
            try (var stream = session.stream("SELECT * FROM missing")) {
                streamed = stream.toList();
            }
            assertFalse(streamed.getLast().ok());
            failsWith(session.execute("SELECT 1"), Kind.INVALID, ABORTED);
            ok(session.execute("ROLLBACK"));
        }
    }

    @Test
    void testAStreamOpenAcrossCommitEnds() {
        try (var session = engine.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("INSERT INTO t VALUES (1)"));
            try (var stream = session.stream("SELECT i FROM big")) {
                final var rows = stream.iterator();
                assertTrue(rows.hasNext());
                assertTrue(rows.next().ok());
                ok(session.execute("COMMIT"));
                // Its transaction ended: the stream ends with an Err, as a cursor is closed at COMMIT.
                assertTrue(rows.hasNext());
                failsWith(rows.next(), Kind.INVALID, ENDED);
                assertFalse(rows.hasNext());
            }
        }
        assertEquals(1, count());
    }

    @Test
    void testAStreamOutsideATransactionReadsOn() {
        try (var session = engine.session(); var stream = session.stream("SELECT i FROM big")) {
            final var rows = stream.iterator();
            var read = ok(rows.next()).rows().size();
            ok(session.execute("INSERT INTO t VALUES (1)"));
            while (rows.hasNext()) {
                read += ok(rows.next()).rows().size();
            }
            assertEquals(1_000_000, read);
        }
    }

    // The stream's read fails once the transaction it started in has ended and another begun.
    @Test
    void testAStreamFailsOnlyItsOwnTransaction() throws Exception {
        final var reached = new CountDownLatch(1);
        final var stall = new CountDownLatch(1);
        final var stalling = new AtomicBoolean();
        final var storage = new MemoryStorage((operation, location) -> {
            if (operation == Fault.Operation.READ && stalling.compareAndSet(true, false)) {
                reached.countDown();
                try {
                    stall.await();
                } catch (final InterruptedException error) {
                    Thread.currentThread().interrupt();
                }
            }
            return Optional.<Fault.Injection>empty();
        });
        final var root = Location.parse("mem://stalled").value();
        ok(storage.publish(ok(root.child("t.csv")), "n\n1\n".getBytes(StandardCharsets.UTF_8)));
        try (var stalled = ok(SQLEngine.open(EngineOptions.builder().mounts(List.of(new Mount(storage, root)))
                .build())); var session = stalled.session()) {
            ok(session.execute("BEGIN"));
            try (var stream = session.stream("SELECT n FROM 't.csv'")) {
                final var rows = stream.iterator();
                stalling.set(true);
                final var first = CompletableFuture.supplyAsync(() -> rows.hasNext() ? rows.next() : null);
                assertTrue(reached.await(10, TimeUnit.SECONDS));
                ok(session.execute("ROLLBACK"));
                ok(session.execute("BEGIN"));
                stall.countDown();
                failsWith(first.get(10, TimeUnit.SECONDS), Kind.INVALID, ENDED);
            }
            // The new transaction is not aborted.
            ok(session.execute("SELECT 1"));
            ok(session.execute("COMMIT"));
        }
    }

    // A call made while another runs waits for it: an INSERT then a ROLLBACK from another thread leaves the table.
    @Test
    void testAnInsertThenARollbackFromAnotherThreadLeavesTheTable() throws Exception {
        try (var session = engine.session()) {
            ok(session.execute("BEGIN"));
            final var insert = CompletableFuture.supplyAsync(() -> session.execute("INSERT INTO t SELECT i FROM big"));
            Thread.sleep(50);
            ok(session.execute("ROLLBACK"));
            ok(insert.get(30, TimeUnit.SECONDS));
        }
        assertEquals(0, count());
    }

    @Test
    void testAnInsertThenACommitFromAnotherThreadCommitsItsRows() throws Exception {
        try (var session = engine.session()) {
            ok(session.execute("BEGIN"));
            final var insert = CompletableFuture.supplyAsync(() -> session.execute("INSERT INTO t SELECT i FROM big"));
            Thread.sleep(50);
            ok(session.execute("COMMIT"));
            ok(insert.get(30, TimeUnit.SECONDS));
        }
        assertEquals(1_000_000, count());
    }

    @Test
    void testCallsAfterCloseAreRefusedAndThoseBeforeRun() throws Exception {
        final var session = engine.session();
        ok(session.execute("BEGIN"));
        final var insert = CompletableFuture.supplyAsync(() -> session.execute("INSERT INTO t SELECT i FROM big"));
        Thread.sleep(50);
        session.close();
        failsWith(session.execute("SELECT 1"), Kind.INVALID, "the session is closed");
        ok(insert.get(30, TimeUnit.SECONDS));
        // Close rolled the transaction back once the INSERT in it returned.
        assertEquals(0, count());
    }
}

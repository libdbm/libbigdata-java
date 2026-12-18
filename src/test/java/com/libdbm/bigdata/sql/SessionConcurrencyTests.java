package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.IcebergWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Mount;
import com.libdbm.bigdata.storage.StorageTransactionLog;
import com.libdbm.bigdata.storage.Stores;
import com.libdbm.bigdata.storage.TransactionLog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Transactions on several engines sharing one log, and a crashed transaction's locks, ported from the Dart library's
 * {@code session_concurrency_test.dart}.
 */
@Timeout(120)
class SessionConcurrencyTests {

    private static final Logger LOGGER = LoggerFactory.getLogger(SessionConcurrencyTests.class);

    /**
     * A clock the tests move.
     */
    private static final class Hands extends Clock {

        private volatile Instant now = Instant.now();

        void move(final Duration amount) {
            now = now.plus(amount);
        }

        @Override
        public Instant instant() {
            return now;
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(final ZoneId zone) {
            return this;
        }
    }

    @RegisterExtension
    final Stores stores = new Stores();

    @TempDir
    Path temporary;

    private Path directory;
    private final List<SQLEngine> engines = new ArrayList<>();

    @BeforeEach
    void setup() throws IOException {
        directory = temporary.toRealPath();
        final var storage = new LocalStorage();
        for (final var name : List.of("d1", "d2")) {
            ok(new DeltaWriter(DeltaOptions.defaults()).write(storage, at(name), rows(0L)));
        }
        ok(new IcebergWriter(IcebergOptions.defaults()).write(storage, at("ice"), rows(0L)));
    }

    @AfterEach
    void teardown() {
        engines.forEach(SQLEngine::close);
    }

    private Location at(final String name) {
        return Location.file(directory.resolve(name).toString());
    }

    private static Table rows(final Long... values) {
        return ok(Table.rows("t", Stream.of(values).map(value -> Map.<String, Object>of("n", value)).toList()));
    }

    private SQLEngine open(final TransactionLog log, final Clock clock) {
        final var engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).transactions(log).clock(clock)
                .mounts(List.of(new Mount(new LocalStorage(), Location.file(directory.toString())))).build()));
        engines.add(engine);
        return engine;
    }

    private static List<Long> read(final SQLEngine engine, final String table) {
        return ok(engine.execute("SELECT n FROM '" + table + "' ORDER BY n")).rows().stream().map(row -> ((Number) row
                .get("n")).longValue()).toList();
    }

    // The log on each store; the tables are local.
    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testOppositeOrdersDoNotDeadlock(final String store) throws Exception {
        final var log = new StorageTransactionLog(stores.storage(store), ok(stores.root(store).child("log")));
        final var tables = List.of("d1", "ice", "d2");
        final var orders = List.of(tables, tables.reversed());
        final var sessions = List.of(open(log, Clock.systemUTC()).session(), open(log, Clock.systemUTC())
                .session());
        // Each session writes the three tables, in opposite orders, then both commit at once.
        for (var index = 0; index < 2; index++) {
            final var session = sessions.get(index);
            ok(session.execute("BEGIN"));
            for (final var table : orders.get(index)) {
                ok(session.execute("INSERT INTO '" + table + "' VALUES (" + (index + 1) + ")"));
            }
        }
        final var start = System.nanoTime();
        final var commits = sessions.stream().map(session -> CompletableFuture.supplyAsync(() -> session.execute(
                "COMMIT", List.of(), ScanOptions.defaults(), Duration.ofSeconds(30)))).toList();
        final var results = commits.stream().map(CompletableFuture::join).toList();
        // Each finished well within its deadline: no cycle waited it out.
        assertTrue(Duration.ofNanos(System.nanoTime() - start).compareTo(Duration.ofSeconds(30)) < 0);
        final var committed = new ArrayList<Long>();
        for (var index = 0; index < 2; index++) {
            final Result<Table, ErrorDetails> result = results.get(index);
            if (result.ok()) {
                committed.add(index + 1L);
            } else {
                assertEquals(Kind.CONFLICT, result.error().kind(), result.error().toString());
            }
        }
        assertFalse(committed.isEmpty());
        // Every table holds each committed transaction and no other.
        for (final var table : tables) {
            final var expected = new ArrayList<Long>(List.of(0L));
            expected.addAll(committed);
            assertEquals(expected, read(engines.getFirst(), table), table);
        }
        assertEquals(0, log.pending().count());
        sessions.forEach(Session::close);
    }

    @ParameterizedTest
    @ValueSource(strings = {"d1", "ice"})
    void testSameEngineCommitAndAutocommitDoNotDeadlock(final String table) throws Exception {
        final var log = new Recorder(new StorageTransactionLog(new LocalStorage(), Location.file(directory.resolve(
                "same-engine-log").toString())));
        // Pause after the transaction owns the table lock. An autocommit write then contends for that same table.
        final var prepared = new CountDownLatch(1);
        log.reached("prepare", prepared);
        log.pause("prepare", Duration.ofSeconds(1));
        final var engine = open(log, Clock.systemUTC());
        final var session = engine.session();
        ok(session.execute("BEGIN"));
        ok(session.execute("INSERT INTO '" + table + "' VALUES (1)"));
        log.clear();

        final var commit = CompletableFuture.supplyAsync(() -> session.execute("COMMIT", List.of(),
                ScanOptions.defaults(), Duration.ofSeconds(10)));
        assertTrue(prepared.await(5, TimeUnit.SECONDS), "commit did not reach its prepared participant");

        final var autocommit = CompletableFuture.supplyAsync(() -> engine.execute("INSERT INTO '" + table
                + "' VALUES (2)", List.of(), ScanOptions.defaults(), Duration.ofSeconds(10)));
        assertTrue(commit.get(12, TimeUnit.SECONDS).ok(), "transaction commit should complete");
        assertTrue(autocommit.get(12, TimeUnit.SECONDS).ok(), "autocommit insert should complete");
        assertEquals(List.of(0L, 1L, 2L), read(engine, table));
        assertEquals(0, log.pending().count());
        session.close();
    }

    // A commit waiting for a table lock another engine holds keeps this engine's lock: an unrelated statement waits
    // with it. The wait is measured and logged, not held to a bound.
    @Test
    void testAnUnrelatedStatementWaitsWhileACommitWaitsForATableLock() throws Exception {
        final var log = new Recorder(new StorageTransactionLog(new LocalStorage(), Location.file(directory.resolve(
                "latency-log").toString())));
        final var holder = open(log, Clock.systemUTC());
        final var waiter = open(log, Clock.systemUTC());
        final var first = holder.session();
        final var second = waiter.session();
        ok(first.execute("BEGIN"));
        ok(first.execute("INSERT INTO 'd1' VALUES (1)"));
        ok(second.execute("BEGIN"));
        ok(second.execute("INSERT INTO 'd1' VALUES (2)"));
        // The holder pauses in prepare, owning d1's lock; the waiter's commit then waits for it.
        final var prepared = new CountDownLatch(1);
        log.reached("prepare", prepared);
        log.pause("prepare", Duration.ofSeconds(2));
        final var held = CompletableFuture.supplyAsync(() -> first.execute("COMMIT"));
        assertTrue(prepared.await(5, TimeUnit.SECONDS), "the holder did not reach prepare");
        // The waiter's commit asks for the lock under its engine's lock.
        final var asked = new CountDownLatch(1);
        log.reached("lock", asked);
        log.pause(null, null);
        final var waiting = CompletableFuture.supplyAsync(() -> second.execute("COMMIT", List.of(),
                ScanOptions.defaults(), Duration.ofSeconds(10)));
        assertTrue(asked.await(5, TimeUnit.SECONDS), "the waiter did not ask for the lock");
        final var started = System.nanoTime();
        ok(waiter.execute("SELECT 1 AS n"));
        final var waited = Duration.ofNanos(System.nanoTime() - started);
        LOGGER.info("An unrelated statement waited {} ms while a commit waited for a table lock", waited.toMillis());
        ok(held.get(12, TimeUnit.SECONDS));
        waiting.get(12, TimeUnit.SECONDS);
        first.close();
        second.close();
    }

    // The child stops after the prepared record, undecided, or after the decision, committed; either way holding
    // every lock, within its lease.
    @ParameterizedTest
    @ValueSource(strings = {"prepare", "decide"})
    void testItsLocksAreBrokenPastItsLease(final String step) throws Exception {
        final var decided = step.equals("decide");
        final var clock = new Hands();
        final var log = new StorageTransactionLog(new LocalStorage(), Location.file(directory.resolve("log")
                .toString()), Duration.ofMinutes(5), clock);
        // Opened, and its own recovery run, before the crash.
        final var engine = open(log, clock);
        engine.opened();
        CommitCrash.run(directory, step);
        if (!decided) {
            // Within its lease an undecided transaction may still be preparing: its locks are waited for.
            final var waited = next(engine, Duration.ofSeconds(1));
            assertFalse(waited.ok());
            assertTrue(List.of(Kind.CONFLICT, Kind.TIMEOUT).contains(waited.error().kind()), waited.error()
                    .toString());
            assertEquals(List.of(0L), read(engine, "d1"));
            // Past it, the next transaction aborts it and commits.
            clock.move(Duration.ofMinutes(10));
        }
        // A committed one is rolled forward at once, lease or not.
        ok(next(engine, Duration.ofSeconds(30)));
        final var crashed = decided ? List.of(2L) : List.<Long>of();
        for (final var table : List.of("d1", "ice")) {
            final var expected = new ArrayList<Long>(List.of(0L));
            expected.addAll(crashed);
            expected.add(3L);
            assertEquals(expected, read(engine, table), table);
        }
        final var expected = new ArrayList<Long>(List.of(0L));
        expected.addAll(crashed);
        assertEquals(expected, read(engine, "d2"));
        // The file shows the transaction as the tables do, and nothing staged is left.
        final var file = directory.resolve("out.csv");
        assertEquals(decided, Files.exists(file));
        if (decided) {
            assertEquals("n\n2", Files.readString(file));
        }
        try (var files = Files.walk(directory)) {
            assertEquals(List.of(), files.map(Path::toString).filter(name -> name.endsWith(".staged")).toList());
        }
        assertEquals(0, log.pending().count());
    }

    private static Result<Table, ErrorDetails> next(final SQLEngine engine, final Duration timeout) {
        try (var session = engine.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("INSERT INTO 'd1' VALUES (3)"));
            ok(session.execute("INSERT INTO 'ice' VALUES (3)"));
            return session.execute("COMMIT", List.of(), ScanOptions.defaults(), timeout);
        }
    }
}

package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaCoordinator;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaWriteMode;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.IcebergWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Decision;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Logged;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Mount;
import com.libdbm.bigdata.storage.StorageTransactionLog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.regex.Pattern;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code COMMIT} through the transaction log, ported from the Dart library's {@code commit_test.dart}: every lake table
 * and the engine's catalog a transaction wrote commit by two-phase commit, all or nothing.
 */
@Timeout(60)
class SessionCommitTests {

    private static final Pattern BLIND = Pattern.compile("\"isBlindAppend\"\\s*:\\s*(true|false)");

    @TempDir
    Path temporary;

    private Path directory;
    private Recorder log;
    private SQLEngine lake;

    @BeforeEach
    void setup() throws IOException {
        directory = temporary.toRealPath();
        ok(new DeltaWriter(DeltaOptions.defaults()).write(new LocalStorage(), at("d"), rows("d", 1L)));
        ok(new DeltaWriter(DeltaOptions.defaults()).write(new LocalStorage(), at("e"), rows("e", 1L)));
        ok(new IcebergWriter(IcebergOptions.defaults()).write(new LocalStorage(), at("ice"), rows("ice", 1L)));
        log = new Recorder(new StorageTransactionLog(new MemoryStorage(), Location.parse("mem://log/transactions")
                .value()));
        lake = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).transactions(log).mounts(List.of(
                new Mount(new LocalStorage(), Location.file(directory.toString())))).build()));
        ok(lake.execute("CREATE TABLE m AS SELECT 2 AS n"));
    }

    @AfterEach
    void teardown() {
        lake.close();
    }

    private Location at(final String name) {
        return Location.file(directory.resolve(name).toString());
    }

    private static Table rows(final String name, final Long... values) {
        return ok(Table.rows(name, List.of(values).stream().map(value -> Map.<String, Object>of("n", value))
                .toList()));
    }

    /**
     * The {@code n} values of {@code sql} run by {@code run}, as longs, or the kind of its failure.
     */
    private static Object read(final Function<String, Result<Table, ErrorDetails>> run, final String sql) {
        return switch (run.apply(sql)) {
            case Ok<Table, ErrorDetails>(var table) -> table.rows().stream().map(row -> ((Number) row.get("n"))
                    .longValue()).toList();
            case Result<Table, ErrorDetails> failed -> failed.error().kind();
        };
    }

    /**
     * The commits in the Delta log of {@code name}.
     */
    private long versions(final String name) throws IOException {
        try (var files = Files.list(directory.resolve(name).resolve("_delta_log"))) {
            return files.filter(file -> file.toString().endsWith(".json")).count();
        }
    }

    /**
     * The staged objects left anywhere under the directory.
     */
    private List<String> staged() throws IOException {
        try (var files = Files.walk(directory)) {
            return files.map(Path::toString).filter(name -> name.endsWith(".staged")).toList();
        }
    }

    /**
     * The metadata versions of the Iceberg table {@code ice}.
     */
    private long metadata() throws IOException {
        try (var files = Files.list(directory.resolve("ice/metadata"))) {
            return files.filter(file -> file.toString().endsWith(".metadata.json")).count();
        }
    }

    /**
     * The data files of the Delta table {@code name}.
     */
    private long data(final String name) throws IOException {
        try (var files = Files.list(directory.resolve(name))) {
            return files.filter(file -> file.toString().endsWith(".parquet")).count();
        }
    }

    /**
     * Whether the newest commit of {@code d} says it is a blind append.
     */
    private boolean blind() throws IOException {
        final var last = versions("d") - 1;
        final var text = Files.readString(directory.resolve("d/_delta_log").resolve(String.format("%020d.json",
                last)));
        final var matcher = BLIND.matcher(text);
        assertTrue(matcher.find(), text);
        return Boolean.parseBoolean(matcher.group(1));
    }

    private List<Logged> pending() {
        return log.pending().map(Results::ok).toList();
    }

    @Test
    void testStatementsOnOneDeltaTableCommitAsOneVersion() throws IOException {
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("INSERT INTO 'd' VALUES (2)"));
            ok(session.execute("INSERT INTO 'd' VALUES (3)"));
            ok(session.execute("UPDATE 'd' SET n = n * 10 WHERE n > 1"));
            ok(session.execute("COMMIT"));
        }
        assertEquals(2, versions("d"));
        assertEquals(List.of(1L, 20L, 30L), read(lake::execute, "SELECT n FROM 'd' ORDER BY n"));
        assertTrue(pending().isEmpty());
    }

    @Test
    void testStatementsOnOneIcebergTableCommitAsOneMetadataFile() throws IOException {
        final var before = metadata();
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("INSERT INTO 'ice' VALUES (2)"));
            ok(session.execute("INSERT INTO 'ice' VALUES (3)"));
            ok(session.execute("UPDATE 'ice' SET n = n * 10 WHERE n > 1"));
            ok(session.execute("COMMIT"));
        }
        assertEquals(before + 1, metadata());
        assertEquals(List.of(1L, 20L, 30L), read(lake::execute, "SELECT n FROM 'ice' ORDER BY n"));
    }

    @Test
    void testAnIcebergMergeCommits() {
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("MERGE INTO 'ice' USING m ON ice.n = m.n WHEN NOT MATCHED THEN INSERT *"));
            assertEquals(List.of(1L, 2L), read(session::execute, "SELECT n FROM 'ice' ORDER BY n"));
            ok(session.execute("COMMIT"));
        }
        assertEquals(List.of(1L, 2L), read(lake::execute, "SELECT n FROM 'ice' ORDER BY n"));
    }

    @Test
    void testACommitWritesTheLakeAndTheEngine() throws IOException {
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("INSERT INTO 'd' VALUES (2)"));
            ok(session.execute("INSERT INTO m VALUES (3)"));
            ok(session.execute("COMMIT"));
            // The transaction is over.
            failsWith(session.execute("ROLLBACK"), Kind.INVALID, "cannot rollback - no transaction is active");
        }
        assertEquals(2, versions("d"));
        assertEquals(List.of(1L, 2L), read(lake::execute, "SELECT n FROM 'd' ORDER BY n"));
        assertEquals(List.of(2L, 3L), read(lake::execute, "SELECT n FROM m ORDER BY n"));
    }

    @Test
    void testSeveralTablesEachTakeOneCommit() throws IOException {
        final var before = metadata();
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("INSERT INTO 'd' VALUES (2)"));
            ok(session.execute("DELETE FROM 'e' WHERE n = 1"));
            ok(session.execute("INSERT INTO 'ice' VALUES (4)"));
            ok(session.execute("COMMIT"));
        }
        assertEquals(2, versions("d"));
        assertEquals(2, versions("e"));
        assertEquals(before + 1, metadata());
        assertEquals(List.of(), read(lake::execute, "SELECT n FROM 'e'"));
        assertEquals(List.of(1L, 4L), read(lake::execute, "SELECT n FROM 'ice' ORDER BY n"));
    }

    @Test
    void testAConflictOnOneTableChangesNoTable() throws IOException {
        final var before = metadata();
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("INSERT INTO 'd' VALUES (2)"));
            ok(session.execute("DELETE FROM 'e' WHERE n = 1"));
            ok(session.execute("INSERT INTO 'ice' VALUES (4)"));
            ok(session.execute("CREATE TABLE t AS SELECT 5 AS n"));
            // A row the DELETE would have removed, committed since it read `e`.
            ok(lake.execute("INSERT INTO 'e' VALUES (1)"));
            failsWith(session.execute("COMMIT"), Kind.CONFLICT, "");
        }
        assertEquals(1, versions("d"));
        assertEquals(2, versions("e"));
        assertEquals(before, metadata());
        assertEquals(1, data("d"));
        assertEquals(Kind.MISSING, read(lake::execute, "SELECT n FROM t"));
        assertTrue(pending().isEmpty());
        // The transaction's locks are free.
        ok(lake.execute("INSERT INTO 'd' VALUES (9)"));
    }

    @Test
    void testAnEngineNameThatVotesNoLeavesTheLakeUnchanged() throws IOException {
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("INSERT INTO 'd' VALUES (2)"));
            ok(session.execute("INSERT INTO m VALUES (3)"));
            ok(lake.execute("INSERT INTO m VALUES (4)"));
            failsWith(session.execute("COMMIT"), Kind.CONFLICT, "Another session changed m");
        }
        assertEquals(1, versions("d"));
        assertEquals(1, data("d"));
        assertEquals(List.of(2L, 4L), read(lake::execute, "SELECT n FROM m ORDER BY n"));
        assertTrue(pending().isEmpty());
    }

    @Test
    void testTheStepsFollowTheProtocol() {
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("INSERT INTO 'e' VALUES (2)"));
            ok(session.execute("INSERT INTO 'd' VALUES (2)"));
            ok(session.execute("COPY (SELECT 7 AS n) TO 'out.csv'"));
            ok(session.execute("CREATE TABLE t AS SELECT 5 AS n"));
            log.clear();
            ok(session.execute("COMMIT"));
        }
        final var keys = List.of(at("d").toString(), at("e").toString(), at("out.csv").toString());
        assertEquals(List.of("intend", "lock " + String.join(",", keys), "prepare", "decide committed", "applied "
                + keys.get(0), "applied " + keys.get(1), "applied " + keys.get(2), "finish"), log.steps().stream()
                        .filter(step -> !step.equals("renew")).toList());
        assertEquals(List.of(5L), read(lake::execute, "SELECT n FROM t"));
    }

    @Test
    void testAnEngineOnlyTransactionWritesNoRecord() {
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("CREATE TABLE t AS SELECT 5 AS n"));
            log.clear();
            ok(session.execute("COMMIT"));
        }
        assertEquals(List.of(), log.steps());
    }

    @Test
    void testTheDeadlineIsCheckedBeforeTheDecision() throws IOException {
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("INSERT INTO 'd' VALUES (2)"));
            ok(session.execute("INSERT INTO 'e' VALUES (2)"));
            log.pause("prepare", Duration.ofMillis(1500));
            failsWith(session.execute("COMMIT", List.of(), ScanOptions.defaults(), Duration.ofMillis(1000)),
                    Kind.TIMEOUT, "");
        }
        assertFalse(log.steps().contains("decide committed"));
        assertEquals(1, versions("d"));
        assertEquals(1, versions("e"));
    }

    @Test
    void testADeadlinePassedAfterTheDecisionLetsTheCommitsFinish() throws IOException {
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("INSERT INTO 'd' VALUES (2)"));
            ok(session.execute("INSERT INTO 'e' VALUES (2)"));
            ok(session.execute("INSERT INTO m VALUES (3)"));
            log.pause("decide", Duration.ofMillis(1500));
            ok(session.execute("COMMIT", List.of(), ScanOptions.defaults(), Duration.ofMillis(1000)));
        }
        assertEquals(2, versions("d"));
        assertEquals(2, versions("e"));
        assertEquals("finish", log.steps().getLast());
        assertEquals(List.of(2L, 3L), read(lake::execute, "SELECT n FROM m ORDER BY n"));
    }

    @Test
    void testACancelBeforeTheDecisionRollsBack() throws Exception {
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("INSERT INTO 'd' VALUES (2)"));
            log.pause("prepare", Duration.ofMillis(1500));
            final var committing = CompletableFuture.supplyAsync(() -> session.execute("COMMIT"));
            Thread.sleep(300);
            lake.cancel();
            failsWith(committing.get(), Kind.CANCELLED, "");
        }
        assertFalse(log.steps().contains("decide committed"));
        assertEquals(1, versions("d"));
        assertEquals(1, data("d"));
    }

    @Test
    void testALogThatThrowsAfterTheDecisionKeepsTheCommit() {
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("INSERT INTO 'd' VALUES (2)"));
            ok(session.execute("INSERT INTO m VALUES (3)"));
            log.stopped(() -> {
                throw new IllegalStateException("storage threw");
            });
            // The decision holds: what is not recorded is left to recovery.
            ok(session.execute("COMMIT"));
            log.stopped(null);
        }
        assertEquals(List.of(2L, 3L), read(sql -> lake.execute(sql, ScanOptions.defaults(), Duration.ofMillis(500)),
                "SELECT n FROM m ORDER BY n"));
        assertEquals(List.of(1L, 2L), read(lake::execute, "SELECT n FROM 'd' ORDER BY n"));
    }

    @Test
    void testADecisionWhoseAnswerIsLostStillCommits() throws IOException {
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("INSERT INTO 'd' VALUES (2)"));
            ok(session.execute("INSERT INTO m VALUES (3)"));
            // The decision is written, but its answer is lost: the decision written first holds.
            log.lose();
            ok(session.execute("COMMIT"));
        }
        assertEquals(2, versions("d"));
        assertEquals(List.of(2L, 3L), read(lake::execute, "SELECT n FROM m ORDER BY n"));
        assertTrue(pending().isEmpty());
    }

    @Test
    void testADecisionWhoseTwoAnswersAreLostIsIndeterminateUntilRecovered() throws IOException {
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("INSERT INTO 'd' VALUES (2)"));
            ok(session.execute("INSERT INTO m VALUES (3)"));
            // Both COMMITTED and the fallback ABORTED are written, but neither answer arrives.
            log.lose(2);
            failsWith(session.execute("COMMIT"), Kind.INDETERMINATE, "may or may not have committed");
        }
        // The held name is not served from a catalog that may be wrong.
        assertEquals(Kind.INDETERMINATE, read(lake::execute, "SELECT n FROM m ORDER BY n"));
        failsWith(lake.execute("CREATE OR REPLACE TABLE m AS SELECT 9 AS n"), Kind.INDETERMINATE, "");
        ok(lake.recover());
        assertEquals(List.of(2L, 3L), read(lake::execute, "SELECT n FROM m ORDER BY n"));
        assertEquals(2, versions("d"));
        assertTrue(pending().isEmpty());
    }

    @Test
    void testADecisionNeverWrittenIsDroppedOnRecovery() throws IOException {
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("INSERT INTO 'd' VALUES (2)"));
            ok(session.execute("INSERT INTO m VALUES (3)"));
            // Neither decision is written.
            log.refuse(2);
            failsWith(session.execute("COMMIT"), Kind.INDETERMINATE, "may or may not have committed");
        }
        ok(lake.recover());
        assertEquals(List.of(2L), read(lake::execute, "SELECT n FROM m ORDER BY n"));
        assertEquals(1, versions("d"));
        assertEquals(List.of(), staged());
    }

    @Test
    void testADecisionStillUnknownStaysHeld() throws IOException {
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("INSERT INTO 'd' VALUES (2)"));
            ok(session.execute("INSERT INTO m VALUES (3)"));
            log.refuse(3);
            failsWith(session.execute("COMMIT"), Kind.INDETERMINATE, "");
        }
        ok(lake.recover());
        assertEquals(Kind.INDETERMINATE, read(lake::execute, "SELECT n FROM m ORDER BY n"));
        ok(lake.recover());
        assertEquals(List.of(2L), read(lake::execute, "SELECT n FROM m ORDER BY n"));
    }

    @Test
    void testADecisionPastTheDeadlineIsWaitedForWithinTheGrace() throws IOException {
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("INSERT INTO 'd' VALUES (2)"));
            ok(session.execute("INSERT INTO m VALUES (3)"));
            // The decision is written, then its answer stalls past the deadline and the grace after it.
            log.pause("decide", SQLEngine.GRACE.plusSeconds(2));
            final var started = System.nanoTime();
            failsWith(session.execute("COMMIT", List.of(), ScanOptions.defaults(), Duration.ofMillis(500)),
                    Kind.INDETERMINATE, "did not answer");
            final var waited = Duration.ofNanos(System.nanoTime() - started);
            assertTrue(waited.compareTo(SQLEngine.GRACE) >= 0, "answered before the grace: " + waited);
            assertTrue(waited.compareTo(SQLEngine.GRACE.plusSeconds(2)) < 0, "waited for the stall: " + waited);
            log.pause(null, null);
        }
        // The statement after waits for the engine lock the late decision holds, so it sees the swap.
        assertEquals(List.of(2L, 3L), read(lake::execute, "SELECT n FROM m ORDER BY n"));
        // Disposal waits for the late apply.
        ok(lake.dispose(Duration.ofSeconds(30)));
        assertEquals(2, versions("d"));
        assertTrue(pending().isEmpty());
    }

    @Test
    void testAFailedRecoveryListingStopsTheCommitBeforeItsIntent() throws IOException {
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("INSERT INTO 'd' VALUES (2)"));
            log.clear();
            log.broken();
            failsWith(session.execute("COMMIT"), Kind.IO, "listing failed");
        }
        assertFalse(log.steps().contains("intend"));
        assertEquals(1, versions("d"));
    }

    @Test
    void testAFailedRecoveryListingStopsAnAutocommitWrite() throws IOException {
        log.clear();
        log.broken();
        failsWith(lake.execute("INSERT INTO 'd' VALUES (2)"), Kind.IO, "listing failed");
        assertFalse(log.steps().contains("intend"));
        assertEquals(1, versions("d"));
    }

    @Test
    void testDisposeTimesOutWhileASessionCallIsInFlight() throws Exception {
        final var session = lake.session();
        ok(session.execute("BEGIN"));
        ok(session.execute("INSERT INTO 'd' VALUES (2)"));
        final var prepared = new CountDownLatch(1);
        log.reached("prepare", prepared);
        log.pause("prepare", Duration.ofSeconds(2));
        final var commit = CompletableFuture.supplyAsync(() -> session.execute("COMMIT"));
        try {
            assertTrue(prepared.await(5, TimeUnit.SECONDS), "the commit did not reach prepare");
            final var started = System.nanoTime();
            failsWith(lake.dispose(Duration.ofMillis(100)), Kind.TIMEOUT, "session");
            final var waited = Duration.ofNanos(System.nanoTime() - started);
            assertTrue(waited.compareTo(Duration.ofSeconds(1)) < 0, "dispose waited " + waited);
        } finally {
            log.pause(null, null);
            log.reached(null, null);
        }
        ok(commit.get(10, TimeUnit.SECONDS));
        // A second disposal finishes what the first left.
        ok(lake.dispose(Duration.ofSeconds(10)));
        assertEquals(2, versions("d"));
        assertTrue(pending().isEmpty());
    }

    @Test
    void testAQueuedSessionCallTimesOutAndNeverRuns() throws Exception {
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("INSERT INTO 'd' VALUES (2)"));
            final var prepared = new CountDownLatch(1);
            log.reached("prepare", prepared);
            log.pause("prepare", Duration.ofSeconds(2));
            final var commit = CompletableFuture.supplyAsync(() -> session.execute("COMMIT"));
            assertTrue(prepared.await(5, TimeUnit.SECONDS), "the commit did not reach prepare");
            log.reached(null, null);
            failsWith(session.execute("INSERT INTO m VALUES (9)", List.of(), ScanOptions.defaults(), Duration
                    .ofMillis(200)), Kind.TIMEOUT, "earlier call of the session");
            log.pause(null, null);
            ok(commit.get(10, TimeUnit.SECONDS));
        }
        assertEquals(List.of(2L), read(lake::execute, "SELECT n FROM m ORDER BY n"));
    }

    @Test
    void testASessionMadeDuringDisposeIsClosedOrRefused() throws Exception {
        final var made = new ConcurrentLinkedQueue<Session>();
        final var start = new CountDownLatch(1);
        final var maker = CompletableFuture.runAsync(() -> {
            try {
                start.await();
            } catch (final InterruptedException error) {
                Thread.currentThread().interrupt();
                return;
            }
            for (var i = 0; i < 2000; i++) {
                try {
                    made.add(lake.session());
                } catch (final IllegalStateException error) {
                    return;
                }
            }
        });
        start.countDown();
        ok(lake.dispose(Duration.ofSeconds(10)));
        maker.get(10, TimeUnit.SECONDS);
        // Every session made before the disposal was closed by it, so none reaches the disposed engine.
        for (final var session : made) {
            failsWith(session.execute("SELECT 1"), Kind.INVALID, "the session is closed");
        }
    }

    @Test
    void testRollbackLeavesEveryTableAtItsPin() throws IOException {
        final var before = metadata();
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("INSERT INTO 'd' VALUES (2)"));
            ok(session.execute("INSERT INTO 'ice' VALUES (4)"));
            ok(session.execute("COPY (SELECT 7 AS n) TO 'out.csv'"));
            ok(session.execute("ROLLBACK"));
        }
        assertEquals(1, versions("d"));
        assertEquals(before, metadata());
        assertEquals(1, data("d"));
        assertTrue(log.steps().isEmpty());
        assertEquals(List.of(), staged());
        assertFalse(Files.exists(directory.resolve("out.csv")));
    }

    @Test
    void testACopyToLandsOnlyAtCommit() throws IOException {
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("INSERT INTO 'd' VALUES (2)"));
            ok(session.execute("COPY (SELECT 7 AS n) TO 'out.csv'"));
            assertFalse(Files.exists(directory.resolve("out.csv")));
            ok(session.execute("COMMIT"));
        }
        assertEquals("n\n7", Files.readString(directory.resolve("out.csv")));
        assertEquals(2, versions("d"));
        assertEquals(List.of(), staged());
    }

    @Test
    void testACopyToIsGoneAfterANoVote() throws IOException {
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("DELETE FROM 'd' WHERE n = 1"));
            ok(session.execute("COPY (SELECT 7 AS n) TO 'out.csv'"));
            ok(lake.execute("INSERT INTO 'd' VALUES (1)"));
            failsWith(session.execute("COMMIT"), Kind.CONFLICT, "");
        }
        assertFalse(Files.exists(directory.resolve("out.csv")));
        assertEquals(List.of(), staged());
    }

    @Test
    void testTheLaterOfTwoCopiesIsOneParticipant() throws IOException {
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("COPY (SELECT 1 AS n) TO 'out.csv'"));
            ok(session.execute("COPY (SELECT 2 AS n) TO 'out.csv'"));
            log.clear();
            ok(session.execute("COMMIT"));
        }
        final var key = at("out.csv").toString();
        assertEquals(List.of("intend", "lock " + key, "prepare", "decide committed", "applied " + key, "finish"),
                log.steps().stream().filter(step -> !step.equals("renew")).toList());
        assertEquals("n\n2", Files.readString(directory.resolve("out.csv")));
        assertEquals(List.of(), staged());
    }

    @Test
    void testAFileOnlyTransactionCommitsThroughTheLog() throws IOException {
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("COPY (SELECT 7 AS n) TO 'out.csv'"));
            log.clear();
            ok(session.execute("COMMIT"));
        }
        final var key = at("out.csv").toString();
        assertEquals(List.of("intend", "lock " + key, "prepare", "decide committed", "applied " + key, "finish"),
                log.steps().stream().filter(step -> !step.equals("renew")).toList());
        assertEquals("n\n7", Files.readString(directory.resolve("out.csv")));
        assertEquals(List.of(), staged());
    }

    @Test
    void testAConflictingCommitBlocksTheTable() throws IOException {
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("UPDATE 'd' SET n = n * 10"));
            ok(session.execute("INSERT INTO 'e' VALUES (2)"));
            // A writer outside the log, taking no lock, takes the version the transaction's commit of `d` was for.
            log.decided(() -> ok(new DeltaWriter(DeltaOptions.builder().mode(DeltaWriteMode.OVERWRITE)
                    .coordinator(DeltaCoordinator.filesystem(3)).build())
                    .write(new LocalStorage(), at("d"), rows("d", 7L))));
            failsWith(session.execute("COMMIT"), Kind.INDETERMINATE, at("d").toString());
        }
        // The other table is committed; `d` holds the outside commit only.
        assertEquals(2, versions("e"));
        assertEquals(2, versions("d"));
        assertEquals(List.of(7L), read(lake::execute, "SELECT n FROM 'd'"));
        final var logged = pending().getFirst();
        assertEquals(1, pending().size());
        assertEquals(Decision.COMMITTED, logged.decision().orElseThrow());
        assertEquals(Set.of(at("d").toString()), logged.blocked());
    }

    @Test
    void testAPlainCommitTakesTheTablesLock() throws IOException {
        final var key = at("d").toString();
        ok(log.intend("holder", Map.of()));
        ok(log.lock("holder", List.of(key)));
        Files.writeString(directory.resolve("in.csv"), "n\n3\n");
        for (final var sql : List.of("INSERT INTO 'd' VALUES (2)", "DELETE FROM 'd'", "COPY 'd' FROM 'in.csv'")) {
            failsWith(lake.execute(sql, ScanOptions.defaults(), Duration.ofMillis(300)), Kind.TIMEOUT,
                    "while waiting for the lock of " + key);
        }
        ok(log.finish("holder"));
        ok(lake.execute("INSERT INTO 'd' VALUES (2)"));
        // Its lock is released with its commit.
        assertTrue(pending().isEmpty());
        assertEquals(2, versions("d"));
        assertEquals(List.of(1L, 2L), read(lake::execute, "SELECT n FROM 'd' ORDER BY n"));
    }

    @Test
    void testAnInsertThatReadsItsTargetIsNoBlindAppend() throws IOException {
        ok(lake.execute("CREATE VIEW vd AS SELECT n + 20 AS n FROM 'd'"));
        ok(lake.execute("CREATE VIEW vm AS SELECT n + 40 AS n FROM m"));
        for (final var pair : List.of(Map.entry("INSERT INTO 'd' SELECT n FROM m", true), Map.entry(
                "INSERT INTO 'd' SELECT n + 10 FROM 'd'", false),
                Map.entry("INSERT INTO 'd' SELECT n FROM vd",
                        false),
                Map.entry("INSERT INTO 'd' WITH c AS (SELECT n + 30 AS n FROM 'd') SELECT n FROM c",
                        false),
                Map.entry("INSERT INTO 'd' SELECT n FROM vm", true))) {
            try (var session = lake.session()) {
                ok(session.execute("BEGIN"));
                ok(session.execute(pair.getKey()));
                ok(session.execute("COMMIT"));
            }
            assertEquals(pair.getValue(), blind(), pair.getKey());
        }
    }

    @Test
    void testACopyFromAFileInsideItsTableIsNoBlindAppend() throws IOException {
        Files.writeString(directory.resolve("in.csv"), "n\n5\n");
        Files.writeString(directory.resolve("d/in.csv"), "n\n6\n");
        Files.writeString(directory.resolve("e/in.csv"), "n\n7\n");
        // A file inside the table was read from it; one beside it, or in another table, was not.
        for (final var pair : List.of(Map.entry("COPY 'd' FROM 'in.csv'", true), Map.entry(
                "COPY 'd' FROM 'd/in.csv'", false), Map.entry("COPY 'd' FROM 'e/in.csv'", true))) {
            try (var session = lake.session()) {
                ok(session.execute("BEGIN"));
                ok(session.execute(pair.getKey()));
                ok(session.execute("COMMIT"));
            }
            assertEquals(pair.getValue(), blind(), pair.getKey());
        }
        assertEquals(List.of(1L, 5L, 6L, 7L), read(lake::execute, "SELECT n FROM 'd' ORDER BY n"));
    }
}

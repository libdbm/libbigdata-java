package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.format.delta.DeltaLog.Action;
import com.libdbm.bigdata.format.delta.DeltaLog.Add;
import com.libdbm.bigdata.format.delta.DeltaLog.Metadata;
import com.libdbm.bigdata.format.delta.DeltaLog.Protocol;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.LocalCatalog;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.internal.StorageInternals;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The commit coordinators ({@link DeltaCoordinator}), with hand-built actions: retries then CONFLICT, a lost
 * race retried at the next version, a build Err not retried, the lock taken and its timeout, the catalog's record and a
 * registry failure after the publish, and each off-local refusal. Then, through the writer, claims and conflicts, the
 * coordinator boundary, a registry failure after the publish being INDETERMINATE, and a shared local registry.
 */
@Timeout(60)
class CoordinatorTests {

    private static final Location ROOT = Location.parse("mem://test/table").value();

    private static final Metadata TABLE = new Metadata("t", null, "{\"type\":\"struct\",\"fields\":[]}", List.of(),
            Map.of(), null);

    @TempDir
    Path directory;

    /**
     * A build step recording each version it is asked for: version 0 creates the table, later ones add a file.
     */
    private static DeltaCoordinator.Build build(final List<Long> asked) {
        return version -> {
            asked.add(version);
            final var add = new Add("part-" + version, Map.of(), 1, 0, true, null, null);
            return Result.ok(version == 0 ? List.<Action>of(new Protocol(1, 2, null, null), TABLE, add)
                    : List.<Action>of(add));
        };
    }

    /**
     * The parquet files under {@code root} in {@code storage}.
     */
    private static long parts(final Storage storage, final Location root) {
        try (var entries = storage.list(root, true)) {
            return entries.map(Result::value).filter(entry -> entry.location().name().endsWith(".parquet")).count();
        }
    }

    private Location local() {
        return Location.file(directory.resolve("t").toString());
    }

    @Test
    void testRetriesThenConflict() {
        final Fault fault = (operation, location) -> operation == Fault.Operation.PUBLISH
                ? Optional.of(new Fault.Injection(new ErrorDetails(Kind.CONFLICT, "taken"), false))
                : Optional.empty();
        final var log = new DeltaLog(new MemoryStorage(fault), ROOT);
        final var asked = new ArrayList<Long>();
        final var error = failsWith(DeltaCoordinator.filesystem(2).commit(log, build(asked), "append"),
                Kind.CONFLICT);
        assertEquals("Delta append aborted after 2 commit conflicts on mem://test/table; the last: Delta commit 0 "
                + "already claimed by a concurrent writer (taken)", error.message());
        assertEquals(List.of(0L, 0L, 0L), asked);
    }

    @Test
    void testALostRaceRetriesAtTheNextVersion() {
        final var storage = new MemoryStorage();
        final var log = new DeltaLog(storage, ROOT);
        final var asked = new ArrayList<Long>();
        final var rival = build(new ArrayList<>());
        // The first build lets a concurrent writer take version 0 before this one publishes it.
        final DeltaCoordinator.Build racing = version -> {
            if (asked.isEmpty()) {
                ok(new DeltaLog(storage, ROOT).commit(0, ok(rival.actions(0))));
            }
            return build(asked).actions(version);
        };
        assertEquals(1L, ok(DeltaCoordinator.filesystem(16).commit(log, racing, "append")));
        assertEquals(List.of(0L, 1L), asked);
        assertEquals(List.of(0L, 1L), ok(log.versions()));
    }

    @Test
    void testABuildErrIsNotRetried() {
        final var log = new DeltaLog(new MemoryStorage(), ROOT);
        final var calls = new ArrayList<Long>();
        final DeltaCoordinator.Build failing = version -> {
            calls.add(version);
            return Result.fail(Kind.SCHEMA, "mismatch");
        };
        failsWith(DeltaCoordinator.filesystem(16).commit(log, failing, "append"), Kind.SCHEMA, "mismatch");
        assertEquals(List.of(0L), calls);
        assertFalse(ok(log.exists()));
    }

    @Test
    void testAnIndeterminatePublishIsNotRetried() {
        final Fault fault = (operation, location) -> operation == Fault.Operation.PUBLISH
                ? Optional.of(new Fault.Injection(new ErrorDetails(Kind.INDETERMINATE, "lost reply"), true))
                : Optional.empty();
        final var log = new DeltaLog(new MemoryStorage(fault), ROOT);
        final var asked = new ArrayList<Long>();
        failsWith(DeltaCoordinator.filesystem(16).commit(log, build(asked), "append"), Kind.INDETERMINATE);
        assertEquals(List.of(0L), asked);
    }

    @Test
    void testSequentialCommitsAdvanceContiguously() {
        final var log = new DeltaLog(new MemoryStorage(), ROOT);
        final var asked = new ArrayList<Long>();
        for (var i = 0L; i < 3; i++) {
            assertEquals(i, ok(DeltaCoordinator.filesystem(16).commit(log, build(asked), "append")));
        }
        assertEquals(List.of(0L, 1L, 2L), ok(log.versions()));
    }

    @Test
    void testTheLockedCoordinatorCommitsUnderTheLock() {
        final var log = new DeltaLog(new LocalStorage(), local());
        final var coordinator = DeltaCoordinator.locked(DeltaCoordinator.filesystem(16), null);
        assertEquals(0L, ok(coordinator.commit(log, build(new ArrayList<>()), "append")));
        assertEquals(1L, ok(coordinator.commit(log, build(new ArrayList<>()), "append")));
        assertTrue(Files.exists(directory.resolve("t/_delta_log/_commit.lock")));
    }

    @Test
    void testTheLockTimeoutIsHonoured() throws Exception {
        final var log = new DeltaLog(new LocalStorage(), local());
        final var lock = local().child("_delta_log").value().child("_commit.lock").value();
        final var held = new CountDownLatch(1);
        final var release = new CountDownLatch(1);
        try (var executor = Executors.newSingleThreadExecutor()) {
            final var holder = executor.submit(() -> StorageInternals.access().lock(lock, null, () -> {
                held.countDown();
                try {
                    release.await(30, TimeUnit.SECONDS);
                } catch (final InterruptedException error) {
                    Thread.currentThread().interrupt();
                }
                return Result.ok(null);
            }));
            assertTrue(held.await(10, TimeUnit.SECONDS));
            final var asked = new ArrayList<Long>();
            final var started = System.nanoTime();
            failsWith(DeltaCoordinator.locked(DeltaCoordinator.filesystem(16), Duration.ofMillis(100))
                    .commit(log, build(asked), "append"), Kind.TIMEOUT);
            assertTrue(System.nanoTime() - started < TimeUnit.SECONDS.toNanos(10));
            assertEquals(List.of(), asked);
            release.countDown();
            ok(holder.get());
        }
    }

    @Test
    void testTheCatalogRecordsEachVersion() {
        final var catalog = new LocalCatalog(Location.file(directory.resolve("registry.json").toString()));
        final var log = new DeltaLog(new LocalStorage(), local());
        final var coordinator = DeltaCoordinator.catalog(catalog, DeltaCoordinator.filesystem(16));
        assertEquals(0L, ok(coordinator.commit(log, build(new ArrayList<>()), "append")));
        assertEquals(0L, ok(catalog.lookup(local().toString())).orElseThrow().version());
        assertEquals(1L, ok(coordinator.commit(log, build(new ArrayList<>()), "append")));
        assertEquals(1L, ok(catalog.lookup(local().toString())).orElseThrow().version());
    }

    @Test
    void testARegistryFailureAfterThePublishIsIndeterminate() throws Exception {
        // A directory at the registry path: the body runs, then the move into place fails after the publish.
        Files.createDirectories(directory.resolve("registry.json/inner"));
        final var catalog = new LocalCatalog(Location.file(directory.resolve("registry.json").toString()));
        final var log = new DeltaLog(new LocalStorage(), local());
        final var error = failsWith(DeltaCoordinator.catalog(catalog, DeltaCoordinator.filesystem(16))
                .commit(log, build(new ArrayList<>()), "append"), Kind.INDETERMINATE);
        assertEquals("Delta commit 0 outcome indeterminate: the commit may have landed (staged files retained; "
                + "resolve the log before any cleanup)", error.message());
        assertEquals(Kind.IO, ((ErrorDetails) error.cause()).kind());
        assertEquals(List.of(0L), ok(log.versions()));
    }

    @Test
    void testACatalogFailureBeforeThePublishIsNotIndeterminate() {
        final var catalog = new LocalCatalog(Location.file(directory.resolve("registry.json").toString()));
        final var log = new DeltaLog(new LocalStorage(), local());
        final DeltaCoordinator.Build failing = version -> Result.fail(Kind.SCHEMA, "mismatch");
        failsWith(DeltaCoordinator.catalog(catalog, DeltaCoordinator.filesystem(16)).commit(log, failing, "append"),
                Kind.SCHEMA);
    }

    private static void reserve(final LocalCatalog catalog, final String key, final String id) {
        ok(catalog.guarded(key, transaction -> {
            transaction.reserve(key, id, 0);
            return Result.ok(null);
        }));
    }

    @Test
    @Timeout(20)
    void testACommitToAReservedTableWaitsAndTimesOut() {
        final var catalog = new LocalCatalog(Location.file(directory.resolve("registry.json").toString()));
        final var log = new DeltaLog(new LocalStorage(), local());
        reserve(catalog, local().toString(), "tx1");
        final var asked = new ArrayList<Long>();
        failsWith(DeltaCoordinator.catalog(catalog, DeltaCoordinator.filesystem(16), Duration.ofMillis(200))
                .commit(log, build(asked), "append"), Kind.TIMEOUT,
                "The table " + local()
                        + " is reserved by transaction tx1, which neither committed nor aborted within PT0.2S: "
                        + "recovery of that transaction clears its reservation");
        assertEquals(List.of(), asked);
    }

    @Test
    @Timeout(20)
    void testACommitToAReservedTableTakesItOnceItIsCleared() throws InterruptedException {
        final var catalog = new LocalCatalog(Location.file(directory.resolve("registry.json").toString()));
        final var log = new DeltaLog(new LocalStorage(), local());
        final var key = local().toString();
        reserve(catalog, key, "tx1");
        final var clearing = Thread.ofVirtual().start(() -> {
            try {
                Thread.sleep(200);
            } catch (final InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            ok(catalog.guarded(key, transaction -> {
                transaction.unreserve(key);
                return Result.ok(null);
            }));
        });
        assertEquals(0L, ok(DeltaCoordinator.catalog(catalog, DeltaCoordinator.filesystem(16),
                Duration.ofSeconds(10)).commit(log, build(new ArrayList<>()), "append")));
        clearing.join();
        assertEquals(0L, ok(catalog.lookup(key)).orElseThrow().version());
    }

    @Test
    void testTheLocalOnlyCoordinatorsRefuseAnotherStorage() {
        final var log = new DeltaLog(new MemoryStorage(), ROOT);
        final var asked = new ArrayList<Long>();
        failsWith(DeltaCoordinator.locked(DeltaCoordinator.filesystem(16), null).commit(log, build(asked), "append"),
                Kind.UNSUPPORTED, "Delta commit coordination by a file lock needs a local table; mem://test/table is "
                        + "on mem storage");
        final var catalog = new LocalCatalog(Location.file(directory.resolve("registry.json").toString()));
        failsWith(DeltaCoordinator.catalog(catalog, DeltaCoordinator.filesystem(16)).commit(log, build(asked),
                "append"), Kind.UNSUPPORTED,
                "Delta commit coordination by a local catalog needs a local table; "
                        + "mem://test/table is on mem storage");
        assertEquals(List.of(), asked);
    }

    @Nested
    class CommitCoordinatorClaimsAndConflicts {

        @Test
        void testExhaustedRetriesReturnAConflict() {
            // Every publish after the first is lost.
            final var contended = new AtomicBoolean();
            final Fault fault = (operation, location) -> operation == Fault.Operation.PUBLISH && contended.get()
                    ? Optional.of(new Fault.Injection(new ErrorDetails(Kind.CONFLICT, "taken"), false))
                    : Optional.empty();
            final var storage = new MemoryStorage(fault);
            ok(new DeltaWriter(DeltaOptions.defaults()).write(storage, ROOT, WriterTests.only(1)));
            contended.set(true);
            failsWith(new DeltaWriter(DeltaOptions.builder().coordinator(DeltaCoordinator.filesystem(0)).build())
                    .write(storage, ROOT, WriterTests.only(2)), Kind.CONFLICT,
                    "Delta append aborted after 0 commit "
                            + "conflicts on mem://test/table; the last: Delta commit 1 already claimed by a "
                            + "concurrent writer (taken)");
            // Its data file is cleaned up rather than left as an orphan.
            assertEquals(1, parts(storage, ROOT));
        }
    }

    @Nested
    class DeltaCommitCoordinatorBoundary {

        @Test
        void testAnInjectedCoordinatorIsUsedForTheCommit() {
            final var commits = new AtomicInteger();
            final var inner = DeltaCoordinator.filesystem(16);
            final DeltaCoordinator probe = (log, build, label) -> {
                commits.incrementAndGet();
                return inner.commit(log, build, label);
            };
            ok(new DeltaWriter(DeltaOptions.builder().coordinator(probe).build()).write(LOCAL, local(),
                    WriterTests.only(1, 2, 3)));
            assertTrue(commits.get() > 0);
            // And the write is a real, readable commit.
            assertEquals(List.of(1L, 2L, 3L), FixtureTests.ids(FixtureTests.read(directory.resolve("t"), null)));
        }

        @Test
        void testSequentialWritesAdvanceVersionsContiguously() {
            final var writer = new DeltaWriter(DeltaOptions.defaults());
            for (final long id : List.of(1L, 2L, 3L)) {
                ok(writer.write(LOCAL, local(), WriterTests.only(id)));
            }
            assertEquals(List.of(0L, 1L, 2L), ok(new DeltaLog(LOCAL, local()).versions()));
        }
    }

    @Nested
    class RegistryFailureAfterPublishIsIndeterminate {

        @Test
        void testAPostPublishRegistryWriteFailureRetainsStagedData() throws Exception {
            // A directory at the registry path: the lock (a sibling) works and no registry file is read, so the body
            // runs, but the move into place fails after the commit has published. A move replaces an empty
            // directory, so this one holds an entry.
            Files.createDirectories(directory.resolve("registry.json/inner"));
            final var catalog = new LocalCatalog(Location.file(directory.resolve("registry.json").toString()));
            // Raw, the writer would take this for a failure before the publish and remove the staged files.
            failsWith(new DeltaWriter(DeltaOptions.builder().coordinator(DeltaCoordinator.catalog(catalog,
                    DeltaCoordinator.filesystem(16))).build()).write(LOCAL, local(), WriterTests.only(1, 2, 3)),
                    Kind.INDETERMINATE);
            // The commit published and its data files survive.
            assertEquals(List.of(0L), ok(new DeltaLog(LOCAL, local()).versions()));
            assertEquals(1, parts(LOCAL, local()));
            assertEquals(List.of(1L, 2L, 3L), FixtureTests.ids(FixtureTests.read(directory.resolve("t"), null)));
        }
    }

    @Nested
    class SharedLocalCASRegistry {

        @Test
        void testDeltaAndIcebergCommitThroughOneRegistry() {
            // The Delta half; the Iceberg half is format.iceberg.CommitCoordinatorTests'.
            final var registry = new LocalCatalog(Location.file(directory.resolve("catalog.json").toString()));
            final var writer = new DeltaWriter(DeltaOptions.builder().coordinator(DeltaCoordinator.catalog(registry,
                    DeltaCoordinator.filesystem(16))).build());
            ok(writer.write(LOCAL, local(), WriterTests.only(1)));
            ok(writer.write(LOCAL, local(), WriterTests.only(2)));
            assertEquals(List.of(1L, 2L), FixtureTests.ids(FixtureTests.read(directory.resolve("t"), null)));
            assertEquals(1L, ok(registry.lookup(local().toString())).orElseThrow().version());
        }
    }
}

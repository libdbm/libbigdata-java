package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.format.delta.DeltaLog.Action;
import com.libdbm.bigdata.format.delta.DeltaLog.Add;
import com.libdbm.bigdata.format.delta.DeltaLog.Metadata;
import com.libdbm.bigdata.format.delta.DeltaLog.Protocol;
import com.libdbm.bigdata.storage.CatalogTransaction;
import com.libdbm.bigdata.storage.LocalCatalog;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A Delta commit prepared through a coordinator ({@link DeltaCoordinator#prepare}): nothing is at the version until
 * it commits, a version that is not the next or one taken since is CONFLICT, a token resumes it, and the locked and
 * catalog coordinators hold their lock or reservation from prepare to commit or abort.
 */
@Timeout(60)
class PrepareTests {

    private static final Location ROOT = Location.parse("mem://test/table").value();

    private static final Metadata TABLE = new Metadata("t", null, "{\"type\":\"struct\",\"fields\":[]}", List.of(),
            Map.of(), null);

    private static final Map<String, Object> INFO = Map.of("operation", "TRANSACTION", "transaction", "tx1");

    @TempDir
    Path directory;

    private static List<Action> adds(final long version) {
        return List.of(new Add("part-" + version, Map.of(), 1, 0, true, null, null));
    }

    /**
     * A log at {@code root} holding version 0.
     */
    private static DeltaLog created(final Storage storage, final Location root) {
        final var log = new DeltaLog(storage, root);
        ok(log.commit(0, List.of(new Protocol(1, 2, null, null), TABLE)));
        return log;
    }

    private static String text(final Storage storage, final Location location) {
        final var input = ok(storage.open(location));
        try (input) {
            return new String(ok(input.read(0, (int) input.length())), StandardCharsets.UTF_8);
        }
    }

    private static long staged(final Storage storage, final Location root) {
        try (var entries = storage.list(root, true)) {
            return entries.map(Result::value).filter(entry -> entry.location().name().endsWith(".staged")).count();
        }
    }

    private Location local() {
        return Location.file(directory.resolve("t").toString());
    }

    private LocalCatalog catalog() {
        return new LocalCatalog(Location.file(directory.resolve("registry.json").toString()));
    }

    private static Optional<CatalogTransaction.Reservation> reservation(final LocalCatalog catalog,
            final Location root) {
        return ok(catalog.guarded(root.toString(), transaction -> Result.ok(transaction.reservation(root
                .toString()))));
    }

    @Test
    void testAPreparedCommitWritesNothingUntilItCommits() {
        final var storage = new MemoryStorage();
        final var log = created(storage, ROOT);
        final var prepared = ok(DeltaCoordinator.filesystem(3).prepare(log, 1, INFO, adds(1), "tx1"));
        assertEquals(List.of(0L), ok(new DeltaLog(storage, ROOT).versions()));
        ok(prepared.commit());
        ok(prepared.commit());
        assertEquals(List.of(0L, 1L), ok(log.versions()));
        final var first = text(storage, prepared.location()).lines().findFirst().orElseThrow();
        assertTrue(first.contains("\"transaction\":\"tx1\""), first);
        assertTrue(first.contains("\"operation\":\"TRANSACTION\""), first);
        assertTrue(first.contains("\"timestamp\""), first);
        assertEquals(0, staged(storage, ROOT));
    }

    @Test
    void testAnAbortLeavesNothing() {
        final var storage = new MemoryStorage();
        final var log = created(storage, ROOT);
        final var prepared = ok(DeltaCoordinator.filesystem(3).prepare(log, 1, INFO, adds(1), "tx1"));
        ok(prepared.abort());
        assertEquals(List.of(0L), ok(log.versions()));
        assertEquals(0, staged(storage, ROOT));
    }

    @Test
    void testAVersionThatIsNotTheNextConflicts() {
        final var log = created(new MemoryStorage(), ROOT);
        final var error = failsWith(DeltaCoordinator.filesystem(3).prepare(log, 2, INFO, adds(2), "tx1"),
                Kind.CONFLICT);
        assertEquals("Delta version 2 of mem://test/table is not its next, 1", error.message());
    }

    @Test
    void testAVersionTakenSinceConflicts() {
        final var storage = new MemoryStorage();
        final var log = created(storage, ROOT);
        final var prepared = ok(DeltaCoordinator.filesystem(3).prepare(log, 1, INFO, adds(1), "tx1"));
        ok(new DeltaLog(storage, ROOT).commit(1, adds(9)));
        failsWith(prepared.commit(), Kind.CONFLICT);
        assertTrue(text(storage, prepared.location()).contains("part-9"));
    }

    @Test
    void testAResumedCommitLands() {
        final var storage = new MemoryStorage();
        final var log = created(storage, ROOT);
        final var token = ok(DeltaCoordinator.filesystem(3).prepare(log, 1, INFO, adds(1), "tx1")).token();
        final var fresh = new DeltaLog(storage, ROOT);
        ok(ok(DeltaCoordinator.filesystem(3).resume(fresh, token)).commit());
        assertEquals(List.of(0L, 1L), ok(fresh.versions()));
    }

    @Test
    void testALockedCommitHoldsTheLockUntilItCommits() {
        final var storage = new LocalStorage();
        final var log = created(storage, local());
        final var locked = DeltaCoordinator.locked(DeltaCoordinator.filesystem(3), Duration.ofMillis(50));
        final var prepared = ok(locked.prepare(log, 1, INFO, adds(1), "tx1"));
        failsWith(locked.commit(new DeltaLog(storage, local()), version -> Result.ok(adds(version)), "append"),
                Kind.TIMEOUT);
        ok(prepared.commit());
        assertEquals(2L, ok(locked.commit(new DeltaLog(storage, local()), version -> Result.ok(adds(version)),
                "append")));
    }

    @Test
    void testALockedAbortReleasesTheLock() {
        final var storage = new LocalStorage();
        final var log = created(storage, local());
        final var locked = DeltaCoordinator.locked(DeltaCoordinator.filesystem(3), Duration.ofMillis(50));
        ok(ok(locked.prepare(log, 1, INFO, adds(1), "tx1")).abort());
        assertEquals(1L, ok(locked.commit(new DeltaLog(storage, local()), version -> Result.ok(adds(version)),
                "append")));
    }

    @Test
    void testACatalogCommitReservesTheTable() {
        final var storage = new LocalStorage();
        final var log = created(storage, local());
        final var catalog = catalog();
        final var coordinator = DeltaCoordinator.catalog(catalog, DeltaCoordinator.filesystem(3));
        final var prepared = ok(coordinator.prepare(log, 1, INFO, adds(1), "tx1"));
        assertEquals(new CatalogTransaction.Reservation("tx1", 1), reservation(catalog, local()).orElseThrow());
        assertEquals(1L, prepared.token().get("version"));
        ok(prepared.commit());
        assertEquals(Optional.empty(), reservation(catalog, local()));
        assertEquals(Optional.of(1L), ok(catalog.guarded(local().toString(),
                transaction -> Result.ok(transaction.version(local().toString())))));
    }

    @Test
    void testACatalogAbortClearsTheReservation() {
        final var storage = new LocalStorage();
        final var log = created(storage, local());
        final var catalog = catalog();
        final var coordinator = DeltaCoordinator.catalog(catalog, DeltaCoordinator.filesystem(3));
        ok(ok(coordinator.prepare(log, 1, INFO, adds(1), "tx1")).abort());
        assertEquals(Optional.empty(), reservation(catalog, local()));
        assertEquals(List.of(0L), ok(log.versions()));
    }

    @Test
    void testAResumedCatalogCommitTakesTheReservationAgain() {
        final var storage = new LocalStorage();
        final var log = created(storage, local());
        final var catalog = catalog();
        final var coordinator = DeltaCoordinator.catalog(catalog, DeltaCoordinator.filesystem(3));
        final var prepared = ok(coordinator.prepare(log, 1, INFO, adds(1), "tx1"));
        final var token = prepared.token();
        // The process that prepared it ends: its reservation stays, and a new coordinator resumes it.
        final var resumed = ok(DeltaCoordinator.catalog(catalog, DeltaCoordinator.filesystem(3))
                .resume(new DeltaLog(storage, local()), token));
        assertEquals("tx1", reservation(catalog, local()).orElseThrow().id());
        ok(resumed.commit());
        assertEquals(Optional.empty(), reservation(catalog, local()));
        assertEquals(List.of(0L, 1L), ok(new DeltaLog(storage, local()).versions()));
    }

    @Test
    void testACatalogTokenWithoutAVersionIsInvalid() {
        final var storage = new LocalStorage();
        final var log = created(storage, local());
        failsWith(DeltaCoordinator.catalog(catalog(), DeltaCoordinator.filesystem(3)).resume(log, Map.of("id", "x")),
                Kind.INVALID);
    }

    @Test
    void testACustomCoordinatorCannotPrepare() {
        final DeltaCoordinator custom = (log, build, label) -> Result.ok(0L);
        final var log = created(new MemoryStorage(), ROOT);
        failsWith(custom.prepare(log, 1, INFO, adds(1), "tx1"), Kind.UNSUPPORTED);
        failsWith(custom.resume(log, Map.of()), Kind.UNSUPPORTED);
    }

    @Test
    void testALockedCoordinatorOffLocalStorageIsUnsupported() {
        final var log = created(new MemoryStorage(), ROOT);
        failsWith(DeltaCoordinator.locked(DeltaCoordinator.filesystem(3), null).prepare(log, 1, INFO, adds(1), "tx1"),
                Kind.UNSUPPORTED);
    }
}

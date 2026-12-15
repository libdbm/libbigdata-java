package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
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
import java.util.Map;
import java.util.Optional;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * Iceberg metadata prepared through a backend ({@link IcebergBackend#prepare}): nothing is at the version's name until
 * it commits, a version that is not the next or one taken since is CONFLICT, a token resumes it, the locked and
 * catalog backends hold their lock or reservation from prepare to commit or abort, and the backend of one named file
 * refuses.
 */
@Timeout(60)
class PrepareTests {

    private static final Location MEMORY = Location.parse("mem://test/table").value();

    private static final IcebergBackend.Retries QUICK = new IcebergBackend.Retries(16, Duration.ofMillis(1),
            Duration.ofMillis(1), null);

    @TempDir
    Path directory;

    /**
     * Readable version 2 metadata of no snapshot, its one column named {@code c<version>}.
     */
    private static String metadata(final Location root, final long version) {
        return "{\"format-version\":2,\"table-uuid\":\"00000000-0000-0000-0000-000000000000\",\"location\":\"" + root
                + "\",\"last-sequence-number\":0,\"last-updated-ms\":0,\"last-column-id\":1,\"current-schema-id\":0,"
                + "\"schemas\":[{\"type\":\"struct\",\"schema-id\":0,\"fields\":[{\"id\":1,\"name\":\"c" + version
                + "\",\"required\":false,\"type\":\"long\"}]}],\"default-spec-id\":0,\"partition-specs\":[{"
                + "\"spec-id\":0,\"fields\":[]}],\"last-partition-id\":999,\"properties\":{},"
                + "\"current-snapshot-id\":-1,\"snapshots\":[]}";
    }

    /**
     * Publishes version 0 at {@code root} through {@code backend}.
     */
    private static void created(final IcebergBackend backend, final Storage storage, final Location root) {
        assertEquals(0L, ok(backend.commit(storage, root, (previous, version) -> Result.ok(metadata(root, version)),
                false)));
    }

    private static long version(final IcebergBackend backend, final Storage storage, final Location root) {
        return ok(backend.current(storage, root, false)).orElseThrow().version();
    }

    private static boolean exists(final Storage storage, final Location root, final long version) {
        return ok(storage.stat(ok(root.child("metadata/v" + version + ".metadata.json")))).isPresent();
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
    void testAPreparedVersionIsPublishedOnlyByItsCommit() {
        final var storage = new MemoryStorage();
        final var backend = IcebergBackend.filesystem(QUICK);
        created(backend, storage, MEMORY);
        final var prepared = ok(backend.prepare(storage, MEMORY, 1, metadata(MEMORY, 1), "tx1"));
        assertEquals(1L, prepared.token().get("version"));
        assertEquals(0L, version(backend, storage, MEMORY));
        ok(prepared.commit());
        ok(prepared.commit());
        assertEquals(1L, version(backend, storage, MEMORY));
        final var hint = ok(storage.open(ok(MEMORY.child("metadata/version-hint.text"))));
        try (hint) {
            assertEquals("1", new String(ok(hint.read(0, (int) hint.length())), StandardCharsets.UTF_8));
        }
    }

    @Test
    void testAnAbortPublishesNothing() {
        final var storage = new MemoryStorage();
        final var backend = IcebergBackend.filesystem(QUICK);
        created(backend, storage, MEMORY);
        ok(ok(backend.prepare(storage, MEMORY, 1, metadata(MEMORY, 1), "tx1")).abort());
        assertEquals(0L, version(backend, storage, MEMORY));
        assertFalse(exists(storage, MEMORY, 1));
    }

    @Test
    void testAVersionThatIsNotTheNextConflicts() {
        final var storage = new MemoryStorage();
        final var backend = IcebergBackend.filesystem(QUICK);
        created(backend, storage, MEMORY);
        final var error = failsWith(backend.prepare(storage, MEMORY, 2, metadata(MEMORY, 2), "tx1"), Kind.CONFLICT);
        assertEquals("Iceberg metadata version 2 of mem://test/table is not its next, 1", error.message());
    }

    @Test
    void testAVersionTakenSinceConflicts() {
        final var storage = new MemoryStorage();
        final var backend = IcebergBackend.filesystem(QUICK);
        created(backend, storage, MEMORY);
        final var prepared = ok(backend.prepare(storage, MEMORY, 1, metadata(MEMORY, 1), "tx1"));
        // Another writer publishes different metadata at the version.
        assertEquals(1L, ok(backend.commit(storage, MEMORY, (previous, version) -> Result.ok(metadata(MEMORY, 9)),
                false)));
        failsWith(prepared.commit(), Kind.CONFLICT);
    }

    @Test
    void testAResumedVersionIsPublished() {
        final var storage = new MemoryStorage();
        final var backend = IcebergBackend.filesystem(QUICK);
        created(backend, storage, MEMORY);
        final var token = ok(backend.prepare(storage, MEMORY, 1, metadata(MEMORY, 1), "tx1")).token();
        ok(ok(IcebergBackend.filesystem(QUICK).resume(storage, MEMORY, token)).commit());
        assertEquals(1L, version(backend, storage, MEMORY));
    }

    @Test
    void testATokenWithoutAVersionIsInvalid() {
        failsWith(IcebergBackend.filesystem(QUICK).resume(new MemoryStorage(), MEMORY, Map.of("id", "tx1")),
                Kind.INVALID);
    }

    @Test
    void testALockedPrepareHoldsTheLockUntilItCommits() {
        final var storage = new LocalStorage();
        final var backend = IcebergBackend.locked(QUICK, Duration.ofMillis(50));
        created(backend, storage, local());
        final var prepared = ok(backend.prepare(storage, local(), 1, metadata(local(), 1), "tx1"));
        failsWith(backend.commit(storage, local(), (previous, version) -> Result.ok(metadata(local(), version)),
                false), Kind.TIMEOUT);
        ok(prepared.commit());
        assertEquals(2L, ok(backend.commit(storage, local(), (previous, version) -> Result.ok(metadata(local(),
                version)), false)));
    }

    @Test
    void testALockedAbortReleasesTheLock() {
        final var storage = new LocalStorage();
        final var backend = IcebergBackend.locked(QUICK, Duration.ofMillis(50));
        created(backend, storage, local());
        ok(ok(backend.prepare(storage, local(), 1, metadata(local(), 1), "tx1")).abort());
        assertEquals(1L, ok(backend.commit(storage, local(), (previous, version) -> Result.ok(metadata(local(),
                version)), false)));
    }

    @Test
    void testACatalogPrepareReservesTheTableAndItsCommitSwapsThePointer() {
        final var storage = new LocalStorage();
        final var catalog = catalog();
        final var backend = IcebergBackend.catalog(catalog, QUICK);
        created(backend, storage, local());
        final var prepared = ok(backend.prepare(storage, local(), 1, metadata(local(), 1), "tx1"));
        assertEquals(new CatalogTransaction.Reservation("tx1", 1), reservation(catalog, local()).orElseThrow());
        ok(prepared.commit());
        assertEquals(Optional.empty(), reservation(catalog, local()));
        final var entry = ok(catalog.lookup(local().toString())).orElseThrow();
        assertEquals(1L, entry.version());
        assertEquals(Optional.of("v1.metadata.json"), entry.pointer());
    }

    @Test
    void testACatalogAbortClearsTheReservation() {
        final var storage = new LocalStorage();
        final var catalog = catalog();
        final var backend = IcebergBackend.catalog(catalog, QUICK);
        created(backend, storage, local());
        ok(ok(backend.prepare(storage, local(), 1, metadata(local(), 1), "tx1")).abort());
        assertEquals(Optional.empty(), reservation(catalog, local()));
        assertEquals(0L, version(backend, storage, local()));
    }

    @Test
    void testAResumedCatalogPrepareTakesTheReservationAgain() {
        final var storage = new LocalStorage();
        final var catalog = catalog();
        created(IcebergBackend.catalog(catalog, QUICK), storage, local());
        final var token = ok(IcebergBackend.catalog(catalog, QUICK).prepare(storage, local(), 1,
                metadata(local(), 1), "tx1")).token();
        final var resumed = ok(IcebergBackend.catalog(catalog, QUICK).resume(storage, local(), token));
        assertEquals("tx1", reservation(catalog, local()).orElseThrow().id());
        ok(resumed.commit());
        assertEquals(Optional.empty(), reservation(catalog, local()));
        assertEquals(1L, version(IcebergBackend.catalog(catalog, QUICK), storage, local()));
    }

    @Test
    void testTheBackendOfANamedFileRefusesToPrepare() {
        final var storage = new MemoryStorage();
        final var backend = IcebergBackend.file(ok(MEMORY.child("metadata/v0.metadata.json")));
        failsWith(backend.prepare(storage, MEMORY, 1, metadata(MEMORY, 1), "tx1"), Kind.UNSUPPORTED);
        failsWith(backend.resume(storage, MEMORY, Map.of()), Kind.UNSUPPORTED);
    }

    @Test
    void testACustomBackendCannotPrepare() {
        final IcebergBackend custom = new IcebergBackend() {
            @Override
            public Result<Optional<IcebergMetadata>, ErrorDetails> current(
                    final Storage storage, final Location root, final boolean oversized) {
                return Result.ok(Optional.empty());
            }

            @Override
            public Result<Long, ErrorDetails> commit(final Storage storage,
                    final Location root, final Build build, final boolean oversized) {
                return Result.ok(0L);
            }
        };
        failsWith(custom.prepare(new MemoryStorage(), MEMORY, 0, "{}", "tx1"), Kind.UNSUPPORTED);
    }
}

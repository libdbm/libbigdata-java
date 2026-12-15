package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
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

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The backends' commit (the publish, its file lock and its catalog registry, each retrying on its own) over a
 * {@link IcebergBackend.Build} lambda: commits at contiguous versions, a lost publish retried at the next version, the
 * retries and the deadline exhausted, an indeterminate publish, another publish failure, a failing build and current
 * read, the version hint, the lock and its timeout, the catalog's pointer and a registry failure after the publish, and
 * each refusal off local storage.
 */
@Timeout(60)
class PublishingTests {

    private static final Location ROOT = Location.parse("mem://test/table").value();

    /**
     * Retries without waiting long, for tests.
     */
    private static final IcebergBackend.Retries FAST = new IcebergBackend.Retries(16, Duration.ofMillis(1),
            Duration.ofMillis(1), null);

    private static final IcebergBackend QUICK = IcebergBackend.filesystem(FAST);

    @TempDir
    Path directory;

    /**
     * A build step recording each version it is asked for and the version of the metadata it evolves.
     */
    private static IcebergBackend.Build build(final List<Long> asked, final List<Long> previous) {
        return (metadata, version) -> {
            asked.add(version);
            previous.add(metadata.map(IcebergMetadata::version).orElse(-1L));
            return Result.ok("{\"format-version\":2,\"n\":" + version + "}");
        };
    }

    private static IcebergBackend.Build build(final List<Long> asked) {
        return build(asked, new ArrayList<>());
    }

    private static Fault failing(final Fault.Operation operation, final Kind kind, final boolean applied) {
        return (attempted, location) -> attempted == operation
                ? Optional.of(new Fault.Injection(new ErrorDetails(kind, "injected"), applied))
                : Optional.empty();
    }

    private static Location at(final Location root, final String path) {
        return ok(root.child(path));
    }

    private static String text(final Storage storage, final Location location) {
        final var input = ok(storage.open(location));
        return new String(ok(input.read(0, (int) input.length())), StandardCharsets.UTF_8);
    }

    private Location local() {
        return Location.file(directory.resolve("t").toString());
    }

    // --- the filesystem loop ---------------------------------------------------------------------------------------

    @Nested
    class Filesystem {

        @Test
        void testCommitsAdvanceContiguously() {
            final var storage = new MemoryStorage();
            final var asked = new ArrayList<Long>();
            final var previous = new ArrayList<Long>();
            for (var i = 0L; i < 3; i++) {
                assertEquals(i, ok(QUICK.commit(storage, ROOT, build(asked, previous), false)));
            }
            assertEquals(List.of(0L, 1L, 2L), asked);
            assertEquals(List.of(-1L, 0L, 1L), previous);
            assertEquals("{\"format-version\":2,\"n\":2}", text(storage, at(ROOT, "metadata/v2.metadata.json")));
            assertEquals(2L, ok(IcebergCatalog.filesystem().current(storage, ROOT, false)).orElseThrow().version());
        }

        @Test
        void testTheVersionHintNamesTheLastCommit() {
            final var storage = new MemoryStorage();
            ok(QUICK.commit(storage, ROOT, build(new ArrayList<>()), false));
            assertEquals("0", text(storage, at(ROOT, "metadata/version-hint.text")));
            ok(QUICK.commit(storage, ROOT, build(new ArrayList<>()), false));
            assertEquals("1", text(storage, at(ROOT, "metadata/version-hint.text")));
        }

        /**
         * The hint only moves forward: a commit of a version below the one it names leaves it, a later one moves it,
         * and one that is not a version is overwritten.
         */
        @Test
        void testAnOlderCommitLeavesTheHint() {
            final var storage = new MemoryStorage();
            final var hint = at(ROOT, "metadata/version-hint.text");
            for (var i = 0; i < 3; i++) {
                ok(QUICK.commit(storage, ROOT, build(new ArrayList<>()), false));
            }
            for (final var text : List.of("5", "3", "not a version")) {
                ok(storage.delete(hint));
                ok(storage.publish(hint, text.getBytes(StandardCharsets.UTF_8)));
                final var version = ok(QUICK.commit(storage, ROOT, build(new ArrayList<>()), false));
                assertTrue(ok(storage.stat(at(ROOT, "metadata/v" + version + ".metadata.json"))).isPresent());
                assertEquals(text.equals("5") ? "5" : String.valueOf(version), text(storage, hint), text);
            }
        }

        @Test
        void testTheVersionHintIsBestEffort() {
            for (final var operation : List.of(Fault.Operation.CREATE, Fault.Operation.WRITE,
                    Fault.Operation.COMMIT)) {
                final var storage = new MemoryStorage(failing(operation, Kind.IO, false));
                assertEquals(0L, ok(QUICK.commit(storage, ROOT, build(new ArrayList<>()), false)));
                assertTrue(ok(storage.stat(at(ROOT, "metadata/v0.metadata.json"))).isPresent());
                assertFalse(ok(storage.stat(at(ROOT, "metadata/version-hint.text"))).isPresent());
            }
        }

        @Test
        void testALostPublishRetriesAtTheNextVersion() {
            final var storage = new MemoryStorage();
            final var asked = new ArrayList<Long>();
            final var previous = new ArrayList<Long>();
            // The first build lets a concurrent writer take version 0 before this one publishes it.
            final IcebergBackend.Build racing = (metadata, version) -> {
                if (asked.isEmpty()) {
                    ok(storage.publish(at(ROOT, "metadata/v0.metadata.json"),
                            "{\"format-version\":2}".getBytes(StandardCharsets.UTF_8)));
                }
                return build(asked, previous).metadata(metadata, version);
            };
            assertEquals(1L, ok(QUICK.commit(storage, ROOT, racing, false)));
            assertEquals(List.of(0L, 1L), asked);
            assertEquals(List.of(-1L, 0L), previous);
        }

        @Test
        void testExhaustedRetriesAreAConflict() {
            final var storage = new MemoryStorage(failing(Fault.Operation.PUBLISH, Kind.CONFLICT, false));
            final var asked = new ArrayList<Long>();
            final var backend = IcebergBackend.filesystem(new IcebergBackend.Retries(2, Duration.ofMillis(1),
                    Duration.ofMillis(1), null));
            final var error = failsWith(backend.commit(storage, ROOT, build(asked), false), Kind.CONFLICT);
            assertEquals("Iceberg commit conflict on mem://test/table: version 0 is contended by another writer "
                    + "(retry the write); last refusal: injected", error.message());
            assertEquals(List.of(0L, 0L, 0L), asked);
        }

        @Test
        void testTheDeadlineEndsTheRetries() {
            final var storage = new MemoryStorage(failing(Fault.Operation.PUBLISH, Kind.CONFLICT, false));
            final var asked = new ArrayList<Long>();
            final var backend = IcebergBackend.filesystem(new IcebergBackend.Retries(1000, Duration.ofMillis(1),
                    Duration.ofMillis(1), Duration.ZERO));
            failsWith(backend.commit(storage, ROOT, build(asked), false), Kind.CONFLICT);
            assertEquals(List.of(0L), asked);
        }

        @Test
        void testAnIndeterminatePublishIsNotRetried() {
            final var storage = new MemoryStorage(failing(Fault.Operation.PUBLISH, Kind.INDETERMINATE, true));
            final var asked = new ArrayList<Long>();
            final var error = failsWith(QUICK.commit(storage, ROOT, build(asked), false), Kind.INDETERMINATE);
            assertEquals("Iceberg commit outcome indeterminate on mem://test/table: the publish of "
                    + "mem://test/table/metadata/v0.metadata.json reported an unknown outcome: staged files retained "
                    + "(the commit may have landed; resolve the current-metadata pointer before any cleanup)",
                    error.message());
            assertEquals(Kind.INDETERMINATE, ((ErrorDetails) error.cause()).kind());
            assertEquals(List.of(0L), asked);
        }

        @Test
        void testAnotherPublishFailureIsNotRetried() {
            final var storage = new MemoryStorage(failing(Fault.Operation.PUBLISH, Kind.IO, false));
            final var asked = new ArrayList<Long>();
            failsWith(QUICK.commit(storage, ROOT, build(asked), false), Kind.IO, "injected");
            assertEquals(List.of(0L), asked);
        }

        @Test
        void testABuildErrIsNotRetriedEvenAConflict() {
            final var storage = new MemoryStorage();
            final var calls = new ArrayList<Long>();
            final IcebergBackend.Build refusing = (metadata, version) -> {
                calls.add(version);
                return Result.fail(Kind.CONFLICT, "schema changed");
            };
            failsWith(QUICK.commit(storage, ROOT, refusing, false), Kind.CONFLICT, "schema changed");
            assertEquals(List.of(0L), calls);
            assertTrue(ok(IcebergCatalog.filesystem().current(storage, ROOT, false)).isEmpty());
        }

        /**
         * The backend's own current read fails: an empty newest metadata file.
         */
        @Test
        void testACurrentErrIsNotRetried() {
            final var storage = new MemoryStorage();
            ok(storage.publish(at(ROOT, "metadata/v0.metadata.json"), new byte[0]));
            final var asked = new ArrayList<Long>();
            failsWith(QUICK.commit(storage, ROOT, build(asked), false), Kind.CORRUPT, "is empty");
            assertEquals(List.of(), asked);
        }

        @Test
        void testTheDefaults() {
            assertEquals(new IcebergBackend.Retries(60, Duration.ofMillis(25), Duration.ofSeconds(1),
                    Duration.ofSeconds(10)), IcebergBackend.Retries.DEFAULTS);
            assertEquals(IcebergBackend.filesystem(IcebergBackend.Retries.DEFAULTS), IcebergBackend.filesystem());
            assertEquals(IcebergBackend.locked(IcebergBackend.Retries.DEFAULTS, null), IcebergBackend.locked(null));
        }
    }

    // --- the file lock ---------------------------------------------------------------------------------------------

    @Nested
    class Locked {

        @Test
        void testTheLockedBackendCommitsUnderTheLock() {
            final var storage = new LocalStorage();
            final var backend = IcebergBackend.locked(FAST, null);
            assertEquals(0L, ok(backend.commit(storage, local(), build(new ArrayList<>()), false)));
            assertEquals(1L, ok(backend.commit(storage, local(), build(new ArrayList<>()), false)));
            assertTrue(Files.exists(directory.resolve("t/metadata/_commit.lock")));
            assertTrue(Files.exists(directory.resolve("t/metadata/v1.metadata.json")));
        }

        @Test
        void testTheLockTimeoutIsHonoured() throws Exception {
            final var storage = new LocalStorage();
            final var lock = at(local(), "metadata/_commit.lock");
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
                failsWith(IcebergBackend.locked(FAST, Duration.ofMillis(100)).commit(storage, local(), build(asked),
                        false), Kind.TIMEOUT);
                assertTrue(System.nanoTime() - started < TimeUnit.SECONDS.toNanos(10));
                assertEquals(List.of(), asked);
                release.countDown();
                ok(holder.get());
            }
        }

        @Test
        void testTheLockIsRefusedOffLocalStorage() {
            final var storage = new MemoryStorage();
            final var asked = new ArrayList<Long>();
            failsWith(IcebergBackend.locked(FAST, null).commit(storage, ROOT, build(asked), false),
                    Kind.UNSUPPORTED, "This Iceberg backend needs a local table; mem://test/table is on mem storage");
            assertEquals(List.of(), asked);
        }
    }

    // --- the catalog registry --------------------------------------------------------------------------------------

    @Nested
    class Catalog {

        @Test
        void testTheCatalogRecordsTheVersionAndPointer() {
            final var catalog = new LocalCatalog(Location.file(directory.resolve("registry.json").toString()));
            final var storage = new LocalStorage();
            final var backend = IcebergBackend.catalog(catalog, FAST);
            assertEquals(0L, ok(backend.commit(storage, local(), build(new ArrayList<>()), false)));
            assertEquals(1L, ok(backend.commit(storage, local(), build(new ArrayList<>()), false)));
            final var entry = ok(catalog.lookup(local().toString())).orElseThrow();
            assertEquals(1L, entry.version());
            assertEquals(Optional.of("v1.metadata.json"), entry.pointer());
        }

        @Test
        void testAFailedCommitRecordsNothing() {
            final var catalog = new LocalCatalog(Location.file(directory.resolve("registry.json").toString()));
            final var storage = new LocalStorage();
            final IcebergBackend.Build refusing = (metadata, version) -> Result.fail(Kind.SCHEMA, "mismatch");
            failsWith(IcebergBackend.catalog(catalog, FAST).commit(storage, local(), refusing, false), Kind.SCHEMA,
                    "mismatch");
            assertTrue(ok(catalog.lookup(local().toString())).isEmpty());
        }

        @Test
        void testARegistryFailureAfterThePublishIsIndeterminate() throws Exception {
            // A directory at the registry path: the body runs, then the move into place fails after the publish.
            Files.createDirectories(directory.resolve("registry.json/inner"));
            final var catalog = new LocalCatalog(Location.file(directory.resolve("registry.json").toString()));
            final var storage = new LocalStorage();
            final var error = failsWith(IcebergBackend.catalog(catalog, FAST).commit(storage, local(),
                    build(new ArrayList<>()), false), Kind.INDETERMINATE);
            final var cause = (ErrorDetails) error.cause();
            assertEquals(Kind.IO, cause.kind());
            assertEquals("Iceberg commit outcome indeterminate on " + local() + ": the metadata.json published but "
                    + "the catalog registry pointer could not be recorded: " + cause + ": staged files retained (the "
                    + "commit may have landed; resolve the current-metadata pointer before any cleanup)",
                    error.message());
            assertTrue(Files.exists(directory.resolve("t/metadata/v0.metadata.json")));
        }

        @Test
        void testTheCatalogIsRefusedOffLocalStorage() {
            final var catalog = new LocalCatalog(Location.file(directory.resolve("registry.json").toString()));
            final var storage = new MemoryStorage();
            failsWith(IcebergBackend.catalog(catalog, FAST).commit(storage, ROOT, build(new ArrayList<>()), false),
                    Kind.UNSUPPORTED, "This Iceberg backend needs a local table; mem://test/table is on mem storage");
        }
    }
}

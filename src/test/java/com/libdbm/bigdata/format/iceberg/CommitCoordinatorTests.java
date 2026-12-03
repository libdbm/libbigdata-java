package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaCoordinator;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaReader;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalCatalog;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.iceberg.Handmade.table;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The writer's commits through each backend: the commit coordinator, the reader resolving through an injected
 * catalog, and Delta and Iceberg committing through one shared local registry whose current read is O(1) (the Iceberg
 * half, with the Delta writes it shares the registry with). Custom backends are {@link IcebergBackend}
 * implementations; a lost compare-and-swap is an Err of kind CONFLICT.
 */
@Timeout(60)
class CommitCoordinatorTests {

    private static final LocalStorage STORAGE = new LocalStorage();
    private static final Field ID = Field.of("id", DataType.INT64, false);

    @TempDir
    Path directory;

    private Path path;
    private Location root;

    /**
     * Required {@code id} and {@code name}, each name {@code n<id>}.
     */
    private static Table rows(final Long... ids) {
        return WriterTests.rows(List.of(ids));
    }

    private static IcebergWriter writer(final IcebergBackend backend) {
        return new IcebergWriter(IcebergOptions.builder().backend(backend).build());
    }

    /**
     * The ids the table at {@code root} reads.
     */
    private static Set<Object> read(final Location root) {
        final var table = ok(new IcebergReader(IcebergOptions.defaults()).read(STORAGE, root,
                ScanOptions.defaults()));
        return new HashSet<>(table.rows().stream().map(row -> row.get("id")).toList());
    }

    /**
     * The names of the files in {@code folder} ending in {@code suffix}; none when it does not exist.
     */
    private static List<String> files(final Path folder, final String suffix) throws IOException {
        if (!Files.isDirectory(folder)) {
            return List.of();
        }
        try (Stream<Path> files = Files.list(folder)) {
            return files.map(file -> file.getFileName().toString()).filter(name -> name.endsWith(suffix)).toList();
        }
    }

    private static void permissions(final Path folder, final String mode) {
        try {
            Files.setPosixFilePermissions(folder, PosixFilePermissions.fromString(mode));
        } catch (final IOException error) {
            throw new IllegalStateException(error);
        }
    }

    /**
     * The CONFLICT of a lost compare-and-swap at version 0.
     */
    private static <T> Result<T, ErrorDetails> conflict(final Location root) {
        return Result.fail(Kind.CONFLICT, "Iceberg commit conflict on " + root + ": version 0 is contended by "
                + "another writer (retry the write)");
    }

    /**
     * A backend reading through the listing and committing as {@code commit} does.
     */
    private static IcebergBackend backend(final Commit commit) {
        return new IcebergBackend() {
            @Override
            public Result<Optional<IcebergMetadata>, ErrorDetails> current(final Storage storage,
                    final Location root, final boolean oversized) {
                return IcebergCatalog.filesystem().current(storage, root, oversized);
            }

            @Override
            public Result<Long, ErrorDetails> commit(final Storage storage, final Location root,
                    final IcebergBackend.Build build, final boolean oversized) {
                return commit.run(this, storage, root, build);
            }
        };
    }

    @BeforeEach
    void setup() {
        path = directory.resolve("t");
        root = Location.file(path.toString());
    }

    @Test
    void test7TheReaderResolvesThroughAnInjectedCatalog() {
        ok(new IcebergWriter(IcebergOptions.defaults()).write(STORAGE, root, table(List.of(ID),
                List.of(List.of(1L, 2L)))));
        // A catalog reporting no metadata makes the reader fail as not a table, so the reader resolves the current
        // metadata through it.
        final var none = new IcebergBackend() {
            @Override
            public Result<Optional<IcebergMetadata>, ErrorDetails> current(final Storage storage, final Location root,
                    final boolean oversized) {
                return Result.ok(Optional.empty());
            }

            @Override
            public Result<Long, ErrorDetails> commit(final Storage storage, final Location root,
                    final IcebergBackend.Build build, final boolean oversized) {
                return Result.fail(Kind.UNSUPPORTED, "read only");
            }
        };
        failsWith(new IcebergReader(IcebergOptions.builder().backend(none).build()).read(STORAGE, root,
                ScanOptions.defaults()), Kind.MISSING, "Not an Iceberg table (no current metadata): " + root);
    }

    @FunctionalInterface
    private interface Commit {
        Result<Long, ErrorDetails> run(IcebergBackend backend, Storage storage, Location root,
                IcebergBackend.Build build);
    }

    /**
     * The filesystem backend, recording the versions it committed.
     */
    private static final class Recording implements IcebergBackend {

        private final IcebergBackend inner = IcebergBackend.filesystem();
        private final List<Long> versions = new ArrayList<>();

        @Override
        public Result<Optional<IcebergMetadata>, ErrorDetails> current(final Storage storage, final Location root,
                final boolean oversized) {
            return inner.current(storage, root, oversized);
        }

        @Override
        public Result<Long, ErrorDetails> commit(final Storage storage, final Location root,
                final IcebergBackend.Build build, final boolean oversized) {
            final var outcome = inner.commit(storage, root, build, oversized);
            if (outcome instanceof Ok<Long, ErrorDetails>(var version)) {
                versions.add(version);
            }
            return outcome;
        }
    }

    @Nested
    class CommitCoordinator {

        @Test
        void testACustomCoordinatorIsInvokedVersionsIncrementTableReadsBack() {
            final var recording = new Recording();
            ok(writer(recording).write(STORAGE, root, rows(1L, 2L)));
            ok(writer(recording).write(STORAGE, root, rows(3L)));
            assertEquals(List.of(0L, 1L), recording.versions);
            assertEquals(Set.of(1L, 2L, 3L), read(root));
        }

        @Test
        void testALostCASReturnsAConflictAndLeavesNoOrphans() throws IOException {
            // Always loses the compare-and-swap, before publishing anything.
            final var conflicting = backend((backend, storage, at, build) -> conflict(at));
            failsWith(writer(conflicting).write(STORAGE, root, rows(1L, 2L, 3L)), Kind.CONFLICT);
            // The writer's cleanup removed the staged data and manifest files.
            assertEquals(List.of(), files(path.resolve("data"), ".parquet"));
            assertEquals(List.of(), files(path.resolve("metadata"), ".avro"));
            // And no metadata.json was published.
            failsWith(new IcebergReader(IcebergOptions.defaults()).read(STORAGE, root, ScanOptions.defaults()),
                    Kind.MISSING);
        }

        @Test
        @DisabledOnOs(OS.WINDOWS)
        void testACleanupThatCannotRemoveStagedFilesIsAnIoErrorCausedByTheConflict() {
            // Loses the compare-and-swap after making the data directory read-only.
            final var data = path.resolve("data");
            final var undeletable = backend((backend, storage, at, build) -> {
                permissions(data, "r-xr-xr-x");
                return conflict(at);
            });
            try {
                final var error = failsWith(writer(undeletable).write(STORAGE, root, rows(1L, 2L, 3L)), Kind.IO,
                        "could not remove");
                assertEquals(Kind.CONFLICT, ((ErrorDetails) error.cause()).kind());
            } finally {
                permissions(data, "rwxr-xr-x");
            }
        }

        @Test
        @DisabledOnOs(OS.WINDOWS)
        void testARegistryWriteThatFailsAfterPublishIsIndeterminateCausedByTheWriteError() throws IOException {
            // The registry's directory is made read-only as the commit is built, so the
            // registry write that follows the publish fails.
            final var registry = Files.createDirectories(directory.resolve("registry"));
            final var inner = IcebergBackend.catalog(new LocalCatalog(Location.file(registry.resolve("reg.json")
                    .toString())));
            final var sealing = new IcebergBackend() {
                @Override
                public Result<Optional<IcebergMetadata>, ErrorDetails> current(final Storage storage,
                        final Location root, final boolean oversized) {
                    return inner.current(storage, root, oversized);
                }

                @Override
                public Result<Long, ErrorDetails> commit(final Storage storage, final Location root,
                        final IcebergBackend.Build build, final boolean oversized) {
                    return inner.commit(storage, root, (previous, version) -> {
                        final var staged = build.metadata(previous, version);
                        permissions(registry, "r-xr-xr-x");
                        return staged;
                    }, oversized);
                }
            };
            try {
                final var error = failsWith(writer(sealing).write(STORAGE, root, rows(1L, 2L)), Kind.INDETERMINATE);
                // The cause is the registry write's own report: a permission failure.
                assertEquals(Kind.DENIED, ((ErrorDetails) error.cause()).kind());
            } finally {
                permissions(registry, "rwxr-xr-x");
            }
            // The commit landed, so its staged files were kept and it reads back.
            assertEquals(Set.of(1L, 2L), read(root));
        }

        @Test
        void testAnAlternateMarkerFreeCoordinatorDrivesTwoCommits() {
            // Installs the metadata by a plain move under its own name, reading through its own
            // current, so the read and the swap cannot diverge.
            final var custom = backend((backend, storage, at, build) -> {
                final var previous = ok(backend.current(storage, at, false));
                final var version = previous.map(IcebergMetadata::version).orElse(-1L) + 1;
                final var text = ok(build.metadata(previous, version));
                final var target = ok(at.child("metadata/" + String.format("%05d", version)
                        + "-custom.metadata.json"));
                final var output = ok(storage.create(target));
                ok(output.write(text.getBytes(StandardCharsets.UTF_8)));
                ok(output.commit());
                return Result.ok(version);
            });
            ok(writer(custom).write(STORAGE, root, rows(1L, 2L)));
            ok(writer(custom).write(STORAGE, root, rows(3L, 4L)));
            assertEquals(Set.of(1L, 2L, 3L, 4L), read(root));
        }

        @Test
        void testFileLockIcebergBackendCommitsAndReadsBack() {
            ok(writer(IcebergBackend.locked(null)).write(STORAGE, root,
                    rows(1L, 2L)));
            ok(writer(IcebergBackend.locked(null)).write(STORAGE, root, rows(3L)));
            assertEquals(Set.of(1L, 2L, 3L), read(root));
        }

        @Test
        void testFileLockIcebergBackendSerializesOverlappingWriters() throws Exception {
            ok(new IcebergWriter(IcebergOptions.defaults()).write(STORAGE, root, rows(1L)));
            // Overlapping writers through the file lock: the read, build and publish are serialized, so neither
            // clobbers the other and both commits survive.
            final var tasks = new ArrayList<Callable<Result<Long, ErrorDetails>>>();
            for (final long id : List.of(2L, 3L)) {
                tasks.add(() -> writer(IcebergBackend.locked(null)).write(STORAGE,
                        root, rows(id)));
            }
            for (final var outcome : ConcurrencyTests.race(tasks)) {
                ok(outcome);
            }
            assertEquals(Set.of(1L, 2L, 3L), read(root));
        }

        @Test
        void testOneBackendOwnsBothTheCommitCASAndTheCurrentRead() {
            // The backend is the one pointer authority: its own current feeds both the writer's swap and a resolve.
            final var backend = IcebergBackend.catalog(new LocalCatalog(Location.file(directory.resolve("reg.json")
                    .toString())));
            ok(writer(backend).write(STORAGE, root, rows(1L, 2L)));
            ok(writer(backend).write(STORAGE, root, rows(3L)));
            final var current = ok(backend.current(STORAGE, root, false)).orElseThrow();
            assertEquals(2, ((List<?>) current.json().get("snapshots")).size());
            assertEquals(Set.of(1L, 2L, 3L), read(root));
        }

        @Test
        void testARegistryBackendAdoptsAnExistingFilesystemTableNo2ndHistory() throws IOException {
            // Created without the registry, then opened by a registry backend with an empty registry: its current
            // must find the head on disk rather than let the writer build a second version 0 over it.
            ok(writer(IcebergBackend.filesystem()).write(STORAGE, root,
                    rows(1L, 2L)));
            final var backend = IcebergBackend.catalog(new LocalCatalog(Location.file(directory.resolve("reg.json")
                    .toString())));
            assertTrue(ok(backend.current(STORAGE, root, false)).isPresent());
            assertEquals(1L, ok(writer(backend).write(STORAGE, root, rows(3L))));
            final var zero = files(path.resolve("metadata"), ".metadata.json").stream()
                    .filter(name -> Long.valueOf(0).equals(Tables.version(name))).count();
            assertEquals(1, zero, "exactly one version-0 metadata (no split-brain)");
            assertEquals(Set.of(1L, 2L, 3L), read(root));
        }

        @Test
        void testTheDefaultWriterIsFencedFileLockMatchingFilesystemOutput() {
            final var a = Location.file(directory.resolve("a").toString());
            final var b = Location.file(directory.resolve("b").toString());
            ok(new IcebergWriter(IcebergOptions.defaults()).write(STORAGE, a, rows(1L, 2L)));
            ok(writer(IcebergBackend.filesystem()).write(STORAGE, b, rows(1L, 2L)));
            assertEquals(read(b), read(a));
            // The default took the commit lock; the filesystem backend did not.
            assertTrue(Files.exists(directory.resolve("a/metadata/_commit.lock")));
            assertFalse(Files.exists(directory.resolve("b/metadata/_commit.lock")));
        }
    }

    /**
     * Delta and Iceberg commit through one shared local registry.
     */
    @Nested
    class SharedLocalCASRegistry {

        @Test
        void testDeltaAndIcebergCommitThroughOneRegistry() {
            final var registry = new LocalCatalog(Location.file(directory.resolve("catalog.json").toString()));
            // Delta through the registry coordinator: the half format.delta's CoordinatorTests also covers.
            final var delta = Location.file(directory.resolve("d").toString());
            final var deltas = new DeltaWriter(DeltaOptions.builder().coordinator(DeltaCoordinator.catalog(registry,
                    DeltaCoordinator.filesystem(16))).build());
            ok(deltas.write(STORAGE, delta, table(List.of(ID), List.of(List.of(1L)))));
            ok(deltas.write(STORAGE, delta, table(List.of(ID), List.of(List.of(2L)))));
            final var back = ok(new DeltaReader(DeltaOptions.defaults()).read(STORAGE, delta,
                    ScanOptions.defaults()));
            assertEquals(Set.of(1L, 2L), new HashSet<>(back.rows().stream().map(row -> row.get("id")).toList()));
            // Iceberg through one registry backend, owning both the O(1) pointer read and the fenced swap.
            final var iceberg = Location.file(directory.resolve("i").toString());
            final var backend = IcebergBackend.catalog(registry);
            ok(writer(backend).write(STORAGE, iceberg, table(List.of(ID), List.of(List.of(1L)))));
            ok(writer(backend).write(STORAGE, iceberg, table(List.of(ID), List.of(List.of(2L)))));
            // The backend resolves the current metadata from its registry pointer, with no listing.
            final var current = ok(backend.current(STORAGE, iceberg, false)).orElseThrow();
            assertEquals(2, ((List<?>) current.json().get("snapshots")).size());
            // The registry recorded both tables' current versions.
            assertEquals(1L, ok(registry.lookup(delta.toString())).orElseThrow().version());
            assertEquals(Optional.of("v1.metadata.json"), ok(registry.lookup(iceberg.toString())).orElseThrow()
                    .pointer());
        }
    }
}

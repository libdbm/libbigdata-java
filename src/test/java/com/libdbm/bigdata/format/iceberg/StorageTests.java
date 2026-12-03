package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.LocalCatalog;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Paused;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.Stores;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static com.libdbm.bigdata.format.iceberg.Handmade.table;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Iceberg through Storage, on every store {@link Stores} gives (memory, local and any S3), memory faults, and a
 * DELETE and a vacuum through each storage. Then each commit backend failing fast once the next version is held (4
 * tests under each of 3 backends, on local storage): a held version is a publish refused as already existing on every
 * attempt, and a reply lost after the link landed is the publish's (LocalStorage recognises its own link), so the
 * commit is Ok. The Iceberg parts of a lake through Storage are in delta's {@code StorageTests} and
 * {@code sql.MountsTests}, beside the Delta parts.
 */
@Timeout(60)
class StorageTests {

    private static final IcebergWriter WRITER = new IcebergWriter(IcebergOptions.defaults());
    @RegisterExtension
    final Stores stores = new Stores();
    @TempDir
    Path directory;
    private Path real;

    /**
     * One nullable {@code id} column.
     */
    private static Table ids(final Long... values) {
        return table(List.of(Field.of("id", DataType.INT64)), List.of(Arrays.asList(values)));
    }

    /**
     * The {@code id}s of the table at {@code root}, at {@code snapshot} (null for the current one).
     */
    private static Set<Long> ids(final Storage storage, final Location root, final Long snapshot) {
        final var table = ok(new IcebergReader(IcebergOptions.builder().snapshot(snapshot).build()).read(storage,
                root, ScanOptions.defaults()));
        return table.column("id").value().orElseThrow().values().stream().map(value -> (Long) value)
                .collect(Collectors.toSet());
    }

    /**
     * The names directly under {@code location}.
     */
    private static List<String> names(final Storage storage, final Location location) {
        try (var entries = storage.list(location, false)) {
            return entries.map(entry -> ok(entry).location().name()).toList();
        }
    }

    private static String text(final Storage storage, final Location location) {
        try (var input = ok(storage.open(location))) {
            return new String(ok(input.read(0, (int) input.length())), StandardCharsets.UTF_8);
        }
    }

    @BeforeEach
    void setup() throws IOException {
        real = directory.toRealPath();
    }

    private Storage storage(final String kind) {
        return stores.storage(kind);
    }

    /**
     * The location {@code name} under the root of the store {@code kind}.
     */
    private Location at(final String kind, final String name) {
        return ok(stores.root(kind).child(name));
    }

    @Nested
    class IcebergThroughStorage {

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testAppendsOverwritesAndTimeTravel(final String kind) {
            final var storage = storage(kind);
            final var root = at(kind, "t");
            assertEquals(0L, ok(WRITER.write(storage, root, ids(1L, 2L))));
            assertEquals(1L, ok(WRITER.write(storage, root, ids(3L))));
            final var appended = ((Number) ok(IcebergCatalog.filesystem().current(storage, root, false))
                    .orElseThrow().json().get("current-snapshot-id")).longValue();
            assertEquals(2L, ok(new IcebergWriter(IcebergOptions.builder().mode(IcebergWriteMode.OVERWRITE).build())
                    .write(storage, root, ids(9L))));
            assertEquals(Set.of(9L), ids(storage, root, null));
            assertEquals(Set.of(1L, 2L, 3L), ids(storage, root, appended));
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testCommitsPublishVNMetadataJsonAndAVersionHintWithNoCommitMarker(final String kind) {
            final var storage = storage(kind);
            final var root = at(kind, "t");
            ok(WRITER.write(storage, root, ids(1L)));
            ok(WRITER.write(storage, root, ids(2L)));
            final var metadata = names(storage, at(kind, "t/metadata"));
            assertEquals(Set.of("v0.metadata.json", "v1.metadata.json"), metadata.stream()
                    .filter(name -> name.endsWith(".metadata.json")).collect(Collectors.toSet()));
            assertEquals(List.of(), metadata.stream().filter(name -> name.endsWith(".commit")).toList());
            assertEquals("1", text(storage, at(kind, "t/metadata/version-hint.text")));
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testAPartitionedWriteReadsBackWithItsPartitionColumn(final String kind) {
            final var storage = storage(kind);
            final var root = at(kind, "t");
            final var tagged = table(List.of(Field.of("id", DataType.INT64), Field.of("tag", DataType.STRING)),
                    List.of(List.of(1L, 2L, 3L), List.of("eu", "us", "eu")));
            ok(new IcebergWriter(IcebergOptions.builder().partitions(List.of("tag")).build()).write(storage, root,
                    tagged));
            final var back = ok(new IcebergReader(IcebergOptions.defaults()).read(storage, root,
                    ScanOptions.defaults()));
            assertEquals(3, back.size());
            assertEquals(Set.of("eu", "us"), Set.copyOf(back.column("tag").value().orElseThrow().values()));
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testExpiryDeletesTheFilesOnlyExpiredSnapshotsReach(final String kind) {
            final var storage = storage(kind);
            final var root = at(kind, "t");
            ok(WRITER.write(storage, root, ids(1L)));
            ok(new IcebergWriter(IcebergOptions.builder().mode(IcebergWriteMode.OVERWRITE).build()).write(storage,
                    root, ids(2L)));
            assertEquals(2, names(storage, at(kind, "t/data")).size());
            assertEquals(1, ok(WRITER.expire(storage, root, 1, null)));
            assertEquals(1, names(storage, at(kind, "t/data")).size());
            assertEquals(Set.of(2L), ids(storage, root, null));
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testReadingAMissingTableIsMissing(final String kind) {
            failsWith(new IcebergReader(IcebergOptions.defaults()).read(storage(kind), at(kind, "t"),
                    ScanOptions.defaults()), Kind.MISSING);
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        @SuppressWarnings("unchecked")
        void testAManifestListOutsideTheTableIsDenied(final String kind) {
            final var storage = storage(kind);
            final var root = at(kind, "t");
            ok(WRITER.write(storage, root, ids(1L)));
            final var metadata = new LinkedHashMap<>(ok(IcebergCatalog.filesystem().current(storage, root, false))
                    .orElseThrow().json());
            final var snapshots = new ArrayList<Map<String, Object>>();
            for (final var snapshot : (List<Map<String, Object>>) metadata.get("snapshots")) {
                final var moved = new LinkedHashMap<>(snapshot);
                moved.put("manifest-list", "../outside/list.avro");
                snapshots.add(moved);
            }
            metadata.put("snapshots", snapshots);
            ok(storage.publish(at(kind, "t/metadata/v1.metadata.json"),
                    JSON.write(metadata).getBytes(StandardCharsets.UTF_8)));
            failsWith(new IcebergReader(IcebergOptions.defaults()).read(storage, root, ScanOptions.defaults()),
                    Kind.DENIED);
        }

        /**
         * A DELETE through {@link IcebergMutations} on each storage.
         */
        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testADeleteRunsThroughEachStorage(final String kind) {
            final var storage = storage(kind);
            final var root = at(kind, "t");
            ok(WRITER.write(storage, root, ids(1L, 2L, 3L)));
            assertEquals(1L, ok(new IcebergMutations(storage, root, IcebergOptions.defaults())
                    .delete(DeleteTests.ids(id -> id == 2L), null)).orElseThrow());
            assertEquals(Set.of(1L, 3L), ids(storage, root, null));
        }

        /**
         * The vacuum deletes an orphan data file on each storage, and keeps the table's own.
         */
        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testVacuumDeletesAnUnreferencedDataFileOnly(final String kind) {
            final var storage = storage(kind);
            final var root = at(kind, "t");
            ok(WRITER.write(storage, root, ids(1L)));
            final var orphan = at(kind, "t/data/00000-0-orphan.parquet");
            ok(storage.publish(orphan, new byte[1]));
            assertEquals(List.of(orphan), WRITER.vacuum(storage, root, Duration.ofMillis(-1)));
            assertTrue(ok(storage.stat(orphan)).isEmpty());
            assertEquals(Set.of(1L), ids(storage, root, null));
        }
    }

    @Nested
    class MemoryFaults {

        private static final Location ROOT = Location.parse("mem://lake/t").value();

        private static final ErrorDetails LOST = new ErrorDetails(Kind.INDETERMINATE, "lost response");

        private static boolean metadata(final Location location, final long version) {
            return location.name().equals("v" + version + ".metadata.json");
        }

        @Test
        void testAConflictingCommitRetriesAtTheNextVersion() {
            final var raced = new AtomicBoolean();
            final var winner = new AtomicReference<byte[]>();
            final var holder = new AtomicReference<MemoryStorage>();
            final Fault fault = (operation, location) -> {
                if (operation == Fault.Operation.PUBLISH && metadata(location, 1) && winner.get() != null
                        && !raced.getAndSet(true)) {
                    // A concurrent writer lands version 1 first, republishing version 0's state.
                    ok(holder.get().publish(location, winner.get()));
                }
                return Optional.empty();
            };
            final var storage = new MemoryStorage(fault);
            holder.set(storage);
            ok(WRITER.write(storage, ROOT, ids(1L)));
            winner.set(text(storage, ok(ROOT.child("metadata/v0.metadata.json"))).getBytes(StandardCharsets.UTF_8));
            assertEquals(2L, ok(WRITER.write(storage, ROOT, ids(3L))));
            assertTrue(raced.get());
            assertEquals(Set.of(1L, 3L), ids(storage, ROOT, null));
        }

        @Test
        void testALostCommitResponseIsIndeterminateAndKeepsTheData() {
            final var storage = new MemoryStorage((operation, location) -> operation == Fault.Operation.PUBLISH
                    && metadata(location, 0) ? Optional.of(new Fault.Injection(LOST, true)) : Optional.empty());
            failsWith(WRITER.write(storage, ROOT, ids(1L, 2L)), Kind.INDETERMINATE);
            // The commit did land, and the staged files it names were kept.
            assertEquals(Set.of(1L, 2L), ids(storage, ROOT, null));
        }

        @Test
        void testACommitFailingBeforeItAppliesRemovesTheStagedFiles() {
            final var storage = new MemoryStorage((operation, location) -> operation == Fault.Operation.PUBLISH
                    && metadata(location, 0)
                            ? Optional.of(new Fault.Injection(new ErrorDetails(Kind.IO, "down"),
                                    false))
                            : Optional.empty());
            failsWith(WRITER.write(storage, ROOT, ids(1L, 2L)), Kind.IO);
            try (var entries = storage.list(ROOT, true)) {
                assertEquals(List.of(), entries.toList());
            }
        }

        @Test
        void testTheLocalCatalogRefusesToResolveAnotherStorage(@TempDir final Path temporary) {
            final var catalog = new LocalCatalog(Location.file(temporary.resolve("unused.json").toString()));
            failsWith(IcebergCatalog.catalog(catalog).current(new MemoryStorage(), ROOT, false), Kind.UNSUPPORTED);
        }

        @Test
        void testLocalOnlyBackendsRefuseAnotherStorage(@TempDir final Path temporary) {
            final var storage = new MemoryStorage();
            failsWith(new IcebergWriter(IcebergOptions.builder().backend(IcebergBackend.locked(null)).build())
                    .write(storage, ROOT, ids(1L)), Kind.UNSUPPORTED);
            final var catalog = new LocalCatalog(Location.file(temporary.resolve("unused.json").toString()));
            failsWith(new IcebergWriter(IcebergOptions.builder().backend(IcebergBackend.catalog(catalog)).build())
                    .write(storage, ROOT, ids(1L)), Kind.UNSUPPORTED);
        }
    }

    /**
     * Each commit backend failing fast (within 200 ms) once the next version is held, on local storage.
     */
    @Nested
    class EveryCommitBackend {

        private static final Duration FAST = Duration.ofMillis(200);

        private static IcebergBackend.Retries loop() {
            return new IcebergBackend.Retries(60, Duration.ofMillis(25), Duration.ofSeconds(1), FAST);
        }

        /**
         * A local storage whose every publish of {@code v<version>.metadata.json} fails at {@code step}.
         */
        private static LocalStorage failing(final long version, final String step, final IOException error) {
            return Paused.storage((at, location) -> {
                if (at.equals(step) && location.name().equals("v" + version + ".metadata.json")) {
                    throw new UncheckedIOException(error);
                }
            });
        }

        /**
         * A local storage whose publish of {@code name} lands, then whose
         * directory fails to sync once, so the commit's durability is unknown; every other force works.
         */
        private static LocalStorage unsynced(final String name) {
            final var armed = new AtomicBoolean();
            return Paused.storage((at, location) -> {
                if (at.equals("linked") && location.name().equals(name)) {
                    armed.set(true);
                }
            }, directory -> armed.compareAndSet(true, false));
        }

        private Location root() {
            return Location.file(real.resolve("iceberg").toString());
        }

        private IcebergBackend backend(final String name) {
            return switch (name) {
                case "filesystem" -> IcebergBackend.filesystem(loop());
                case "file lock" -> IcebergBackend.locked(loop(), null);
                default -> IcebergBackend.catalog(new LocalCatalog(Location.file(real.resolve("registry.json")
                        .toString())), loop());
            };
        }

        /**
         * One required {@code id} column.
         */
        private Result<Long, ErrorDetails> append(final String name, final Storage storage, final Long... values) {
            return new IcebergWriter(IcebergOptions.builder().backend(backend(name)).build()).write(storage,
                    root(), ConcurrencyTests.ids(values));
        }

        private List<Long> read() {
            return ConcurrencyTests.read(new LocalStorage(), root());
        }

        @ParameterizedTest
        @ValueSource(strings = {"filesystem", "file lock", "local catalog"})
        void testCommitsEachVersion(final String name) {
            assertEquals(0L, ok(append(name, new LocalStorage(), 0L)));
            assertEquals(1L, ok(append(name, new LocalStorage(), 1L)));
            assertEquals(List.of(0L, 1L), read());
        }

        /**
         * An empty {@code v1.metadata.json}, what a killed writer of another implementation leaves. The message
         * names {@code recover(location, true)}.
         */
        @ParameterizedTest
        @ValueSource(strings = {"filesystem", "file lock", "local catalog"})
        void testAnOldClaimIsCorruptUntilRecoverIsToldItIsLast(final String name) throws IOException {
            ok(append(name, new LocalStorage(), 0L));
            final var claimed = Files.createFile(real.resolve("iceberg/metadata/v1.metadata.json"));
            failsWith(new IcebergReader(IcebergOptions.defaults()).read(new LocalStorage(), root(),
                    ScanOptions.defaults()), Kind.CORRUPT, "LocalStorage.recover(location, true)");
            ok(new LocalStorage().recover(Location.file(claimed.toString()), true));
            ok(append(name, new LocalStorage(), 1L));
            assertEquals(List.of(0L, 1L), read());
        }

        @ParameterizedTest
        @ValueSource(strings = {"filesystem", "file lock", "local catalog"})
        void testAHeldVersionIsAConflict(final String name) {
            ok(append(name, new LocalStorage(), 0L));
            // Version 1 is held by another writer, so every publish of it is refused as already existing.
            final var held = failing(1, "written", new FileAlreadyExistsException("v1.metadata.json"));
            failsWith(append(name, held, 1L), Kind.CONFLICT);
            assertEquals(List.of(0L), read());
        }

        @ParameterizedTest
        @ValueSource(strings = {"filesystem", "file lock", "local catalog"})
        void testACommitWhoseDirectoryCannotBeSyncedIsIndeterminate(final String name) {
            ok(append(name, new LocalStorage(), 0L));
            failsWith(append(name, unsynced("v1.metadata.json"), 1L), Kind.INDETERMINATE);
            // The commit landed, and the files it names were kept.
            assertEquals(List.of(0L, 1L), read());
        }

        @ParameterizedTest
        @ValueSource(strings = {"filesystem", "file lock", "local catalog"})
        void testAPublishWhoseReplyIsLostIsTheCommit(final String name) {
            ok(append(name, new LocalStorage(), 0L));
            // The link lands and its reply is lost; the storage finds its own link in place, so the commit is Ok.
            final var lost = failing(1, "linked", new IOException("connection reset"));
            assertEquals(1L, ok(append(name, lost, 1L)));
            // The commit landed, and the files it names were kept.
            assertEquals(List.of(0L, 1L), read());
        }
    }
}

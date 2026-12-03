package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaLog.Add;
import com.libdbm.bigdata.format.delta.DeltaLog.Remove;
import com.libdbm.bigdata.format.delta.internal.Checkpoints;
import com.libdbm.bigdata.format.delta.internal.Replay;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.IcebergReader;
import com.libdbm.bigdata.format.iceberg.IcebergWriter;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.Formats;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.Results;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.LocalCatalog;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Paused;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.Stores;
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
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static com.libdbm.bigdata.format.delta.BatchTests.batches;
import static com.libdbm.bigdata.format.delta.DeleteTests.id;
import static com.libdbm.bigdata.format.delta.DeleteTests.mutations;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.ReaderTests.table;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Delta through {@link Storage}, on every store {@link Stores} gives (memory, local and any S3), and memory faults;
 * Delta and Iceberg tables through each store: read caps counting rows across files, a partition filter pruning
 * files, and a projection applying before the byte cap. Then every commit coordinator on local storage: a held
 * version is a publish refused as already existing, and a reply lost after the link landed is the publish's
 * (LocalStorage recognises its own link), so the commit is Ok.
 */
@Timeout(60)
class StorageTests {

    private static final DeltaWriter WRITER = new DeltaWriter(DeltaOptions.defaults());

    private static final DeltaReader READER = new DeltaReader(DeltaOptions.defaults());
    @RegisterExtension
    final Stores stores = new Stores();
    @TempDir
    Path directory;
    private Path real;

    /**
     * A table of one nullable {@code id} column.
     */
    private static Table ids(final long... values) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (final var value : values) {
            rows.add(row("id", value));
        }
        return table(new Schema(List.of(Field.of("id", DataType.INT64))), rows);
    }

    /**
     * The {@code id}s of the table at {@code root}, at {@code version} (null for the latest).
     */
    private static Set<Long> ids(final Storage storage, final Location root, final Long version) {
        final var table = ok(new DeltaReader(DeltaOptions.builder().version(version).build()).read(storage, root,
                ScanOptions.defaults()));
        return table.column("id").value().orElseThrow().values().stream().map(value -> (Long) value)
                .collect(Collectors.toSet());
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
    class DeltaThroughStorage {

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testAppendsOverwritesAndTimeTravel(final String kind) {
            final var storage = storage(kind);
            final var root = at(kind, "t");
            assertEquals(0L, ok(WRITER.write(storage, root, ids(1, 2))));
            assertEquals(1L, ok(WRITER.write(storage, root, ids(3))));
            assertEquals(2L, ok(new DeltaWriter(DeltaOptions.builder().mode(DeltaWriteMode.OVERWRITE).build())
                    .write(storage, root, ids(9))));
            assertEquals(Set.of(9L), ids(storage, root, null));
            assertEquals(Set.of(1L, 2L, 3L), ids(storage, root, 1L));
            assertEquals(List.of(0L, 1L, 2L), ok(new DeltaLog(storage, root).versions()));
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testAPartitionedWriteReadsBackWithItsPartitionColumn(final String kind) {
            final var storage = storage(kind);
            final var root = at(kind, "t");
            final var schema = new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("name",
                    DataType.STRING, false), Field.of("region", DataType.STRING, false)));
            final var regioned = table(schema, List.of(row("id", 1L, "name", "n1", "region", "eu"), row("id", 2L,
                    "name", "n2", "region", "us"), row("id", 3L, "name", "n3", "region", "eu")));
            ok(new DeltaWriter(DeltaOptions.builder().partitions(List.of("region")).build()).write(storage, root,
                    regioned));
            final var back = ok(READER.read(storage, root, ScanOptions.defaults()));
            assertEquals(3, back.size());
            assertEquals(Set.of("eu", "us"), Set.copyOf(back.column("region").value().orElseThrow().values()));
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testADeleteWritesADeletionVectorTheReaderApplies(final String kind) {
            final var storage = storage(kind);
            final var root = at(kind, "t");
            ok(WRITER.write(storage, root, ids(1, 2, 3, 4)));
            VectorRuleTests.vectors(storage, root);
            ok(mutations(storage, root).delete(id(value -> value == 2L), null));
            assertEquals(Set.of(1L, 3L, 4L), ids(storage, root, null));
            try (var entries = storage.list(root, false)) {
                assertEquals(1L, entries.map(Result::value).filter(entry -> entry.location().name()
                        .startsWith("deletion_vector_")).count());
            }
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testTheSnapshotFoldsFromACheckpoint(final String kind) {
            final var storage = storage(kind);
            final var root = at(kind, "t");
            for (var i = 0L; i < 12; i++) {
                ok(WRITER.write(storage, root, ids(i)));
            }
            final var checkpoint = ok(ok(root.child("_delta_log")).child(Checkpoints.name(10)));
            assertTrue(ok(storage.stat(checkpoint)).isPresent());
            assertEquals(Set.of(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L, 11L), ids(storage, root, null));
            assertEquals(Set.of(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L), ids(storage, root, 10L));
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testVacuumDeletesAnUnreferencedDataFileOnly(final String kind) {
            final var storage = storage(kind);
            final var root = at(kind, "t");
            ok(WRITER.write(storage, root, ids(1)));
            final var orphan = at(kind, "t/part-99999-orphan.parquet");
            ok(storage.publish(orphan, new byte[1]));
            new DeltaLog(storage, root).vacuum(Duration.ZERO);
            assertTrue(ok(storage.stat(orphan)).isEmpty());
            assertEquals(Set.of(1L), ids(storage, root, null));
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testReadingAMissingTableIsMissing(final String kind) {
            failsWith(READER.read(storage(kind), at(kind, "t"), ScanOptions.defaults()), Kind.MISSING);
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testADataPathOutsideTheTableIsDenied(final String kind) {
            final var storage = storage(kind);
            final var root = at(kind, "t");
            ok(WRITER.write(storage, root, ids(1)));
            final var log = new DeltaLog(storage, root);
            final var snapshot = ok(log.snapshot(null, null));
            ok(log.commit(1, List.of(new Remove(snapshot.files().getFirst().path(), 0L, true, null),
                    new Add("../outside/part.parquet", Map.of(), 1, 0, true, null, null))));
            failsWith(READER.read(storage, root, ScanOptions.defaults()), Kind.DENIED);
        }
    }

    @Nested
    class MemoryFaults {

        private static final Location ROOT = Location.parse("mem://lake/t").value();

        private static final ErrorDetails LOST = new ErrorDetails(Kind.INDETERMINATE, "lost response");

        private static boolean commit(final Location location, final long version) {
            return location.name().equals(Replay.name(version));
        }

        @Test
        void testAConflictingCommitRetriesAtTheNextVersion() {
            final var raced = new AtomicBoolean();
            final var holder = new AtomicReference<MemoryStorage>();
            final Fault fault = (operation, location) -> {
                if (operation == Fault.Operation.PUBLISH && commit(location, 1) && !raced.getAndSet(true)) {
                    // A concurrent writer lands version 1 (an empty commit) first.
                    ok(holder.get().publish(location, "{\"commitInfo\":{}}\n".getBytes(StandardCharsets.UTF_8)));
                }
                return Optional.empty();
            };
            final var storage = new MemoryStorage(fault);
            holder.set(storage);
            ok(WRITER.write(storage, ROOT, ids(1)));
            assertEquals(2L, ok(WRITER.write(storage, ROOT, ids(3))));
            assertTrue(raced.get());
            assertEquals(Set.of(1L, 3L), ids(storage, ROOT, null));
        }

        @Test
        void testALostCommitResponseIsIndeterminateAndKeepsTheData() {
            final var storage = new MemoryStorage((operation, location) -> operation == Fault.Operation.PUBLISH
                    && commit(location, 0) ? Optional.of(new Fault.Injection(LOST, true)) : Optional.empty());
            failsWith(WRITER.write(storage, ROOT, ids(1, 2)), Kind.INDETERMINATE);
            // The commit did land, and the staged data file it names was kept.
            assertEquals(Set.of(1L, 2L), ids(storage, ROOT, null));
        }

        @Test
        void testACommitFailingBeforeItAppliesRemovesTheStagedData() {
            final var storage = new MemoryStorage((operation, location) -> operation == Fault.Operation.PUBLISH
                    && commit(location, 0) ? Optional.of(new Fault.Injection(new ErrorDetails(Kind.IO, "down"), false))
                            : Optional.empty());
            failsWith(WRITER.write(storage, ROOT, ids(1, 2)), Kind.IO);
            try (var entries = storage.list(ROOT, true)) {
                assertEquals(List.of(), entries.toList());
            }
        }

        @Test
        void testLocalOnlyCoordinatorsRefuseAnotherStorage(@TempDir final Path temporary) {
            final var storage = new MemoryStorage();
            failsWith(new DeltaWriter(DeltaOptions.builder().coordinator(DeltaCoordinator.locked(
                    DeltaCoordinator.filesystem(16), null)).build()).write(storage, ROOT, ids(1)), Kind.UNSUPPORTED);
            final var catalog = new LocalCatalog(Location.file(temporary.resolve("unused.json").toString()));
            failsWith(new DeltaWriter(DeltaOptions.builder().coordinator(DeltaCoordinator.catalog(catalog,
                    DeltaCoordinator.filesystem(16))).build()).write(storage, ROOT, ids(1)), Kind.UNSUPPORTED);
        }
    }

    /**
     * Every commit coordinator, the filesystem loop, the file lock and the local
     * catalog; each fails fast once the next version is held, the loop retrying no conflict.
     */
    @Nested
    class EveryCommitBackend {

        /**
         * A local storage whose every publish of the commit file of {@code version} fails at {@code step}.
         */
        private static LocalStorage failing(final long version, final String step, final IOException error) {
            return Paused.storage((at, location) -> {
                if (at.equals(step) && location.name().equals(Replay.name(version))) {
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
            return Location.file(real.resolve("delta").toString());
        }

        private DeltaCoordinator coordinator(final String name) {
            final var inner = DeltaCoordinator.filesystem(0);
            return switch (name) {
                case "filesystem" -> inner;
                case "file lock" -> DeltaCoordinator.locked(inner, null);
                default -> DeltaCoordinator.catalog(new LocalCatalog(Location.file(real.resolve("registry.json")
                        .toString())), inner);
            };
        }

        /**
         * Appends a table of one required {@code id} column.
         */
        private Result<Long, ErrorDetails> append(final String name, final Storage storage, final long value) {
            final var rows = table(new Schema(List.of(Field.of("id", DataType.INT64, false))), List.of(row("id",
                    value)));
            return new DeltaWriter(DeltaOptions.builder().mode(DeltaWriteMode.APPEND).coordinator(coordinator(name))
                    .build()).write(storage, root(), rows);
        }

        private List<Long> read() {
            return ids(new LocalStorage(), root(), null).stream().sorted().toList();
        }

        @ParameterizedTest
        @ValueSource(strings = {"filesystem", "file lock", "local catalog"})
        void testCommitsEachVersion(final String name) {
            assertEquals(0L, ok(append(name, new LocalStorage(), 0L)));
            assertEquals(1L, ok(append(name, new LocalStorage(), 1L)));
            assertEquals(List.of(0L, 1L), read());
        }

        @ParameterizedTest
        @ValueSource(strings = {"filesystem", "file lock", "local catalog"})
        void testAnOldClaimIsAnEmptyVersionTheNextCommitFollows(final String name) throws IOException {
            ok(append(name, new LocalStorage(), 0L));
            ClaimTests.claim(real.resolve("delta").resolve("_delta_log").resolve(Replay.name(1)), Duration.ZERO);
            assertEquals(2L, ok(append(name, new LocalStorage(), 1L)));
            assertEquals(List.of(0L, 1L), read());
        }

        @ParameterizedTest
        @ValueSource(strings = {"filesystem", "file lock", "local catalog"})
        void testAHeldVersionIsAConflict(final String name) {
            ok(append(name, new LocalStorage(), 0L));
            // Version 1 is held by another writer, so its publish is refused as already existing.
            final var held = failing(1, "written", new FileAlreadyExistsException(Replay.name(1)));
            failsWith(append(name, held, 1L), Kind.CONFLICT);
            assertEquals(List.of(0L), read());
        }

        @ParameterizedTest
        @ValueSource(strings = {"filesystem", "file lock", "local catalog"})
        void testACommitWhoseDirectoryCannotBeSyncedIsIndeterminate(final String name) {
            ok(append(name, new LocalStorage(), 0L));
            failsWith(append(name, unsynced(Replay.name(1)), 1L), Kind.INDETERMINATE);
            // The commit landed, and the data file it names was kept.
            assertEquals(List.of(0L, 1L), read());
        }

        @ParameterizedTest
        @ValueSource(strings = {"filesystem", "file lock", "local catalog"})
        void testAPublishWhoseReplyIsLostIsTheCommit(final String name) {
            ok(append(name, new LocalStorage(), 0L));
            // The link lands and its reply is lost; the storage finds its own link in place, so the commit is Ok.
            final var lost = failing(1, "linked", new IOException("connection reset"));
            assertEquals(1L, ok(append(name, lost, 1L)));
            // The commit landed, and the data file it names was kept.
            assertEquals(List.of(0L, 1L), read());
        }
    }

    /**
     * Delta and Iceberg tables through each store.
     */
    @Nested
    class LakeThroughStorage {

        /**
         * Writes {@code regions}, partitioned by {@code region}, as Delta and Iceberg.
         */
        private void tables(final Storage storage, final String kind) {
            final var schema = new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("region",
                    DataType.STRING, false)));
            final var regions = table(schema, List.of(row("id", 1L, "region", "us"), row("id", 2L, "region", "eu"),
                    row("id", 3L, "region", "us"), row("id", 4L, "region", "eu")));
            ok(new DeltaWriter(DeltaOptions.builder().partitions(List.of("region")).build()).write(storage,
                    at(kind, "delta"), regions));
            ok(new IcebergWriter(IcebergOptions.builder().partitions(List.of("region")).build()).write(storage,
                    at(kind, "iceberg"), regions));
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testReadCapsCountRowsAcrossFiles(final String kind) {
            final var storage = storage(kind);
            tables(storage, kind);
            for (final var name : List.of("delta", "iceberg")) {
                final var scan = ok(Formats.installed().open(storage, at(kind, name), Context.empty()));
                failsWith(scan.read(ScanOptions.builder().maxRows(3L).build()), Kind.LIMIT);
                assertEquals(4, ok(scan.read(ScanOptions.builder().maxRows(null).build())).size(), name);
            }
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testAPartitionFilterPrunesFiles(final String kind) {
            final var storage = storage(kind);
            tables(storage, kind);
            final var filter = ScanOptions.builder().filter(RowFilter.compare("region", FilterOp.EQ, "eu")).build();
            final var delta = batches(storage, at(kind, "delta"), 10_000, filter);
            final List<Table> iceberg;
            try (var stream = new IcebergReader(IcebergOptions.defaults()).batches(storage, at(kind, "iceberg"),
                    10_000, filter)) {
                iceberg = stream.map(Results::ok).toList();
            }
            for (final var tables : List.of(delta, iceberg)) {
                assertEquals(Set.of("eu"), tables.stream().flatMap(batch -> batch.column("region").value().orElseThrow()
                        .values().stream()).collect(Collectors.toSet()));
            }
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testAProjectionAppliesBeforeTheByteCap(final String kind) {
            final var storage = storage(kind);
            tables(storage, kind);
            for (final var name : List.of("delta", "iceberg")) {
                final var scan = ok(Formats.installed().open(storage, at(kind, name), Context.empty()));
                final var table = ok(scan.read(ScanOptions.builder().projection(List.of("id")).maxBytes(10_000L)
                        .build()));
                assertEquals(List.of("id"), table.schema().names(), name);
            }
        }
    }
}

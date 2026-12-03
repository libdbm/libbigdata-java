package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Entry;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.iceberg.Handmade.table;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * What a write leaves after its commit's outcome: a failed commit, a failed partitioned commit leaving no orphan data
 * files, an indeterminate commit, and a commit keeping its files when a publish's reply is lost after it landed (as
 * delta's: the write's and then the UPDATE's). Also: a definite failure after the build removes the data files, the
 * manifest and the manifest list; one that cannot be removed makes the outcome IO, caused by the failure, naming it.
 */
@Timeout(60)
class CommitTests {

    private static final LocalStorage STORAGE = new LocalStorage();
    private static final IcebergWriter WRITER = new IcebergWriter(IcebergOptions.defaults());
    private static final Location MEMORY = Location.parse("mem://test/t").value();

    private static final Field ID = Field.of("id", DataType.INT64, false);
    private static final Field P = Field.of("p", DataType.STRING, true);

    @TempDir
    Path directory;

    private Path path;
    private Location root;

    /**
     * The names of the files under {@code root} in {@code storage} ending in {@code suffix}.
     */
    private static List<String> files(final Storage storage, final Location root, final String suffix) {
        try (var entries = storage.list(root, true)) {
            return entries.map(Result::value).map(Entry::location).map(Location::name)
                    .filter(name -> name.endsWith(suffix)).sorted().toList();
        }
    }

    /**
     * The names of the files directly in {@code folder}.
     */
    private static List<String> names(final Path folder) throws IOException {
        try (Stream<Path> files = Files.list(folder)) {
            return files.map(file -> file.getFileName().toString()).toList();
        }
    }

    /**
     * A fault failing every {@code operation} on a file whose name ends in {@code suffix} with {@code error}.
     */
    private static Fault fault(final Fault.Operation operation, final String suffix, final ErrorDetails error,
            final boolean applied) {
        return (asked, location) -> asked == operation && location.name().endsWith(suffix)
                ? Optional.of(new Fault.Injection(error, applied)) : Optional.empty();
    }

    /**
     * Three rows, each in its own partition {@code p}.
     */
    private static Table partitioned() {
        return table(List.of(ID, P), List.of(List.of(1L, 2L, 3L), List.of("a", "b", "c")));
    }

    /**
     * Partitioned by {@code p}, through the filesystem backend, which gives up on a held version after 200 ms.
     */
    private static IcebergWriter fast() {
        return new IcebergWriter(IcebergOptions.builder().partitions(List.of("p")).backend(IcebergBackend.filesystem(
                new IcebergBackend.Retries(60, Duration.ofMillis(5), Duration.ofMillis(20),
                        Duration.ofMillis(200))))
                .build());
    }

    @BeforeEach
    void setup() {
        path = directory.resolve("t");
        root = Location.file(path.toString());
    }

    @Test
    void testACommitKeepsItsFilesWhenItsMarkerCannotBeRemoved() {
        // Every publish lands but its reply is lost, so the outcome is unknown and the files it names stay.
        final var storage = new MemoryStorage(fault(Fault.Operation.PUBLISH, ".metadata.json",
                new ErrorDetails(Kind.INDETERMINATE, "injected"), true));
        final var rows = table(List.of(ID, Field.of("name", DataType.STRING, true), Field.of("p", DataType.INT64,
                false)), List.of(List.of(0L, 1L, 2L), List.of("n0", "n1", "n2"), List.of(0L, 1L, 2L)));
        failsWith(new IcebergWriter(IcebergOptions.builder().partitions(List.of("p")).build()).write(storage,
                MEMORY, rows), Kind.INDETERMINATE, "Iceberg commit outcome indeterminate on " + MEMORY);
        assertEquals(3, files(storage, MEMORY, ".parquet").size());
        assertEquals(2, files(storage, MEMORY, ".avro").size());
        final var table = ok(new IcebergReader(IcebergOptions.defaults()).read(storage, MEMORY,
                ScanOptions.defaults()));
        assertEquals(List.of("0 n0", "1 n1", "2 n2"), table.rows().stream().map(row -> row.get("id") + " "
                + row.get("name")).sorted().toList());
        // The UPDATE's publish lands too, and its reply is lost: its files are kept, and the update reads.
        failsWith(new IcebergMutations(storage, MEMORY, IcebergOptions.defaults()).update(
                DeleteTests.ids(id -> id == 1), Map.of("name", DeleteTests.text("name", (chunk, i) -> "u")), null),
                Kind.INDETERMINATE, "Iceberg commit outcome indeterminate on " + MEMORY);
        final var updated = ok(new IcebergReader(IcebergOptions.defaults()).read(storage, MEMORY,
                ScanOptions.defaults()));
        assertEquals(List.of("0 n0", "1 u", "2 n2"), updated.rows().stream().map(row -> row.get("id") + " "
                + row.get("name")).sorted().toList());
    }

    @Nested
    class RoundTrip {

        @Test
        void testCommitWritesMetadataJsonAtomicallyNoTempLeftAllValid() throws IOException {
            ok(WRITER.write(STORAGE, root, WriterTests.rows(List.of(1L, 2L, 3L))));
            ok(WRITER.write(STORAGE, root, WriterTests.rows(List.of(4L, 5L))));
            final var names = names(path.resolve("metadata"));
            assertEquals(List.of(), names.stream().filter(name -> name.endsWith(".tmp")).toList());
            for (final var name : names.stream().filter(name -> name.endsWith(".metadata.json")).toList()) {
                ok(JSON.parse(Files.readString(path.resolve("metadata").resolve(name))));
            }
            assertEquals(Map.of(1L, "n1", 2L, "n2", 3L, "n3", 4L, "n4", 5L, "n5"), WriterTests.read(STORAGE, root));
        }
    }

    @Nested
    class Concurrency {

        @Test
        void testASuccessfulCommitLeavesNoCommitMarker() throws IOException {
            ok(WRITER.write(STORAGE, root, ConcurrencyTests.ids(0L)));
            ok(WRITER.write(STORAGE, root, ConcurrencyTests.ids(1L)));
            // Held by construction (a publish links its file into place), so a temp file is checked for too.
            assertEquals(List.of(), names(path.resolve("metadata")).stream().filter(name -> name.endsWith(".commit")
                    || name.endsWith(".tmp")).toList());
        }
    }

    @Nested
    class PartitionCommitCleanup {

        @Test
        void testAFailedPartitionedCommitLeavesNoOrphanDataFiles() {
            // Every publish of version 1 loses, as to another writer.
            final var storage = new MemoryStorage(fault(Fault.Operation.PUBLISH, "v1.metadata.json",
                    new ErrorDetails(Kind.CONFLICT, "Already exists: v1.metadata.json"), false));
            // Commit 0: three partitions, three data files.
            ok(fast().write(storage, MEMORY, partitioned()));
            assertEquals(3, files(storage, MEMORY, ".parquet").size());
            final var avro = files(storage, MEMORY, ".avro");
            failsWith(fast().write(storage, MEMORY, partitioned()), Kind.CONFLICT, "Iceberg commit conflict on "
                    + MEMORY + ": version 1 is contended by another writer (retry the write); last refusal: ");
            // The failed commit's three data files, its manifest and its manifest list are gone.
            assertEquals(3, files(storage, MEMORY, ".parquet").size());
            assertEquals(avro, files(storage, MEMORY, ".avro"));
        }

        @Test
        void testAStagedFileThatCannotBeRemovedIsAnIoErrorNamingIt() {
            final Fault held = fault(Fault.Operation.PUBLISH, ".metadata.json", new ErrorDetails(Kind.CONFLICT,
                    "held"), false);
            final Fault stuck = fault(Fault.Operation.DELETE, ".parquet", new ErrorDetails(Kind.IO, "stuck"), false);
            final var storage = new MemoryStorage((operation, location) -> held.apply(operation, location)
                    .or(() -> stuck.apply(operation, location)));
            final var error = failsWith(fast().write(storage, MEMORY, partitioned()), Kind.IO);
            final var cause = (ErrorDetails) error.cause();
            assertEquals(Kind.CONFLICT, cause.kind());
            final var left = new ArrayList<String>();
            try (var entries = storage.list(MEMORY, true)) {
                entries.map(Result::value).map(Entry::location).forEach(location -> left.add(location
                        + " (io: stuck)"));
            }
            // Only the data files stay: the manifest and the manifest list were removed.
            assertEquals(3, left.size());
            assertEquals("Iceberg commit failed (conflict: " + cause.message() + "); additionally, cleanup could not "
                    + "remove staged files: " + String.join("; ", left), error.message());
        }
    }

    @Nested
    class IndeterminateCommit {

        @Test
        void testAnIndeterminateOutcomeRetainsStagedDataCommitMayHaveLanded() {
            // Publishes for real, then reports the response lost.
            final var filesystem = IcebergBackend.filesystem();
            final var lost = new IcebergBackend() {
                @Override
                public Result<Optional<IcebergMetadata>, ErrorDetails> current(final Storage storage,
                        final Location root, final boolean oversized) {
                    return filesystem.current(storage, root, oversized);
                }

                @Override
                public Result<Long, ErrorDetails> commit(final Storage storage, final Location root,
                        final IcebergBackend.Build build, final boolean oversized) {
                    ok(filesystem.commit(storage, root, build, oversized));
                    return Result.fail(Kind.INDETERMINATE, "Iceberg commit outcome indeterminate on " + root
                            + ": simulated lost CAS response: staged files retained");
                }
            };
            failsWith(new IcebergWriter(IcebergOptions.builder().backend(lost).build()).write(STORAGE, root,
                    ConcurrencyTests.ids(1L, 2L, 3L)), Kind.INDETERMINATE);
            // The backend published before the lost response, so the data files were kept: the snapshot reads.
            assertEquals(3, ok(new IcebergReader(IcebergOptions.defaults()).read(STORAGE, root,
                    ScanOptions.defaults())).size());
        }
    }
}

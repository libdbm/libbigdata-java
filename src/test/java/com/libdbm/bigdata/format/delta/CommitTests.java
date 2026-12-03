package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Entry;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.ReaderTests.table;
import static com.libdbm.bigdata.format.delta.WriterTests.ids;
import static com.libdbm.bigdata.format.delta.WriterTests.only;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * What a write leaves after its commit's outcome: crash-safe commits, the orphan-cleanup callback, and a commit that
 * keeps its files when a publish's reply is lost after it landed. A staged file that cannot be removed, after a
 * failed commit and after a streamed write failing as it closes its files, is logged and passed to
 * {@link DeltaOptions#orphans}.
 */
@Timeout(60)
class CommitTests {

    private static final Location ROOT = Location.parse("mem://test/table").value();

    @TempDir
    Path directory;

    /**
     * The names of the files directly in {@code folder} ending in {@code suffix}.
     */
    private static List<String> files(final Path folder, final String suffix) throws IOException {
        try (var files = Files.list(folder)) {
            return files.filter(Files::isRegularFile).map(file -> file.getFileName().toString())
                    .filter(name -> name.endsWith(suffix)).toList();
        }
    }

    /**
     * The Parquet files under {@code root} in {@code storage}.
     */
    private static List<Location> parts(final Storage storage, final Location root) {
        try (var entries = storage.list(root, true)) {
            return entries.map(Result::value).map(Entry::location).filter(location -> location.name()
                    .endsWith(".parquet")).toList();
        }
    }

    /**
     * A failure {@code kind} for every {@code operation} (applied when INDETERMINATE), and for every delete of a
     * Parquet file when {@code stuck}.
     */
    private static Fault fault(final Fault.Operation operation, final Kind kind, final boolean stuck) {
        return (asked, location) -> {
            if (asked == operation) {
                return Optional.of(new Fault.Injection(new ErrorDetails(kind, "injected"), kind == Kind.INDETERMINATE));
            }
            if (stuck && asked == Fault.Operation.DELETE && location.name().endsWith(".parquet")) {
                return Optional.of(new Fault.Injection(new ErrorDetails(Kind.IO, "stuck"), false));
            }
            return Optional.empty();
        };
    }

    private Path path() {
        return directory.resolve("tbl");
    }

    @Test
    void testACommitKeepsItsFilesWhenItsMarkerCannotBeRemoved() {
        // Every publish lands but its reply is lost, so the outcome is unknown and the data files it names
        // must stay.
        final var storage = new MemoryStorage(fault(Fault.Operation.PUBLISH, Kind.INDETERMINATE, false));
        final var fired = new ArrayList<List<Location>>();
        failsWith(new DeltaWriter(DeltaOptions.builder().orphans(fired::add).build()).write(storage, ROOT,
                ids(0, 1, 2)), Kind.INDETERMINATE);
        assertEquals(1, parts(storage, ROOT).size());
        // The update lands too, its rewritten file kept.
        failsWith(new DeltaMutations(storage, ROOT, DeltaOptions.builder().orphans(fired::add).build()).update(
                DeleteTests.id(id -> id == 1), Map.of("name", UpdateTests.text("name", "u")), null),
                Kind.INDETERMINATE);
        assertEquals(2, parts(storage, ROOT).size());
        assertEquals(List.of(), fired);
        final var table = ok(new DeltaReader(DeltaOptions.defaults()).read(storage, ROOT, ScanOptions.defaults()));
        assertEquals(List.of("0 n0", "1 u", "2 n2"), table.rows().stream().map(row -> row.get("id") + " "
                + row.get("name")).sorted().toList());
    }

    @Test
    void testAStagedFileThatCannotBeRemovedIsPassedToOrphans() {
        final var storage = new MemoryStorage(fault(Fault.Operation.PUBLISH, Kind.IO, true));
        final var fired = new ArrayList<List<Location>>();
        failsWith(new DeltaWriter(DeltaOptions.builder().orphans(fired::add).build()).write(storage, ROOT,
                ids(1)), Kind.IO, "injected");
        assertEquals(List.of(parts(storage, ROOT)), fired);
        assertEquals(1, fired.getFirst().size());
    }

    @Test
    void testAStreamedWriteFailingAsItClosesPassesWhatItCannotRemoveToOrphans() {
        // Two partitions: the first file closes, the second's close fails, and the first cannot be removed.
        final var closed = new ArrayList<Location>();
        final Fault fault = (operation, location) -> {
            if (operation == Fault.Operation.COMMIT && location.name().endsWith(".parquet")) {
                closed.add(location);
                if (closed.size() == 2) {
                    return Optional.of(new Fault.Injection(new ErrorDetails(Kind.IO, "injected"), false));
                }
            }
            if (operation == Fault.Operation.DELETE && location.equals(closed.getFirst())) {
                return Optional.of(new Fault.Injection(new ErrorDetails(Kind.IO, "stuck"), false));
            }
            return Optional.empty();
        };
        final var storage = new MemoryStorage(fault);
        final var fired = new ArrayList<List<Location>>();
        final var writer = new DeltaWriter(DeltaOptions.builder().partitions(List.of("name")).orphans(fired::add)
                .build());
        final Table batch = ids(1, 2);
        failsWith(writer.write(storage, ROOT, batch.schema(), Stream.of(Result.ok(batch))), Kind.IO, "injected");
        final var left = parts(storage, ROOT);
        assertEquals(1, left.size());
        assertEquals(List.of(left), fired);
    }

    @Nested
    class ConcurrencyAndCrashSafeCommits {

        @Test
        void testATerminalCommitFailureLeavesNoOrphanDataFile() throws IOException {
            // A directory at version 0's commit path: the publish fails with an I/O error, not a conflict.
            Files.createDirectories(path().resolve("_delta_log").resolve(String.format("%020d", 0) + ".json"));
            failsWith(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(path()), ids(1, 2, 3)), Kind.IO);
            assertEquals(List.of(), files(path(), ".parquet"));
            // ... and no stranded commit temp either: nothing sweeps _delta_log/*.tmp, so a leak there is permanent.
            assertEquals(List.of(), files(path().resolve("_delta_log"), ".tmp"));
        }

        @Test
        void testCommitsAndMutationsLeaveNoDeltaLogTempFiles() throws IOException {
            ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(path()), ids(1, 2, 3)));
            ok(DeleteTests.mutations(LOCAL, location(path())).delete(DeleteTests.id(id -> id == 2), null));
            ok(new DeltaWriter(DeltaOptions.builder().mode(DeltaWriteMode.OVERWRITE).build()).write(LOCAL,
                    location(path()), ids(4)));
            assertEquals(List.of(), files(path().resolve("_delta_log"), ".tmp"));
        }
    }

    @Nested
    class DeltaOrphanCleanupCallback {

        @Test
        void testASuccessfulWriteDoesNotFireOnCleanupFailure() {
            final var fired = new ArrayList<List<Location>>();
            ok(new DeltaWriter(DeltaOptions.builder().orphans(fired::add).build()).write(LOCAL,
                    location(directory.resolve("d")), only(1, 2, 3)));
            assertEquals(List.of(), fired);
        }

        @Test
        void testATerminalFailureWithACleanCleanupDoesNotFireIt() throws IOException {
            // A mismatched append is a terminal SCHEMA Err; its cleanup succeeds, so no orphan is reported.
            final var path = directory.resolve("d2");
            final var fired = new ArrayList<List<Location>>();
            final var writer = new DeltaWriter(DeltaOptions.builder().orphans(fired::add).build());
            ok(writer.write(LOCAL, location(path), only(1)));
            failsWith(writer.write(LOCAL, location(path), table(new Schema(List.of(Field.of("b", DataType.INT64,
                    false))), List.of(row("b", 1L)))), Kind.SCHEMA);
            assertEquals(List.of(), fired);
            assertEquals(1, files(path, ".parquet").size());
        }
    }
}

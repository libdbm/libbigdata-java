package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.internal.Checkpoints;
import com.libdbm.bigdata.format.delta.internal.Replay;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.libdbm.bigdata.format.delta.DeleteTests.id;
import static com.libdbm.bigdata.format.delta.DeleteTests.mutations;
import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.ids;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.FixtureTests.read;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.ReaderTests.table;
import static com.libdbm.bigdata.format.delta.UpdateTests.set;
import static com.libdbm.bigdata.format.delta.WriterTests.only;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link DeltaLog#vacuum}: vacuum and symlinks, vacuum and time travel, and the retention. Reads go through
 * {@link DeltaReader}. The deleted files are returned, a file only a {@code remove} names survives, and a commit that
 * cannot be read deletes nothing.
 */
@Timeout(60)
class VacuumTests {

    private static final DeltaWriter WRITER = new DeltaWriter(DeltaOptions.defaults());

    @TempDir
    Path directory;

    private Path path;

    /**
     * The first data file directly under {@code folder}.
     */
    private static Path part(final Path folder) throws IOException {
        try (var files = Files.list(folder)) {
            return files.filter(file -> Files.isRegularFile(file) && file.toString().endsWith(".parquet"))
                    .findFirst().orElseThrow();
        }
    }

    /**
     * A table of an {@code id}, a {@code name} and a {@code region} per row.
     */
    private static Table regioned(final List<Long> ids, final List<String> regions) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < ids.size(); i++) {
            rows.add(row("id", ids.get(i), "name", "n" + ids.get(i), "region", regions.get(i)));
        }
        return table(new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("name", DataType.STRING,
                false), Field.of("region", DataType.STRING, false))), rows);
    }

    private static DeltaWriter partitioned(final String column) {
        return new DeltaWriter(DeltaOptions.builder().partitions(List.of(column)).build());
    }

    @BeforeEach
    void setup() throws IOException {
        path = directory.toRealPath().resolve("t");
    }

    private Location root() {
        return location(path);
    }

    private List<Location> vacuum(final Duration older) {
        return new DeltaLog(LOCAL, root()).vacuum(older);
    }

    /**
     * Every regular file under the table, past any vacuum retention.
     */
    private void age() throws IOException {
        try (var files = Files.walk(path)) {
            for (final var file : files.filter(Files::isRegularFile).toList()) {
                Files.setLastModifiedTime(file, FileTime.from(Instant.now().minus(Duration.ofDays(30))));
            }
        }
    }

    @Nested
    class VacuumAndSymlinks {

        @Test
        void testACommittedFileSeenThroughADirectoryAliasSurvives() throws IOException {
            ok(partitioned("region").write(LOCAL, root(), regioned(List.of(1L, 2L), List.of("eu", "us"))));
            final var committed = part(path.resolve("region=eu"));
            Files.createSymbolicLink(path.resolve("alias"), path.resolve("region=eu"));
            age();
            vacuum(Duration.ZERO);
            assertTrue(Files.exists(committed));
            assertEquals(List.of(1L, 2L), ids(read(path, null)));
        }

        @Test
        void testACommittedFileBehindAFileAliasSurvives() throws IOException {
            ok(WRITER.write(LOCAL, root(), only(1)));
            final var committed = part(path);
            Files.createSymbolicLink(path.resolve("part-link.parquet"), committed);
            age();
            vacuum(Duration.ZERO);
            assertTrue(Files.exists(committed));
            assertEquals(List.of(1L), ids(read(path, null)));
        }

        @Test
        void testAFileTheLogNamesThroughAnAliasSurvives() throws IOException {
            ok(partitioned("region").write(LOCAL, root(), regioned(List.of(1L, 2L), List.of("eu", "us"))));
            Files.createSymbolicLink(path.resolve("alias"), path.resolve("region=eu"));
            final var copy = Files.copy(part(path.resolve("region=eu")), path.resolve("region=eu/part-y.parquet"));
            ok(new DeltaLog(LOCAL, root()).commit(1, List.of(new DeltaLog.Add("alias/part-y.parquet",
                    Map.of("region", "eu"), Files.size(copy), 0, true, null, null))));
            age();
            vacuum(Duration.ZERO);
            assertTrue(Files.exists(copy));
            assertEquals(3, read(path, null).size());
        }

        @Test
        void testARealUnreferencedAgedFileIsStillRemoved() throws IOException {
            ok(WRITER.write(LOCAL, root(), only(1)));
            final var orphan = Files.copy(part(path), path.resolve("part-orphan.parquet"));
            age();
            assertEquals(List.of(location(orphan)), vacuum(Duration.ZERO));
            assertFalse(Files.exists(orphan));
            assertEquals(List.of(1L), ids(read(path, null)));
        }
    }

    @Nested
    class VacuumVsTimeTravel {

        @Test
        void testAFileTombstonedBeforeACheckpointSurvivesVacuum() {
            ok(WRITER.write(LOCAL, root(), only(0, 1, 2)));
            // Version 1 tombstones version 0's file (a rewrite).
            ok(mutations(LOCAL, root()).update(id(id -> id == 0), Map.of("id", set("id", DataType.INT64,
                    row -> 100L)), null));
            // Past the checkpoint interval, so the checkpoint (which records live files only) hides the tombstone.
            for (var i = 0L; i < 10; i++) {
                ok(WRITER.write(LOCAL, root(), only(10 + i)));
            }
            assertTrue(Files.exists(path.resolve("_delta_log").resolve(Checkpoints.name(10))),
                    "the checkpoint is what hides the tombstone");
            // Any retention: the tombstoned file is history, not an orphan.
            vacuum(Duration.ZERO);
            assertEquals(List.of(0L, 1L, 2L), ids(read(path, 0L)));
        }

        @Test
        void testAGenuineOrphanIsStillRemovedAfterACheckpoint() throws IOException {
            for (var i = 0L; i < 11; i++) {
                ok(WRITER.write(LOCAL, root(), only(i)));
            }
            final var orphan = Files.write(path.resolve("part-00000-orphan.parquet"), new byte[]{1, 2, 3});
            vacuum(Duration.ZERO);
            assertFalse(Files.exists(orphan));
        }
    }

    @Nested
    class Vacuum {

        @Test
        void testVacuumRemovesACrashOrphanedPartFileKeepsTheCommittedOne() throws IOException {
            ok(WRITER.write(LOCAL, root(), only(1, 2, 3)));
            final var committed = part(path);
            // A writer that wrote a data file then died before committing.
            final var orphan = Files.write(path.resolve("part-99999-deadbeef.parquet"), new byte[64]);
            vacuum(Duration.ZERO);
            assertFalse(Files.exists(orphan), "orphan reclaimed");
            assertTrue(Files.exists(committed), "committed file kept");
            assertEquals(List.of(1L, 2L, 3L), ids(read(path, null)));
        }

        @Test
        void testVacuumPreservesAWithinTTLInFlightOrphan() throws IOException {
            ok(WRITER.write(LOCAL, root(), only(1, 2, 3)));
            final var fresh = Files.write(path.resolve("part-88888-inflight.parquet"), new byte[64]);
            assertEquals(List.of(), vacuum(null));
            assertTrue(Files.exists(fresh), "a fresh orphan is in-flight");
        }

        @Test
        void testVacuumKeepsLiveFilesWhoseLoggedPathIsURLEncoded() throws IOException {
            // On disk the directory is Hive-escaped (city=50%25), and add.path URL-encodes that again.
            final var rows = new ArrayList<Map<String, Object>>();
            final var cities = List.of("50%", "a b", "x");
            for (var i = 0; i < cities.size(); i++) {
                rows.add(row("id", i + 1L, "city", cities.get(i)));
            }
            ok(partitioned("city").write(LOCAL, root(), table(new Schema(List.of(Field.of("id", DataType.INT64,
                    false), Field.of("city", DataType.STRING, false))), rows)));
            final var orphan = Files.write(path.resolve("city=x/part-77777-orphan.parquet"), new byte[64]);
            vacuum(Duration.ZERO);
            assertEquals(List.of(1L, 2L, 3L), ids(read(path, null)));
            assertFalse(Files.exists(orphan), "a real orphan still goes");
        }

        @Test
        void testVacuumKeepsALiveFileLoggedByAbsolutePath() throws IOException {
            ok(WRITER.write(LOCAL, root(), only(1, 2, 3)));
            final var commit = path.resolve("_delta_log/" + "0".repeat(20) + ".json");
            final var lines = Files.readAllLines(commit, StandardCharsets.UTF_8).stream().map(line -> {
                @SuppressWarnings("unchecked")
                final var action = new LinkedHashMap<>((Map<String, Object>) ok(JSON.parse(line, true)));
                if (action.get("add") instanceof Map<?, ?> add) {
                    final var copy = new LinkedHashMap<Object, Object>(add);
                    copy.put("path", path.toAbsolutePath() + "/" + add.get("path"));
                    action.put("add", copy);
                }
                return JSON.write(action);
            }).toList();
            Files.writeString(commit, String.join("\n", lines), StandardCharsets.UTF_8);
            vacuum(Duration.ZERO);
            assertEquals(List.of(1L, 2L, 3L), ids(read(path, null)));
        }

        @Test
        void testVacuumKeepsAnOrphanedDVThatIsStillReferenced() throws IOException {
            // A write and a delete, so a deletion vector .bin exists and is referenced.
            ok(WRITER.write(LOCAL, root(), only(1, 2, 3)));
            VectorRuleTests.vectors(LOCAL, root());
            ok(mutations(LOCAL, root()).delete(id(id -> id == 2), null));
            final List<Path> vectors;
            try (var files = Files.list(path)) {
                vectors = files.filter(file -> file.getFileName().toString().startsWith("deletion_vector_")).toList();
            }
            assertFalse(vectors.isEmpty(), "a DV .bin was written");
            vacuum(Duration.ZERO);
            for (final var vector : vectors) {
                assertTrue(Files.exists(vector), "referenced DV preserved");
            }
            assertEquals(List.of(1L, 3L), ids(read(path, null)));
        }
    }

    @Nested
    class Added {

        /**
         * Vacuuming orphans returns the files it deleted, at a location with no table too.
         */
        @Test
        void testVacuumOrphansReturnsTheFilesItDeleted() {
            final var storage = new MemoryStorage();
            final var table = Location.parse("mem://lake/t").value();
            ok(WRITER.write(storage, table, only(1)));
            final var orphan = ok(table.child("part-00000-orphan.parquet"));
            ok(storage.publish(orphan, new byte[]{'x'}));
            assertEquals(List.of("part-00000-orphan.parquet"), new DeltaLog(storage, table).vacuum(Duration.ZERO)
                    .stream().map(Location::name).toList());
            assertEquals(Optional.empty(), ok(storage.stat(orphan)));
            // A location with no table is nothing to delete, never a throw.
            assertEquals(List.of(), new DeltaLog(storage, Location.parse("mem://lake/none").value())
                    .vacuum(Duration.ZERO));
        }

        @Test
        void testAnEmptyCommitIsReadPastAndAnOrphanStillRemoved() throws IOException {
            ok(WRITER.write(LOCAL, root(), only(1)));
            // An empty commit is a version with no actions, so the referenced set is still built.
            Files.createFile(path.resolve("_delta_log").resolve(Replay.name(1)));
            final var orphan = Files.copy(part(path), path.resolve("part-orphan.parquet"));
            age();
            assertEquals(List.of(location(orphan)), vacuum(Duration.ZERO));
            assertEquals(List.of(1L), ids(read(path, null)));
        }

        @Test
        void testAFileOnlyARemoveNamesSurvives() throws IOException {
            ok(WRITER.write(LOCAL, root(), only(0, 1, 2)));
            final var tombstoned = part(path);
            ok(mutations(LOCAL, root()).update(id(id -> id == 0), Map.of("id", set("id", DataType.INT64,
                    row -> 100L)), null));
            for (var i = 0L; i < 9; i++) {
                ok(WRITER.write(LOCAL, root(), only(10 + i)));
            }
            // Another engine's log cleanup drops the commit that added the file; version 1's remove still names it.
            Files.delete(path.resolve("_delta_log/" + "0".repeat(20) + ".json"));
            age();
            vacuum(Duration.ZERO);
            assertTrue(Files.exists(tombstoned));
        }

        @Test
        void testACommitThatCannotBeReadDeletesNothing() {
            final var failing = new AtomicBoolean();
            final Fault fault = (operation, location) -> failing.get() && operation == Fault.Operation.OPEN
                    && location.name().endsWith(".json")
                            ? Optional.of(new Fault.Injection(new ErrorDetails(Kind.IO, "unreadable"), false))
                            : Optional.empty();
            final var storage = new MemoryStorage(fault);
            final var table = Location.parse("mem://lake/t").value();
            ok(WRITER.write(storage, table, only(1)));
            final var orphan = ok(table.child("part-orphan.parquet"));
            try (var output = ok(storage.create(orphan))) {
                ok(output.write(new byte[]{1}));
                ok(output.commit());
            }
            failing.set(true);
            assertEquals(List.of(), new DeltaLog(storage, table).vacuum(Duration.ZERO));
            failing.set(false);
            assertEquals(List.of(orphan), new DeltaLog(storage, table).vacuum(Duration.ZERO));
            assertEquals(List.of(1L), ids(ok(new DeltaReader(DeltaOptions.defaults()).read(storage, table,
                    ScanOptions.defaults()))));
        }
    }
}

package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.format.delta.internal.Replay;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.ids;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.FixtureTests.read;
import static com.libdbm.bigdata.format.delta.WriterTests.only;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * An old claim, what a writer's crashed publish left (the empty commit beside its claim marker), which reads as a
 * version with no actions, as Spark, delta-rs and DuckDB read it: the claims and conflicts of the commit coordinator,
 * crashed commit recovery, the orphan sweep, and an abandoned version reused contiguously. {@link DeltaLog#recover}
 * deletes an empty commit only when no later version follows it.
 */
@Timeout(60)
class ClaimTests {

    private static final DeltaWriter WRITER = new DeltaWriter(DeltaOptions.defaults());

    @TempDir
    Path directory;

    private Path path;

    /**
     * What a publish of {@code file} by a writer that uses claim markers left when it crashed,
     * {@code age} ago, the empty target beside its claim marker ({@code .<name>.claim}).
     *
     * @param file the target
     * @param age  how long ago the publish crashed
     * @return {@code file}
     * @throws IOException when the files cannot be written
     */
    static Path claim(final Path file, final Duration age) throws IOException {
        final var at = Instant.now().minus(age);
        Files.createDirectories(file.getParent());
        Files.writeString(file.resolveSibling("." + file.getFileName() + ".claim"), at.toEpochMilli()
                + ".0123456789ab");
        Files.createFile(file);
        return file;
    }

    @BeforeEach
    void setup() throws IOException {
        path = directory.toRealPath().resolve("t");
    }

    private Path commit(final long version) {
        return path.resolve("_delta_log").resolve(Replay.name(version));
    }

    @Test
    void testRecoverOffLocalStorageHasNothingToDo() {
        final var storage = new MemoryStorage();
        final var root = Location.parse("mem://test/t").value();
        ok(WRITER.write(storage, root, only(1)));
        ok(storage.publish(root.child("_delta_log/" + Replay.name(1)).value(), new byte[0]));
        ok(new DeltaLog(storage, root).recover(1));
        assertEquals(List.of(0L, 1L), ok(new DeltaLog(storage, root).versions()));
    }

    @Test
    void testRecoverOfAMissingTableIsMissing() {
        failsWith(new DeltaLog(LOCAL, location(path)).recover(0), Kind.MISSING, "Not a Delta table (no _delta_log): "
                + location(path));
    }

    @Nested
    class CommitCoordinatorClaimsAndConflicts {

        @Test
        void testUnderTheFileLockAnOldClaimIsAVersionTheNextCommitFollows() throws IOException {
            ok(WRITER.write(LOCAL, location(path), only(1)));
            final var claim = claim(commit(1), Duration.ZERO);
            final var version = ok(new DeltaWriter(DeltaOptions.builder().coordinator(DeltaCoordinator.locked(
                    DeltaCoordinator.filesystem(16), null)).build()).write(LOCAL, location(path), only(2)));
            assertEquals(2L, version, "the empty commit is version 1");
            assertEquals(0, Files.size(claim));
            assertEquals(List.of(1L, 2L), ids(read(path, null)));
        }
    }

    @Nested
    class CrashedCommitRecovery {

        @ParameterizedTest
        @ValueSource(longs = {0, 1})
        void testAnOldClaimIsAVersionTheNextCommitFollows(final long hours) throws IOException {
            ok(WRITER.write(LOCAL, location(path), only(0, 1)));
            // As Spark and delta-rs already commit past it.
            claim(commit(1), Duration.ofHours(hours));
            assertEquals(2L, ok(WRITER.write(LOCAL, location(path), only(2))));
            assertEquals(List.of(0L, 1L, 2L), ids(read(path, null)));
        }
    }

    @Nested
    class OrphanSweep {

        @Test
        void testAWriterCommitsPastAnEmptyCommitAndNeverDeletesIt() throws IOException {
            ok(WRITER.write(LOCAL, location(path), only(1)));
            // A writer that crashed at version 1 left an empty commit file.
            final var orphan = Files.createFile(commit(1));
            Files.setLastModifiedTime(orphan, FileTime.from(Instant.now().minus(Duration.ofHours(1))));
            assertEquals(2L, ok(WRITER.write(LOCAL, location(path), only(2))));
            assertTrue(Files.exists(orphan));
            assertEquals(List.of(1L, 2L), ids(read(path, null)));
            // Recovery keeps it, as a later version follows it.
            ok(new DeltaLog(LOCAL, location(path)).recover(1));
            assertTrue(Files.exists(orphan));
        }
    }

    @Nested
    class AnAbandonedVersionIsReusedContiguously {

        @Test
        void testAnOldClaimOnTheTailVersionIsReusedOnceRecoveredNoGap() throws IOException {
            ok(WRITER.write(LOCAL, location(path), only(1)));
            ok(WRITER.write(LOCAL, location(path), only(2)));
            final var log = new DeltaLog(LOCAL, location(path));
            // A writer that crashed claiming version 2, past the old claim window.
            claim(commit(2), Duration.ofMinutes(20));
            // Nothing follows it, so recovery deletes it, and version 2 is reused.
            ok(log.recover(2));
            assertFalse(Files.exists(commit(2)));
            ok(WRITER.write(LOCAL, location(path), only(3)));
            assertEquals(List.of(0L, 1L, 2L), ok(log.versions()));
            assertEquals(3, read(path, null).size());
        }
    }
}

package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.format.delta.internal.Replay;
import com.libdbm.bigdata.scan.ScanOptions;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;

import static com.libdbm.bigdata.format.delta.ClaimTests.claim;
import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.ids;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.FixtureTests.read;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A crashed commit, through the writer and the reader. An old claim is what a writer's crashed publish left, the
 * empty commit beside its claim marker ({@link ClaimTests#claim}), and reads as a version with no actions; an
 * unfinished commit is the temp file a crashed publish leaves ({@code <name>.<12 hex digits>.tmp}), never listed.
 */
@Timeout(60)
class RecoveryTests {

    private static final DeltaWriter WRITER = new DeltaWriter(DeltaOptions.defaults());

    @TempDir
    Path directory;

    private Path path() {
        return directory.resolve("tbl");
    }

    private Path commit(final long version) {
        return path().resolve("_delta_log").resolve(Replay.name(version));
    }

    /**
     * What a publish of {@code version} that crashed before its link leaves, {@code age} ago.
     */
    private Path crash(final long version, final Duration age) throws IOException {
        final var temp = Path.of(commit(version) + ".0123456789ab.tmp");
        Files.writeString(temp, "{\"commitInfo\":{\"timestamp\":0}}\n");
        Files.setLastModifiedTime(temp, FileTime.from(Instant.now().minus(age)));
        return temp;
    }

    private void write(final long... values) {
        ok(WRITER.write(LOCAL, location(path()), WriterTests.ids(values)));
    }

    @Nested
    class CrashedCommitRecovery {

        @Test
        void testAnOldTrailingClaimReadsAsAnEmptyVersion() throws IOException {
            write(0, 1);
            claim(commit(1), Duration.ZERO);
            assertEquals(List.of(0L, 1L), ids(read(path(), null)));
            assertEquals(2, read(path(), 1L).size());
        }

        @Test
        void testExplicitlyReadingAnUnfinishedVersionIsMissing() throws IOException {
            write(0);
            crash(1, Duration.ZERO);
            failsWith(new DeltaReader(DeltaOptions.builder().version(1L).build()).read(LOCAL, location(path()),
                    ScanOptions.defaults()), Kind.MISSING, "Version 1 not found in " + location(path()));
        }

        @Test
        void testAnEmptyCommitIsAnEmptyVersion() throws IOException {
            write(0);
            // What a crashed 2.x writer leaves: an empty file and no marker.
            Files.createFile(commit(1));
            for (final var version : Arrays.asList(1L, null)) {
                assertEquals(List.of(0L), ids(read(path(), version)));
            }
        }

        @Test
        void testCheckpointLeavesClaimsAloneStaleOrRecent() throws IOException {
            write(0, 1);
            claim(commit(1), Duration.ofHours(1));
            claim(commit(2), Duration.ZERO);
            final var recent = crash(3, Duration.ZERO);
            ok(new DeltaLog(LOCAL, location(path())).checkpoint(0));
            // Deleting either could race a writer replacing it.
            assertTrue(Files.exists(commit(1)));
            assertTrue(Files.exists(commit(2)));
            assertTrue(Files.exists(recent));
        }
    }
}

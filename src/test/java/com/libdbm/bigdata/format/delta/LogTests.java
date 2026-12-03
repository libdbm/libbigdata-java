package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.format.delta.internal.Replay;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.ids;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.FixtureTests.read;
import static com.libdbm.bigdata.format.delta.WriterTests.only;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The log through the writer: replay bounded by a checkpoint, a crash-safe commit, replay streamed and bounded, a
 * zero-byte intermediate commit failing closed, the log's contiguity, and commit durability and timestamp travel.
 */
@Timeout(60)
class LogTests {

    private static final DeltaWriter WRITER = new DeltaWriter(DeltaOptions.defaults());

    @TempDir
    Path directory;

    private static List<Long> range(final long last) {
        return LongStream.rangeClosed(0, last).boxed().toList();
    }

    private Path path() {
        return directory.resolve("tbl");
    }

    private Path log(final String name) {
        return path().resolve("_delta_log").resolve(name);
    }

    private void write(final long... values) {
        ok(WRITER.write(LOCAL, location(path()), only(values)));
    }

    /**
     * {@code count} appends of one id each, 0 to {@code count - 1}.
     */
    private void many(final int count) {
        for (var i = 0; i < count; i++) {
            write(i);
        }
    }

    @Nested
    class CheckpointBoundedReplay {

        @Test
        void testACheckpointIsWrittenEvery10Commits() throws IOException {
            many(12);
            final var pointer = log("_last_checkpoint");
            assertTrue(Files.exists(pointer));
            assertTrue(Files.readString(pointer).contains("\"version\":10"), Files.readString(pointer));
            assertTrue(Files.exists(log(String.format("%020d", 10) + ".checkpoint.parquet")));
            assertEquals(range(11), ids(read(path(), null)));
        }

        @Test
        void testSnapshotIsReconstructedFromTheCheckpointNotVersion0() throws IOException {
            many(12);
            // Without the commits the checkpoint subsumes, a fold from scratch fails; success shows it was used.
            for (var version = 0; version < 10; version++) {
                Files.delete(log(Replay.name(version)));
            }
            assertEquals(range(11), ids(read(path(), null)));
        }

        @Test
        void testTimeTravelAndCheckpointBoundaryReadCorrectly() {
            many(12);
            assertEquals(range(3), ids(read(path(), 3L)));
            assertEquals(range(10), ids(read(path(), 10L)));
        }
    }

    @Nested
    class ConcurrencyAndCrashSafeCommits {

        @Test
        void testAFailedCheckpointLeavesNoTempFile() throws IOException {
            write(0, 1);
            // A non-empty directory at the checkpoint's path blocks its final move.
            Files.createDirectories(log(String.format("%020d", 0) + ".checkpoint.parquet").resolve("in"));
            final var log = new DeltaLog(LOCAL, location(path()));
            assertFalse(log.checkpoint(0).ok());
            try (var files = Files.list(path().resolve("_delta_log"))) {
                assertEquals(List.of(), files.map(file -> file.getFileName().toString())
                        .filter(name -> name.endsWith(".tmp")).toList());
            }
        }
    }

    @Nested
    class DeltaLogReplayIsStreamedAndBounded {

        @Test
        void testAMultiCommitLogReplaysCorrectlyViaStreamedLines() {
            for (var i = 1; i <= 6; i++) {
                write(i);
            }
            final var table = ok(new DeltaReader(DeltaOptions.defaults()).read(LOCAL, location(path()),
                    ScanOptions.builder().maxRows(null).build()));
            assertEquals(6, table.size());
            assertEquals(List.of(1L, 2L, 3L, 4L, 5L, 6L), ids(table));
        }
    }

    @Nested
    class DeltaZeroByteIntermediateCommitFailsClosed {

        @Test
        void testATruncatedMidHistoryCommitReadsAsAnEmptyVersion() throws IOException {
            write(0);
            write(1);
            write(2);
            // Truncated to 0 bytes: Spark and delta-rs read a zero-byte commit as a version with no actions.
            Files.write(log(Replay.name(1)), new byte[0]);
            final var table = ok(new DeltaReader(DeltaOptions.defaults()).read(LOCAL, location(path()),
                    ScanOptions.defaults()));
            assertEquals(List.of(0L, 2L), ids(table));
        }
    }

    @Nested
    class LogEdgeCases {

        @Test
        void testAMissingIntermediateCommitIsReportedAsCorruption() throws IOException {
            write(0);
            write(1);
            write(2);
            Files.delete(log(Replay.name(1)));
            failsWith(new DeltaReader(DeltaOptions.defaults()).read(LOCAL, location(path()), ScanOptions.defaults()),
                    Kind.CORRUPT);
        }
    }

    @Nested
    class DeltaCommitDurabilityAndTimestampTravel {

        @Test
        void testCommitsAreAtomicNoTmpLeftoversAndCarryACommitInfo() throws IOException {
            write(1, 2, 3);
            try (var files = Files.list(path().resolve("_delta_log"))) {
                assertTrue(files.noneMatch(file -> file.getFileName().toString().endsWith(".tmp")));
            }
            final var first = Files.readAllLines(log(Replay.name(0)), StandardCharsets.UTF_8).getFirst();
            final var info = (Map<?, ?>) ((Map<?, ?>) ok(JSON.parse(first, true))).get("commitInfo");
            assertInstanceOf(Long.class, info.get("timestamp"), first);
        }

        @Test
        void testTimestampTravelUsesCommitMetadataNotFileMtime() {
            write(1, 2, 3);
            write(4, 5);
            // A time before any commit is MISSING; one far in the future reads the latest version.
            failsWith(new DeltaReader(DeltaOptions.builder().asOf(Instant.EPOCH).build()).read(LOCAL,
                    location(path()), ScanOptions.defaults()), Kind.MISSING);
            final var latest = ok(new DeltaReader(DeltaOptions.builder().asOf(Instant.ofEpochMilli(1L << 62))
                    .build()).read(LOCAL, location(path()), ScanOptions.defaults()));
            assertEquals(5, latest.size());
        }
    }
}

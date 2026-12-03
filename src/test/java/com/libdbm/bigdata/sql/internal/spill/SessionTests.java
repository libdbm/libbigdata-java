package com.libdbm.bigdata.sql.internal.spill;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.sql.internal.Batch;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Tests {@link Session}: the sweep of orphaned spill directories, and the session marker a spill recreates. The
 * marker's recreation through a spilling ORDER BY is tested in {@code SortSpillTests}.
 */
class SessionTests {

    @TempDir
    Path directory;

    private static Batch ids(final int count) {
        final var column = ok(IntegerColumn.of("a", DataType.INT64, LongStream.range(0, count).boxed().toList(),
                false));
        return new Batch(List.of(column), new Schema(List.of(Field.of("a", DataType.INT64, false))), count);
    }

    /**
     * A session directory with a spill file and, when {@code marker}, a live marker.
     */
    private Path session(final String token, final boolean marker) throws IOException {
        final var path = Files.createDirectory(directory.resolve(Session.PREFIX + token));
        Files.write(path.resolve("spill-x.parquet"), new byte[]{0});
        if (marker) {
            Files.write(path.resolve(Session.MARKER), new byte[]{0});
        }
        return path;
    }

    @Test
    void testTTLZeroReclaimsASessionDirMarkerTreatedAsStale() throws IOException {
        final var path = session("aaa", true);
        Session.sweep(directory, Duration.ZERO);
        assertFalse(Files.exists(path));
    }

    @Test
    void testAGenerousTTLKeepsALiveSessionDirFreshMarker() throws IOException {
        final var path = session("aaa", true);
        Session.sweep(directory, Duration.ofHours(1));
        assertTrue(Files.exists(path));
    }

    @Test
    void testASessionDirWithNoLiveMarkerIsReclaimed() throws IOException {
        final var path = session("nomarker", false);
        Session.sweep(directory, Duration.ofHours(1));
        assertFalse(Files.exists(path));
    }

    @Test
    void testNonSessionDirsAndFilesAreNeverTouched() throws IOException {
        final var other = Files.createDirectory(directory.resolve("other"));
        final var important = Files.write(directory.resolve("important.txt"), new byte[]{0});
        Session.sweep(directory, Duration.ZERO);
        assertTrue(Files.exists(other));
        assertTrue(Files.exists(important));
    }

    /**
     * A staging directory is reclaimed only after the ttl.
     */
    @Test
    void testAStagingDirectoryIsReclaimedOnlyAfterTheTtl() throws IOException {
        final var staging = Files.createDirectory(directory.resolve("libbigdata-staging-x"));
        Session.sweep(directory, Duration.ofHours(1));
        assertTrue(Files.exists(staging));
        Session.sweep(directory, Duration.ZERO);
        assertFalse(Files.exists(staging));
    }

    @Test
    void testAMissingDirectoryIsANoOpNoThrow() {
        Session.sweep(directory.resolve("does-not-exist"), Duration.ZERO);
    }

    @Test
    void testAMarkerOlderThanTheTTLIsStale() throws IOException {
        final var stale = session("old", true);
        Files.setLastModifiedTime(stale.resolve(Session.MARKER), FileTime.from(Instant.now().minus(Duration
                .ofMinutes(61))));
        final var live = session("young", true);
        Files.setLastModifiedTime(live.resolve(Session.MARKER), FileTime.from(Instant.now().minus(Duration
                .ofMinutes(59))));
        Session.sweep(directory, Session.TTL);
        assertFalse(Files.exists(stale));
        assertTrue(Files.exists(live));
    }

    @Test
    @Timeout(30)
    void testTheSweeperRunsInTheBackground() throws IOException, InterruptedException {
        final var path = session("orphan", false);
        final var session = ok(Session.open(directory, new SpillBudget(100)));
        // The sweeping session's own directory is kept, even with no marker: it is live by definition.
        Files.delete(session.directory().resolve(Session.MARKER));
        final var thread = session.sweeper();
        assertTrue(thread.isVirtual());
        thread.join();
        assertFalse(Files.exists(path));
        assertTrue(Files.isDirectory(session.directory()));
        ok(session.remove());
    }

    @Test
    @Timeout(60)
    void testASiblingSweepNeverSeesAHalfCreatedSession() throws InterruptedException {
        // A session is renamed into place with its marker, so a concurrent sweep never finds it without one.
        final var stop = new AtomicBoolean();
        final var sweepers = IntStream.range(0, 4).mapToObj(_ -> Thread.ofPlatform().start(() -> {
            while (!stop.get()) {
                Session.sweep(directory, Session.TTL);
            }
        })).toList();
        try {
            for (var index = 0; index < 5000; index++) {
                final var opened = Session.open(directory, new SpillBudget(100));
                if (opened instanceof Ok<Session, ErrorDetails>(var session)) {
                    assertTrue(Files.isRegularFile(session.directory().resolve(Session.MARKER)), "swept at "
                            + index);
                } else {
                    fail("open failed at " + index + ": " + opened);
                }
            }
        } finally {
            stop.set(true);
            for (final var sweeper : sweepers) {
                sweeper.join();
            }
        }
    }

    @Test
    void testOpenCreatesASessionWithItsMarker() {
        final var base = directory.resolve("spill");
        final var session = ok(Session.open(base, new SpillBudget(100)));
        assertEquals(base, session.directory().getParent());
        assertTrue(session.directory().getFileName().toString().startsWith("libbigdata-session-"));
        assertTrue(Files.isRegularFile(session.directory().resolve(".live")));
        assertEquals(100, session.budget().cap());
        ok(session.remove());
        assertFalse(Files.exists(session.directory()));
        ok(session.remove());
    }

    @Test
    void testASessionThatCannotBeCreatedIsIO() throws IOException {
        final var file = Files.write(directory.resolve("not-a-dir"), new byte[0]);
        failsWith(Session.open(file, new SpillBudget(100)), Kind.IO, "Failed to create spill session directory \""
                + file.resolve(Session.PREFIX));
    }

    @Test
    void testRemoveDeletesTheSpillFilesLeftInTheSession() throws IOException {
        final var session = ok(Session.open(directory, new SpillBudget(Long.MAX_VALUE)));
        final var spill = Spill.open(session.directory(), ids(1).schema(), session.budget());
        ok(spill.add(ids(10)));
        ok(session.remove());
        assertFalse(Files.exists(session.directory()));
    }

    @Test
    void testCurrentIsTheSessionInForce() {
        final var session = new Session(directory, new SpillBudget(1));
        assertTrue(Session.current().isEmpty());
        assertEquals(session, session.run(() -> Session.current().orElseThrow()));
    }

    @Test
    void testALiveSessionThatSpillsReEstablishesItsLiveMarker() throws IOException, InterruptedException {
        final var session = ok(Session.open(directory, new SpillBudget(Long.MAX_VALUE)));
        final var marker = session.directory().resolve(Session.MARKER);
        Files.delete(marker);
        final var spill = Spill.open(session.directory(), ids(1).schema(), session.budget());
        ok(spill.add(ids(5000)));
        assertTrue(Files.exists(marker));
        final var run = ok(spill.finish());
        Files.delete(marker);
        // The marker is refreshed at most once a second: the read past that recreates it.
        Thread.sleep(1100);
        try (var reader = ok(run.read())) {
            assertTrue(ok(reader.next()).isPresent());
        }
        assertTrue(Files.exists(marker));
        ok(run.delete());
    }

    @Test
    void testASpillIntoASweptSessionRecreatesIt() throws IOException {
        final var session = ok(Session.open(directory, new SpillBudget(Long.MAX_VALUE)));
        Files.delete(session.directory().resolve(Session.MARKER));
        Session.sweep(directory, Session.TTL);
        assertFalse(Files.exists(session.directory()));
        final var spill = Spill.open(session.directory(), ids(1).schema(), session.budget());
        ok(spill.add(ids(10)));
        assertTrue(Files.exists(session.directory().resolve(Session.MARKER)));
        try (var reader = ok(ok(spill.finish()).read())) {
            assertEquals(10, ok(reader.next()).orElseThrow().rows());
        }
    }

    @Test
    void testAMarkerIsRefreshedByASpill() throws IOException {
        final var session = ok(Session.open(directory, new SpillBudget(Long.MAX_VALUE)));
        final var marker = session.directory().resolve(Session.MARKER);
        final var old = FileTime.from(Instant.now().minus(Duration.ofHours(2)));
        Files.setLastModifiedTime(marker, old);
        final var spill = Spill.open(session.directory(), ids(1).schema(), session.budget());
        ok(spill.add(ids(10)));
        assertTrue(Files.getLastModifiedTime(marker).compareTo(old) > 0);
        Session.sweep(directory, Session.TTL);
        assertTrue(Files.exists(session.directory()));
        spill.close();
    }

    // The marker is refreshed at most once a second a session, so a batch added does not cost a file system call.
    @Test
    void testTheMarkerIsRefreshedAtMostOnceASecond() throws IOException, InterruptedException {
        final var spill = directory.resolve("throttled");
        Session.touch(spill);
        final var marker = spill.resolve(Session.MARKER);
        assertTrue(Files.exists(marker));
        Files.setLastModifiedTime(marker, FileTime.from(Instant.EPOCH));
        Session.touch(spill);
        assertEquals(FileTime.from(Instant.EPOCH), Files.getLastModifiedTime(marker));
        Thread.sleep(1100);
        Session.touch(spill);
        assertTrue(Files.getLastModifiedTime(marker).toInstant().isAfter(Instant.now().minusSeconds(60)));
    }
}

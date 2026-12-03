package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.format.delta.DeltaLog.Action;
import com.libdbm.bigdata.format.delta.DeltaLog.Add;
import com.libdbm.bigdata.format.delta.DeltaLog.Metadata;
import com.libdbm.bigdata.format.delta.DeltaLog.Protocol;
import com.libdbm.bigdata.format.delta.internal.Actions;
import com.libdbm.bigdata.format.delta.internal.Replay;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.libdbm.bigdata.format.delta.ReplayTests.METADATA;
import static com.libdbm.bigdata.format.delta.ReplayTests.ROOT;
import static com.libdbm.bigdata.format.delta.ReplayTests.add;
import static com.libdbm.bigdata.format.delta.ReplayTests.commit;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link DeltaLog#commit} and the zero-byte commit file. A commit lands at its version, a taken version is CONFLICT,
 * each publish outcome through a
 * {@link MemoryStorage} {@link Fault}, the listing dropped after a commit, and the zero-byte message at a mid-history
 * and a tail version.
 */
class CommitLogTests {

    private static final Metadata TABLE = new Metadata("t", null, "{\"type\":\"struct\",\"fields\":[]}", List.of(),
            Map.of(), null);

    private static final List<Action> FIRST = List.of(new Protocol(1, 2, null, null), TABLE,
            new Add("a", Map.of(), 1, 0, true, null, null));

    private static Location at(final long version) {
        return ROOT.child("_delta_log/" + Replay.name(version)).value();
    }

    private static String text(final MemoryStorage storage, final Location location) {
        try (var input = ok(storage.open(location))) {
            return new String(ok(input.read(0, (int) input.length())), StandardCharsets.UTF_8);
        }
    }

    /**
     * A storage whose publish of version {@code version} fails with {@code kind}, applied or not.
     */
    private static MemoryStorage failing(final long version, final Kind kind, final boolean applied) {
        final Fault fault = (operation, location) -> operation == Fault.Operation.PUBLISH
                && location.equals(at(version))
                        ? Optional.of(new Fault.Injection(new ErrorDetails(kind, "injected " + kind.name()), applied))
                        : Optional.empty();
        return new MemoryStorage(fault);
    }

    @Nested
    class Commits {

        @Test
        void testACommitLandsAtItsVersion() {
            final var storage = new MemoryStorage();
            final var log = new DeltaLog(storage, ROOT);
            final var before = System.currentTimeMillis();
            assertEquals(0L, ok(log.commit(0, FIRST)));
            final var after = System.currentTimeMillis();
            final var lines = text(storage, at(0)).split("\n", -1);
            assertEquals(5, lines.length);
            assertEquals("", lines[4]);
            assertTrue(lines[0].matches("\\{\"commitInfo\":\\{\"timestamp\":\\d+}}"), lines[0]);
            final var stamp = Long.parseLong(lines[0].replaceAll("\\D", ""));
            assertTrue(stamp >= before && stamp <= after);
            assertEquals(List.of(Actions.write(FIRST.getFirst()), Actions.write(FIRST.get(1)),
                    Actions.write(FIRST.get(2))), List.of(lines[1], lines[2], lines[3]));
            final var snapshot = ok(log.snapshot(null, null));
            assertEquals(0, snapshot.version());
            assertEquals(List.of(FIRST.get(2)), snapshot.files());
            // Time travel reads the commit's own time.
            assertEquals(0, ok(log.snapshot(null, Instant.ofEpochMilli(stamp))).version());
            failsWith(log.snapshot(null, Instant.ofEpochMilli(stamp - 1)), Kind.MISSING);
        }

        @Test
        void testTheListingIsDroppedAfterACommit() {
            final var storage = new MemoryStorage();
            final var log = new DeltaLog(storage, ROOT);
            ok(log.commit(0, FIRST));
            assertEquals(List.of(0L), ok(log.versions()));
            ok(log.commit(1, List.of(new Add("b", Map.of(), 1, 0, true, null, null))));
            assertEquals(List.of(0L, 1L), ok(log.versions()));
            assertEquals(2, ok(log.snapshot(null, null)).files().size());
        }

        @Test
        void testATakenVersionIsAConflict() {
            final var storage = new MemoryStorage();
            final var log = new DeltaLog(storage, ROOT);
            ok(log.commit(0, FIRST));
            final var before = text(storage, at(0));
            failsWith(log.commit(0, List.of()), Kind.CONFLICT, "Delta commit 0 already claimed by a concurrent "
                    + "writer (Already exists: " + at(0) + ")");
            assertEquals(before, text(storage, at(0)));
        }

        @Test
        void testALostPublishIsAConflict() {
            final var storage = failing(1, Kind.CONFLICT, false);
            final var log = new DeltaLog(storage, ROOT);
            ok(log.commit(0, FIRST));
            assertEquals(List.of(0L), ok(log.versions()));
            failsWith(log.commit(1, List.of()), Kind.CONFLICT,
                    "Delta commit 1 already claimed by a concurrent writer (injected CONFLICT)");
        }

        @Test
        void testAnUnknownOutcomeIsIndeterminate() {
            final var storage = failing(1, Kind.INDETERMINATE, true);
            final var log = new DeltaLog(storage, ROOT);
            ok(log.commit(0, FIRST));
            assertEquals(List.of(0L), ok(log.versions()));
            final var error = failsWith(log.commit(1, List.of(new Add("b", Map.of(), 1, 0, true, null, null))),
                    Kind.INDETERMINATE, "Delta commit 1 outcome indeterminate: the commit may have landed (staged "
                            + "files retained; resolve the log before any cleanup)");
            assertEquals(new ErrorDetails(Kind.INDETERMINATE, "injected INDETERMINATE"), error.cause());
            // The commit landed, and the listing was dropped, so it is seen.
            assertEquals(List.of(0L, 1L), ok(log.versions()));
        }

        @Test
        void testAnotherFailureIsTheStoragesOwn() {
            final var storage = failing(0, Kind.IO, false);
            final var log = new DeltaLog(storage, ROOT);
            assertEquals(new ErrorDetails(Kind.IO, "injected IO"), failsWith(log.commit(0, FIRST), Kind.IO));
            failsWith(log.versions(), Kind.MISSING);
        }
    }

    @Nested
    class ZeroByteCommits {

        @Test
        void testAZeroByteCommitMidHistoryIsAVersionWithNoActions() {
            final var storage = new MemoryStorage();
            commit(storage, 0, METADATA, add("a"));
            ok(storage.publish(at(1), new byte[0]));
            commit(storage, 2, add("c"));
            final var log = new DeltaLog(storage, ROOT);
            assertEquals(List.of("a", "c"), ok(log.snapshot(null, null)).files().stream().map(Add::path).toList());
            assertEquals(List.of("a"), ok(log.snapshot(1L, null)).files().stream().map(Add::path).toList());
            assertEquals(2, ok(log.snapshot(null, Instant.now())).version());
        }

        @Test
        void testAZeroByteCommitAtTheTailIsAVersionTheNextCommitFollows() {
            final var storage = new MemoryStorage();
            commit(storage, 0, METADATA, add("a"));
            ok(storage.publish(at(1), new byte[0]));
            final var log = new DeltaLog(storage, ROOT);
            assertEquals(1, ok(log.snapshot(null, null)).version());
            // Its time is the file's modified time: it has no commitInfo.
            assertEquals(1, ok(log.snapshot(null, Instant.now())).version());
            failsWith(log.commit(1, List.of()), Kind.CONFLICT);
            assertEquals(2L, ok(log.commit(2, List.of(new Add("b", Map.of(), 1, 0, true, null, null)))));
            assertEquals(2, ok(log.snapshot(null, null)).files().size());
        }
    }
}

package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.internal.Replay;
import com.libdbm.bigdata.scan.Reads;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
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
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static com.libdbm.bigdata.format.delta.DeleteTests.id;
import static com.libdbm.bigdata.format.delta.DeleteTests.mutations;
import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.ids;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.FixtureTests.read;
import static com.libdbm.bigdata.format.delta.MetadataTests.patch;
import static com.libdbm.bigdata.format.delta.MutationTests.rows;
import static com.libdbm.bigdata.format.delta.UpdateTests.set;
import static com.libdbm.bigdata.format.delta.WriterTests.only;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A mutation whose basis changed: conflict detection; a mutation whose every publish of the next version is lost; a
 * table left untouched by a mutation {@code delta.appendOnly} refuses; an UPDATE that always loses stopping after 8
 * publishes, and one racing another commit. Each change of the basis a concurrent commit can make, the statement run
 * again on the new version; a run again listing the log afresh; a MERGE reading another schema than the bound one.
 */
@Timeout(60)
class ConflictTests {

    private static final DeltaWriter WRITER = new DeltaWriter(DeltaOptions.defaults());

    private static final String CONFLICT = "Delta mutation aborted: a concurrent commit changed the table since this "
            + "transaction read it (retry the mutation)";
    /**
     * The racing tests' {@code (id, x)} rows, in a memory table at {@code mem://test/delta}.
     */
    private static final Location MEMORY = Location.parse("mem://test/delta").value();
    private static final Schema XS = new Schema(List.of(Field.of("id", DataType.INT64), Field.of("x", DataType.INT64)));
    @TempDir
    Path directory;

    /**
     * Options whose coordinator runs {@code concurrent} once, before its first commit, and counts in {@code calls}
     * the commits it is asked for.
     */
    private static DeltaOptions racing(final AtomicInteger calls, final Runnable concurrent) {
        final DeltaCoordinator coordinator = (log, build, label) -> {
            if (calls.getAndIncrement() == 0) {
                concurrent.run();
            }
            return DeltaCoordinator.filesystem(16).commit(log, build, label);
        };
        return DeltaOptions.builder().coordinator(coordinator).build();
    }

    /**
     * A commit of {@code actions} at the version after the latest of the table at {@code path}.
     */
    private static void commit(final Path path, final DeltaLog.Action action) {
        final var log = new DeltaLog(LOCAL, location(path));
        ok(log.commit(ok(log.versions()).getLast() + 1, List.of(action)));
    }

    /**
     * The versions of the table at {@code path}.
     */
    private static List<Long> versions(final Path path) {
        return ok(new DeltaLog(LOCAL, location(path)).versions());
    }

    /**
     * The rows of {@code (id, x)} pairs.
     */
    private static Table xs(final long... pairs) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < pairs.length; i += 2) {
            rows.add(ReaderTests.row("id", pairs[i], "x", pairs[i + 1]));
        }
        return ReaderTests.table(XS, rows);
    }

    /**
     * The rows of the table at {@code root} in {@code storage}, each as text, sorted.
     */
    private static List<String> texts(final MemoryStorage storage, final Location root) {
        return ok(new DeltaReader(DeltaOptions.defaults()).read(storage, root, ScanOptions.defaults())).rows().stream()
                .map(Object::toString).sorted().toList();
    }

    private Path path() {
        return directory.resolve("tbl");
    }

    @Test
    void testAUPDATEThatAlwaysLosesStopsAfter8Publishes() {
        // Every publish of a commit loses once armed. A statement publishes once per run, and runs eight times in all:
        // the coordinator's own retries add none.
        final var armed = new AtomicBoolean();
        final var publishes = new AtomicInteger();
        final Fault fault = (operation, location) -> {
            if (!armed.get() || operation != Fault.Operation.PUBLISH || !location.name().endsWith(".json")) {
                return Optional.empty();
            }
            publishes.incrementAndGet();
            return Optional.of(new Fault.Injection(new ErrorDetails(Kind.CONFLICT, "another writer won"), false));
        };
        final var storage = new MemoryStorage(fault);
        ok(WRITER.write(storage, MEMORY, xs(1, 0)));
        armed.set(true);
        failsWith(new DeltaMutations(storage, MEMORY, DeltaOptions.defaults()).update(rows -> BoolColumn.of("where",
                Collections.nCopies(rows.size(), true)), Map.of("x",
                        rows -> Result.ok(rows
                                .column("x").value().orElseThrow())),
                null),
                Kind.CONFLICT);
        assertEquals(8, publishes.get());
    }

    @Nested
    class MutationConflictDetection {

        @Test
        void testConcurrentUpsertsOfTheSameKeyNeverDuplicateIt() throws Exception {
            ok(WRITER.write(LOCAL, location(path()), rows(0, 1, 2)));
            final var source = rows(9);
            final var start = new CountDownLatch(1);
            final var outcomes = new ArrayList<Future<Result<OptionalLong, ErrorDetails>>>();
            try (var pool = Executors.newFixedThreadPool(2)) {
                for (var i = 0; i < 2; i++) {
                    outcomes.add(pool.submit(() -> {
                        start.await();
                        return mutations(LOCAL, location(path())).merge(source, List.of("id"), null, false, true);
                    }));
                }
                start.countDown();
                // A writer that read a stale basis aborts with a conflict.
                for (final var outcome : outcomes) {
                    if (outcome.get() instanceof Err<OptionalLong, ErrorDetails>(var error)) {
                        assertEquals(Kind.CONFLICT, error.kind(), error.message());
                    }
                }
            }
            final var live = ids(read(path(), null));
            assertEquals(1, live.stream().filter(id -> id == 9L).count());
            assertEquals(4, live.size());
        }
    }

    @Nested
    class DeltaMutationVsAFreshClaim {

        @Test
        void testAMutationCommitsPastAnOldClaim() throws IOException {
            ok(WRITER.write(LOCAL, location(path()), only(1, 2, 3)));
            ClaimTests.claim(path().resolve("_delta_log").resolve(Replay.name(1)), Duration.ZERO);
            ok(new DeltaMutations(LOCAL, location(path()), DeltaOptions.builder().coordinator(
                    DeltaCoordinator.filesystem(2)).build()).update(id(id -> id == 1), Map.of("id", set("id",
                            DataType.INT64, row -> 9L)), null));
            assertTrue(Files.exists(path().resolve("_delta_log").resolve(Replay.name(2))));
            assertEquals(List.of(2L, 3L, 9L), ids(read(path(), null)));
        }
    }

    @Nested
    class DeltaAppendOnly {

        @Test
        void testTheTableIsLeftUntouchedByARefusedMutation() throws IOException {
            ok(WRITER.write(LOCAL, location(path()), only(0, 1, 2)));
            patch(path(), metadata -> {
                metadata.put("configuration", Map.of("delta.appendOnly", "true"));
                return metadata;
            });
            failsWith(mutations(LOCAL, location(path())).delete(id(id -> id == 0), null), Kind.DENIED);
            assertEquals(List.of(0L, 1L, 2L), ids(read(path(), null)));
            assertEquals(List.of(0L), ok(new DeltaLog(LOCAL, location(path())).versions()));
        }
    }

    /**
     * An UPDATE racing another commit: another writer commits in the
     * statement's Where, which a run calls after reading the table and before committing.
     */
    @Nested
    class AUPDATERacingAnotherCommit {

        private MemoryStorage storage;

        @BeforeEach
        void setup() {
            storage = new MemoryStorage();
            ok(WRITER.write(storage, MEMORY, xs(1, 0, 2, 0)));
        }

        /**
         * x = x + 1 where id is 1, after {@code concurrent} runs once, in the first run.
         */
        private Result<OptionalLong, ErrorDetails> increment(final Runnable concurrent) {
            final var mutations = new DeltaMutations(storage, MEMORY, DeltaOptions.defaults());
            ok(mutations.schema());
            final var first = new AtomicBoolean(true);
            return mutations.update(rows -> {
                if (first.getAndSet(false)) {
                    concurrent.run();
                }
                return BoolColumn.of("where", rows.column("id").value().orElseThrow().values().stream()
                        .map(id -> (Boolean) id.equals(1L)).toList());
            }, Map.of("x", UpdateTests.set("x", DataType.INT64, row -> (Long) row.get("x") + 1)), null);
        }

        @Test
        void testADataOnlyCommitTheRunAgainSucceeds() {
            ok(increment(() -> ok(WRITER.write(storage, MEMORY, xs(3, 0)))));
            assertEquals(List.of("{id=1, x=1}", "{id=2, x=0}", "{id=3, x=0}"), texts(storage, MEMORY));
        }

        @Test
        void testASchemaChangeAConflictAndNothingChanged() {
            final var schema = new Schema(List.of(Field.of("id", DataType.INT64), Field.of("x", DataType.INT64),
                    Field.of("y", DataType.STRING)));
            final var changed = ReaderTests.table(schema, List.of(ReaderTests.row("id", 1L, "x", 0L, "y", "a"),
                    ReaderTests.row("id", 2L, "x", 0L, "y", "b")));
            failsWith(increment(() -> ok(new DeltaWriter(DeltaOptions.builder().mode(DeltaWriteMode.OVERWRITE)
                    .build()).write(storage, MEMORY, changed))), Kind.CONFLICT, "schema changed");
            assertEquals(List.of("{id=1, x=0, y=a}", "{id=2, x=0, y=b}"), texts(storage, MEMORY));
        }
    }

    /**
     * Each change of the basis a concurrent commit can make: the run that read the old basis does not commit, and the
     * statement runs again on the new version.
     */
    @Nested
    class Added {

        @Test
        void testAConcurrentAppendRunsAnUpdateAgain() {
            ok(WRITER.write(LOCAL, location(path()), only(1, 2)));
            final var calls = new AtomicInteger();
            ok(new DeltaMutations(LOCAL, location(path()), racing(calls, () -> ok(WRITER.write(LOCAL, location(path()),
                    only(3))))).update(id(id -> id == 1), Map.of("id", set("id", DataType.INT64, row -> 9L)), null));
            assertEquals(2, calls.get());
            assertEquals(List.of(0L, 1L, 2L), versions(path()));
            assertEquals(List.of(2L, 3L, 9L), ids(read(path(), null)));
        }

        @Test
        void testARunAgainReadsAFreshListingOfTheLog() {
            ok(WRITER.write(LOCAL, location(path()), only(1, 2)));
            final var calls = new AtomicInteger();
            // The first commit loses to an append without listing the log, as a coordinator other than the filesystem
            // loop may: the run again must list it itself, or it reads the old version and loses once more.
            final DeltaCoordinator coordinator = (log, build, label) -> {
                if (calls.getAndIncrement() == 0) {
                    ok(WRITER.write(LOCAL, location(path()), only(3)));
                    return Result.fail(Kind.CONFLICT, "another writer won");
                }
                return DeltaCoordinator.filesystem(16).commit(log, build, label);
            };
            ok(new DeltaMutations(LOCAL, location(path()), DeltaOptions.builder().coordinator(coordinator).build())
                    .update(id(id -> id == 1), Map.of("id", set("id", DataType.INT64, row -> 9L)), null));
            assertEquals(2, calls.get());
            assertEquals(List.of(2L, 3L, 9L), ids(read(path(), null)));
        }

        @Test
        void testAConcurrentRemoveOfItsFileLeavesADeleteNothingToRemove() {
            ok(WRITER.write(LOCAL, location(path()), only(1, 2)));
            final var file = ok(new DeltaLog(LOCAL, location(path())).snapshot(null, null)).files().getFirst();
            final var calls = new AtomicInteger();
            assertEquals(OptionalLong.empty(), ok(new DeltaMutations(LOCAL, location(path()), racing(calls,
                    () -> commit(path(), new DeltaLog.Remove(file.path(), 0L, true, null)))).delete(id(id -> id == 1),
                            null)));
            assertEquals(List.of(0L, 1L), versions(path()));
            assertEquals(List.of(), ids(read(path(), null)));
        }

        @Test
        void testAMERGEReadingAnotherSchemaThanTheBoundOneIsAConflict() {
            ok(WRITER.write(LOCAL, location(path()), only(1, 2)));
            final var mutations = new DeltaMutations(LOCAL, location(path()), DeltaOptions.defaults());
            ok(mutations.schema());
            ok(new DeltaWriter(DeltaOptions.builder().mode(DeltaWriteMode.OVERWRITE).build()).write(LOCAL,
                    location(path()), xs(1, 0)));
            failsWith(mutations.merge(xs(2, 0), List.of("id"), null, true, true), Kind.CONFLICT, "Delta table "
                    + location(path()) + ": its schema changed while the statement ran; run the statement again to "
                    + "bind it to the new schema");
            assertEquals(List.of(1L), ids(read(path(), null)));
        }

        @Test
        void testAConcurrentProtocolChangeRunsAMergeAgain() {
            ok(WRITER.write(LOCAL, location(path()), only(1, 2)));
            final var calls = new AtomicInteger();
            ok(new DeltaMutations(LOCAL, location(path()), racing(calls, () -> commit(path(),
                    new DeltaLog.Protocol(1, 1, null, null)))).merge(only(2, 3), List.of("id"), null, true, true));
            assertEquals(2, calls.get());
            assertEquals(List.of(0L, 1L, 2L), versions(path()));
            assertEquals(List.of(1L, 3L), ids(read(path(), null)));
        }
    }

    /**
     * A mutation over a concurrent append its predicate cannot read commits in its first run:
     * the appended files' partition values or statistics exclude the filter it pruned its reads by. One
     * it could read runs the statement again, as before.
     */
    @Nested
    class Disjoint {

        private final DeltaWriter partitioned = new DeltaWriter(DeltaOptions.builder().partitions(List.of("x"))
                .build());

        private static Reads reads(final String column, final long value) {
            return new Reads(Set.of(column), RowFilter.compare(column, FilterOp.EQ, value));
        }

        /**
         * The rows of the table at {@link #path}, each as text, sorted.
         */
        private List<String> texts() {
            return read(path(), null).rows().stream().map(row -> "{id=" + row.get("id") + ", x=" + row.get("x") + "}")
                    .sorted().toList();
        }

        /**
         * Updates x = 1's rows to id 9 while {@code concurrent} commits, returning the runs it took.
         */
        private int update(final Runnable concurrent) {
            final var calls = new AtomicInteger();
            ok(new DeltaMutations(LOCAL, location(path()), racing(calls, concurrent)).update(DeleteTests.where(
                    row -> (Long) row.get("x") == 1), Map.of("id", set("id", DataType.INT64, row -> 9L)),
                    reads("x", 1)));
            return calls.get();
        }

        @Test
        void testAnUpdateCommitsOverAnAppendToAnotherPartition() {
            ok(partitioned.write(LOCAL, location(path()), xs(1, 1, 2, 2)));
            assertEquals(1, update(() -> ok(partitioned.write(LOCAL, location(path()), xs(3, 2)))));
            assertEquals(List.of(0L, 1L, 2L), versions(path()));
            assertEquals(List.of("{id=2, x=2}", "{id=3, x=2}", "{id=9, x=1}"), texts());
        }

        @Test
        void testAnUpdateRunsAgainOverAnAppendToItsPartition() {
            ok(partitioned.write(LOCAL, location(path()), xs(1, 1, 2, 2)));
            assertEquals(2, update(() -> ok(partitioned.write(LOCAL, location(path()), xs(3, 1)))));
            // The run again reads the appended row too.
            assertEquals(List.of("{id=2, x=2}", "{id=9, x=1}", "{id=9, x=1}"), texts());
        }

        @Test
        void testADeleteCommitsOverAnAppendItsStatisticsExclude() {
            ok(WRITER.write(LOCAL, location(path()), xs(1, 0, 2, 0)));
            final var calls = new AtomicInteger();
            ok(new DeltaMutations(LOCAL, location(path()), racing(calls, () -> ok(WRITER.write(LOCAL, location(path()),
                    xs(100, 0, 101, 0))))).delete(id(id -> id == 1), reads("id", 1)));
            assertEquals(1, calls.get());
            assertEquals(List.of("{id=100, x=0}", "{id=101, x=0}", "{id=2, x=0}"), texts());
            // An append whose range holds the deleted id is read again.
            final var again = new AtomicInteger();
            ok(new DeltaMutations(LOCAL, location(path()), racing(again, () -> ok(WRITER.write(LOCAL,
                    location(path()), xs(0, 7, 5, 7))))).delete(id(id -> id == 2), reads("id", 2)));
            assertEquals(2, again.get());
        }

        @Test
        void testAMergeCommitsOverAnAppendOutsideItsSourceKeys() {
            ok(WRITER.write(LOCAL, location(path()), xs(1, 0, 2, 0)));
            final var calls = new AtomicInteger();
            ok(new DeltaMutations(LOCAL, location(path()), racing(calls, () -> ok(WRITER.write(LOCAL, location(path()),
                    xs(50, 0))))).merge(xs(2, 5, 3, 5), List.of("id"), Map.of(), false, true, null, null));
            assertEquals(1, calls.get());
            assertEquals(List.of("{id=1, x=0}", "{id=2, x=0}", "{id=3, x=5}", "{id=50, x=0}"), texts());
            final var again = new AtomicInteger();
            ok(new DeltaMutations(LOCAL, location(path()), racing(again, () -> ok(WRITER.write(LOCAL,
                    location(path()), xs(4, 0))))).merge(xs(4, 5), List.of("id"), Map.of(), false, true, null, null));
            assertEquals(2, again.get());
        }
    }
}

package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaLog.Metadata;
import com.libdbm.bigdata.scan.Mutations;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.FixtureTests.read;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.ReaderTests.table;
import static com.libdbm.bigdata.format.delta.WriterTests.ids;
import static com.libdbm.bigdata.format.delta.WriterTests.only;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link DeltaMutations#delete}, by deletion vectors: write, read and time travel, an overwrite with deletion vectors,
 * the streamed and the parallel read, and a concurrent {@code appendOnly=true} commit aborting a DELETE. Reads go
 * through {@link DeltaReader}, and the row predicates are {@link Mutations.Where}s over each row.
 */
@Timeout(60)
class DeleteTests {

    private static final DeltaWriter WRITER = new DeltaWriter(DeltaOptions.defaults());

    @TempDir
    Path directory;

    /**
     * The row-level changes of the table at {@code root} in {@code storage}, with the default options.
     */
    static DeltaMutations mutations(final Storage storage, final Location root) {
        return new DeltaMutations(storage, root, DeltaOptions.defaults());
    }

    /**
     * A row predicate: a {@link Mutations.Where} answering {@code test} for each row of a chunk.
     */
    static Mutations.Where where(final Predicate<Map<String, Object>> test) {
        return rows -> {
            final var answers = new ArrayList<Boolean>(rows.size());
            for (var i = 0; i < rows.size(); i++) {
                answers.add(test.test(rows.row(i)));
            }
            return BoolColumn.of("where", answers);
        };
    }

    /**
     * A {@link Mutations.Where} matching the rows whose {@code id} passes {@code test}.
     */
    static Mutations.Where id(final Predicate<Long> test) {
        return where(row -> test.test((Long) row.get("id")));
    }

    private static long[] range(final int count) {
        return LongStream.range(0, count).toArray();
    }

    /**
     * The {@code id}s of {@code table}, in its order.
     */
    private static List<Long> order(final Table table) {
        return table.column("id").value().orElseThrow().values().stream().map(value -> (Long) value).toList();
    }

    private static Set<Long> set(final Table table) {
        return new HashSet<>(order(table));
    }

    private Path path() {
        return directory.resolve("tbl");
    }

    private OptionalLong delete(final Mutations.Where where) {
        return ok(mutations(LOCAL, location(path())).delete(where, null));
    }

    @Nested
    class CoreDeltaDeleteViaDeletionVectors {

        @Test
        void testDeleteMarksRowsReadExcludesThemTimeTravelRestores() {
            ok(WRITER.write(LOCAL, location(path()), ids(range(1000))));
            assertEquals(OptionalLong.of(1), delete(id(id -> id >= 500)));
            final var after = order(read(path(), null));
            assertEquals(500, after.size());
            assertEquals(0L, after.getFirst());
            assertEquals(499L, after.getLast());
            // Time travel to before the delete still sees all rows.
            assertEquals(1000, read(path(), 0L).size());
        }

        @Test
        void testASecondDeleteMergesWithTheExistingDeletionVector() {
            ok(WRITER.write(LOCAL, location(path()), ids(range(10))));
            delete(id(id -> id == 0));
            delete(id(id -> id == 9));
            assertEquals(List.of(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L), order(read(path(), null)));
        }
    }

    @Nested
    class OverwriteAndDeletionVectors {

        private final DeltaWriter overwrite = new DeltaWriter(DeltaOptions.builder().mode(DeltaWriteMode.OVERWRITE)
                .build());

        @Test
        void testOverwriteAfterADeleteReplacesAllPriorData() {
            ok(WRITER.write(LOCAL, location(path()), only(0, 1, 2)));
            delete(id(id -> id == 0));
            assertEquals(Set.of(1L, 2L), set(read(path(), null)));
            ok(overwrite.write(LOCAL, location(path()), only(9)));
            // A tombstone is matched by path and deletion vector; one without the vector would match nothing.
            assertEquals(Set.of(9L), set(read(path(), null)));
        }

        @Test
        void testOverwriteAfterADeleteStillTimeTravels() {
            ok(WRITER.write(LOCAL, location(path()), only(0, 1, 2)));
            delete(id(id -> id == 0));
            ok(overwrite.write(LOCAL, location(path()), only(9)));
            assertEquals(Set.of(1L, 2L), set(read(path(), 1L)));
        }

        @Test
        void testOverwriteWithNoDeletionVectorStillReplacesData() {
            ok(WRITER.write(LOCAL, location(path()), only(0, 1, 2)));
            ok(overwrite.write(LOCAL, location(path()), only(9)));
            assertEquals(Set.of(9L), set(read(path(), null)));
        }
    }

    @Nested
    class ReadBatchesStreaming {

        @Test
        void testReadBatchesAppliesTheDeletionVectorAcrossBatches() {
            ok(WRITER.write(LOCAL, location(path()), only(10, 20, 30, 40, 50)));
            // The vector removes positions 1 (20) and 3 (40).
            delete(id(id -> id == 20 || id == 40));
            // A small batch size forces several batches, exercising the offset tracking.
            final List<Table> batches;
            try (var stream = new DeltaReader(DeltaOptions.defaults()).batches(LOCAL, location(path()), 2,
                    ScanOptions.defaults())) {
                batches = stream.map(Result::value).toList();
            }
            final var rows = new ArrayList<Long>();
            batches.forEach(batch -> rows.addAll(order(batch)));
            assertEquals(List.of(10L, 30L, 50L), rows.stream().sorted().toList());
            assertTrue(batches.size() > 1, "actually streamed, not one blob");
            assertEquals(Set.of(10L, 30L, 50L), set(read(path(), null)));
        }
    }

    @Nested
    class ParallelRead {

        @Test
        void testDeletionVectorTableReadsIdenticallyUnderConcurrency() {
            final var schema = new Schema(List.of(Field.of("id", DataType.INT64, false),
                    Field.of("region", DataType.STRING, false)));
            ok(WRITER.write(LOCAL, location(path()), table(schema, List.of(row("id", 1L, "region", "us"),
                    row("id", 2L, "region", "eu"), row("id", 3L, "region", "us"), row("id", 4L, "region", "eu")))));
            delete(id(id -> id == 2 || id == 3));
            final var sequential = read(path(), null).rows();
            final var parallel = ok(new DeltaReader(DeltaOptions.builder().concurrency(4).build()).read(LOCAL,
                    location(path()), ScanOptions.defaults())).rows();
            assertEquals(sequential, parallel);
            assertEquals(Set.of(1L, 4L), sequential.stream().map(row -> row.get("id"))
                    .collect(Collectors.toSet()));
        }
    }

    @Nested
    class CommitCoordinatorClaimsAndConflicts {

        @Test
        void testAConcurrentAppendOnlyTrueCommitAbortsADelete() {
            ok(WRITER.write(LOCAL, location(path()), only(1, 2, 3)));
            final var log = new DeltaLog(LOCAL, location(path()));
            final var metadata = ok(log.snapshot(null, null)).metadata();
            final var done = new boolean[1];
            // Another writer turns on appendOnly while the DELETE is in flight.
            final DeltaCoordinator concurrent = (table, build, label) -> {
                if (!done[0]) {
                    done[0] = true;
                    ok(log.commit(1, List.of(new Metadata(metadata.id(), metadata.name(), metadata.schema(),
                            metadata.partitions(), Map.of("delta.appendOnly", "true"), metadata.created()))));
                }
                return DeltaCoordinator.filesystem(16).commit(table, build, label);
            };
            // The commit conflicts, and the DELETE run again on the new version finds the table append-only.
            failsWith(new DeltaMutations(LOCAL, location(path()), DeltaOptions.builder().coordinator(concurrent)
                    .build()).delete(id(id -> id == 2), null), Kind.DENIED, "delta.appendOnly=true");
            assertEquals(Set.of(1L, 2L, 3L), set(read(path(), null)));
        }
    }
}

package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.Mutations;
import com.libdbm.bigdata.sql.SQLInvariantEvaluator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicInteger;

import static com.libdbm.bigdata.format.delta.DeleteTests.id;
import static com.libdbm.bigdata.format.delta.DeleteTests.mutations;
import static com.libdbm.bigdata.format.delta.DeleteTests.where;
import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.ids;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.FixtureTests.read;
import static com.libdbm.bigdata.format.delta.MergeTests.pair;
import static com.libdbm.bigdata.format.delta.PropertyTests.invariant;
import static com.libdbm.bigdata.format.delta.UpdateTests.set;
import static com.libdbm.bigdata.format.delta.WriterTests.only;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Invariants on UPDATE, DELETE and MERGE: with no evaluator an UPDATE is refused; with one a satisfying UPDATE
 * commits and a violating one is INVALID, committing nothing. Both strategies of UPDATE, MERGE update and insert
 * violations, a satisfying MERGE, a DELETE, and the {@link Context} wiring. Each table's {@code id} declares
 * {@code id > 0}.
 */
class InvariantDMLTests {

    private static final DeltaWriter PLAIN = new DeltaWriter(DeltaOptions.defaults());

    private static final DeltaOptions CHECKED = DeltaOptions.builder().invariants(new SQLInvariantEvaluator())
            .build();

    private static final DeltaWriter WRITER = new DeltaWriter(CHECKED);

    @TempDir
    Path directory;

    /**
     * Sets {@code id} to {@code value} in every row.
     */
    private static Map<String, Mutations.Setter> assign(final long value) {
        return Map.of("id", set("id", DataType.INT64, row -> value));
    }

    private Path path() {
        return directory.resolve("tbl");
    }

    /**
     * The table's row-level changes, checked against its invariants by the SQL evaluator.
     */
    private DeltaMutations checked() {
        return new DeltaMutations(LOCAL, location(path()), CHECKED);
    }

    /**
     * The rows of {@code id} 1 and 2, {@code id > 0} declared on version 0.
     */
    @BeforeEach
    void setup() throws IOException {
        ok(PLAIN.write(LOCAL, location(path()), only(1, 2)));
        invariant(path(), false, "{\"expression\":{\"expression\":\"id > 0\"}}");
    }

    /**
     * The INVALID message for {@code count} rows failing {@code id > 0}.
     */
    private String violated(final long count) {
        return "Delta invariant violated on " + location(path()) + ": " + count + " row(s) fail \"id > 0\" (declared "
                + "by column \"id\"): no data was committed";
    }

    private List<Long> versions() {
        return ok(new DeltaLog(LOCAL, location(path())).versions());
    }

    @Nested
    class DeltaInvariants {

        @Test
        void testUpdateIsRefused() {
            failsWith(mutations(LOCAL, location(path())).update(where(row -> true), assign(-1), null),
                    Kind.UNSUPPORTED);
        }
    }

    @Nested
    class Enforced {

        @Test
        void testUpdateStillRefusesItCannotEnforceThemYet() {
            // The evaluator checks every row the update writes.
            failsWith(checked().update(where(row -> true), assign(-1), null), Kind.INVALID,
                    violated(2));
            assertEquals(List.of(0L), versions());
            assertEquals(OptionalLong.of(1), ok(checked().update(id(id -> id == 2),
                    assign(5), null)));
            assertEquals(List.of(1L, 5L), ids(read(path(), null)));
        }
    }

    @Nested
    class Added {

        @Test
        void testAnUpdateAndAMergeByDeletionVectorsAreChecked() {
            // A DELETE needs no check, and turns on deletion vectors, which the update then writes by.
            assertEquals(OptionalLong.of(1), ok(checked().delete(id(id -> id == 2), null)));
            ok(WRITER.write(LOCAL, location(path()), only(3)));
            failsWith(checked().update(id(id -> id == 3), assign(0), null), Kind.INVALID,
                    violated(1));
            failsWith(checked().merge(only(3), List.of("id"), Map.of("id", pair("id",
                    DataType.INT64, (target, source) -> -3L)), false, false), Kind.INVALID,
                    violated(1));
            assertEquals(List.of(0L, 1L, 2L), versions());
            ok(checked().update(id(id -> id == 3), assign(4), null));
            assertEquals(List.of(1L, 4L), ids(read(path(), null)));
        }

        @Test
        void testADeleteIsAllowedEvaluatorOrNot() {
            // A DELETE writes no new row, so it cannot violate an invariant, with an evaluator or without one.
            ok(mutations(LOCAL, location(path())).delete(id(id -> id == 2), null));
            assertEquals(List.of(1L), ids(read(path(), null)));
            ok(checked().delete(id(id -> id == 1), null));
            assertEquals(List.of(), ids(read(path(), null)));
        }

        @Test
        void testAMergeUpdateThatViolatesCommitsNothing() {
            failsWith(checked().merge(only(2), List.of("id"), Map.of("id", pair("id",
                    DataType.INT64, (target, source) -> -1L)), false, false), Kind.INVALID,
                    violated(1));
            assertEquals(List.of(0L), versions());
        }

        @Test
        void testAMergeInsertThatViolatesCommitsNothing() {
            failsWith(checked().merge(only(-3), List.of("id"), null, false, true), Kind.INVALID, violated(1));
            assertEquals(List.of(0L), versions());
            assertEquals(List.of(1L, 2L), ids(read(path(), null)));
        }

        @Test
        void testASatisfyingMergeCommits() {
            ok(checked().merge(only(2, 3), List.of("id"), Map.of("id", pair("id",
                    DataType.INT64, (target, source) -> 7L)), false, true));
            assertEquals(List.of(1L, 3L, 7L), ids(read(path(), null)));
        }

        @Test
        void testTheContextGivesTheEvaluatorAndTheCoordinator() {
            final var commits = new AtomicInteger();
            final DeltaCoordinator counting = (log, build, label) -> {
                commits.incrementAndGet();
                return DeltaCoordinator.filesystem(16).commit(log, build, label);
            };
            failsWith(new DeltaMutations(LOCAL, location(path()), Context.of(DeltaOptions.defaults()))
                    .update(where(row -> true), assign(-1), null), Kind.UNSUPPORTED);
            final var mutations = new DeltaMutations(LOCAL, location(path()), Context.of(DeltaOptions.defaults(),
                    new SQLInvariantEvaluator(), counting));
            failsWith(mutations.update(where(row -> true), assign(-1), null), Kind.INVALID, violated(2));
            ok(mutations.update(id(id -> id == 1), assign(6), null));
            assertEquals(1, commits.get());
            assertTrue(ids(read(path(), null)).contains(6L));
        }
    }
}

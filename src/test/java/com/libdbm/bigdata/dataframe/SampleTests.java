package com.libdbm.bigdata.dataframe;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.dataframe.DataFrameTests.row;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code sample}: a chain ending in a sample, a seeded sample's determinism, the intermediate byte cap, the
 * execution policy reaching a sample's plan, a fraction outside 0 to 1 refused, and the operator's caps.
 */
class SampleTests {

    /**
     * A frame of one {@code id} column, 0 to {@code count - 1}, and a second column {@code column}.
     */
    private static DataFrame frame(final int count, final String column) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < count; i++) {
            rows.add(row("id", (long) i, column, "x" + i));
        }
        return ok(DataFrame.rows(rows));
    }

    /**
     * A frame of one {@code id} column, {@code from} to {@code count - 1}.
     */
    private static DataFrame ids(final int from, final int count) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = from; i < count; i++) {
            rows.add(row("id", (long) i));
        }
        return ok(DataFrame.rows(rows));
    }

    private static List<Object> ids(final Table table) {
        final var column = table.column("id").value().orElseThrow();
        final var out = new ArrayList<Object>(table.size());
        for (var row = 0; row < table.size(); row++) {
            out.add(column.value(row));
        }
        return out;
    }

    private static ScanOptions bytes(final Long cap) {
        return ScanOptions.builder().maxBytes(cap).build();
    }

    @Nested
    class PlanFusion {

        @Test
        void testAChainEndingInAnUnfusibleOpSampleStillWorks() {
            final var out = ok(ids(0, 100).filter("id >= 50").sample(0.2, 7L).execute());
            assertEquals(10, out.size()); // 50 rows after filter, 20% sampled
            for (final var id : ids(out)) {
                assertTrue((Long) id >= 50);
            }
        }
    }

    @Nested
    class StubFixes {

        @Test
        void testSampleWithASeedIsDeterministic() {
            final var a = ok(ids(1, 6).sample(0.6, 42L).execute());
            final var b = ok(ids(1, 6).sample(0.6, 42L).execute());
            assertEquals(ids(a), ids(b));
        }
    }

    @Nested
    class IntermediateByteCap {

        @Test
        void testATinyMaxBytesBoundsAnUnfusedIntermediateNullOptsOut() {
            final var frame = ids(0, 100).sample(1.0);
            failsWith(frame.execute(bytes(1L), EngineOptions.defaults()), Kind.LIMIT);
            assertEquals(100, ok(frame.execute(bytes(null), EngineOptions.defaults())).size());
        }
    }

    @Nested
    class ExecutionPolicyReachesNestedPlans {

        @Test
        void testACallersByteCapBoundsTheJoinsRIGHTSide() {
            // The join yields 1 row, so only the right side's own materialization (forced by sample) can fail.
            failsWith(frame(1, "l").join(frame(5000, "r").sample(1.0), "id", DataFrame.Join.INNER)
                    .execute(bytes(1024L), EngineOptions.defaults()), Kind.LIMIT);
        }

        @Test
        void testACallersByteCapBoundsAUnionsRightSide() {
            failsWith(frame(1, "l").union(frame(5000, "l").sample(1.0))
                    .execute(bytes(1024L), EngineOptions.defaults()), Kind.LIMIT);
        }

        @Test
        void testAGenerousCapLetsTheSameJoinThrough() {
            final var table = ok(frame(1, "l").join(frame(5000, "r").sample(1.0), "id", DataFrame.Join.INNER)
                    .execute());
            assertEquals(1, table.size());
        }
    }

    @Nested
    class ColumnAndTableRobustness {

        @Test
        void testSampleRejectsAFractionOutside0To1() {
            final var frame = ids(1, 2);
            for (final var fraction : List.of(-0.1, 1.5, Double.NaN)) {
                failsWith(frame.sample(fraction).execute(), Kind.INVALID, "fraction");
            }
        }
    }

    @Nested
    class Operator {

        @Test
        void testTheMessages() {
            final var frame = ids(1, 6);
            final var expected = Map.of(-0.1, "-0.1", 1.5, "1.5", Double.NaN, "NaN", 1e21, "1e+21");
            for (final var entry : expected.entrySet()) {
                assertEquals("sample fraction must be between 0 and 1, got " + entry.getValue(),
                        failsWith(frame.sample(entry.getKey()).execute(), Kind.INVALID).message());
            }
        }

        @Test
        void testTheSeededRows() {
            assertEquals(List.of(3L, 4L, 1L), ids(ok(ids(1, 6).sample(0.6, 42L).execute())));
            assertEquals(List.of(70L, 55L, 66L, 86L, 76L, 78L, 52L, 50L, 79L, 67L),
                    ids(ok(ids(0, 100).filter("id >= 50").sample(0.2, 7L).execute())));
        }

        @Test
        void testTheCountRoundsHalfAwayFromZero() {
            // round(5 * 0.5) is 3, rounding half away from zero.
            assertEquals(List.of(5L, 1L, 2L), ids(ok(ids(1, 6).sample(0.5, 1L).execute())));
        }

        @Test
        void testAnUnseededSampleKeepsRoundNFractionRows() {
            final var out = ids(ok(ids(0, 100).sample(0.25).execute()));
            assertEquals(25, out.size());
            assertEquals(25, out.stream().distinct().count());
        }

        @Test
        void testAnEmptyInputGivesAnEmptySample() {
            final var out = ok(ids(0, 10).filter("id < 0").sample(0.5, 1L).execute());
            assertEquals(0, out.size());
            assertEquals(List.of("id"), out.schema().names());
        }

        @Test
        void testTheInputIsHeldUnderTheOptionsByteCap() {
            final var options = EngineOptions.builder().maxMaterializedBytes(1024L).build();
            assertEquals("sample input exceeds maxBytes=1024; pass ScanOptions.builder().maxBytes(null) to allow "
                    + "it, or read in batches (a reader's batches, SQLEngine.stream) for bounded memory",
                    failsWith(ids(0, 5000).sample(0.5, 1L).execute(bytes(null), options), Kind.LIMIT).message());
        }

        @Test
        void testTheInputIsHeldUnderTheMemoryBudget() {
            final var options = EngineOptions.builder().memory(100L).strict(true).build();
            failsWith(ids(0, 5000).sample(0.5, 1L).execute(bytes(null), options), Kind.LIMIT,
                    "sample input exceeds the memory budget");
        }

        // With spilling off the sample still holds its input under the memory budget: it reads the options' budget
        // whether or not the other operators may spill.
        @Test
        void testWithSpillingOffTheInputIsHeldUnderTheMemoryBudget() {
            for (final var strict : List.of(true, false)) {
                final var options = EngineOptions.builder().memory(100L).strict(strict).threshold(0).build();
                failsWith(ids(0, 5000).sample(0.5, 1L).execute(bytes(null), options), Kind.LIMIT,
                        "sample input exceeds the memory budget");
            }
            final var options = EngineOptions.builder().threshold(0).build();
            assertEquals(2500, ok(ids(0, 5000).sample(0.5, 1L).execute(bytes(null), options)).size());
        }

        // The sample yields its rows in batches of 1,024.
        @Test
        void testTheSampleYieldsBatchesOf1024Rows() {
            try (var batches = ids(0, 5000).sample(0.5, 1L).stream()) {
                assertEquals(List.of(1024, 1024, 452), batches.map(batch -> ok(batch).size()).toList());
            }
        }

        @Test
        void testTheSampleSpansSeveralBatches() {
            final var out = ids(ok(ids(0, 5000).sample(0.5, 1L).execute()));
            assertEquals(2500, out.size());
            assertEquals(2500, out.stream().distinct().count());
            // The reference rows for this seed, across the batch boundary at 1,024.
            assertEquals(List.of(1204L, 1157L, 3769L, 2161L, 3467L), out.subList(0, 5));
            assertEquals(3094L, out.get(1024));
            assertEquals(572L, out.getLast());
        }
    }
}

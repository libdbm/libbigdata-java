package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.MemoryManager;
import com.libdbm.bigdata.sql.internal.Operator;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;
import com.libdbm.bigdata.sql.internal.expression.Builtin;
import com.libdbm.bigdata.sql.internal.expression.PhysicalAggregateExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalColumnExpression;
import com.libdbm.bigdata.sql.internal.physical.PhysicalAggregate;
import com.libdbm.bigdata.sql.internal.spill.Session;
import com.libdbm.bigdata.sql.internal.spill.SpillBudget;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static com.libdbm.bigdata.sql.SortSpillTests.budgeted;
import static com.libdbm.bigdata.sql.SortSpillTests.data;
import static com.libdbm.bigdata.sql.SortSpillTests.engine;
import static com.libdbm.bigdata.sql.SortSpillTests.files;
import static com.libdbm.bigdata.sql.SortSpillTests.matches;
import static com.libdbm.bigdata.sql.SortSpillTests.rows;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The aggregate's partitioned spill: GROUP BY and global aggregates, with cleanup and cancellation, DISTINCT under
 * spill, and a GROUP BY under the memory budget; then the DISTINCT budget's caps; then, over hand-made inputs
 * ({@link Inputs}), aggregates over failing inputs. Every engine spills under a {@link TempDir}, and every test that
 * spills checks that no spill file is left. Each query is compared at several thresholds with the same query in
 * memory.
 */
class AggregateSpillTests {

    private static final int ROWS = 8000;
    private static final String SETS = "SELECT cat, x, COUNT(DISTINCT x) AS dx, SUM(y) AS sy FROM t GROUP BY cat, x";

    // GROUP BY (partitioned hash aggregation)
    private static final String STATISTICS = "SELECT id % 3000 AS k, STDDEV(amount) AS sd, VAR_POP(score) AS vp, "
            + "MEDIAN(amount) AS m, QUANTILE_CONT(score, 0.25) AS qc, QUANTILE_DISC(amount, 0.75) AS qd, "
            + "MODE(cat) AS mo FROM t GROUP BY id % 3000";
    // The other aggregates, STRING_AGG with and without an ORDER BY inside the call.
    private static final String OTHERS = "SELECT id % 3000 AS k, STRING_AGG(cat, ';') AS sa, "
            + "STRING_AGG(CAST(amount AS VARCHAR), ',' ORDER BY amount DESC, id) AS so, FIRST(score) AS f, "
            + "ANY_VALUE(score ORDER BY amount) AS av, ARG_MIN(id, amount) AS mn, ARG_MAX(cat, score) AS mx, "
            + "BOOL_AND(amount > 100) AS ba, BOOL_OR(score > 400) AS bo, COUNT_IF(amount > 500) AS ci, "
            + "PRODUCT(amount / 1000) AS p, APPROX_COUNT_DISTINCT(cat) AS ac FROM t GROUP BY id % 3000";
    @TempDir
    Path directory;

    private static Table big(final int n) {
        final var cat = new ArrayList<String>(n);
        final var x = new ArrayList<Long>(n);
        final var y = new ArrayList<Double>(n);
        var s = 7919L;
        for (var i = 0; i < n; i++) {
            s = s * 1103515245 + 12345 & 0x7fffffff;
            cat.add("c" + s % 10);
            x.add(s % 5000); // many distinct
            y.add((double) (s % 3000));
        }
        return ok(Table.of("t", List.of(ok(StringColumn.of("cat", cat, false)),
                ok(IntegerColumn.of("x", DataType.INT64, x, false)), ok(FloatColumn.of("y", DataType.FLOAT64, y,
                        false))),
                new Schema(List.of(Field.of("cat", DataType.STRING, false), Field.of("x", DataType.INT64,
                        false), Field.of("y", DataType.FLOAT64, false)))));
    }

    private static PhysicalAggregate counts(final PhysicalPlan input, final long threshold) {
        return new PhysicalAggregate(input, List.of(new PhysicalColumnExpression("k", DataType.INT64, null)),
                List.of(new PhysicalAggregateExpression("COUNT", null, false, null,
                        Builtin.Signature.of(DataType.INT64))),
                List.of("c"), EngineOptions.builder()
                        .threshold(threshold).build());
    }

    @Test
    void testCountSumAvgMinMax() throws IOException {
        matches(directory, data(ROWS), "SELECT cat, COUNT(*) AS n, SUM(amount) AS s, AVG(amount) AS a, "
                + "MIN(amount) AS mn, MAX(amount) AS mx FROM t GROUP BY cat", false);
    }

    @Test
    void testCountDistinct() throws IOException {
        matches(directory, data(ROWS), "SELECT cat, COUNT(DISTINCT amount) AS d FROM t GROUP BY cat", false);
    }

    // Global aggregate (streaming, no GROUP BY)

    @Test
    void testHighCardinalityCOUNTDISTINCTSpillsFewGroupsManyDistinct() throws IOException {
        // Few group keys (about 11) but many distinct ids: the two-level rewrite spills the (cat, id) pairs.
        matches(directory, data(ROWS), "SELECT cat, COUNT(DISTINCT id) AS d FROM t GROUP BY cat", false);
    }

    // Cleanup and cancellation

    @Test
    void testGlobalCOUNTDISTINCTSpills() throws IOException {
        matches(directory, data(ROWS), "SELECT COUNT(DISTINCT id) AS d FROM t", true);
    }

    @Test
    void testGroupByTwoColumns() throws IOException {
        matches(directory, data(ROWS), "SELECT cat, amount, COUNT(*) AS n FROM t GROUP BY cat, amount", false);
    }

    // DISTINCT bounded under spill

    @Test
    void testFewGroupsFoldAsRowsStreamInAndNeverSpill() {
        // 300k rows in 2 groups at a 64 KiB threshold: buffering the rows would pass the threshold many times over,
        // but the group table holds two entries. A 1-byte spill cap fails the query if anything spills.
        final var n = 300_000;
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(64 << 10).directory(directory)
                .maxSpillBytes(1L).build()))) {
            ok(engine.register("t", ok(Table.of("t", List.of(ok(IntegerColumn.of("g", DataType.INT64,
                    LongStream.range(0, n).map(i -> i % 2).boxed().toList(), false)), ok(
                            IntegerColumn.of("v",
                                    DataType.INT64, LongStream.range(0, n).boxed().toList(), false))),
                    new Schema(List.of(
                            Field.of("g", DataType.INT64, false), Field.of("v", DataType.INT64, false)))))));
            final var rows = ok(engine.execute("SELECT g, COUNT(*) AS c, SUM(v) AS s FROM t GROUP BY g ORDER BY g"))
                    .rows();
            final var values = new ArrayList<List<Object>>();
            for (final var row : rows) {
                values.add(List.of(row.get("g"), row.get("c"), row.get("s").toString()));
            }
            assertEquals(List.of(List.of(0L, (long) n / 2, "22499850000"), List.of(1L, (long) n / 2, "22500000000")),
                    values);
        }
    }

    @Test
    void testSkewedKeyHighCardinalityRecursiveRepartition() throws IOException {
        // 90% of rows share one HOT key (a skewed partition that must not be held whole), plus a long tail of
        // distinct keys, which passes a partition's group cap and partitions it again with a salted hash.
        final var n = 40_000;
        final var skew = ok(Table.of("t", List.of(ok(StringColumn.of("k", IntStream.range(0, n)
                .mapToObj(i -> i % 10 == 0 ? "tail" + i : "HOT").toList(), false)), ok(IntegerColumn.of("v",
                        DataType.INT64, LongStream.range(0, n).boxed().toList(), false))),
                new Schema(List.of(
                        Field.of("k", DataType.STRING, false), Field.of("v", DataType.INT64, false)))));
        final var sql = "SELECT k, COUNT(*) AS c, SUM(v) AS s FROM t GROUP BY k";
        final var memory = rows(0, directory, skew, sql);
        final var spilled = rows(4096, directory, skew, sql);
        assertEquals(memory.size(), spilled.size());
        assertEquals(memory.stream().sorted().toList(), spilled.stream().sorted().toList());
        // The hot group is correct and present.
        assertTrue(spilled.stream().anyMatch(row -> row.startsWith("{k=HOT, c=36000,")), spilled.getFirst());
        assertEquals(0, files(directory));
    }

    @Test
    void testSumAvgCountMatchInMemory() throws IOException {
        matches(directory, data(ROWS), "SELECT SUM(amount) AS s, AVG(amount) AS a, COUNT(*) AS n, "
                + "MIN(amount) AS mn, MAX(amount) AS mx FROM t", true);
    }

    // The global memory budget forces spilling

    @Test
    void testSpillingDisabledBudget0KeepsEverythingInMemory() {
        assertEquals(11, rows(0, directory, data(ROWS), "SELECT cat, SUM(amount) AS s FROM t GROUP BY cat").size());
    }

    @Test
    void testCancelledGROUPBYStreamLeavesNoSpillFiles() throws IOException {
        try (var engine = engine(4096, directory)) {
            ok(engine.register("t", data(ROWS)));
            // Two keys per row group, so the table fills and the partitions hold the rest.
            try (var batches = engine.stream("SELECT cat, id, COUNT(*) AS n FROM t GROUP BY cat, id")) {
                ok(batches.iterator().next());
                assertTrue(files(directory) > 0, "the partitions are on disk while they are aggregated");
            }
            assertEquals(0, files(directory));
        }
    }

    @Test
    void testMultiDistinctColumnsSpillAndMatch() throws IOException {
        matches(directory, big(6000), "SELECT cat, COUNT(DISTINCT x) AS dx, COUNT(DISTINCT y) AS dy FROM t "
                + "GROUP BY cat", false);
    }

    // The DISTINCT budget: a DISTINCT over a group key keeps its DISTINCT sets in the one aggregate, as no rewrite
    // applies (a GROUP BY over an expression goes through the lanes).

    @Test
    void testMixedDistinctNonDistinctSpillAndMatch() throws IOException {
        matches(directory, big(6000), "SELECT cat, COUNT(DISTINCT x) AS dx, SUM(y) AS sy, COUNT(*) AS n FROM t "
                + "GROUP BY cat", false);
    }

    @Test
    void testGROUPBYSpillsUnderTheBudgetAndMatchesInMemory() throws IOException {
        final var sql = "SELECT k, COUNT(*) AS n FROM t GROUP BY k ORDER BY k";
        final var budgeted = SortSpillTests.budgeted(directory, sql);
        assertTrue(budgeted.spilled(), "budget should have forced a spill");
        assertEquals(50, budgeted.rows().size());
        assertEquals(rows(0, directory, SortSpillTests.budgeted(ROWS), sql), budgeted.rows());
        assertEquals(0, files(directory));
    }

    @Test
    void testAGROUPBYAloneSpillsUnderTheBudget() throws IOException {
        // Without the ORDER BY, whose sort spills too, only the aggregate's partitions can make the marker again.
        final var sql = "SELECT k, COUNT(*) AS n FROM t GROUP BY k";
        final var budgeted = SortSpillTests.budgeted(directory, sql);
        assertTrue(budgeted.spilled(), "the memory manager's denials should have partitioned the groups");
        assertEquals(rows(0, directory, SortSpillTests.budgeted(ROWS), sql).stream().sorted().toList(),
                budgeted.rows().stream().sorted().toList());
        assertEquals(0, files(directory));
    }

    @Test
    void testAStreamedGROUPBYSpillsUnderTheBudget() throws IOException {
        // A stream reads outside the budget, so the groups, made as it reads, must still be
        // counted against the budget the aggregate was built under.
        final var sql = "SELECT k, COUNT(*) AS n FROM t GROUP BY k";
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(1L << 30).memory(4096L)
                .directory(directory).build()))) {
            ok(engine.register("t", SortSpillTests.budgeted(ROWS)));
            Files.delete(SortSpillTests.marker(directory));
            final var streamed = new ArrayList<String>();
            try (var batches = engine.stream(sql)) {
                batches.forEach(batch -> ok(batch).rows().forEach(row -> streamed.add(row.toString())));
            }
            assertTrue(Files.exists(SortSpillTests.marker(directory)),
                    "the memory manager's denials should have partitioned the groups");
            assertEquals(rows(0, directory, SortSpillTests.budgeted(ROWS), sql).stream().sorted().toList(),
                    streamed.stream().sorted().toList());
        }
        assertEquals(0, files(directory));
    }

    // A partition's bytes, at least 1 MiB, bound the values: eight distinct values of 200,000 characters pass it.
    @Test
    void testTheDistinctValuesArePastAPartitionsBytes() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 8; i++) {
            rows.add(Map.of("cat", "c" + i % 2, "x", "x".repeat(200000) + i, "y", (double) i));
        }
        try (var engine = engine(256, directory)) {
            ok(engine.register("t", ok(Table.rows("t", rows))));
            failsWith(engine.execute(SETS), Kind.LIMIT, "An aggregate holds more than its 1048576-byte budget across "
                    + "all groups (DISTINCT, STRING_AGG, LIST, MEDIAN, a quantile or MODE); raise spillThresholdBytes or "
                    + "reduce the query");
        }
    }

    // The same values grouped by an expression go through the lanes, which spill, so they answer.
    @Test
    void testDistinctValuesGroupedByAnExpressionAnswerPastAPartitionsBytes() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 8; i++) {
            rows.add(Map.of("cat", "c" + i % 2, "x", "x".repeat(200000) + i, "y", (double) i));
        }
        assertEquals(List.of("{c=C0, dx=4, sy=12.0}", "{c=C1, dx=4, sy=16.0}"), rows(256, directory,
                ok(Table.rows("t", rows)), "SELECT UPPER(cat) AS c, COUNT(DISTINCT x) AS dx, SUM(y) AS sy FROM t "
                        + "GROUP BY UPPER(cat) ORDER BY c"));
    }

    // The statistical aggregates: MEDIAN, the quantiles and MODE hold their values, charged to
    // the aggregate's budget, and every one of them folds per group, so a spilled partition answers as memory does.

    @Test
    void testTheDistinctValuesArePastMaxOutputRows() {
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().maxOutputRows(100L).directory(directory)
                .build()))) {
            ok(engine.register("t", big(6000)));
            failsWith(engine.execute(SETS), Kind.LIMIT, "An aggregate holds more than maxOutputRows=100 values "
                    + "across all groups (DISTINCT, STRING_AGG, LIST, MEDIAN, a quantile or MODE); pass "
                    + "EngineOptions.builder().maxOutputRows(null) to allow it (risking OOM) or reduce the query");
        }
    }

    // DISTINCT accumulators are bounded: maxOutputRows holds only output past what an operator
    // reads, so the plan that answers the distinct counts (the lanes' UNION ALL) is not held to it.
    @Test
    void testMultiCOUNTDISTINCTOverALowMaxOutputRowsAnswers() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 40; i++) {
            rows.add(Map.of("k", (long) i, "a", (long) i, "b", (long) i));
        }
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().maxOutputRows(4L).directory(directory)
                .build()))) {
            ok(engine.register("t", ok(Table.rows("t", rows))));
            final var table = ok(engine.execute("SELECT COUNT(DISTINCT a) AS ca, COUNT(DISTINCT b) AS cb FROM t"));
            assertEquals(List.of(Map.of("ca", 40L, "cb", 40L)), table.rows());
        }
    }

    /**
     * Spilling off keeps the DISTINCT values in memory, as it keeps every other operator's, so the DISTINCT values
     * have no byte cap.
     */
    @Test
    void testWithSpillingOffTheDistinctValuesHaveNoByteCap() {
        final var rows = rows(0, directory, big(6000), SETS + " ORDER BY cat, x");
        assertEquals(3486, rows.size());
        assertEquals("{cat=c0, x=0, dx=1, sy=2000.0}", rows.getFirst());
    }

    @Test
    void testTheOtherAggregatesSpillAndMatch() throws IOException {
        matches(directory, data(ROWS), OTHERS, false);
        // Several rows a group, so the ORDER BY and FIRST read the rows in order through the partitions.
        matches(directory, data(ROWS), OTHERS.replace("3000", "1500"), false);
    }

    @Test
    void testTheStatisticalAggregatesSpillAndMatch() throws IOException {
        matches(directory, data(ROWS), STATISTICS, false);
        try (var engine = engine(4096, directory)) {
            ok(engine.register("t", data(ROWS)));
            // 3,000 groups pass the table's cap, so the rest are partitioned to disk.
            try (var batches = engine.stream(STATISTICS)) {
                ok(batches.iterator().next());
                assertTrue(files(directory) > 0, "the partitions are on disk while they are aggregated");
            }
            assertEquals(0, files(directory));
        }
    }

    @Test
    void testAHeldAggregatePastMaxOutputRowsIsLIMIT() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0L; i < 50; i++) {
            rows.add(Map.of("x", i));
        }
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().maxOutputRows(10L).directory(directory)
                .build()))) {
            ok(engine.register("n", ok(Table.rows("n", rows))));
            for (final var call : List.of("MEDIAN(x)", "QUANTILE_DISC(x, 0.5)", "MODE(x)", "STRING_AGG(x)")) {
                failsWith(engine.execute("SELECT " + call + " FROM n"), Kind.LIMIT, "An aggregate holds more than "
                        + "maxOutputRows=10 values across all groups");
            }
            // STDDEV holds no values.
            ok(engine.execute("SELECT STDDEV(x) FROM n"));
        }
    }

    @Test
    void testAHeldAggregatePastAPartitionsBytesIsLIMIT() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 8; i++) {
            rows.add(Map.of("cat", "c" + i % 2, "x", "x".repeat(200000) + i));
        }
        try (var engine = engine(256, directory)) {
            ok(engine.register("t", ok(Table.rows("t", rows))));
            for (final var call : List.of("MEDIAN(x)", "MODE(x)", "QUANTILE_DISC(x, 0.5)", "STRING_AGG(x, ',')")) {
                failsWith(engine.execute("SELECT cat, " + call + " FROM t GROUP BY cat"), Kind.LIMIT,
                        "An aggregate holds more than its 1048576-byte budget across all groups");
            }
        }
        // With spilling off the held values have no byte cap, as the DISTINCT values have none.
        assertEquals(2, rows(0, directory, ok(Table.rows("t", rows)), "SELECT cat, MODE(x) AS m FROM t GROUP BY cat")
                .size());
    }

    // The group table under the memory manager

    @Test
    void testAPartitionPartitionedAgainChargesItsHeldValuesOnce() throws IOException {
        // As the DISTINCT test below: 60,000 groups of one value each, every partition partitioned again, and the
        // values charged before it gave up discharged, so 60,000 values fit under 61,000 but not twice over.
        final var n = 60_000;
        final var table = ok(Table.of("t", List.of(ok(IntegerColumn.of("v", DataType.INT64,
                LongStream.range(0, n).boxed().toList(), false))), new Schema(List.of(
                        Field.of("v", DataType.INT64,
                                false)))));
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(1 << 20).maxOutputRows(61_000L)
                .directory(directory).build()))) {
            ok(engine.register("t", table));
            final var rows = ok(engine.execute("SELECT v + 0 AS k, MEDIAN(v) AS m FROM t GROUP BY v + 0")).rows();
            assertEquals(n, rows.size());
            assertTrue(rows.stream().allMatch(row -> row.get("m").equals(((Long) row.get("k")).doubleValue())));
        }
        assertEquals(0, files(directory));
    }

    @Test
    void testAGroupDeniedOnceIsNotMadeLaterWhenMemoryIsFreed() {
        // 500 bytes are free: key 0 takes 384, key 1 is denied and partitioned. The input then frees 1,500 bytes,
        // and key 1 comes again: it must go to its partition, not be made in the table too, or it is yielded twice.
        final var manager = new MemoryManager(2000, false);
        final var session = ok(Session.open(directory, new SpillBudget(Long.MAX_VALUE)));
        final var schema = new Schema(List.of(Field.of("k", DataType.INT64, false)));
        final var input = new PhysicalPlan() {
            @Override
            public Schema schema() {
                return schema;
            }

            @Override
            public OptionalLong estimate() {
                return OptionalLong.empty();
            }

            @Override
            public Operator execute() {
                return new Operator() {
                    private int pulled;

                    @Override
                    public Schema schema() {
                        return schema;
                    }

                    @Override
                    public Result<Optional<Batch>, ErrorDetails> next() {
                        final var keys = switch (pulled++) {
                            case 0 -> List.of(0L, 1L);
                            case 1 -> {
                                manager.release(1500);
                                yield List.of(1L);
                            }
                            default -> List.<Long>of();
                        };
                        return Result.ok(keys.isEmpty() ? Optional.empty() : Optional.of(new Batch(List.of(ok(
                                IntegerColumn.of("k", DataType.INT64, keys, false))), schema, keys.size())));
                    }

                    @Override
                    public void close() {
                    }
                };
            }
        };
        final var plan = new PhysicalAggregate(input, List.of(new PhysicalColumnExpression("k", DataType.INT64,
                null)), List.of(), List.of(), EngineOptions.defaults());
        assertTrue(manager.reserve(1500));
        final var keys = session.run(() -> manager.run(() -> {
            final var values = new ArrayList<Object>();
            try (var operator = plan.execute()) {
                for (var batch = ok(operator.next()); batch.isPresent(); batch = ok(operator.next())) {
                    for (var row = 0; row < batch.get().rows(); row++) {
                        values.add(batch.get().columns().getFirst().value(row));
                    }
                }
            }
            return values;
        }));
        assertEquals(List.of(0L, 1L), keys);
        ok(session.remove());
    }

    /**
     * GROUP BY k over keys 0 to {@code n - 1} in one batch under {@code manager}: each batch's rows, and the bytes the
     * manager holds while the first batch is out.
     */
    private List<Long> grouped(final MemoryManager manager, final int n) {
        final var session = ok(Session.open(directory, new SpillBudget(Long.MAX_VALUE)));
        final var schema = new Schema(List.of(Field.of("k", DataType.INT64, false)));
        final var keys = LongStream.range(0, n).boxed().toList();
        final var input = new PhysicalPlan() {
            @Override
            public Schema schema() {
                return schema;
            }

            @Override
            public OptionalLong estimate() {
                return OptionalLong.empty();
            }

            @Override
            public Operator execute() {
                return new Operator() {
                    private boolean pulled;

                    @Override
                    public Schema schema() {
                        return schema;
                    }

                    @Override
                    public Result<Optional<Batch>, ErrorDetails> next() {
                        if (pulled) {
                            return Result.ok(Optional.empty());
                        }
                        pulled = true;
                        return Result.ok(Optional.of(new Batch(List.of(ok(IntegerColumn.of("k", DataType.INT64,
                                keys, false))), schema, n)));
                    }

                    @Override
                    public void close() {
                    }
                };
            }
        };
        final var plan = new PhysicalAggregate(input, List.of(new PhysicalColumnExpression("k", DataType.INT64,
                null)), List.of(), List.of(), EngineOptions.defaults());
        final var out = session.run(() -> manager.run(() -> {
            final var rows = new ArrayList<Long>();
            rows.add(0L);
            try (var operator = plan.execute()) {
                for (var batch = ok(operator.next()); batch.isPresent(); batch = ok(operator.next())) {
                    if (rows.size() == 1) {
                        rows.set(0, manager.used());
                    }
                    rows.add((long) batch.get().rows());
                }
            }
            return rows;
        }));
        ok(session.remove());
        return out;
    }

    @Test
    void testTheTableReservesItsGroupsSixtyFourAtATime() {
        final var budget = 1L << 30;
        final var one = grouped(new MemoryManager(budget, false), 1).getFirst();
        final var block = grouped(new MemoryManager(budget, false), 64).getFirst();
        final var more = grouped(new MemoryManager(budget, false), 65).getFirst();
        final var two = grouped(new MemoryManager(budget, false), 128).getFirst();
        // One reservation covers the first 64 groups, a second the next 64.
        assertEquals(one, block);
        assertEquals(more, two);
        assertTrue(more > block, () -> more + " after " + block);
    }

    // The lanes for several DISTINCT aggregates, over qualified group keys

    @Test
    void testABlockPastTheBudgetReservesItsGroupsOneAtATime() {
        final var budget = 1L << 30;
        final var block = grouped(new MemoryManager(budget, false), 64).getFirst();
        final var each = (grouped(new MemoryManager(budget, false), 65).getFirst() - block) / 64;
        // A byte short of the first block: the table holds the 63 groups that fit one at a time, as before blocks,
        // and the rest spill.
        final var rows = grouped(new MemoryManager(block - 1, false), 100);
        assertEquals(63L, rows.get(1), rows.toString());
        assertEquals(100L, rows.stream().skip(1).mapToLong(Long::longValue).sum(), rows.toString());
        assertTrue(rows.getFirst() <= block - 1 && rows.getFirst() >= block - each, rows.toString());
    }

    @Test
    void testAQualifiedGroupKeyReadsThroughTheLanes() {
        final var expected = List.of("{cat=cat_0, d=7, s=225}", "{cat=cat_2, d=8, s=185}", "{cat=cat_3, d=5, s=186}",
                "{cat=cat_6, d=8, s=165}", "{cat=cat_7, d=5, s=112}");
        for (final var threshold : List.of(0L, 1L, 4096L)) {
            assertEquals(expected, rows(threshold, directory, data(50), "SELECT t.cat, COUNT(DISTINCT t.amount) AS d, "
                    + "SUM(t.id) AS s FROM t GROUP BY t.cat HAVING COUNT(*) > 4 ORDER BY t.cat"), "at " + threshold);
        }
    }

    /**
     * Over a join whose sides share a column name the query runs, giving the rows of the same aggregate over a
     * derived table.
     */
    @Test
    void testSeveralDISTINCTAggregatesRunOverAJoinWhoseSidesShareAName() {
        try (var engine = engine(4096, directory)) {
            ok(engine.register("t", data(50)));
            ok(engine.register("u", data(30)));
            final var joined = ok(engine.execute("SELECT t.cat AS c, COUNT(DISTINCT u.amount) AS d, COUNT(*) AS n "
                    + "FROM t JOIN u ON t.id = u.id GROUP BY t.cat ORDER BY c")).rows();
            final var derived = ok(engine.execute("SELECT c, COUNT(DISTINCT a) AS d, COUNT(*) AS n FROM (SELECT "
                    + "t.cat AS c, u.amount AS a FROM t JOIN u ON t.id = u.id) s GROUP BY c ORDER BY c")).rows();
            assertEquals(11, joined.size());
            assertEquals(derived, joined);
        }
    }

    @Test
    void testAPartitionPartitionedAgainChargesItsDistinctValuesOnce() throws IOException {
        // 60,000 groups of one DISTINCT value each, at a 1 MiB threshold: the table holds 2,340 groups and each of
        // the 16 partitions about 3,600, so every partition gives up and is partitioned again. Its values, charged
        // before it gave up, are charged again by its children, so they must be discharged in between: 60,000
        // values fit under the cap of 61,000, but not twice over.
        final var n = 60_000;
        final var table = ok(Table.of("t", List.of(ok(IntegerColumn.of("v", DataType.INT64,
                LongStream.range(0, n).boxed().toList(), false))), new Schema(List.of(
                        Field.of("v", DataType.INT64,
                                false)))));
        final var sql = "SELECT v + 0 AS k, COUNT(DISTINCT v) AS d, SUM(v) AS s FROM t GROUP BY v + 0";
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(1 << 20).maxOutputRows(61_000L)
                .directory(directory).build()))) {
            ok(engine.register("t", table));
            final var rows = ok(engine.execute(sql)).rows();
            assertEquals(n, rows.size());
            assertTrue(rows.stream().allMatch(row -> row.get("d").equals(1L)));
        }
        assertEquals(0, files(directory));
    }

    // The grouped aggregate and the shared memory budget, and blocking operators release what they hold: a COUNT
    // grouped by k over hand-made inputs, one of which returns an Err.

    @Test
    void testSeveralDISTINCTAggregatesOverADecimalKeepItsScaleUnderSpill() throws IOException {
        final var table = ok(Table.of("d", List.of(ok(StringColumn.of("g", IntStream.range(0, 3000)
                .mapToObj(i -> "g" + i % 7).toList(), false)), ok(ListColumn.of("v",
                        DataType.DECIMAL,
                        IntStream.range(0, 3000).mapToObj(i -> BigInteger.valueOf(i % 401 * 5L)).toList(),
                        false))),
                new Schema(List.of(Field.of("g", DataType.STRING, false), Field.decimal("v", 10, 1)
                        .withNullable(false)))));
        final var sql = "SELECT g, COUNT(DISTINCT v) AS c, SUM(DISTINCT v) AS s, MIN(v) AS m FROM d GROUP BY g";
        matches(directory, table, sql, false);
        assertTrue(rows(1, directory, table, sql + " ORDER BY g").getFirst().contains("m=0.0"));
    }

    @Test
    void testAFailingInputReleasesTheGroupsAlreadyReserved() {
        // Only the shared budget could spill; the first batch's 4,000 groups are reserved when the input fails.
        final var manager = new MemoryManager(1L << 30, true);
        final var schema = Inputs.schema("k", false);
        final var plan = counts(Inputs.failing(schema, Inputs.batch(schema, LongStream.range(0, 4000).boxed()
                .toList())), 1L << 30);
        Inputs.run(directory, manager, () -> {
            final var operator = plan.execute();
            failsWith(Malformed.caught(operator::next), Kind.IO, Inputs.FAILED);
            assertTrue(manager.used() > 0, "the groups are reserved");
            operator.close();
            assertEquals(0, manager.used());
            return null;
        });
    }

    @Test
    void testASpilledAggregateWhoseInputFailsReturnsItsRuns() {
        final var manager = new MemoryManager(1L << 30, false);
        final var schema = Inputs.schema("k", false);
        // More keys than the aggregate's 1 MiB floor holds.
        final var plan = counts(Inputs.failing(schema, Inputs.batch(schema, LongStream.range(0, 20000).boxed()
                .toList())), 20000);
        Inputs.run(directory, manager, () -> {
            final var operator = plan.execute();
            failsWith(Malformed.caught(operator::next), Kind.IO, Inputs.FAILED);
            assertTrue(Inputs.spilled(directory) > 0, "the groups past the threshold are spilled");
            operator.close();
            assertEquals(0, manager.used());
            assertEquals(0, Inputs.spilled(directory));
            return null;
        });
    }

    /**
     * Four runs, each named by its statement: DISTINCT aggregates beside other
     * aggregates, or over a group key that is an expression, find their distinct values with the grouped aggregate,
     * which spills, so they answer at a 64 KiB threshold as they do in memory.
     */
    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {
            "SELECT k % 2 AS g, COUNT(DISTINCT v) AS c, COUNT(*) AS n, SUM(w) AS t FROM t GROUP BY k % 2 ORDER BY g",
            "SELECT k % 2 AS g, COUNT(DISTINCT v) AS c, COUNT(DISTINCT w) AS d FROM t GROUP BY k % 2 ORDER BY g",
            "SELECT k + 1 AS g, k, COUNT(DISTINCT s) AS c, MAX(v) AS m FROM t GROUP BY k + 1, k ORDER BY g",
            "SELECT AVG(DISTINCT v) AS a, MIN(DISTINCT w) AS m, SUM(v) AS s FROM t"})
    @Timeout(300)
    void testDistinctAggregatesSpillAndMatch(final String sql) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0L; i < 100_000; i++) {
            rows.add(Map.of("k", i % 3, "v", i % 50_000, "w", i % 37_000, "s", "n" + i % 50_000));
        }
        final var table = ok(Table.rows("t", rows));
        assertEquals(rows(0, directory, table, sql), rows(65_536, directory, table, sql));
    }
}

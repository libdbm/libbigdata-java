package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Resource probes (a join residual that rejects every pair is in {@link OperatorLimitsTests}): a CPU-bound sort or
 * index build answers its deadline within twice the timeout; a spilled join or GROUP BY deletes each partition's runs
 * once drained; and every operator buffer is reserved from the shared pool and returned however the query ends. A
 * spill writes each batch as it is added and holds no frame buffer to reserve.
 */
@Timeout(value = 300, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class ResourceTests {

    @TempDir
    Path directory;

    private static Table ints(final String name, final List<Long> values) {
        return ok(Table.of(name, List.of(ok(IntegerColumn.of("k", DataType.INT64, values, false))),
                new Schema(List.of(Field.of("k", DataType.INT64, false)))));
    }

    // Three million rows, sorted or indexed in one synchronous step.
    @Nested
    class ACPUBoundSortOrIndexBuild {

        // In memory whatever the default threshold: these stages are the in-memory sort and build.
        private static final long MEMORY = 1L << 30;
        private static Map<String, Table> tables;

        private static Table rows(final String name) {
            final var n = 3_000_000;
            return ok(Table.of(name, List.of(ok(IntegerColumn.of("v", DataType.INT64, LongStream.range(0, n)
                    .map(i -> i * 7919 % 2000003).boxed().toList(), false)), ok(StringColumn.of("s",
                            LongStream.range(0, n).mapToObj(i -> "x" + i * 31 % 99991).toList(), true))),
                    new Schema(List.of(Field.of("v", DataType.INT64, false), Field.of("s", DataType.STRING, true)))));
        }

        @BeforeAll
        static void setup() {
            tables = Map.of("a", rows("a"), "b", rows("b"));
        }

        /**
         * {@code sql} answers a deadline within twice it, leaving no spill file and no reserved memory. The deadline
         * is a quarter of the query's own run time, measured first under the same load, so a stage that never checks
         * the deadline takes about four times it and fails.
         */
        private void answers(final String sql) throws IOException, InterruptedException {
            try (var engine = ok(SQLEngine.open(EngineOptions.builder().directory(directory).threshold(MEMORY)
                    .memory(1L << 30).unbounded(true).build()))) {
                for (final var entry : tables.entrySet()) {
                    ok(engine.register(entry.getKey(), entry.getValue()));
                }
                final var work = System.nanoTime();
                ok(engine.execute(sql));
                final var timeout = Duration.ofNanos(System.nanoTime() - work).dividedBy(4);
                assertTrue(timeout.compareTo(Duration.ofMillis(50)) > 0,
                        "the query must run long enough to measure: " + sql);
                final var watch = System.nanoTime();
                failsWith(engine.execute(sql, ScanOptions.defaults(), timeout), Kind.TIMEOUT);
                final var elapsed = Duration.ofNanos(System.nanoTime() - watch);
                assertTrue(elapsed.compareTo(timeout.multipliedBy(2)) < 0, sql + " took " + elapsed + " against "
                        + timeout);
                // The caller may be answered before the query stops: past the deadline the work runs on to its next
                // deadline check, then cleans up.
                final var wait = System.nanoTime();
                while ((SortSpillTests.files(directory) > 0 || engine.memory().used() != 0)
                        && System.nanoTime() - wait < Duration.ofSeconds(2).toNanos()) {
                    Thread.sleep(20);
                }
                assertEquals(0, SortSpillTests.files(directory), sql);
                assertEquals(0, engine.memory().used(), sql);
            }
        }

        /**
         * Over both tables, one twice, so the sort runs long enough to measure with the radix sort
         * and the typed gather.
         */
        @Test
        void testAnInMemoryORDERBY() throws IOException, InterruptedException {
            answers("SELECT COUNT(*) AS n FROM (SELECT s, v FROM (SELECT s, v FROM a UNION ALL SELECT s, v FROM b "
                    + "UNION ALL SELECT s, v FROM a) u ORDER BY s DESC, v) z");
        }

        /**
         * Over both tables, one twice, so the TopN runs long enough to measure with the radix sort
         * and the typed gather.
         */
        @Test
        void testATopNFlush() throws IOException, InterruptedException {
            answers("SELECT COUNT(*) AS n FROM (SELECT s, v FROM (SELECT s, v FROM a UNION ALL SELECT s, v FROM b "
                    + "UNION ALL SELECT s, v FROM a) u ORDER BY s DESC, v LIMIT 1000000) z");
        }

        @Test
        void testAJoinBuild() throws IOException, InterruptedException {
            // Both tables on the build side, so a JIT warmed by earlier tests still takes past the 200 ms floor.
            answers("SELECT COUNT(*) AS n FROM a JOIN (SELECT * FROM b UNION ALL SELECT * FROM a) c "
                    + "ON a.s = c.s AND a.v = c.v");
        }
    }

    @Nested
    class SpillRunsAreDeletedOnceDrained {

        /**
         * The spill files live as each batch of {@code sql}'s stream arrives.
         */
        private List<Long> live(final String sql) throws IOException {
            try (var engine = ok(SQLEngine.open(EngineOptions.builder().directory(directory).threshold(64 << 10)
                    .unbounded(true).build()))) {
                final var values = LongStream.range(0, 200000).boxed().toList();
                ok(engine.register("a", ints("a", values)));
                ok(engine.register("b", ints("b", values)));
                final var counts = new ArrayList<Long>();
                try (var batches = engine.stream(sql)) {
                    final var iterator = batches.iterator();
                    while (iterator.hasNext()) {
                        ok(iterator.next());
                        counts.add(SortSpillTests.files(directory));
                    }
                }
                return counts;
            }
        }

        private void deletes(final String sql) throws IOException {
            final var counts = live(sql);
            assertTrue(counts.size() > 2, sql);
            assertTrue(counts.getFirst() > 0, "it spills: " + sql);
            assertTrue(counts.getLast() < counts.getFirst(), counts::toString);
            assertEquals(0, SortSpillTests.files(directory), sql);
        }

        @Test
        void testSELECTAKFROMAJOINBONAKBK() throws IOException {
            deletes("SELECT a.k FROM a JOIN b ON a.k = b.k");
        }

        @Test
        void testSELECTKCOUNTASNFROMAGROUPBYK() throws IOException {
            deletes("SELECT k, COUNT(*) AS n FROM a GROUP BY k");
        }
    }

    @Nested
    class EveryBufferIsReserved {

        private static Table rows(final String name, final int n) {
            return ints(name, LongStream.range(0, n).map(i -> i * 7919 % 1000003).boxed().toList());
        }

        /**
         * The memory in use as each batch of {@code sql}'s stream arrives.
         */
        private static List<Long> used(final SQLEngine engine, final String sql) {
            final var used = new ArrayList<Long>();
            try (var batches = engine.stream(sql)) {
                batches.forEachOrdered(batch -> {
                    ok(batch);
                    used.add(engine.memory().used());
                });
            }
            return used;
        }

        /**
         * {@code n} rows of key 0 and {@code v} counting up: one hot key.
         */
        private static Table hot(final String name, final int n) {
            return ok(Table.of(name, List.of(ok(IntegerColumn.of("k", DataType.INT64, Collections.nCopies(n, 0L),
                    false)), ok(IntegerColumn.of("v", DataType.INT64, LongStream.range(0, n).boxed().toList(), false))),
                    new Schema(List.of(Field.of("k", DataType.INT64, false), Field.of("v", DataType.INT64, false)))));
        }

        private SQLEngine engine(final long threshold, final boolean strict) {
            final var engine = ok(SQLEngine.open(EngineOptions.builder().directory(directory).threshold(threshold)
                    .memory(64L << 20).strict(strict).unbounded(true).build()));
            ok(engine.register("a", rows("a", 400000)));
            ok(engine.register("b", rows("b", 400000)));
            return engine;
        }

        private SQLEngine engine() {
            return engine(64 << 10, false);
        }

        @Test
        void testASpilledJoinReservesItsPartitionBuilds() {
            try (var engine = engine()) {
                ok(engine.execute("SELECT COUNT(*) AS n FROM a JOIN b ON a.k = b.k"));
                // Each of 16 partitions builds about 200 KB, past the 64 KB threshold the first phase holds.
                assertTrue(engine.memory().peak() > 150 << 10, () -> "peak " + engine.memory().peak());
                assertEquals(0, engine.memory().used());
            }
        }

        @Test
        void testATopNReservesItsPool() {
            try (var engine = engine(256 << 20, false)) {
                ok(engine.execute("SELECT k FROM a ORDER BY k LIMIT 5000"));
                // The pool holds the 5,000 kept rows and a buffer as large.
                assertTrue(engine.memory().peak() > 40 << 10, () -> "peak " + engine.memory().peak());
                assertEquals(0, engine.memory().used());
            }
        }

        @Test
        void testASpilledSortHoldsNothingWhileItMerges() {
            try (var engine = engine()) {
                final var used = used(engine, "SELECT k FROM a ORDER BY k");
                assertFalse(used.isEmpty());
                assertEquals(0L, used.getFirst());
            }
        }

        // A residual over one hot key leaves the block nested loop as the only plan: each block of the build side is
        // reserved while it is probed, and returned however the query ends.
        private void reserves(final String type) {
            try (var engine = engine()) {
                ok(engine.register("l", hot("l", 200)));
                ok(engine.register("r", hot("r", 200000)));
                final var sql = "SELECT l.v AS lv, r.v AS rv FROM l " + type + "JOIN r ON l.k = r.k AND r.v - l.v = 5";
                final var used = used(engine, sql);
                assertFalse(used.isEmpty());
                assertTrue(used.stream().allMatch(bytes -> bytes > 0), used::toString);
                assertEquals(0, engine.memory().used());
                try (var batches = engine.stream(sql)) {
                    ok(batches.iterator().next());
                }
                assertEquals(0, engine.memory().used());
            }
        }

        @Test
        void testABlockNestedLoopWithAResidualReservesItsBlocks() {
            reserves("");
        }

        @Test
        void testALEFTBlockNestedLoopWithAResidualReservesItsBlocks() {
            reserves("LEFT ");
        }

        @Test
        void testUnderStrictMemoryEachProbeStaysWithinTheBudget() {
            try (var engine = engine(64 << 10, true)) {
                for (final var sql : List.of("SELECT COUNT(*) AS n FROM a JOIN b ON a.k = b.k",
                        "SELECT COUNT(*) AS n FROM (SELECT k FROM a ORDER BY k) z",
                        "SELECT COUNT(*) AS n FROM (SELECT k, COUNT(*) AS c FROM a GROUP BY k) z",
                        "SELECT COUNT(*) AS n FROM (SELECT k FROM a ORDER BY k LIMIT 1000) z")) {
                    ok(engine.execute(sql));
                    assertTrue(engine.memory().peak() <= 64L << 20, sql);
                    assertEquals(0, engine.memory().used(), sql);
                }
            }
        }
    }
}

package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.Catalog;
import com.libdbm.bigdata.sql.internal.MemoryManager;
import com.libdbm.bigdata.sql.internal.Runner;
import com.libdbm.bigdata.sql.internal.planner.QueryPlanner;
import com.libdbm.bigdata.sql.internal.spill.Session;
import com.libdbm.bigdata.sql.internal.spill.SpillBudget;
import com.libdbm.bigdata.sql.parser.SQLParser;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The shared memory budget: the {@code MemoryManager} and the fail-closed {@code EngineOptions} defaults (the
 * spilling tests are in {@link SortSpillTests} and {@link AggregateSpillTests}), then the reservations
 * of the blocking operators, each released when its operator closes, and the set operation's key charges and their
 * LIMIT boundary.
 */
class MemoryTests {

    @TempDir
    Path directory;

    private Catalog catalog;

    // n non-null int64 values 0 to n - 1 in column v
    private static Table numbers(final String name, final int n) {
        return ok(Table.of(name, List.of(ok(IntegerColumn.of("v", DataType.INT64, LongStream.range(0, n).boxed()
                .toList(), false))), new Schema(List.of(Field.of("v", DataType.INT64, false)))));
    }

    /**
     * The engine over tables a and b of 100 int64 rows each (800 bytes), with a shared budget of {@code bytes}.
     */
    private static SQLEngine engine(final long bytes) {
        final var engine = ok(SQLEngine.open(EngineOptions.builder().memory(bytes).build()));
        ok(engine.register("a", numbers("a", 100)));
        ok(engine.register("b", numbers("b", 100)));
        return engine;
    }

    // The MemoryManager

    @Test
    void testStandaloneScopeUsesTheEffectiveDefaultBudget() {
        final var options = EngineOptions.defaults();
        try (var scope = Runner.scope(options)) {
            assertEquals(options.budget(), scope.manager().budget());
        }
    }

    @BeforeEach
    void setup() {
        catalog = new Catalog();
        catalog.register("a", numbers("a", 100));
        catalog.register("b", numbers("b", 100));
    }

    @Test
    void testReservesWithinBudgetAndDeniesOverIt() {
        final var manager = new MemoryManager(100, false);
        assertTrue(manager.reserve(60));
        assertEquals(60, manager.used());
        assertFalse(manager.reserve(50));
        assertEquals(60, manager.used());
        assertTrue(manager.reserve(40));
        assertEquals(100, manager.used());
    }

    @Test
    void testAllowsASingleOversizedRequestWhenThePoolIsEmpty() {
        final var manager = new MemoryManager(100, false);
        assertTrue(manager.reserve(1000));
        assertFalse(manager.reserve(1));
    }

    @Test
    void testHardCapDeniesAnOversizedWhenEmptyRequest() {
        final var manager = new MemoryManager(100, true);
        assertFalse(manager.reserve(1000));
        assertTrue(manager.reserve(80));
    }

    // The budget's hard cap

    @Test
    void testReleaseFreesThePoolAndClampsAtZero() {
        final var manager = new MemoryManager(100, false);
        manager.reserve(80);
        manager.release(80);
        assertEquals(0, manager.used());
        manager.release(50);
        assertEquals(0, manager.used());
        assertTrue(manager.reserve(100));
    }

    // The fail-closed EngineOptions defaults

    @Test
    void testBudgetHardCapDeniesAnOversizedWhenEmptyReserve() {
        final var soft = new MemoryManager(100, false);
        assertTrue(soft.reserve(500));
        soft.release(500);
        final var hard = new MemoryManager(100, true);
        assertFalse(hard.reserve(500));
        assertTrue(hard.reserve(60));
        // The pool is exhausted, which signals a spill.
        assertFalse(hard.reserve(60));
        hard.release(60);
        assertTrue(hard.reserve(60));
    }

    @Test
    void testTheDefaultBoundsOutputRows() {
        assertEquals(Limits.ROWS, EngineOptions.defaults().rows());
    }

    @Test
    void testUnboundedOptsOutButKeepsSpillingOn() {
        final var options = EngineOptions.unbounded();
        assertNull(options.rows());
        assertNull(options.budget());
        assertNull(options.disk());
        assertNull(options.pairs());
        assertTrue(options.spills());
    }

    // The operators' reservations

    @Test
    void testTheDefaultsBoundMemorySpillAndJoinPairs() {
        final var options = EngineOptions.defaults();
        assertEquals(1L << 30, options.budget());
        assertEquals(32L << 30, options.disk());
        assertEquals(100_000_000L, options.pairs());
        assertEquals(256L << 20, options.threshold());
        assertTrue(options.readOnly());
        assertNull(options.lock());
        assertNull(options.timeout());
    }

    /**
     * The rows of {@code sql} read under {@code manager}, which holds bytes while the first batch is out.
     */
    private long held(final MemoryManager manager, final String sql) {
        final var plan = ok(new QueryPlanner(catalog, EngineOptions.defaults()).plan(ok(new SQLParser().parse(sql))));
        return manager.run(() -> {
            try (var operator = plan.execute()) {
                final Optional<Batch> first = ok(operator.next());
                assertTrue(first.isPresent());
                return manager.used();
            }
        });
    }

    @Test
    void testEachBlockingOperatorReservesAndReleasesWhenClosed() {
        final var manager = new MemoryManager(1L << 30, false);
        for (final var sql : List.of("SELECT v FROM a ORDER BY v", "SELECT a.v FROM a JOIN b ON a.v = b.v",
                "SELECT a.v FROM a CROSS JOIN b", "SELECT v FROM a UNION SELECT v FROM b",
                "SELECT v FROM a INTERSECT ALL SELECT v FROM b", "SELECT v, COUNT(*) AS n FROM a GROUP BY v")) {
            final var held = held(manager, sql);
            // A cross join holds its build side's share until it is closed.
            assertTrue(held > 0, sql + " held " + held);
            assertEquals(0, manager.used(), sql);
        }
        // UNION ALL streams both inputs and holds nothing.
        assertEquals(0, held(manager, "SELECT v FROM a UNION ALL SELECT v FROM b"));
    }

    // Each kind of join holds its reservation until it is closed, through SQL.
    @Test
    void testAJoinHoldsItsReservationUntilClose() throws IOException {
        final var manager = new MemoryManager(1L << 30, false);
        final var session = ok(Session.open(directory, new SpillBudget(Long.MAX_VALUE)));
        for (final var sql : List.of("SELECT a.v FROM a CROSS JOIN b", "SELECT a.v FROM a JOIN b ON a.v < b.v")) {
            final var plan = ok(new QueryPlanner(catalog, EngineOptions.defaults()).plan(ok(new SQLParser()
                    .parse(sql))));
            final var spilled = session.run(() -> manager.run(() -> {
                try (var operator = plan.execute()) {
                    assertTrue(ok(operator.next()).isPresent());
                    assertTrue(manager.used() > 0, "it holds the right side: " + sql);
                    return SortSpillTests.files(directory);
                } catch (final IOException error) {
                    throw new IllegalStateException(error);
                }
            }));
            assertEquals(0, spilled, "the right side is in memory: " + sql);
            assertEquals(0, manager.used(), sql);
        }
        ok(session.remove());
    }

    @Test
    void testADeniedBatchIsSpilledAsARun() throws IOException {
        // A hard ceiling of 1 byte denies every batch, so the sort writes each as a run and merges them.
        final var manager = new MemoryManager(1, true);
        final var session = ok(Session.open(directory, new SpillBudget(Long.MAX_VALUE)));
        final var plan = ok(new QueryPlanner(catalog, EngineOptions.defaults()).plan(ok(new SQLParser()
                .parse("SELECT v FROM a ORDER BY v DESC"))));
        final var runs = session.run(() -> manager.run(() -> {
            try (var operator = plan.execute()) {
                assertEquals(99L, ok(operator.next()).orElseThrow().columns().getFirst().value(0));
                assertEquals(0, manager.used());
                return SortSpillTests.files(directory);
            } catch (final IOException error) {
                throw new IllegalStateException(error);
            }
        }));
        assertEquals(1, runs, "one run for the one batch");
        assertEquals(0, SortSpillTests.files(directory));
        ok(session.remove());
    }

    @Test
    void testATopNPastAStrictBudgetIsALimit() {
        // 1,000 kept rows of 8 bytes cannot fit in 128: the top-n holds no more than the budget and refuses.
        catalog.register("big", numbers("big", 50_000));
        final var manager = new MemoryManager(128, true);
        final var plan = ok(new QueryPlanner(catalog, EngineOptions.defaults()).plan(ok(new SQLParser()
                .parse("SELECT v FROM big ORDER BY v DESC LIMIT 1000"))));
        final var answer = manager.run(() -> {
            try (var operator = plan.execute()) {
                return Runner.report(operator::next);
            }
        });
        failsWith(answer, Kind.LIMIT);
        assertTrue(manager.peak() <= 128, "peak " + manager.peak());
        assertEquals(0, manager.used());
    }

    @Test
    void testATopNWithinAStrictBudgetAnswers() {
        catalog.register("big", numbers("big", 50_000));
        final var manager = new MemoryManager(1L << 20, true);
        final var plan = ok(new QueryPlanner(catalog, EngineOptions.defaults()).plan(ok(new SQLParser()
                .parse("SELECT v FROM big ORDER BY v DESC LIMIT 1000"))));
        final var top = manager.run(() -> {
            try (var operator = plan.execute()) {
                return ok(operator.next()).orElseThrow();
            }
        });
        assertEquals(1000, top.rows());
        assertEquals(49_999L, top.columns().getFirst().value(0));
        assertEquals(49_000L, top.columns().getFirst().value(999));
        assertTrue(manager.peak() <= 1L << 20, "peak " + manager.peak());
        assertEquals(0, manager.used());
    }

    @Test
    void testASetOperationAnswersUnderAnyBudget() {
        // UNION is an aggregate and INTERSECT and EXCEPT semi and anti joins, which partition where the budget denies
        // them, so every budget answers.
        for (final var budget : List.of(100L, 800L, 1600L, 2000L, 3000L, 3199L, 3200L, 3300L, 4000L, 6000L, 9000L)) {
            try (var engine = engine(budget)) {
                assertEquals(100, ok(engine.execute("SELECT v FROM a UNION SELECT v FROM b")).size());
                assertEquals(100, ok(engine.execute("SELECT v FROM a INTERSECT SELECT v FROM b")).size());
                assertEquals(0, ok(engine.execute("SELECT v FROM a EXCEPT SELECT v FROM b")).size());
            }
        }
    }

    @Test
    void testWithSpillingOffNoBudgetApplies() {
        // The budget applies only while spilling is on, so a threshold of 0 turns the budget off.
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().memory(10L).threshold(0).build()))) {
            ok(engine.register("a", numbers("a", 100)));
            ok(engine.register("b", numbers("b", 100)));
            assertEquals(100, ok(engine.execute("SELECT v FROM a INTERSECT SELECT v FROM b")).size());
        }
    }

    @Test
    @Timeout(30)
    void testConcurrentReservationsBalance() throws Exception {
        final var manager = new MemoryManager(Long.MAX_VALUE, false);
        try (var executor = Executors.newFixedThreadPool(8)) {
            final var futures = new ArrayList<Future<?>>();
            for (var t = 0; t < 8; t++) {
                futures.add(executor.submit(() -> {
                    for (var i = 0; i < 100_000; i++) {
                        assertTrue(manager.reserve(3));
                        manager.release(3);
                    }
                }));
            }
            for (final var future : futures) {
                future.get();
            }
        }
        assertEquals(0, manager.used());
    }
}

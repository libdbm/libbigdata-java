package com.libdbm.bigdata.sql.internal.spill;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import com.libdbm.bigdata.core.Kind;

import java.util.ArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;

/**
 * Tests {@link SpillBudget}: its charge and release accounting, its cap as a hard ceiling, and charges from several
 * threads at once.
 */
class SpillBudgetTests {

    @Test
    void testSpillBudgetChargeReleaseAccounting() {
        final var budget = new SpillBudget(100);
        ok(budget.charge(60));
        assertEquals(60, budget.used());
        failsWith(budget.charge(50), Kind.LIMIT,
                "spill exceeded maxSpillBytes=100 (used 60, +50); raise maxSpillBytes or reduce the query");
        assertEquals(60, budget.used(), "a rejected charge counts nothing");
        budget.release(60);
        assertEquals(0, budget.used());
        budget.release(999);
        assertEquals(0, budget.used(), "clamps at zero, never negative");
    }

    @Test
    void testAPositiveAdjustOverTheCapThrowsNotSilentlyCrossed() {
        // A charge over the cap is an Err of kind LIMIT.
        final var budget = new SpillBudget(100);
        ok(budget.charge(90));
        failsWith(budget.adjust(20), Kind.LIMIT);
        assertEquals(90, budget.used(), "a rejected reservation counts nothing");
        ok(budget.adjust(-40));
        assertEquals(50, budget.used());
    }

    @Test
    void testZeroAndNegativeChargesCountNothing() {
        final var budget = new SpillBudget(0L);
        ok(budget.charge(0));
        ok(budget.charge(-5));
        ok(budget.adjust(0));
        assertEquals(0, budget.used());
        failsWith(budget.charge(1), Kind.LIMIT, "spill exceeded maxSpillBytes=0 (used 0, +1)");
    }

    @Test
    void testAnUncappedBudgetDoesNotOverflow() {
        final var budget = new SpillBudget(Long.MAX_VALUE);
        ok(budget.charge(Long.MAX_VALUE - 1));
        ok(budget.charge(1));
        failsWith(budget.charge(1), Kind.LIMIT);
        assertEquals(Long.MAX_VALUE, budget.used());
    }

    @Test
    @Timeout(30)
    void testConcurrentChargesNeverPassTheCap() throws InterruptedException {
        final var budget = new SpillBudget(4000);
        final var charged = new AtomicInteger();
        final var start = new CountDownLatch(1);
        final var threads = new ArrayList<Thread>();
        for (var i = 0; i < 8; i++) {
            threads.add(Thread.startVirtualThread(() -> {
                try {
                    start.await();
                } catch (final InterruptedException error) {
                    Thread.currentThread().interrupt();
                    return;
                }
                for (var j = 0; j < 1000; j++) {
                    if (budget.charge(1).ok()) {
                        charged.incrementAndGet();
                    }
                }
            }));
        }
        start.countDown();
        for (final var thread : threads) {
            thread.join();
        }
        assertEquals(4000, charged.get());
        assertEquals(4000, budget.used());
        final var released = new ArrayList<Thread>();
        for (var i = 0; i < 8; i++) {
            released.add(Thread.startVirtualThread(() -> {
                for (var j = 0; j < 500; j++) {
                    budget.release(1);
                }
            }));
        }
        for (final var thread : released) {
            thread.join();
        }
        assertEquals(0, budget.used());
    }
}

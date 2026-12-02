package com.libdbm.bigdata.core.internal;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;

import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;

/**
 * {@link Memo}: the byte-bounded, least recently used kernel of the footer cache; its loads are single flight.
 */
@Timeout(30)
class MemoTests {

    @Test
    void testAValueIsLoadedOnceAndThenKept() {
        final var memo = new Memo<String, String>(100);
        final var loads = new AtomicInteger();
        for (var i = 0; i < 3; i++) {
            assertEquals("a", ok(memo.get("k", () -> {
                loads.incrementAndGet();
                return Result.ok("a");
            }, value -> 10)));
        }
        assertEquals(1, loads.get());
        assertEquals(10, memo.size());
    }

    @Test
    void testTheLeastRecentlyUsedGoesFirst() {
        final var memo = new Memo<String, String>(30);
        memo.put("a", "a", 10);
        memo.put("b", "b", 10);
        memo.put("c", "c", 10);
        assertEquals(Optional.of("a"), memo.find("a"));
        memo.put("d", "d", 10);
        assertEquals(Optional.empty(), memo.find("b"));
        assertEquals(Optional.of("a"), memo.find("a"));
        assertEquals(Optional.of("c"), memo.find("c"));
        assertEquals(Optional.of("d"), memo.find("d"));
        assertEquals(30, memo.size());
    }

    @Test
    void testAValueLargerThanTheCapacityIsReturnedButNotKept() {
        final var memo = new Memo<String, String>(10);
        memo.put("a", "a", 5);
        assertEquals("b", ok(memo.get("b", () -> Result.ok("b"), value -> 11)));
        assertEquals(Optional.empty(), memo.find("b"));
        assertEquals(Optional.of("a"), memo.find("a"));
        final var none = new Memo<String, String>(0);
        none.put("a", "a", 1);
        assertEquals(Optional.empty(), none.find("a"));
        assertEquals(0, none.size());
    }

    @Test
    void testAFailedLoadIsNotKept() {
        final var memo = new Memo<String, String>(100);
        failsWith(memo.get("k", () -> Result.fail(Kind.IO, "broken"), value -> 1), Kind.IO,
                "broken");
        assertTrue(memo.find("k").isEmpty());
        assertEquals("a", ok(memo.get("k", () -> Result.ok("a"), value -> 1)));
    }

    @Test
    void testAReplacedValueIsChargedOnce() {
        final var memo = new Memo<String, String>(100);
        memo.put("a", "a", 40);
        memo.put("a", "b", 30);
        assertEquals(30, memo.size());
        assertEquals(Optional.of("b"), memo.find("a"));
    }

    /**
     * A caller missing a key another is loading waits for that load, and gets its throw when it throws.
     */
    @Test
    void testAWaiterGetsTheLoadsThrow() throws InterruptedException {
        final var memo = new Memo<String, String>(100);
        final var started = new CountDownLatch(1);
        final var release = new CountDownLatch(1);
        final var loads = new AtomicInteger();
        final var first = Thread.startVirtualThread(() -> {
            try {
                memo.get("k", () -> {
                    loads.incrementAndGet();
                    started.countDown();
                    try {
                        release.await();
                    } catch (final InterruptedException error) {
                        Thread.currentThread().interrupt();
                    }
                    throw new IllegalStateException("load failed");
                }, value -> 1);
            } catch (final IllegalStateException expected) {
                // The loader's own throw.
            }
        });
        started.await();
        final var seen = new AtomicReference<Throwable>();
        final var second = Thread.startVirtualThread(() -> {
            try {
                memo.get("k", () -> {
                    loads.incrementAndGet();
                    return Result.ok("b");
                }, value -> 1);
            } catch (final IllegalStateException error) {
                seen.set(error);
            }
        });
        Thread.sleep(200);
        release.countDown();
        first.join();
        second.join();
        assertEquals(1, loads.get());
        assertEquals("load failed", seen.get().getMessage());
        assertEquals("c", ok(memo.get("k", () -> Result.ok("c"), value -> 1)));
    }
}

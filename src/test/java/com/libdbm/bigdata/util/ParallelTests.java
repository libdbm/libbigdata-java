package com.libdbm.bigdata.util;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link Parallel#map}: its order and concurrency, that a throwing task stops the other workers and that an
 * interrupted wait is an Err; and {@link Parallel#ahead}'s read-ahead, bounded by bytes, one budget shared by the
 * items in flight. The parallel {@code Dataset.read} tests are in {@code format.dataset.ParallelTests}.
 */
@Timeout(30)
class ParallelTests {

    /**
     * The read-ahead's bytes an item these tests give, the dataset's default.
     */
    private static final long BYTES = 32L << 20;

    private static void sleep(final long millis) {
        try {
            Thread.sleep(millis);
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Streams of {@code count} elements an item, counting into {@code made} each element made, by item.
     */
    private static Stream<Result<Integer, ErrorDetails>> counted(final int item, final int count,
            final ConcurrentHashMap<Integer, AtomicInteger> made) {
        return IntStream.range(0, count).mapToObj(element -> {
            made.computeIfAbsent(item, key -> new AtomicInteger()).incrementAndGet();
            return Result.ok(item * count + element);
        });
    }

    private static void awaitQuietly(final CountDownLatch latch) {
        try {
            latch.await();
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
        }
    }

    @Test
    void testPreservesInputOrderRegardlessOfCompletionOrder() {
        final var out = Parallel.map(List.of(5, 1, 4, 2, 3), item -> {
            sleep(10L * item);
            return Result.ok(item * 10);
        }, 5, null);
        assertEquals(List.of(50, 10, 40, 20, 30), out.value());
    }

    @Test
    void testRespectsTheConcurrencyBound() {
        final var running = new AtomicInteger();
        final var peak = new AtomicInteger();
        Parallel.map(IntStream.range(0, 20).boxed().toList(), item -> {
            peak.accumulateAndGet(running.incrementAndGet(), Math::max);
            sleep(5);
            running.decrementAndGet();
            return Result.ok(item);
        }, 4, null);
        assertTrue(peak.get() <= 4, "peak " + peak.get());
        assertTrue(peak.get() > 1, "peak " + peak.get());
    }

    @Test
    void testPropagatesATaskError() {
        assertThrows(IllegalStateException.class, () -> Parallel.map(List.of(1, 2, 3), item -> {
            if (item == 2) {
                throw new IllegalStateException("boom");
            }
            return Result.ok(item);
        }, 3, null));
        final var failed = Parallel.map(List.of(1, 2, 3), item -> item == 2 ? Result.fail(Kind.INVALID,
                "boom") : Result.ok(item), 3, null);
        assertEquals("boom", failed.error().message());
    }

    @Test
    void testEmptyInputReturnsEmpty() {
        assertEquals(List.of(), Parallel.map(List.<Integer>of(), item -> Result.ok(item), 4,
                null).value());
    }

    @Test
    void testATaskErrorStopsSiblingsFromPullingNewItems() {
        final var started = new AtomicInteger();
        final var failed = Parallel.map(IntStream.range(0, 100).boxed().toList(), item -> {
            started.incrementAndGet();
            if (item == 0) {
                return Result.fail(Kind.INVALID, "boom");
            }
            sleep(5);
            return Result.ok(item);
        }, 4, null);
        assertEquals("boom", failed.error().message());
        assertTrue(started.get() < 100, "started " + started.get());
    }

    /**
     * A task that throws stops the other workers pulling items, and the throw reaches the caller.
     */
    @Test
    void testAThrowingTaskStopsTheOtherWorkers() {
        final var ran = new AtomicInteger();
        final var thrown = assertThrows(IllegalStateException.class, () -> Parallel.map(IntStream.range(0, 200)
                .boxed().toList(), item -> {
                    ran.incrementAndGet();
                    if (item == 0) {
                        throw new IllegalStateException("bug in item 0");
                    }
                    sleep(5);
                    return Result.ok(item);
                }, 4, null));
        assertEquals("bug in item 0", thrown.getMessage());
        assertTrue(ran.get() < 50, "ran " + ran.get());
    }

    /**
     * A caller interrupted while it waits for the workers gets an Err, its interrupt kept.
     */
    @Test
    void testAnInterruptedMapIsAnErr() {
        Thread.currentThread().interrupt();
        final var failed = Parallel.map(IntStream.range(0, 8).boxed().toList(), item -> {
            sleep(20);
            return Result.ok(item);
        }, 4, null);
        assertTrue(Thread.interrupted());
        assertEquals(Kind.TIMEOUT, failed.error().kind());
        assertEquals("Interrupted while waiting for a parallel task", failed.error().message());
    }

    /**
     * Above a concurrency of 1 the items' streams are read ahead only as far as their one shared
     * budget, {@code concurrency} times {@code BYTES}, so the first element arrives before the first item is
     * read whole and the items read ahead together run no further than the budget: elements of a quarter of
     * {@code BYTES} each, so the budget holds four for each item it allows, and each item's thread one more in hand
     * and one more when its queue is empty.
     */
    @ParameterizedTest
    @ValueSource(ints = {2, 8})
    @Timeout(30)
    void testTheReadAheadHoldsItsBudgetAcrossItems(final int concurrency) {
        final var made = new ConcurrentHashMap<Integer, AtomicInteger>();
        try (var stream = Parallel.ahead(IntStream.range(0, 3).boxed().toList(), item -> counted(item, 1000, made),
                concurrency, BYTES, element -> BYTES / 4)) {
            final var iterator = stream.iterator();
            assertEquals(0, iterator.next().value());
            sleep(200);
            final var total = made.values().stream().mapToInt(AtomicInteger::get).sum();
            final var held = Math.min(concurrency, 3);
            assertTrue(total <= 4 * concurrency + 2 * held + 1, "made " + made);
        }
    }

    /**
     * A file past the head keeps reading ahead while the head waits, up to the shared budget, beyond the
     * {@code BYTES} of a single queue: the head's second element waits on a latch, and the second item,
     * of elements of a quarter of {@code BYTES}, reads ahead past four of them, to the eight of the budget of two
     * items and its one in hand; then every element arrives in order.
     */
    @Test
    @Timeout(30)
    void testAFilePastTheHeadReadsAheadToTheSharedBudget() {
        final var made = new ConcurrentHashMap<Integer, AtomicInteger>();
        final var latch = new CountDownLatch(1);
        final List<Integer> items = List.of(0, 1);
        try (var stream = Parallel.ahead(items, item -> item == 0 ? IntStream.range(0, 2).mapToObj(element -> {
            if (element == 1) {
                awaitQuietly(latch);
            }
            return Result.ok(element);
        }) : counted(item, 100, made).map(result -> result.map(value -> value - 98)), 2, BYTES,
                element -> BYTES / 4)) {
            final var iterator = stream.iterator();
            assertEquals(0, iterator.next().value());
            final var deadline = System.nanoTime() + 5_000_000_000L;
            while (made.getOrDefault(1, new AtomicInteger()).get() < 9 && System.nanoTime() < deadline) {
                sleep(10);
            }
            sleep(100);
            final var count = made.getOrDefault(1, new AtomicInteger()).get();
            assertTrue(count >= 9 && count <= 10, "the second item made " + count);
            latch.countDown();
            final var out = new ArrayList<Integer>();
            iterator.forEachRemaining(result -> out.add(result.value()));
            assertEquals(IntStream.range(1, 102).boxed().toList(), out);
        }
    }

    /**
     * The head always progresses: with the budget filled by the items behind it, the head, whose queue is
     * empty, still adds an element, so every element arrives in order (a head that waited on the full budget would
     * never be taken from, and this would time out).
     */
    @Test
    @Timeout(30)
    void testTheHeadProgressesWhenTheBudgetIsFull() {
        final var made = new ConcurrentHashMap<Integer, AtomicInteger>();
        final var out = new ArrayList<Integer>();
        try (var stream = Parallel.ahead(IntStream.range(0, 4).boxed().toList(), item -> {
            if (item == 0) {
                sleep(300);
            }
            return counted(item, 50, made);
        }, 4, BYTES, element -> BYTES)) {
            stream.forEach(result -> out.add(result.value()));
        }
        assertEquals(IntStream.range(0, 200).boxed().toList(), out);
    }

    /**
     * The bounded queues never deadlock: every element of many items longer than a queue arrives, in order, at
     * a concurrency of 1, 2 and 8, the consumer slow or fast.
     */
    @ParameterizedTest
    @ValueSource(ints = {1, 2, 8})
    @Timeout(30)
    void testTheReadAheadKeepsOrderWithoutDeadlock(final int concurrency) {
        final var made = new ConcurrentHashMap<Integer, AtomicInteger>();
        for (final var slow : List.of(false, true)) {
            final var out = new ArrayList<Integer>();
            try (var stream = Parallel.ahead(IntStream.range(0, 20).boxed().toList(), item -> counted(item, 50, made),
                    concurrency, BYTES, element -> BYTES / 8)) {
                stream.forEach(result -> {
                    if (slow && out.size() % 97 == 0) {
                        sleep(1);
                    }
                    out.add(result.value());
                });
            }
            assertEquals(IntStream.range(0, 1000).boxed().toList(), out);
        }
    }

    /**
     * A consumer interrupted while it waits for an item read ahead gets an Err ending the stream, and every
     * item stream opened is closed. The interrupt cancels the items' threads, and one cancelled before it starts never
     * opens its stream, so the test compares the streams closed with those opened.
     */
    @Test
    @Timeout(30)
    void testAnInterruptedReadAheadEndsWithAnErr() {
        final var opened = new AtomicInteger();
        final var closed = new AtomicInteger();
        try (var stream = Parallel.ahead(List.of(0, 1), item -> {
            opened.incrementAndGet();
            return Stream.of(0).map(element -> {
                sleep(10_000);
                return Result.<Integer, ErrorDetails>ok(item);
            }).onClose(closed::incrementAndGet);
        }, 2, BYTES, element -> 1L)) {
            Thread.currentThread().interrupt();
            final var all = stream.toList();
            assertTrue(Thread.interrupted());
            assertEquals(1, all.size());
            assertEquals(Kind.TIMEOUT, all.getFirst().error().kind());
            assertEquals("Interrupted while waiting for a parallel task", all.getFirst().error().message());
        }
        assertEquals(opened.get(), closed.get());
    }

    /**
     * Whether {@code done} holds within 100 collections, 50 ms apart.
     */
    private static boolean collected(final BooleanSupplier done) {
        for (var round = 0; round < 100 && !done.getAsBoolean(); round++) {
            System.gc();
            sleep(50);
        }
        return done.getAsBoolean();
    }

    /**
     * Starts a read-ahead of two items through {@code task}, takes its first element and drops it, unclosed.
     */
    private static void abandon(final Function<Integer, Stream<Result<Integer, ErrorDetails>>> task) {
        final var stream = Parallel.ahead(List.of(0, 1), task, 2, BYTES, element -> 1L);
        assertTrue(stream.iterator().next().ok());
    }

    @Test
    void testAStalledReadAheadHoldsUpNoOtherCleanup() {
        // The first read-ahead's items ignore their interrupt: its cleanup waits for them until they are let go.
        final var free = new AtomicBoolean();
        final var stalled = new AtomicBoolean();
        abandon(item -> Stream.iterate(0, element -> element + 1).map(element -> {
            while (element > 0 && !free.get()) {
                if (Thread.currentThread().isInterrupted()) {
                    stalled.set(true);
                }
                Thread.onSpinWait();
            }
            return Result.<Integer, ErrorDetails>ok(element);
        }));
        try {
            assertTrue(collected(stalled::get), "the first read-ahead was not cleaned");
            // The second, dropped while the first's cleanup waits, has its item streams closed all the same: each
            // waits at its second element until its cleanup interrupts it.
            final var closed = new AtomicInteger();
            abandon(item -> Stream.of(0, 1).map(element -> {
                if (element > 0) {
                    sleep(60_000);
                }
                return Result.<Integer, ErrorDetails>ok(element);
            }).onClose(closed::incrementAndGet));
            assertTrue(collected(() -> closed.get() == 2), closed.get() + " item streams closed");
        } finally {
            free.set(true);
        }
    }
}

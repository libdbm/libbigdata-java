package org.libdbm.bigdata.storage;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.Result;
import org.libdbm.bigdata.storage.internal.StorageInternals;
import org.slf4j.Logger;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@code LocalStorage.lock}, with threads and child processes contending for a lock.
 */
@Timeout(20)
class LocksTests {

    private Path directory;

    private static <T> Result<T, ErrorDetails> hold(final Path path, final Duration timeout,
                                                    final Supplier<Result<T, ErrorDetails>> body) {
        return StorageInternals.access().lock(Location.file(path.toString()), timeout, body);
    }

    private static void pause(final long millis) {
        try {
            Thread.sleep(millis);
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Two increments that each read, pause, then write; without the lock one update is lost.
     */
    private static int increments(final Path first, final Path second) throws Exception {
        final var counter = new AtomicInteger();
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (final var path : List.of(first, second)) {
                executor.submit(() -> hold(path, null, () -> {
                    final var seen = counter.get();
                    pause(20);
                    counter.set(seen + 1);
                    return Result.ok(null);
                }));
            }
        }
        return counter.get();
    }

    @BeforeEach
    void setup() throws IOException {
        directory = Files.createTempDirectory("lock_").toRealPath();
    }

    @AfterEach
    void teardown() throws IOException {
        Directories.delete(directory);
    }

    @Test
    void testSerializesOverlappingBodiesInOneProcess() throws Exception {
        final var lock = directory.resolve("a.lock");
        assertEquals(2, increments(lock, lock));
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void testPathsThroughASymlinkShareOneLock() throws Exception {
        Files.createDirectory(directory.resolve("real"));
        Files.createSymbolicLink(directory.resolve("alias"), directory.resolve("real"));
        assertEquals(2, increments(directory.resolve("real/t.lock"), directory.resolve("alias/t.lock")));
    }

    @Test
    void testATimeoutFailsWhileAHolderRuns() throws Exception {
        final var lock = directory.resolve("b.lock");
        final var entered = new CountDownLatch(1);
        final var release = new CountDownLatch(1);
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            final var holder = executor.submit(() -> hold(lock, null, () -> {
                entered.countDown();
                try {
                    release.await();
                } catch (final InterruptedException error) {
                    Thread.currentThread().interrupt();
                }
                return Result.ok("held");
            }));
            entered.await();
            final var waiter = hold(lock, Duration.ofMillis(50), () -> Result.ok("ran"));
            assertEquals(Kind.TIMEOUT, waiter.error().kind());
            release.countDown();
            assertEquals("held", holder.get().value());
        }
    }

    @Test
    void testANullTimeoutWaitsAndCompletes() throws Exception {
        final var lock = directory.resolve("c.lock");
        final var order = Collections.synchronizedList(new ArrayList<String>());
        final var entered = new CountDownLatch(1);
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            executor.submit(() -> hold(lock, null, () -> {
                entered.countDown();
                pause(20);
                order.add("first");
                return Result.ok(null);
            }));
            entered.await();
            executor.submit(() -> hold(lock, null, () -> {
                order.add("second");
                return Result.ok(null);
            }));
        }
        assertEquals(List.of("first", "second"), order);
    }

    @Test
    void testTheBodyRunsAndItsResultIsReturned() {
        final var lock = directory.resolve("d.lock");
        assertEquals(42, hold(lock, null, () -> Result.ok(42)).value());
        assertEquals(Kind.CONFLICT, hold(lock, null, () -> Result.fail(Kind.CONFLICT, "lost")).error().kind());
        assertTrue(Files.exists(lock));
    }

    @Test
    void testATimedOutWaiterDoesNotReleaseTheNextWaiterEarly() throws Exception {
        final var lock = directory.resolve("e.lock");
        final var active = new AtomicInteger();
        final var peak = new AtomicInteger();
        final Runnable enter = () -> peak.accumulateAndGet(active.incrementAndGet(), Math::max);
        final var entered = new CountDownLatch(1);
        final var release = new CountDownLatch(1);
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            final var holder = executor.submit(() -> hold(lock, null, () -> {
                enter.run();
                entered.countDown();
                try {
                    release.await();
                } catch (final InterruptedException error) {
                    Thread.currentThread().interrupt();
                }
                active.decrementAndGet();
                return Result.ok(null);
            }));
            entered.await();
            final Future<Result<Object, ErrorDetails>> timed = executor.submit(() -> hold(lock, Duration.ofMillis(30),
                    () -> {
                        enter.run();
                        active.decrementAndGet();
                        return Result.ok(null);
                    }));
            final Future<Result<Object, ErrorDetails>> trailing = executor.submit(() -> hold(lock, null, () -> {
                enter.run();
                active.decrementAndGet();
                return Result.ok(null);
            }));
            assertEquals(Kind.TIMEOUT, timed.get().error().kind());
            // Give the trailing waiter a chance to (wrongly) run alongside the holder.
            pause(30);
            assertEquals(1, active.get(), "only the holder may be inside the lock");
            assertEquals(1, peak.get(), "no waiter ran concurrently with the holder");
            release.countDown();
            assertTrue(holder.get().ok());
            assertTrue(trailing.get().ok());
            assertEquals(1, peak.get());
        }
    }

    @Test
    void testLockSerializesBodiesOnOneLocation() throws Exception {
        final var lock = directory.resolve(".lock");
        final var events = Collections.synchronizedList(new ArrayList<String>());
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (final var name : List.of("a", "b")) {
                executor.submit(() -> hold(lock, null, () -> {
                    events.add(name + " start");
                    pause(20);
                    events.add(name + " end");
                    return Result.ok(null);
                }));
            }
        }
        final var first = events.getFirst().substring(0, 1);
        final var second = first.equals("a") ? "b" : "a";
        assertEquals(List.of(first + " start", first + " end", second + " start", second + " end"), events);
    }

    @Test
    void testAnotherProcessHoldingTheLockTimesThisOneOut() throws Exception {
        final var lock = directory.resolve("f.lock");
        final var java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        final var path = new ArrayList<String>();
        for (final var type : List.of(LockHold.class, LocalStorage.class, Logger.class)) {
            path.add(Path.of(type.getProtectionDomain().getCodeSource().getLocation().getPath()).toString());
        }
        final var signal = directory.resolve("held");
        final var process = new ProcessBuilder(java, "-cp", String.join(File.pathSeparator, path),
                LockHold.class.getName(), lock.toString(), signal.toString(), "2000").redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.DISCARD).start();
        try {
            final var deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (!Files.exists(signal) && System.nanoTime() < deadline) {
                pause(10);
            }
            assertTrue(Files.exists(signal), "the child never took the lock");
            assertEquals(Kind.TIMEOUT, hold(lock, Duration.ofMillis(100), () -> Result.ok(null)).error().kind());
            assertEquals(0, process.waitFor());
            assertTrue(hold(lock, Duration.ofMillis(100), () -> Result.ok(null)).ok());
        } finally {
            process.destroyForcibly();
        }
    }

    /**
     * A lock timeout too long for nanoseconds waits without limit.
     */
    @Test
    void testAForeverTimeoutIsNoLimit() {
        assertEquals(7, hold(directory.resolve("forever.lock"), Duration.ofSeconds(Long.MAX_VALUE),
                () -> Result.ok(7)).value());
    }
}

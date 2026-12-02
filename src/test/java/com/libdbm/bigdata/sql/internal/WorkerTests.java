package com.libdbm.bigdata.sql.internal;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The threads a {@link Worker} leaves waiting for the next one.
 */
class WorkerTests {

    @Test
    @Timeout(30)
    void testABurstOfWorkersLeavesAtMostTheCapIdle() throws InterruptedException {
        // 64 workers at once, each holding its thread until all have started: 64 threads, then 64 ended workers.
        final var count = 64;
        final var started = new CountDownLatch(count);
        final var finished = new CountDownLatch(count);
        final var release = new CountDownLatch(1);
        for (var i = 0; i < count; i++) {
            final var worker = new Worker("burst");
            worker.submit(() -> {
                started.countDown();
                try {
                    release.await();
                } catch (final InterruptedException error) {
                    Thread.currentThread().interrupt();
                }
                finished.countDown();
            });
            worker.end();
        }
        assertTrue(started.await(10, TimeUnit.SECONDS));
        release.countDown();
        assertTrue(finished.await(10, TimeUnit.SECONDS));
        // Once the cap's worth are waiting, the rest end at once rather than linger: give them time to arrive.
        final var end = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (Worker.idle() < Math.min(Worker.CAP, count) && System.nanoTime() < end) {
            Thread.onSpinWait();
        }
        Thread.sleep(500);
        assertTrue(Worker.idle() <= Worker.CAP, Worker.idle() + " idle, past the cap of " + Worker.CAP);
    }
}

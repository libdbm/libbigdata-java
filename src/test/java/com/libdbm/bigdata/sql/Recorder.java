package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.Decision;
import com.libdbm.bigdata.storage.Logged;
import com.libdbm.bigdata.storage.Resolution;
import com.libdbm.bigdata.storage.TransactionLog;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Stream;

/**
 * A transaction log over {@code inner} that records each step a coordinator takes, as the Dart library's
 * {@code commit_test.dart} {@code Logs} does: it can pause at a step, run something once a decision is written, lose
 * the answer to a decision it wrote, list records as undecided or hold a listing, halt the JVM once a step is
 * written, and answer {@code applied} and {@code finish} in place of writing them, as an engine that stopped.
 */
final class Recorder implements TransactionLog {

    private final TransactionLog inner;
    private final List<String> steps = new ArrayList<>();
    // The step to pause at, by its prefix, and for how long; null for none.
    private volatile String pause;
    private volatile Duration time;
    // Run once a decision is written; null for none.
    private volatile Runnable decided;
    // Answers applied and finish in place of writing while set.
    private volatile Supplier<Result<Void, ErrorDetails>> stopped;
    // Loses the answers to this many next decisions, once each is written.
    private final AtomicInteger lost = new AtomicInteger();
    // Refuses this many next decisions without writing them.
    private final AtomicInteger refused = new AtomicInteger();
    // Fails the next listing.
    private volatile boolean broken;
    // Halts the JVM once the step of this name is written, as a process killed there; null for none.
    private volatile String halt;
    // Lists every pending record as it was before it prepared, undecided, in the next listing.
    private volatile boolean undecided;
    // Holds each listing until it counts down; null for none.
    private volatile CountDownLatch listing;
    // Counted down as each listing starts; null for none.
    private volatile CountDownLatch entered;
    // Counted down as the step of this prefix is taken, before any pause at it; null for none.
    private volatile String signal;
    private volatile CountDownLatch reached;

    Recorder(final TransactionLog inner) {
        this.inner = inner;
    }

    /**
     * The steps taken so far, renewals included.
     */
    synchronized List<String> steps() {
        return List.copyOf(steps);
    }

    synchronized void clear() {
        steps.clear();
    }

    void pause(final String step, final Duration wait) {
        time = wait;
        pause = step;
    }

    void decided(final Runnable value) {
        decided = value;
    }

    void stopped(final Supplier<Result<Void, ErrorDetails>> value) {
        stopped = value;
    }

    void halt(final String step) {
        halt = step;
    }

    /**
     * Halts the JVM with status 9 when {@code step} is the one to halt at: no {@code finally} block or shutdown hook
     * runs.
     */
    private void stop(final String step) {
        if (step.equals(halt)) {
            Runtime.getRuntime().halt(9);
        }
    }

    void lose() {
        lose(1);
    }

    void lose(final int count) {
        lost.set(count);
    }

    void refuse(final int count) {
        refused.set(count);
    }

    void broken() {
        broken = true;
    }

    void undecided() {
        undecided = true;
    }

    void listing(final CountDownLatch value) {
        listing = value;
    }

    void entered(final CountDownLatch value) {
        entered = value;
    }

    void reached(final String step, final CountDownLatch value) {
        reached = value;
        signal = step;
    }

    private void step(final String step) {
        synchronized (this) {
            steps.add(step);
        }
        final var prefix = signal;
        final var latch = reached;
        if (prefix != null && latch != null && step.startsWith(prefix)) {
            latch.countDown();
        }
        final var name = pause;
        if (name != null && step.startsWith(name)) {
            LockSupport.parkNanos(time.toNanos());
        }
    }

    @Override
    public Result<Void, ErrorDetails> intend(final String id, final Map<String, Object> intent) {
        step("intend");
        return inner.intend(id, intent);
    }

    @Override
    public Result<Void, ErrorDetails> renew(final String id) {
        step("renew");
        return inner.renew(id);
    }

    @Override
    public Duration lease() {
        return inner.lease();
    }

    @Override
    public Result<Void, ErrorDetails> lock(final String id, final Collection<String> keys, final Duration wait,
            final Function<Logged, Result<Void, ErrorDetails>> forward) {
        step("lock " + String.join(",", keys));
        return inner.lock(id, keys, wait, forward);
    }

    @Override
    public Result<Void, ErrorDetails> prepare(final String id, final Map<String, Object> record) {
        step("prepare");
        final var outcome = inner.prepare(id, record);
        stop("prepare");
        return outcome;
    }

    @Override
    public Result<Decision, ErrorDetails> decide(final String id, final Decision decision) {
        if (refused.getAndUpdate(count -> Math.max(0, count - 1)) > 0) {
            step("refuse " + decision.name().toLowerCase());
            return Result.fail(Kind.IO, "refused");
        }
        final var outcome = inner.decide(id, decision);
        stop("decide");
        step("decide " + decision.name().toLowerCase());
        final var run = decided;
        if (run != null) {
            decided = null;
            run.run();
        }
        if (lost.getAndUpdate(count -> Math.max(0, count - 1)) > 0) {
            return Result.fail(Kind.IO, "lost response");
        }
        return outcome;
    }

    @Override
    public Result<Void, ErrorDetails> applied(final String id, final String key) {
        step("applied " + key);
        final var stop = stopped;
        return stop != null ? stop.get() : inner.applied(id, key);
    }

    @Override
    public Result<Void, ErrorDetails> block(final String id, final String key) {
        step("block " + key);
        return inner.block(id, key);
    }

    @Override
    public Result<Resolution, ErrorDetails> resolve(final String id, final String key, final Resolution resolution) {
        step("resolve " + key);
        return inner.resolve(id, key, resolution);
    }

    @Override
    public Result<Void, ErrorDetails> finish(final String id) {
        step("finish");
        final var stop = stopped;
        return stop != null ? stop.get() : inner.finish(id);
    }

    @Override
    public Stream<Result<Logged, ErrorDetails>> pending() {
        if (broken) {
            broken = false;
            return Stream.of(Result.fail(Kind.IO, "listing failed"));
        }
        final var started = entered;
        if (started != null) {
            started.countDown();
        }
        final var held = listing;
        if (held != null) {
            try {
                held.await();
            } catch (final InterruptedException error) {
                Thread.currentThread().interrupt();
            }
        }
        if (!undecided) {
            return inner.pending();
        }
        undecided = false;
        return inner.pending().map(result -> result.map(logged -> new Logged(logged.id(), logged.intent(), Optional
                .empty(), Optional.empty(), logged.applied(), logged.blocked(), logged.resolved(),
                logged
                        .lease())));
    }
}

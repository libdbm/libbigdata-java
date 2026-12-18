package com.libdbm.bigdata.sql;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Who settles a statement whose caller may stop waiting at its deadline: one state the caller and the worker running
 * the statement both move. The worker either finishes while the caller waits, or starts a durable decision
 * ({@link #decide}) that the caller then waits for; the caller either gives up before that ({@link #abandon}), or
 * stops waiting for a decision that does not answer ({@link #expire}). Each move succeeds for one side only, so a
 * worker that lost to {@link #abandon} never decides, and a caller never reports a timeout for a decision that was
 * started.
 */
final class Handoff {

    private static final int RUNNING = 0;
    private static final int DECIDING = 1;
    private static final int DONE = 2;
    private static final int ABANDONED = 3;

    private final AtomicInteger state = new AtomicInteger(RUNNING);

    /**
     * The worker starts a decision that must not be abandoned.
     *
     * @return whether it may: false once the caller has abandoned the statement
     */
    boolean decide() {
        return state.compareAndSet(RUNNING, DECIDING);
    }

    /**
     * The worker has finished.
     *
     * @return whether the caller is still waiting for its result: false once it abandoned the statement
     */
    boolean finish() {
        return state.compareAndSet(RUNNING, DONE) || state.compareAndSet(DECIDING, DONE);
    }

    /**
     * The caller gives up at its deadline.
     *
     * @return whether it did: false once the worker finished or started a decision
     */
    boolean abandon() {
        return state.compareAndSet(RUNNING, ABANDONED);
    }

    /**
     * Whether the worker has started a decision and not yet finished.
     *
     * @return whether it has
     */
    boolean deciding() {
        return state.get() == DECIDING;
    }

    /**
     * Whether the caller stopped waiting, at its deadline or past its grace period.
     *
     * @return whether it did
     */
    boolean abandoned() {
        return state.get() == ABANDONED;
    }

    /**
     * The caller stops waiting for a decision past its grace period.
     *
     * @return whether it did: false once the worker finished
     */
    boolean expire() {
        return state.compareAndSet(DECIDING, ABANDONED);
    }
}

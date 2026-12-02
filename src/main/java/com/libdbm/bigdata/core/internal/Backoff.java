package com.libdbm.bigdata.core.internal;

import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;

import java.security.SecureRandom;
import java.time.Duration;
import java.util.OptionalLong;
import java.util.function.IntFunction;
import java.util.random.RandomGenerator;

/**
 * Full-jitter exponential backoff, shared by the Delta and Iceberg commit coordinators, and the runs of one Delta or
 * Iceberg statement whose commit loses ({@link #again}).
 */
public final class Backoff {

    /**
     * The most times {@link #again} runs one statement.
     */
    public static final int ATTEMPTS = 8;

    /**
     * Secure, so writers in separate processes do not back off in lockstep.
     */
    private static final SecureRandom RANDOM = new SecureRandom();

    private Backoff() {
    }

    /**
     * As {@link #delay(int, RandomGenerator, int, int)} with a 1 ms base and a 256 ms cap.
     */
    public static Duration delay(final int attempt, final RandomGenerator random) {
        return delay(attempt, random, 1, 256);
    }

    /**
     * A uniformly random delay in (0, min(cap, base * 2^attempt)] milliseconds: full jitter, so concurrent writers
     * retrying a conflicted commit do not retry in lockstep and collide again. Pass a {@code SecureRandom} where
     * cross-process uniqueness matters. The shift is bounded, so a high attempt cannot overflow.
     */
    public static Duration delay(final int attempt, final RandomGenerator random, final int base, final int cap) {
        final var shift = Math.min(attempt, 30);
        final var window = (int) Math.min(cap, (long) base << shift);
        return Duration.ofMillis(random.nextInt(Math.max(window, 1)) + 1L);
    }

    /**
     * Runs {@code operation} (one UPDATE, DELETE or MERGE) again each time its commit loses to another (CONFLICT), up
     * to {@link #ATTEMPTS} runs in all, with a full-jitter pause between. Each run reads the table again, so its
     * predicate is asked again of each live row of the new head: serializable, without checking which files the other
     * commit touched. A run publishes once, so the coordinator's own retries do not multiply the runs. An interrupt
     * during the pause ends the runs with the conflict, the interrupt kept.
     *
     * @param operation one run, given the number of runs before it
     * @return the last run's outcome
     */
    public static Result<OptionalLong, ErrorDetails> again(
            final IntFunction<Result<OptionalLong, ErrorDetails>> operation) {
        for (var attempt = 0; ; attempt++) {
            final var outcome = operation.apply(attempt);
            if (outcome instanceof Err<OptionalLong, ErrorDetails>(var error) && error.kind() == Kind.CONFLICT
                    && attempt + 1 < ATTEMPTS) {
                try {
                    Thread.sleep(delay(attempt, RANDOM));
                } catch (final InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return outcome;
                }
                continue;
            }
            return outcome;
        }
    }
}

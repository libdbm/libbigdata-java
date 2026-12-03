package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;

import java.time.Duration;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * A query's deadline: a timeout from construction, or none, and a cancellation ({@link #cancel}) that ends the query
 * as the timeout would. It is carried as a {@link ScopedValue}, so every operator and spill loop under {@link #run}
 * sees it without threading it through each constructor, and each enforces it once per batch with {@link #check}.
 */
public final class Deadline {

    private static final ScopedValue<Deadline> CURRENT = ScopedValue.newInstance();

    // A sort checks the deadline once every this many plus one comparisons.
    private static final long EVERY = 0xFFFF;

    private final Duration timeout;
    private final long start;
    private volatile boolean cancelled;

    /**
     * A deadline {@code timeout} from now.
     *
     * @param timeout the time the query may run, or null for no deadline
     */
    public Deadline(final Duration timeout) {
        this.timeout = timeout;
        this.start = System.nanoTime();
    }

    /**
     * The deadline in force for the current query.
     *
     * @return the deadline, or empty outside {@link #run}
     */
    public static Optional<Deadline> current() {
        return CURRENT.isBound() ? Optional.of(CURRENT.get()) : Optional.empty();
    }

    /**
     * Whether the current query is still within its deadline. Measured on the monotonic clock.
     *
     * @return Ok within the deadline or without one, or an Err of kind TIMEOUT once past it or cancelled
     */
    public static Result<Void, ErrorDetails> check() {
        if (CURRENT.isBound()) {
            final var deadline = CURRENT.get();
            if (deadline.cancelled) {
                return Result.fail(Kind.TIMEOUT, "Query was cancelled");
            }
            if (deadline.timeout != null && deadline.elapsed().compareTo(deadline.timeout) > 0) {
                return Result.fail(Kind.TIMEOUT, "Query exceeded its deadline");
            }
        }
        return Result.ok(null);
    }

    /**
     * Sort {@code order} stably by {@code comparator}, checking the deadline once every 65,536 comparisons, as a sort
     * is one call with no batch between its steps.
     *
     * @param <T>        the element type
     * @param order      the elements, sorted in place
     * @param comparator their order
     * @return Ok once sorted, or an Err of kind TIMEOUT once past the deadline, {@code order} then part sorted
     */
    public static <T> Result<Void, ErrorDetails> sort(final T[] order, final Comparator<? super T> comparator) {
        final var compared = new long[1];
        return bounded(() -> {
            Arrays.sort(order, (a, b) -> {
                step(++compared[0]);
                return comparator.compare(a, b);
            });
            return Result.ok(null);
        });
    }

    /**
     * Checks the deadline once every 65,536 steps of a loop that cannot return between them, as counted by
     * {@code count}, ending the loop once past it; {@link #bounded} answers for it.
     *
     * @param count how many steps the loop has taken
     */
    public static void step(final long count) {
        if ((count & EVERY) == 0 && check() instanceof Err<Void, ErrorDetails>(var error)) {
            throw new Expired(error);
        }
    }

    /**
     * The answer of {@code body}, or the TIMEOUT Err that a {@link #step} in it ended it with.
     *
     * @param <T>  the answer's type
     * @param body the work, which may call {@link #step}
     * @return its answer, or an Err of kind TIMEOUT once past the deadline
     */
    public static <T> Result<T, ErrorDetails> bounded(final Supplier<Result<T, ErrorDetails>> body) {
        try {
            return body.get();
        } catch (final Expired expired) {
            return Result.err(expired.details);
        }
    }

    /**
     * Whether the current query is within its deadline, checked once every 65,536 calls as counted by
     * {@code count} in a loop over rows.
     *
     * @param count how many rows the loop has passed
     * @return Ok, or an Err of kind TIMEOUT once past the deadline at a checked count
     */
    public static Result<Void, ErrorDetails> check(final long count) {
        return (count & EVERY) == EVERY ? check() : Result.ok(null);
    }

    /**
     * The timeout this deadline was made with.
     *
     * @return the timeout, or empty for none
     */
    public Optional<Duration> timeout() {
        return Optional.ofNullable(timeout);
    }

    /**
     * The time left before the deadline.
     *
     * @return the time left, zero once past it, or empty without a timeout
     */
    public Optional<Duration> remaining() {
        if (timeout == null) {
            return Optional.empty();
        }
        final var left = timeout.minus(elapsed());
        return Optional.of(left.isNegative() ? Duration.ZERO : left);
    }

    /**
     * End the query as if past its deadline: its next {@link #check} fails, with or without a timeout.
     */
    public void cancel() {
        cancelled = true;
    }

    /**
     * Whether {@link #cancel} was called.
     *
     * @return true once cancelled
     */
    public boolean cancelled() {
        return cancelled;
    }

    private Duration elapsed() {
        return Duration.ofNanos(System.nanoTime() - start);
    }

    /**
     * Run {@code body} with this deadline in force, with or without a timeout, so {@link #cancel} reaches it.
     *
     * @param <T>  the body's result type
     * @param body the work to run
     * @return what {@code body} returns
     */
    public <T> T run(final Supplier<T> body) {
        return ScopedValue.where(CURRENT, this).call(body::get);
    }

    /**
     * The deadline passed inside a sort's comparator, which cannot return an Err: turned into one by {@link #sort}.
     */
    private static final class Expired extends RuntimeException {

        private static final long serialVersionUID = 1L;

        private final transient ErrorDetails details;

        private Expired(final ErrorDetails details) {
            super(details.message(), null, false, false);
            this.details = details;
        }
    }
}

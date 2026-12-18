package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Durations;
import com.libdbm.bigdata.core.internal.Ids;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.internal.spill.Session;
import com.libdbm.bigdata.sql.internal.spill.SpillBudget;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * Runs work as the engine runs a statement, for the engine and for a DataFrame: on a {@link Worker} with its large
 * stack, with any throw reported as an Err, and, for an execution that has no engine of its own, with a spill session
 * and memory budget of its own.
 */
public final class Runner {

    private static final Logger LOGGER = LoggerFactory.getLogger(Runner.class);

    // Whether this process has swept the default spill base for sessions that crashed runs left behind.
    private static final AtomicBoolean SWEPT = new AtomicBoolean();

    // The library's package: a frame in it names the operation that failed.
    private static final String PACKAGE = "com.libdbm.bigdata.";

    private Runner() {
    }

    /**
     * Run {@code body}, reporting anything it throws as an Err. A {@link Malformed} is a failure internal code throws
     * rather than returns, reported as its own details. Any other throw is a programming error; it is logged with its
     * stack trace and reported as {@link Kind#INVALID}
     * ({@link Kind#UNSUPPORTED} for an {@link UnsupportedOperationException}). The library's own exceptions
     * ({@link IllegalArgumentException}, {@link IllegalStateException}, an {@link IndexOutOfBoundsException}, and those
     * {@link ErrorDetails#of} maps by type) keep their text; any other (a {@link ClassCastException}, a
     * {@link NullPointerException}) is {@code internal error in <operation>}, the operation the first frame of the
     * library on its stack outside this class ({@code libbigdata} when there is none), the exception kept as the cause.
     * A {@link StackOverflowError} is INVALID {@code SQL nesting too deep}, as the parser reports it.
     *
     * @param <T>  the result's value type
     * @param body the work
     * @return what {@code body} returns, or the Err of what it throws
     */
    public static <T> Result<T, ErrorDetails> report(final Supplier<Result<T, ErrorDetails>> body) {
        try {
            return body.get();
        } catch (final Malformed error) {
            return Result.err(error.details());
        } catch (final RuntimeException error) {
            LOGGER.warn("Failed with {}", error, error);
            return Result.err(describe(error));
        } catch (final StackOverflowError overflow) {
            // A backstop: the statement's thread has a stack its depth limits should never exhaust.
            return Result.fail(Kind.INVALID, "SQL nesting too deep");
        }
    }

    private static ErrorDetails describe(final RuntimeException error) {
        final var details = ErrorDetails.of(error, Kind.INVALID);
        if (details.kind() != Kind.INVALID || error instanceof IllegalArgumentException
                || error instanceof IllegalStateException || error instanceof IndexOutOfBoundsException) {
            return details;
        }
        return new ErrorDetails(Kind.INVALID, "internal error in " + operation(error), error);
    }

    /**
     * The first frame of the library on {@code error}'s stack outside this class, as {@code Class.method}.
     */
    private static String operation(final Throwable error) {
        for (final var frame : error.getStackTrace()) {
            final var type = frame.getClassName();
            if (!type.startsWith(PACKAGE) || type.equals(Runner.class.getName())) {
                continue;
            }
            final var method = frame.getMethodName();
            // A lambda's frame names the method that wrote it.
            final var named = method.startsWith("lambda$") ? method.substring(7, Math.max(7, method.indexOf('$', 7)))
                    : method;
            return type.substring(type.lastIndexOf('.') + 1).replace('$', '.') + "." + named;
        }
        return "libbigdata";
    }

    /**
     * Run {@code body} on a {@link Worker} of its own, {@link #report reported}, and wait for it, so a deeply nested
     * expression cannot overflow the caller's stack. An interrupt of the waiting thread is passed on to the body's
     * thread and kept on the waiting thread. An {@link Error} the body throws is rethrown here.
     *
     * @param <T>  the result's value type
     * @param name the thread's name
     * @param body the work
     * @return what {@code body} returns, or the Err of what it throws
     */
    public static <T> Result<T, ErrorDetails> deep(final String name, final Supplier<Result<T, ErrorDetails>> body) {
        return deep(name, null, body);
    }

    /**
     * As {@link #deep(String, Supplier)}, waiting at most until {@code deadline}: past it the caller is answered
     * TIMEOUT, and the body, which cannot be stopped, runs on and cleans up on its own thread.
     *
     * @param <T>      the result's value type
     * @param name     the thread's name
     * @param deadline the caller's deadline, or null for none
     * @param body     the work
     * @return what {@code body} returns, the Err of what it throws, or TIMEOUT
     */
    public static <T> Result<T, ErrorDetails> deep(final String name, final Deadline deadline,
            final Supplier<Result<T, ErrorDetails>> body) {
        final var worker = new Worker(name);
        try {
            return deep(worker, deadline, body);
        } finally {
            worker.end();
        }
    }

    /**
     * Run {@code body} on {@code worker}, after the tasks given to it before, {@link #report reported}, and wait for
     * it: one step of a stream, whose setup, batches and close run on one thread in turn. An interrupt of the waiting
     * thread is passed on to the worker and kept on the waiting thread. An {@link Error} the body throws is rethrown
     * here.
     *
     * @param <T>    the result's value type
     * @param worker the thread to run on
     * @param body   the work
     * @return what {@code body} returns, or the Err of what it throws
     */
    public static <T> Result<T, ErrorDetails> deep(final Worker worker, final Supplier<Result<T, ErrorDetails>> body) {
        return deep(worker, null, body);
    }

    /**
     * As {@link #deep(Worker, Supplier)}, waiting at most until {@code deadline}: past it the caller is answered
     * TIMEOUT, and the body runs on; the worker's later tasks run after it.
     *
     * @param <T>      the result's value type
     * @param worker   the thread to run on
     * @param deadline the caller's deadline, or null for none
     * @param body     the work
     * @return what {@code body} returns, the Err of what it throws, or TIMEOUT
     */
    public static <T> Result<T, ErrorDetails> deep(final Worker worker, final Deadline deadline,
            final Supplier<Result<T, ErrorDetails>> body) {
        final var result = new AtomicReference<Result<T, ErrorDetails>>();
        final var failure = new AtomicReference<Throwable>();
        final var finished = new CountDownLatch(1);
        worker.submit(() -> {
            try {
                result.set(report(body));
            } catch (final Throwable error) {
                failure.set(error);
            } finally {
                finished.countDown();
            }
        });
        final var limit = deadline == null ? Optional.<Duration>empty() : deadline.remaining();
        final var end = System.nanoTime() + limit.map(Durations::nanos).orElse(0L);
        var interrupted = false;
        while (true) {
            try {
                if (limit.isEmpty()) {
                    finished.await();
                    break;
                }
                if (!finished.await(Math.max(0, end - System.nanoTime()), TimeUnit.NANOSECONDS)) {
                    if (interrupted) {
                        Thread.currentThread().interrupt();
                    }
                    return Result.fail(Kind.TIMEOUT, "Query exceeded its deadline " + deadline.phase());
                }
                break;
            } catch (final InterruptedException error) {
                interrupted = true;
                worker.interrupt();
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
        switch (failure.get()) {
            case null -> {
                return result.get();
            }
            case Error error -> throw error;
            default -> throw new IllegalStateException(failure.get());
        }
    }

    /**
     * Run {@code body} with the spill session and memory budget of one execution. While spilling is on
     * ({@link EngineOptions#spills}), a blocking operator spills under the options' {@link EngineOptions#directory}
     * when one is set, or else under a session directory of this execution's own in {@link Session#base}, created only
     * when something spills and removed when {@code body} ends, so a crash leaves it where a sweep reclaims it; the
     * first such execution of the process sweeps the base in the background. While spilling is on, the blocking
     * operators share the effective memory budget ({@link EngineOptions#budget}): the options' own, or the default
     * unless the options are uncapped.
     *
     * @param <T>     the result's value type
     * @param options the execution's settings
     * @param body    the work, which builds and runs the operators
     * @return what {@code body} returns
     */
    public static <T> Result<T, ErrorDetails> session(final EngineOptions options,
            final Supplier<Result<T, ErrorDetails>> body) {
        try (var scope = scope(options)) {
            return scope.run(body);
        }
    }

    /**
     * The spill session and memory budget of one execution, as {@link #session} describes them, for an execution
     * that spans several calls, such as a stream's setup, batches and close. Close it once the execution ends.
     *
     * @param options the execution's settings
     * @return the scope, its session directory not yet created
     */
    public static Scope scope(final EngineOptions options) {
        final var memory = options.budget();
        final var manager = memory != null && options.spills() ? new MemoryManager(memory, options.strict()) : null;
        if (!options.spills()) {
            return new Scope(null, manager, false);
        }
        final var disk = options.disk();
        final var budget = new SpillBudget(disk == null ? Long.MAX_VALUE : disk);
        if (options.directory() != null) {
            return new Scope(new Session(options.directory(), budget), manager, false);
        }
        final var base = Session.base();
        if (SWEPT.compareAndSet(false, true)) {
            Session.sweeper(base);
        }
        return new Scope(new Session(base.resolve(Session.PREFIX + Ids.token()), budget), manager, true);
    }

    /**
     * The spill session and memory budget of one execution: see {@link #scope}.
     *
     * @param session the spill session, or null when spilling is off
     * @param manager the shared memory budget, or null when the options set none
     * @param owned   whether the session is the execution's own, removed by {@link #close}
     */
    public record Scope(Session session, MemoryManager manager, boolean owned) implements AutoCloseable {

        /**
         * The session and budget in force, not owned: for an operator that opens a child as it is read, which a stream
         * does outside them, to open it under the ones it was built under.
         *
         * @return the scope, closing which does nothing
         */
        public static Scope current() {
            return new Scope(Session.current().orElse(null), MemoryManager.current().orElse(null), false);
        }

        /**
         * Run {@code body} with the session and budget in force for the operators it builds and runs.
         *
         * @param <T>  the body's result type
         * @param body the work
         * @return what {@code body} returns
         */
        public <T> T run(final Supplier<T> body) {
            final Supplier<T> budgeted = manager == null ? body : () -> manager.run(body);
            return session == null ? budgeted.get() : session.run(budgeted);
        }

        /**
         * Remove the session directory, if it is the execution's own; a second call does nothing more.
         */
        @Override
        public void close() {
            if (!owned) {
                return;
            }
            final var removed = session.remove();
            if (!removed.ok()) {
                // Best effort: a later sweep reclaims a session left behind.
                LOGGER.debug("Failed to remove the spill session {}: {}", session.directory(), removed.error());
            }
        }
    }
}

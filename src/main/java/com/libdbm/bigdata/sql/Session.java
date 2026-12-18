package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.internal.Catalog;
import com.libdbm.bigdata.sql.internal.Deadline;
import com.libdbm.bigdata.sql.parser.Statement;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * A connection to an {@link SQLEngine}, which alone runs {@code BEGIN}, {@code COMMIT} and {@code ROLLBACK}. Made by
 * {@link SQLEngine#session}.
 *
 * <p>Outside a transaction a session runs each statement as the engine does, and a failure aborts nothing. Inside one,
 * a failed statement aborts the transaction: every later statement but {@code ROLLBACK} is {@link Kind#INVALID}
 * "Current transaction is aborted (please ROLLBACK)", and {@code COMMIT} rolls it back and gives that error.
 *
 * <p>A stream opened in a transaction belongs to it: a failed batch aborts that transaction alone, and once it has
 * committed or rolled back the stream gives one {@link Kind#INVALID} Err and ends, as a cursor is closed at
 * {@code COMMIT}. A stream opened outside a transaction reads on whatever the session runs after.
 *
 * <p>A session's calls run one at a time, in the order they arrive, from any thread. Close it when done:
 * {@link #close} rolls back an open transaction, and later calls are {@link Kind#INVALID} "the session is closed".
 * {@link SQLEngine#dispose} closes every session first.
 */
public final class Session implements AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(Session.class);
    private static final String ABORTED = "Current transaction is aborted (please ROLLBACK)";

    private static final String CLOSED = "the session is closed";
    private static final String ENDED = "the transaction this stream was opened in has ended";

    private final SQLEngine engine;
    // Fair, so calls from several threads run in the order they arrive.
    private final ReentrantLock lock = new ReentrantLock(true);
    private boolean closed;
    // The open transaction, or null.
    private Transaction transaction;

    Session(final SQLEngine engine) {
        this.engine = engine;
    }

    /**
     * What a session's open transaction holds.
     */
    private static final class Transaction {

        // Names what the transaction stages.
        private final String id;
        // The engine's catalog as the transaction sees it.
        private final Catalog catalog;
        // Set by a failed statement, or a failed batch of a stream on another thread.
        private volatile boolean aborted;
        // Set once the transaction commits or rolls back: a stream opened in it reads no more.
        private volatile boolean ended;

        Transaction(final Catalog catalog) {
            this.catalog = catalog;
            this.id = catalog.lakes().id();
        }

        /**
         * Deletes what the transaction staged in each lake table; a file it cannot delete is left for vacuum.
         */
        void abort() {
            for (final var pinned : catalog.lakes().pinned()) {
                final var aborted = pinned.participant(id).abort();
                if (!aborted.ok()) {
                    LOGGER.warn("A rolled back transaction left what it staged: {}", aborted.error().message());
                }
            }
        }
    }

    private static Result<Table, ErrorDetails> invalid(final String message) {
        return Result.fail(Kind.INVALID, message);
    }

    /**
     * The empty table a transaction statement gives.
     */
    private static Result<Table, ErrorDetails> done() {
        return Result.ok(Table.empty("result", new Schema(List.of())));
    }

    /**
     * {@link SQLEngine#execute(String)}, in this session.
     *
     * @param sql the statement
     * @return the result, or an Err as the engine gives, or as the class description says
     */
    public Result<Table, ErrorDetails> execute(final String sql) {
        return execute(sql, List.of(), ScanOptions.defaults(), null);
    }

    /**
     * {@link SQLEngine#execute(String, List, ScanOptions, Duration)}, in this session.
     *
     * @param sql        the statement
     * @param parameters the values of its parameters
     * @param caps       the result's caps
     * @param timeout    the statement's deadline, or null for the engine's timeout
     * @return the result, or an Err as the engine gives, or as the class description says
     */
    public Result<Table, ErrorDetails> execute(final String sql, final List<?> parameters, final ScanOptions caps,
            final Duration timeout) {
        Objects.requireNonNull(sql, "sql");
        Objects.requireNonNull(parameters, "parameters");
        Objects.requireNonNull(caps, "caps");
        // The deadline counts from this call, including the wait for an earlier call of the session.
        final var deadline = engine.deadline(timeout);
        final var acquired = acquire(deadline);
        if (!acquired.ok()) {
            return acquired.cast();
        }
        try {
            if (closed) {
                return invalid(CLOSED);
            }
            final var parsed = engine.parse(sql, deadline);
            final var answer = answer(parsed, deadline);
            if (answer != null) {
                return answer;
            }
            return watched(engine.execute(catalog(), parsed.value(), parameters, caps, deadline));
        } finally {
            lock.unlock();
        }
    }

    /**
     * {@link SQLEngine#stream(String)}, in this session.
     *
     * @param sql the statement
     * @return the batches, or one Err as the engine gives, or as the class description says
     */
    public Stream<Result<Table, ErrorDetails>> stream(final String sql) {
        return stream(sql, List.of(), null);
    }

    /**
     * {@link SQLEngine#stream(String, List, Duration)}, in this session.
     *
     * @param sql        the statement
     * @param parameters the values of its parameters
     * @param timeout    the statement's deadline, or null for the engine's timeout
     * @return the batches, or one Err as the engine gives, or as the class description says
     */
    public Stream<Result<Table, ErrorDetails>> stream(final String sql, final List<?> parameters,
            final Duration timeout) {
        return stream(sql, parameters, timeout, null);
    }

    /**
     * {@link SQLEngine#streamed(String, Consumer)}, in this session: as {@link #stream(String)}, telling
     * {@code planned} the schema of a query's result once it is planned, before its first batch.
     *
     * @param sql     the statement
     * @param planned told the schema of a query's result, on the reading thread, at most once
     * @return the batches, or one Err as the engine gives, or as the class description says
     */
    public Stream<Result<Table, ErrorDetails>> streamed(final String sql, final Consumer<Schema> planned) {
        Objects.requireNonNull(planned, "planned");
        return stream(sql, List.of(), null, planned);
    }

    private Stream<Result<Table, ErrorDetails>> stream(final String sql, final List<?> parameters,
            final Duration timeout, final Consumer<Schema> planned) {
        Objects.requireNonNull(sql, "sql");
        Objects.requireNonNull(parameters, "parameters");
        final var deadline = engine.deadline(timeout);
        final var acquired = acquire(deadline);
        if (!acquired.ok()) {
            return Stream.of(acquired.cast());
        }
        try {
            if (closed) {
                return Stream.of(invalid(CLOSED));
            }
            final var parsed = engine.parse(sql, deadline);
            final var answer = answer(parsed, deadline);
            if (answer != null) {
                return Stream.of(answer);
            }
            return owned(transaction, engine.stream(catalog(), parsed.value(), parameters, deadline, planned));
        } finally {
            lock.unlock();
        }
    }

    /**
     * Roll back an open transaction and close the session. Idempotent; waits for a call in flight.
     */
    @Override
    public void close() {
        lock.lock();
        try {
            shut();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Close the session as {@link #close} does, waiting for a call in flight only until {@code end}
     * ({@link System#nanoTime}).
     *
     * @return whether the session is closed: false when the call in flight outlasted {@code end}, or the wait was
     * interrupted, which leaves the interrupt set
     */
    boolean close(final long end) {
        try {
            if (!lock.tryLock(Math.max(0, end - System.nanoTime()), TimeUnit.NANOSECONDS)) {
                return false;
            }
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            return false;
        }
        try {
            shut();
            return true;
        } finally {
            lock.unlock();
        }
    }

    private void shut() {
        if (closed) {
            return;
        }
        closed = true;
        discard();
        engine.closed(this);
    }

    /**
     * Take the session's lock within {@code deadline}: TIMEOUT once it passes, CANCELLED when the wait is
     * interrupted, which leaves the interrupt set.
     */
    private Result<Void, ErrorDetails> acquire(final Deadline deadline) {
        try {
            final var left = deadline.remaining();
            if (left.isEmpty()) {
                lock.lockInterruptibly();
                return Result.ok(null);
            }
            if (lock.tryLock(Math.max(0, left.get().toNanos()), TimeUnit.NANOSECONDS)) {
                return Result.ok(null);
            }
            return Result.fail(Kind.TIMEOUT, "Query exceeded its deadline waiting for an earlier call of the "
                    + "session");
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            return Result.fail(Kind.CANCELLED, "Interrupted waiting for an earlier call of the session", error);
        }
    }

    /**
     * The answer to {@code parsed} when the session gives it itself: a transaction statement, a statement in an
     * aborted transaction, or a statement that does not parse in a transaction; null when the engine runs it. A
     * COMMIT runs under {@code deadline}.
     */
    private Result<Table, ErrorDetails> answer(final Result<Statement, ErrorDetails> parsed,
            final Deadline deadline) {
        final var statement = parsed.ok() ? parsed.value() : null;
        if (statement instanceof Statement.Rollback) {
            if (transaction == null) {
                return invalid("cannot rollback - no transaction is active");
            }
            discard();
            return done();
        }
        if (transaction != null && transaction.aborted) {
            if (statement instanceof Statement.Commit) {
                discard();
            }
            return invalid(ABORTED);
        }
        return switch (statement) {
            case null -> watched(parsed.cast());
            case Statement.Begin _ when transaction != null -> {
                transaction.aborted = true;
                yield invalid("cannot start a transaction within a transaction");
            }
            case Statement.Begin _ -> {
                transaction = new Transaction(engine.overlay());
                yield done();
            }
            case Statement.Commit _ when transaction == null -> invalid("cannot commit - no transaction is active");
            case Statement.Commit _ -> {
                // The transaction is over whatever the COMMIT gives: a conflict or failure rolls it back.
                final var committed = transaction;
                transaction = null;
                committed.ended = true;
                yield Commit.run(engine, committed.catalog, committed.id, deadline).then(_ -> done());
            }
            default -> null;
        };
    }

    /**
     * Roll back the open transaction, if there is one.
     */
    private void discard() {
        final var ended = transaction;
        transaction = null;
        if (ended != null) {
            ended.ended = true;
            ended.abort();
        }
    }

    /**
     * The catalog statements run against: the open transaction's, or null for the engine's.
     */
    private Catalog catalog() {
        return transaction == null ? null : transaction.catalog;
    }

    /**
     * {@code result}, aborting the open transaction when it is an Err.
     */
    private Result<Table, ErrorDetails> watched(final Result<Table, ErrorDetails> result) {
        return watched(transaction, result);
    }

    /**
     * {@code batches}, a stream opened in {@code owner}, which belongs to it: a failed batch aborts {@code owner} alone,
     * and once {@code owner} has committed or rolled back, checked before and after each read, the stream gives one
     * INVALID Err and ends, as a cursor is closed at COMMIT. A stream opened outside a transaction reads on.
     */
    private static Stream<Result<Table, ErrorDetails>> owned(final Transaction owner,
            final Stream<Result<Table, ErrorDetails>> batches) {
        if (owner == null) {
            return batches;
        }
        final var iterator = batches.iterator();
        final var owned = new Spliterators.AbstractSpliterator<Result<Table, ErrorDetails>>(Long.MAX_VALUE,
                Spliterator.ORDERED | Spliterator.NONNULL) {
            private boolean done;

            @Override
            public boolean tryAdvance(final Consumer<? super Result<Table, ErrorDetails>> action) {
                if (done) {
                    return false;
                }
                if (!owner.ended && !iterator.hasNext()) {
                    done = true;
                    return false;
                }
                final var batch = owner.ended ? null : iterator.next();
                if (owner.ended) {
                    done = true;
                    batches.close();
                    action.accept(invalid(ENDED));
                    return true;
                }
                action.accept(watched(owner, batch));
                return true;
            }
        };
        return StreamSupport.stream(owned, false).onClose(batches::close);
    }

    /**
     * {@code result}, aborting {@code owner}, the transaction it was run in, when it is an Err.
     */
    private static Result<Table, ErrorDetails> watched(final Transaction owner,
            final Result<Table, ErrorDetails> result) {
        if (owner != null && !result.ok()) {
            owner.aborted = true;
        }
        return result;
    }
}

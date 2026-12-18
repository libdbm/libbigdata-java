package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Durations;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.dataframe.DataFrame;
import com.libdbm.bigdata.dataframe.internal.Views;
import com.libdbm.bigdata.scan.Caches;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.scan.internal.Followed;
import com.libdbm.bigdata.scan.internal.Pins;
import com.libdbm.bigdata.sql.internal.Alter;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.Bindings;
import com.libdbm.bigdata.sql.internal.Catalog;
import com.libdbm.bigdata.sql.internal.Cleanup;
import com.libdbm.bigdata.sql.internal.Copy;
import com.libdbm.bigdata.sql.internal.Cursor;
import com.libdbm.bigdata.sql.internal.DML;
import com.libdbm.bigdata.sql.internal.Deadline;
import com.libdbm.bigdata.sql.internal.Kernels;
import com.libdbm.bigdata.sql.internal.Materializer;
import com.libdbm.bigdata.sql.internal.MemoryManager;
import com.libdbm.bigdata.sql.internal.Runner;
import com.libdbm.bigdata.sql.internal.Sources;
import com.libdbm.bigdata.sql.internal.Started;
import com.libdbm.bigdata.sql.internal.Worker;
import com.libdbm.bigdata.sql.internal.planner.Bodies;
import com.libdbm.bigdata.sql.internal.planner.Converter;
import com.libdbm.bigdata.sql.internal.planner.LogicalPlanBuilder;
import com.libdbm.bigdata.sql.internal.planner.QueryPlanner;
import com.libdbm.bigdata.sql.internal.spill.SpillBudget;
import com.libdbm.bigdata.sql.parser.SQLParser;
import com.libdbm.bigdata.sql.parser.Statement;
import com.libdbm.bigdata.storage.Decision;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Resolution;
import com.libdbm.bigdata.storage.TransactionLog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.ref.Cleaner;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.UUID;
import java.util.WeakHashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * Runs SQL over registered tables. Each engine has its own catalog.
 *
 * <p>SQL is untrusted input, so every failure is an Err, none thrown: {@link Kind#INVALID} for SQL that does not
 * parse or type-check, {@link Kind#UNSUPPORTED} for SQL the engine does not implement, {@link Kind#MISSING} for an
 * unknown table, {@link Kind#DENIED} for a write on a read-only engine or a path outside the sandbox,
 * {@link Kind#LIMIT} past a cap, {@link Kind#TIMEOUT} past a deadline, {@link Kind#CANCELLED} after {@link #cancel}, and the writer's kinds for UPDATE, DELETE,
 * INSERT and MERGE. Only using a disposed engine throws.
 *
 * <p>UPDATE, DELETE, INSERT and MERGE write through the {@code scan.Mutations} of the format that holds their target
 * ({@link EngineOptions#formats}), and each gives a one-row table: its non-null int64 column {@code version} holds the
 * committed version, or -1 when nothing changed.
 *
 * <p>Queries on one engine are serialized: each waits for the one before it, at most the lock timeout, so a single
 * engine is safe to call from several threads. Use separate engines for isolated catalogs or parallel queries. A
 * {@link #stream} holds the lock only while it plans, so a stream read slowly, or never, does not hold up later
 * queries.
 *
 * <p>The blocking operators of an engine share one memory budget ({@link EngineOptions#budget}) while spilling is on.
 * Each engine spills under a session directory of its own, {@code libbigdata-session-<token>} under
 * {@link EngineOptions#directory}, its spill files sharing one cap ({@link EngineOptions#disk}); {@link #dispose}
 * removes the directory.
 */
public final class SQLEngine implements AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(SQLEngine.class);

    // Ends the operation of a stream garbage collected without being closed or drained (Cleanup).
    private static final Cleaner CLEANER = Cleaner.create();

    /**
     * How long {@link #close} waits for operations in flight by default.
     */
    private static final Duration DISPOSE = Duration.ofSeconds(30);

    /**
     * What using a disposed engine throws.
     */
    private static final String DISPOSED = "SQLEngine used after dispose()";

    /**
     * How long a caller waits, past its deadline, for a commit decision already started to answer.
     */
    static final Duration GRACE = Duration.ofSeconds(5);

    private final EngineOptions options;
    private final Catalog catalog = new Catalog();
    private final SQLParser parser;
    // A fair lock, so queries run in the order they arrive.
    private final ReentrantLock lock = new ReentrantLock(true);
    // The budget every blocking operator of the engine's queries shares, or null for none.
    private final MemoryManager memory;
    // The engine's spill directory and the budget of its spill files.
    // The spill session: a public Session of this package shares its simple name.
    private final com.libdbm.bigdata.sql.internal.spill.Session spill;
    // The session and, while spilling is on, the budget every query and stream of the engine runs under.
    private final Runner.Scope scope;
    // Finishes or undoes what a stopped engine left in the transaction log; null without a log.
    private final Recovery recovery;
    // The pass started when the engine opened, which dispose waits for; null for none.
    private final Thread recovering;
    private final Object idle = new Object();
    // True for the engine of shared(), which lasts as long as the process.
    private final boolean shared;
    // The deadlines of the executions in flight, which cancel() ends.
    private final Set<Deadline> running = ConcurrentHashMap.newKeySet();
    // The streams read but not closed, which cancel() closes: weakly, so a stream dropped unclosed is still collected.
    private final Set<Batches> streams = Collections.synchronizedSet(Collections.newSetFromMap(new WeakHashMap<>()));
    // The sessions open, which dispose closes.
    private final Set<Session> sessions = ConcurrentHashMap.newKeySet();
    // The catalogs of committed-or-not transactions whose decision was not learned, by transaction; their names are
    // held in the engine's catalog until each is settled.
    private final Map<String, Catalog> unresolved = new ConcurrentHashMap<>();
    private int active;
    private volatile boolean disposed;

    private SQLEngine(final EngineOptions options, final com.libdbm.bigdata.sql.internal.spill.Session spill,
            final boolean shared) {
        // What formats keep for this engine's later queries (an Iceberg table's metadata and manifests); another
        // engine starts empty.
        this.options = options.toBuilder().context(options.context().with(new Caches())).build();
        this.parser = new SQLParser(this.options.work());
        this.spill = spill;
        this.shared = shared;
        final var budget = options.budget();
        this.memory = budget == null ? null : new MemoryManager(budget, options.strict());
        this.scope = new Runner.Scope(spill, options.spills() ? memory : null, false);
        final var log = options.transactions();
        this.recovery = log == null ? null : new Recovery(log, this.options);
        this.recovering = log == null || options.readOnly() ? null : Thread.ofVirtual().name("transaction-recovery")
                .start(recovery::pass);
    }

    /**
     * Open an engine. Dispose of it when done. The engine's spill session directory is created now, with its live
     * marker, so a directory that cannot be created fails here rather than in the first query that spills. Sessions
     * that crashed processes left under the same base are then swept in the background.
     *
     * @param options the engine's settings
     * @return the engine, or an Err of kind IO when the spill session directory cannot be created
     */
    public static Result<SQLEngine, ErrorDetails> open(final EngineOptions options) {
        return Malformed.caught(() -> open(options, false));
    }

    /**
     * The shared convenience engine. It is opened on first use, once, with the default options and a 30-second lock
     * timeout, so a single abandoned query cannot stall every later one; queries on it are serialized, so it is safe to
     * use from several threads. It lasts as long as the process: {@link #dispose} and {@link #close} leave it open. For
     * a service, prefer an engine of its own per request ({@link #open}), with an isolated catalog.
     *
     * @return the engine, or the Err opening it gave, kept for every later call
     */
    public static Result<SQLEngine, ErrorDetails> shared() {
        return Shared.ENGINE;
    }

    private static Result<SQLEngine, ErrorDetails> open(final EngineOptions options, final boolean shared) {
        Objects.requireNonNull(options, "options");
        final var base = options.directory() != null ? options.directory()
                : com.libdbm.bigdata.sql.internal.spill.Session.base();
        final var disk = options.disk();
        final var spill = Malformed.unwrap(
                com.libdbm.bigdata.sql.internal.spill.Session.open(base, new SpillBudget(disk == null ? Long.MAX_VALUE
                        : disk)));
        spill.sweeper();
        return Result.ok(new SQLEngine(options, spill, shared));
    }

    /**
     * An empty table {@code name} of the {@code columns} a CREATE TABLE declares.
     */
    private static Result<Table, ErrorDetails> empty(final String name, final List<Statement.Definition> columns) {
        final var fields = new ArrayList<Field>(columns.size());
        for (final var definition : columns) {
            final var value = Malformed.unwrap(Converter.field(definition));
            fields.add(value);
        }
        return Schema.of(fields, Map.of()).map(schema -> Table.empty(name, schema));
    }

    /**
     * A one-row table whose non-null text column {@code result} holds {@code message}.
     */
    private static Result<Table, ErrorDetails> status(final String message) {
        return StringColumn.of("result", List.of(message), false).then(column -> Table.of("result",
                List.of(column), new Schema(List.of(Field.of("result", DataType.STRING, false)))));
    }

    /**
     * A session of this engine, which alone runs {@code BEGIN}, {@code COMMIT} and {@code ROLLBACK}. Close it when
     * done; {@link #dispose} closes it, rolling back its open transaction. Throws {@link IllegalStateException} once
     * the engine is disposed.
     *
     * @return the session
     */
    public Session session() {
        final var made = new Session(this);
        // Checked and registered as one step, so a disposal's snapshot of the sessions holds every one made before it.
        synchronized (idle) {
            check();
            sessions.add(made);
        }
        return made;
    }

    /**
     * Forget {@code session}, which is closed.
     */
    void closed(final Session session) {
        sessions.remove(session);
    }

    /**
     * The budget every blocking operator of the engine's queries shares, for the tests of its reservations.
     *
     * @return the budget, or null for none
     */
    MemoryManager memory() {
        return memory;
    }

    /**
     * Run {@code sql} and return its whole result, under the library's caps ({@link ScanOptions#defaults}).
     *
     * @param sql the statement
     * @return the result, or an Err as {@link #execute(String, ScanOptions)} gives
     */
    public Result<Table, ErrorDetails> execute(final String sql) {
        return execute(sql, ScanOptions.defaults());
    }

    /**
     * Run {@code sql} and return its whole result as one table, under the options' timeout.
     *
     * @param sql  the statement
     * @param caps the result's caps, as {@link #execute(String, ScanOptions, Duration)} takes them
     * @return the result, or an Err as {@link #execute(String, ScanOptions, Duration)} gives
     */
    public Result<Table, ErrorDetails> execute(final String sql, final ScanOptions caps) {
        return execute(sql, caps, null);
    }

    /**
     * Run {@code sql}, which takes no parameters, and return its whole result as one table.
     *
     * @param sql     the statement
     * @param caps    the result's caps, as {@link #execute(String, List, ScanOptions, Duration)} takes them
     * @param timeout the query's deadline, or null for the options' timeout
     * @return the result, or an Err as {@link #execute(String, List, ScanOptions, Duration)} gives
     */
    public Result<Table, ErrorDetails> execute(final String sql, final ScanOptions caps, final Duration timeout) {
        return execute(sql, List.of(), caps, timeout);
    }

    /**
     * Run {@code sql} and return its whole result as one table. Materialization stops with {@link Kind#LIMIT} once
     * the result passes {@code caps}' row or byte cap, so an unbounded result is never held whole. The query fails
     * with {@link Kind#TIMEOUT} once it runs past {@code timeout}, counted from this call, including any wait for an
     * earlier query. A statement that cannot stop at its deadline (a slow read) is answered then and runs on: it
     * holds the engine lock until it ends, and {@link #dispose} waits for it. Throws {@link IllegalStateException}
     * once the engine is disposed.
     *
     * <p>{@code parameters} are the values of the statement's {@code $1}, {@code $2}, ... (by number) or {@code ?}
     * (in the order written), bound as typed literals: they never take part in parsing, so a value cannot change the
     * statement. A value is a {@link Boolean}, {@link Integer}, {@link Long}, {@link Double}, {@link String},
     * {@code core.Decimal}, {@link Instant}, {@link Duration} within a day, {@code core.Interval},
     * {@code java.util.UUID}, {@code byte[]} or null, each of the SQL type it stands for: BOOLEAN; INTEGER; INTEGER or
     * BIGINT by its size; DOUBLE; VARCHAR; DECIMAL of its digits and scale; TIMESTAMP; TIME; INTERVAL; UUID; BINARY;
     * NULL. A count that
     * differs from the statement's, a statement mixing the forms, any other value and a parameter in a view are
     * {@link Kind#INVALID}.
     *
     * @param sql        the statement
     * @param parameters the values of its parameters, nulls allowed ({@code Arrays.asList}); empty for none
     * @param caps       the result's caps: {@link ScanOptions#maxRows} and {@link ScanOptions#maxBytes}, null for none;
     *                   the other options are ignored
     * @param timeout    the query's deadline, or null for the options' timeout
     * @return the result, its columns named as the SELECT list names them, or an Err (see the class description)
     */
    public Result<Table, ErrorDetails> execute(final String sql, final List<?> parameters, final ScanOptions caps,
            final Duration timeout) {
        Objects.requireNonNull(sql, "sql");
        Objects.requireNonNull(parameters, "parameters");
        Objects.requireNonNull(caps, "caps");
        final var values = Collections.unmodifiableList(new ArrayList<>(parameters));
        return perform(deadline(timeout), () -> run(sql, values, caps));
    }

    /**
     * A deadline of {@code timeout} from now, or of the options' timeout for null.
     */
    Deadline deadline(final Duration timeout) {
        return new Deadline(timeout != null ? timeout : options.timeout());
    }

    /**
     * Parse {@code sql} under {@code deadline}, on a thread of its own, without waiting for the statement in flight:
     * the first step of a session's statement. Throws {@link IllegalStateException} once the engine is disposed.
     */
    Result<Statement, ErrorDetails> parse(final String sql, final Deadline deadline) {
        Objects.requireNonNull(sql, "sql");
        if (!enter()) {
            throw new IllegalStateException(DISPOSED);
        }
        final var worker = new Worker("sql-engine");
        running.add(deadline);
        try {
            return deep(worker, deadline, locked -> {
                locked.run();
                return Runner.report(() -> deadline.run(() -> Deadline.during("while parsing", () -> parser.parse(
                        sql))));
            }, null);
        } finally {
            running.remove(deadline);
            worker.end();
            leave();
        }
    }

    /**
     * Run {@code statement}, parsed, with {@code parameters}, under {@code deadline}, against {@code catalog} (null for the
     * engine's), as {@link #execute} runs a statement: a session's statement.
     */
    Result<Table, ErrorDetails> execute(final Catalog catalog, final Statement statement, final List<?> parameters,
            final ScanOptions caps, final Deadline deadline) {
        final var values = Collections.unmodifiableList(new ArrayList<>(parameters));
        final var against = catalog != null ? catalog : this.catalog;
        return perform(deadline, () -> bound(against, statement, values, caps));
    }

    /**
     * The catalog of a transaction: an overlay of the engine's.
     */
    Catalog overlay() {
        return catalog.overlay();
    }

    /**
     * The log a session's transaction that writes a lake table commits through.
     *
     * @return the log, or null for none
     */
    TransactionLog transactions() {
        return options.transactions();
    }

    /**
     * The writes in the transaction log a statement's reads follow, listed at its first read of a lake table.
     *
     * @return them, or null on an engine with no log
     */
    private Followed followed() {
        final var log = options.transactions();
        return log == null ? null : new Followed(log);
    }

    /**
     * Waits for the recovery pass started when the engine opened, if any.
     *
     * @throws InterruptedException when interrupted
     */
    void opened() throws InterruptedException {
        if (recovering != null) {
            recovering.join();
        }
    }

    /**
     * What finishes or undoes the transactions the log holds.
     *
     * @return the recovery, or null without a log
     */
    Recovery recovery() {
        return recovery;
    }

    /**
     * Finish or undo each transaction the engine's log holds that is not finished: a committed one is rolled forward,
     * one undecided past its lease is aborted, and an aborted one is undone. One undecided within its lease is left
     * alone: it may still be preparing. A transaction that cannot be recovered now is logged and left for the next
     * pass. An engine with a log runs a pass when it opens, in the background, and before each commit that writes a
     * lake table.
     *
     * @return Ok, also when the engine has no log or is read-only, which recover nothing, or the failure reading the
     * log
     */
    public Result<Void, ErrorDetails> recover() {
        check();
        if (recovery == null || options.readOnly()) {
            return Result.ok(null);
        }
        return pass();
    }

    /**
     * Hold {@code overlay}, the catalog of transaction {@code id}, whose decision is not known: each name it changed
     * is INDETERMINATE until {@link #pass} learns the decision and makes the changes the engine's, or drops them. The
     * caller holds the engine lock.
     */
    void unresolved(final String id, final Catalog overlay) {
        catalog.hold(overlay.touched(), id);
        unresolved.put(id, overlay);
    }

    /**
     * Settle each transaction whose decision was not known, then run a recovery pass.
     *
     * @return Ok, or the failure reading the log
     */
    Result<Void, ErrorDetails> pass() {
        settle();
        return recovery.pass();
    }

    /**
     * Learn the decision of each transaction {@link #unresolved} holds: deciding {@code aborted} answers with the
     * decision written first. Committed, its catalog changes become the engine's; aborted, they are dropped; still
     * unknown, they stay held. The transaction's lake tables are left to the recovery pass.
     */
    private void settle() {
        synchronized (unresolved) {
            for (final var entry : List.copyOf(unresolved.entrySet())) {
                final var id = entry.getKey();
                final var overlay = entry.getValue();
                final Result<Decision, ErrorDetails> decision;
                try {
                    decision = Malformed.caught(() -> options.transactions().decide(id, Decision.ABORTED));
                } catch (final RuntimeException error) {
                    LOGGER.warn("The decision of transaction {} is still not known", id, error);
                    continue;
                }
                if (!decision.ok()) {
                    LOGGER.warn("The decision of transaction {} is still not known: {}", id, decision.error()
                            .message());
                    continue;
                }
                // The overlay, then the engine's catalog, as every lookup that pins takes them.
                synchronized (overlay) {
                    synchronized (catalog) {
                        catalog.release(id);
                        if (decision.value() == Decision.COMMITTED) {
                            overlay.apply();
                        }
                    }
                }
                unresolved.remove(id);
            }
        }
    }

    /**
     * Resolve the table {@code key} (its location, as the record names it) that a commit made outside the transaction
     * log blocked in the committed transaction {@code id}: records {@code resolution} in the log, the first resolution
     * recorded holding, and carries it out now. {@link Resolution#COMMIT} writes the transaction's change at the
     * table's next version, over the outside commit, without the conflict rule; {@link Resolution#ABANDON} drops it
     * and deletes what the transaction staged in the table. The record is finished once every table of it is applied,
     * which frees its locks.
     *
     * <p>{@link Resolution#COMMIT} is tried before it is recorded: one the table refuses (an Iceberg table whose
     * schema, partitioning or manifests changed, CONFLICT) records nothing, so the table can still be abandoned. A
     * recorded resolution that fails for another reason stays recorded, and recovery tries it again.
     *
     * @param id         the transaction
     * @param key        the blocked table
     * @param resolution what to do with the transaction's change to it
     * @return Ok, or an Err of kind UNSUPPORTED on an engine with no log, DENIED on a read-only one, MISSING when
     * {@code id} is not pending, INVALID when {@code key} is not blocked in it, or the failure carrying it out
     */
    public Result<Void, ErrorDetails> resolve(final String id, final String key, final Resolution resolution) {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(resolution, "resolution");
        check();
        if (recovery == null) {
            return Result.fail(Kind.UNSUPPORTED, "This engine has no transaction log");
        }
        if (options.readOnly()) {
            return Result.fail(Kind.DENIED, "A read-only engine resolves nothing");
        }
        return recovery.resolve(id, key, resolution);
    }

    /**
     * Run {@code body} under the engine lock and {@code deadline} (null for none), as a statement runs.
     */
    <T> Result<T, ErrorDetails> locked(final Deadline deadline, final Supplier<Result<T, ErrorDetails>> body) {
        return perform(deadline != null ? deadline : deadline(null), body);
    }

    /**
     * Run {@code body} under the engine lock and {@code deadline}, as {@link #locked(Deadline, Supplier)} does, moving
     * {@code handoff} with the body: once the body has started a decision ({@link Handoff#decide}), the caller waits
     * past the deadline for it, up to {@link #GRACE}, then answers INDETERMINATE. A result the body gives after the
     * caller stopped waiting goes to {@code late}.
     */
    <T> Result<T, ErrorDetails> locked(final Deadline deadline, final Handoff handoff, final Consumer<T> late,
            final Supplier<Result<T, ErrorDetails>> body) {
        return perform(deadline != null ? deadline : deadline(null), handoff, late, body);
    }

    /**
     * Run {@code body} on the calling thread, not under the engine lock, with {@code deadline} in force and
     * reachable by {@link #cancel}, as work of the engine that {@link #dispose} waits for.
     */
    <T> T tracked(final Deadline deadline, final Supplier<T> body) {
        if (!enter()) {
            throw new IllegalStateException(DISPOSED);
        }
        running.add(deadline);
        try {
            return deadline.run(body);
        } finally {
            running.remove(deadline);
            leave();
        }
    }

    /**
     * {@code body}, a DML statement outside a transaction that writes a lake table, run holding the table's lock in the
     * engine's transaction log, so its commit never lands between a transaction's prepare and its commit. The wait is
     * bounded by the statement's deadline, which fails it as TIMEOUT naming the lock, and {@code body} never starts
     * past it; the lock's lease is renewed while it runs, and the lock is released when it ends. Without a log, in a
     * transaction, or for a statement that writes a registered table, {@code body} runs as it is.
     */
    private Result<Table, ErrorDetails> held(final Catalog catalog, final Statement statement,
            final Supplier<Result<Table, ErrorDetails>> body) {
        final var log = options.transactions();
        final var path = switch (statement) {
            case Statement.Insert insert when !insert.registered() -> insert.target();
            case Statement.Update update when !update.registered() -> update.target();
            case Statement.Delete delete when !delete.registered() -> delete.target();
            case Statement.Merge merge when !merge.registered() -> merge.target();
            case Statement.CopyFrom copy when !copy.registered() -> copy.target();
            case Statement.AlterTable alter when !alter.registered() -> alter.target();
            default -> null;
        };
        if (log == null || path == null || catalog.transactional()) {
            return body.get();
        }
        final var key = Malformed.unwrap(Sources.resolve(path, options)).location().toString();
        Malformed.unwrap(pass());
        final var id = UUID.randomUUID().toString();
        Malformed.unwrap(log.intend(id, Map.of("keys", List.of(key))));
        try (var lease = new Lease(log, id)) {
            final var phase = "while waiting for the lock of " + key;
            final var remaining = Deadline.current().flatMap(Deadline::remaining).orElse(null);
            final var locked = Deadline.during(phase, () -> log.lock(id, List.of(key), remaining,
                    recovery::forward));
            if (!locked.ok()) {
                return Deadline.check().ok() ? locked.cast() : Result.fail(Kind.TIMEOUT, "Query exceeded its "
                        + "deadline " + phase);
            }
            // A caller answered at its deadline must not see its write land after.
            Malformed.unwrap(Deadline.check());
            lease.start();
            return body.get();
        } finally {
            final var finished = log.finish(id);
            if (!finished.ok()) {
                LOGGER.warn("The lock of {} stays held until its lease runs out: {}", key, finished.error()
                        .message());
            }
        }
    }

    /**
     * Commit a transaction's catalog, under the engine lock and {@code deadline}: CONFLICT when the transaction changed
     * a name and another session has changed a name it read or changed since; otherwise its changes become the
     * engine's, as one change. A transaction that changed nothing commits whatever changed elsewhere.
     */
    Result<Void, ErrorDetails> commit(final Catalog overlay, final Deadline deadline) {
        return perform(deadline, () -> {
            if (overlay.changed()) {
                final var stale = overlay.stale();
                if (stale.isPresent()) {
                    return Result.fail(Kind.CONFLICT, "Another session changed " + stale.get() + " after this "
                            + "transaction read it; the transaction was rolled back");
                }
                overlay.apply();
            }
            return Result.ok(null);
        });
    }

    /**
     * Run {@code body} on a thread of its own once every earlier statement has finished, under {@code deadline},
     * counted as in flight. Throws {@link IllegalStateException} once the engine is disposed.
     */
    private <T> Result<T, ErrorDetails> perform(final Deadline deadline, final Supplier<Result<T, ErrorDetails>> body) {
        return perform(deadline, new Handoff(), null, body);
    }

    private <T> Result<T, ErrorDetails> perform(final Deadline deadline, final Handoff handoff, final Consumer<T> late,
            final Supplier<Result<T, ErrorDetails>> body) {
        if (!enter()) {
            throw new IllegalStateException(DISPOSED);
        }
        final var worker = new Worker("sql-engine");
        running.add(deadline);
        try {
            return deep(worker, deadline, locked -> Runner.report(() -> deadline.run(() -> serialized(locked,
                    () -> scoped(options.clock().instant(), body)))), late, handoff);
        } finally {
            running.remove(deadline);
            worker.end();
            leave();
        }
    }

    /**
     * Run {@code query} and return a frame over its whole result. The result is materialized as
     * {@link #execute(String)} materializes it, under the library's caps, and the frame is
     * {@link DataFrame#of(Table)} over it, so it holds the rows and needs this engine no longer.
     *
     * @param query the statement
     * @return a frame over the result, or an Err as {@link #execute(String)} gives
     */
    public Result<DataFrame, ErrorDetails> sql(final String query) {
        return execute(query).map(DataFrame::of);
    }

    /**
     * Run {@code sql} and stream its result, under the options' timeout.
     *
     * @param sql the statement
     * @return the batches, as {@link #stream(String, Duration)} gives them
     */
    public Stream<Result<Table, ErrorDetails>> stream(final String sql) {
        return stream(sql, null);
    }

    /**
     * Run {@code sql}, which takes no parameters, and stream its result one table per batch.
     *
     * @param sql     the statement
     * @param timeout the query's deadline, or null for the options' timeout
     * @return the batches, as {@link #stream(String, List, Duration)} gives them
     */
    public Stream<Result<Table, ErrorDetails>> stream(final String sql, final Duration timeout) {
        return stream(sql, List.of(), timeout);
    }

    /**
     * Run {@code sql}, which takes no parameters, and stream its result under the options' timeout, telling
     * {@code planned} the result's schema once the query is planned, before its first batch: its columns named and
     * numbered as the batches name them, so a result of no batches still has its columns (a CSV header), as the CLI
     * needs. A statement that is not a query (DML, a view, EXPLAIN) gives its one table, and {@code planned} is not
     * called.
     *
     * @param sql     the statement
     * @param planned told the schema of a query's result, on the reading thread, at most once
     * @return the batches, as {@link #stream(String, List, Duration)} gives them
     */
    public Stream<Result<Table, ErrorDetails>> streamed(final String sql, final Consumer<Schema> planned) {
        Objects.requireNonNull(planned, "planned");
        return stream(sql, List.of(), null, planned);
    }

    /**
     * Run {@code sql} and stream its result one table per batch, without joining the batches. Scan, filter, projection
     * and limit plans stream with bounded memory, files read lazily; blocking operators (aggregate, sort, join, set
     * operations) still buffer their input. No result cap applies.
     *
     * <p>Nothing runs until the first element is read. Then the statement is parsed, each CTE or view it reads more
     * than once run, and its plan built under the engine lock; the lock is released before the first batch, so a
     * stream read slowly, or never, does not hold up later queries. The stream has one thread, with the large stack
     * {@link #execute} runs on, since evaluating a deeply nested expression recurses as planning does: it plans, reads
     * each batch and closes the operators in turn, all under the engine's spill session and memory budget, and ends
     * when the stream ends or is closed. A stream dropped without being closed or drained is ended once it is garbage
     * collected: its operators close on its thread, so its spill files go and its memory is released, the engine counts
     * it no longer in flight, so {@link #dispose} does not wait for it, and the thread ends. Until it is collected it
     * holds them, so close the stream rather than rely on the collector.
     *
     * <p>Each batch arrives as an Ok. A failure arrives as one Err, reported as {@link #execute} reports it, and ends
     * the stream. The stream fails with {@link Kind#TIMEOUT} once it runs past {@code timeout}, counted from this
     * call and including the reader's time between batches. A batch whose read stalls (a slow store) is answered
     * with that TIMEOUT at the deadline, as {@link #execute} is, and ends the stream; the read runs on, and the
     * stream's operators close and it stops counting as in flight once the read returns. Close the stream
     * (try-with-resources) when done, read whole or not: closing releases its operators, and {@link #dispose} waits
     * for a stream read but not closed or drained. Throws {@link IllegalStateException} once the engine is disposed;
     * an engine disposed after this call but before the first element is read gives one Err of kind INVALID.
     *
     * <p>{@code parameters} are bound as {@link #execute(String, List, ScanOptions, Duration)} binds them, and a
     * failure to bind is the stream's one Err.
     *
     * @param sql        the statement
     * @param parameters the values of its parameters, nulls allowed ({@code Arrays.asList}); empty for none
     * @param timeout    the query's deadline, or null for the options' timeout
     * @return the batches, each a table named {@code result}, its columns named as the SELECT list names them; a
     * CREATE or DROP VIEW gives its one status table, and DML its one version table
     */
    public Stream<Result<Table, ErrorDetails>> stream(final String sql, final List<?> parameters,
            final Duration timeout) {
        return stream(sql, parameters, timeout, null);
    }

    private Stream<Result<Table, ErrorDetails>> stream(final String sql, final List<?> parameters,
            final Duration timeout, final Consumer<Schema> planned) {
        Objects.requireNonNull(sql, "sql");
        Objects.requireNonNull(parameters, "parameters");
        // Here, not when first read, so the check and the deadline both count from the call.
        check();
        final var values = Collections.unmodifiableList(new ArrayList<>(parameters));
        return batches(() -> open(sql, values), deadline(timeout), planned, null);
    }

    /**
     * The batches of {@code statement}, parsed, with {@code parameters}, under {@code deadline}, against
     * {@code catalog} (null for the engine's), as {@link #stream} gives them, telling {@code planned} (when not null)
     * the schema of a query's result as {@link #streamed} does: a session's stream.
     */
    Stream<Result<Table, ErrorDetails>> stream(final Catalog catalog, final Statement statement,
            final List<?> parameters, final Deadline deadline, final Consumer<Schema> planned) {
        check();
        final var values = Collections.unmodifiableList(new ArrayList<>(parameters));
        final var against = catalog != null ? catalog : this.catalog;
        return batches(() -> open(against, statement, values), deadline, planned, against.lakes());
    }

    private Stream<Result<Table, ErrorDetails>> batches(final Supplier<Result<Opened, ErrorDetails>> setup,
            final Deadline deadline, final Consumer<Schema> planned, final Pins pins) {
        final var batches = new Batches(setup, deadline, planned, pins);
        return StreamSupport.stream(batches, false).onClose(batches::close);
    }

    /**
     * Register {@code table} as {@code name}, replacing whatever the name held. Names match in any case. It waits for
     * the statement in flight, as a query and every other registration do: a DML statement reads the table and
     * registers its result under the name, so a registration made between the two would be lost. Throws
     * {@link IllegalStateException} once the engine is disposed, as every registration does.
     *
     * @param name  the table's name
     * @param table the table
     * @return Ok, or TIMEOUT past the lock timeout
     */
    public Result<Void, ErrorDetails> register(final String name, final Table table) {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(table, "table");
        check();
        // Under the engine lock, as the other registrations: a statement in flight reads the table and may register
        // its result under the name (DML), so a change between the two would be lost.
        // As one change too, so a query copying the catalog meanwhile sees the name's old entry or its new one.
        return Runner.report(() -> serialized(() -> {
        }, () -> {
            put(catalog, name, table);
            return Result.ok(null);
        }));
    }

    /**
     * Puts {@code table} in the catalog as {@code name}, in place of whatever the name held, as one change: a query
     * copying the catalog meanwhile sees the name's old entry or its new one. The caller holds the engine lock.
     */
    private static void put(final Catalog catalog, final String name, final Table table) {
        synchronized (catalog) {
            catalog.removeFrame(name);
            // A file registered lazily under the name would otherwise still be scanned in place of the table.
            catalog.removeSource(name);
            catalog.register(name, table);
        }
    }

    /**
     * Register the file, directory or table at {@code location} as {@code name}, as DuckDB does, replacing whatever the
     * name held. The location goes through the engine's sandbox as a path in SQL does (its text resolved against the
     * mounts, a relative one against the first). A file whose format finds its schema cheaply (CSV, JSON Lines) is
     * registered lazily, read again by each query that names it; any other is read whole now, under the library's
     * caps. A directory no table format holds is one table of the files below it, as
     * the dataset reader ({@code DatasetReader}) reads them; its listing and schema are found now and
     * kept, so a file added, removed or rewritten later is seen only once the directory is registered again, while a
     * path to it in SQL lists it at each statement. The registration lasts until replaced. It waits for the query in
     * flight, as a query does, so a query never sees a table without its source.
     *
     * @param name     the table's name
     * @param location the file, the directory, or the root of a table a table format holds
     * @return Ok, or an Err: DENIED for a location outside the sandbox, MISSING {@code File not found: path} for
     * one that holds nothing, UNSUPPORTED for a format no installed format reads, the reader's Err for an
     * unreadable file, and TIMEOUT past the lock timeout
     */
    public Result<Void, ErrorDetails> register(final String name, final Location location) {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(location, "location");
        check();
        final var text = location.toString();
        // Read first: a file that cannot be read leaves the name's entry as it was. Then replaced as one change.
        return Runner.report(() -> Sources.resolve(text, options)
                .then(target -> Sources.exists(target, text, options)
                        .then(_ -> Sources.read(name, target, name, options)))
                .then(change -> serialized(() -> {
                }, () -> {
                    synchronized (catalog) {
                        catalog.removeFrame(name);
                        change.accept(catalog);
                    }
                    return Result.ok(null);
                })));
    }

    /**
     * Register each top-level entry of the directory at {@code location} as its own table: each file a registered
     * format reads, named by its stem ({@code orders.csv} as {@code orders}), and each subdirectory, named as it is:
     * the table a table format holds there, or else the dataset of the files below it, whose listing is kept as
     * {@link #register(String, Location)} keeps a directory's. A {@code key=value} subdirectory is a partition and is
     * skipped, as are names starting with {@code .}, or with {@code _} and holding no {@code =}. Each is registered as {@link #register(String, Location)}
     * registers it, and all of them or none: every entry is read first, then the names are checked against the
     * engine's tables and views and registered as one change. The location goes through the engine's sandbox as
     * {@link #register(String, Location)}'s does.
     *
     * @param location the directory
     * @return the names registered, sorted, or an Err: DENIED for a location outside the sandbox, MISSING for one
     * that is not a directory or holds nothing to register, UNSUPPORTED for a table a table format holds, INVALID for
     * two entries of one name (compared without case) or a name already registered, the reader's Err naming an entry
     * it could not read, and TIMEOUT past the lock timeout
     */
    public Result<List<String>, ErrorDetails> attach(final Location location) {
        Objects.requireNonNull(location, "location");
        check();
        final var text = location.toString();
        return Runner.report(() -> Sources.resolve(text, options)
                .then(target -> Sources.attach(target, text, options))
                .then(changes -> serialized(() -> {
                }, () -> {
                    synchronized (catalog) {
                        for (final var name : changes.keySet()) {
                            if (catalog.table(name).isPresent() || catalog.source(name).isPresent()
                                    || catalog.view(name).isPresent() || catalog.frame(name).isPresent()) {
                                return Result.fail(Kind.INVALID, "\"" + name + "\" is already registered");
                            }
                        }
                        changes.values().forEach(change -> change.accept(catalog));
                    }
                    return Result.ok(changes.keySet().stream().sorted().toList());
                })));
    }

    /**
     * Register {@code frame} as {@code name} under the library's caps ({@link ScanOptions#defaults}), as
     * {@link #register(String, DataFrame, ScanOptions)} does.
     *
     * @param name  the name queries read the frame by
     * @param frame the frame
     * @return Ok, or an Err as {@link #register(String, DataFrame, ScanOptions)} gives
     */
    public Result<Void, ErrorDetails> register(final String name, final DataFrame frame) {
        return register(name, frame, ScanOptions.defaults());
    }

    /**
     * Register {@code frame} as a view named {@code name}, replacing a table or file registered as the name. The frame
     * is not run here. Each query that reads {@code name} plans the frame's operations with its own, through the same
     * optimizer, so a query's WHERE and columns narrow the frame's scans, and each such query reads the frame's sources
     * again. The view's columns are the frame's, named as {@link DataFrame#columns} names them, and a query's alias
     * qualifies them. The frame's sources are held under names of their own, so they neither take nor hide a name
     * registered in this engine.
     *
     * <p>{@code caps} bound the result of each {@link #execute} that reads {@code name}, as a reader's caps bound a
     * frame built on it: the tighter of these, the caps of the readers the frame is built on and the query's own
     * applies, and a result past it fails with {@link Kind#LIMIT}. They bound the result, not the rows read, so
     * {@code SELECT COUNT(*)} over a larger frame succeeds; {@link #stream} sets no result cap.
     *
     * <p>The frame is planned once here, so an invalid expression or an unknown column fails here; what only reading
     * shows (a source file removed since) fails the query. It waits for the query in flight, as a query does, since
     * it changes the catalog.
     *
     * @param name  the name queries read the frame by
     * @param frame the frame
     * @param caps  the caps on a result read from the frame: {@link ScanOptions#maxRows} and
     *              {@link ScanOptions#maxBytes}, null for none; the other options are ignored
     * @return Ok, or an Err: the frame's own when it cannot be planned, and TIMEOUT past the lock timeout
     */
    public Result<Void, ErrorDetails> register(final String name, final DataFrame frame, final ScanOptions caps) {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(frame, "frame");
        Objects.requireNonNull(caps, "caps");
        check();
        final var view = Views.frame(frame, caps);
        // Planned on a large stack, as a query is, in a catalog of the frame's own.
        final var planned = Runner.deep("sql-engine", () -> {
            final var roots = new Catalog();
            return view.plan().apply(roots).then(new QueryPlanner(roots, options)::lower);
        });
        if (!planned.ok()) {
            return planned.cast();
        }
        return Runner.report(() -> serialized(() -> {
        }, () -> {
            synchronized (catalog) {
                catalog.removeTable(name);
                catalog.removeSource(name);
                catalog.register(name, view);
            }
            return Result.ok(null);
        }));
    }

    /**
     * The names of the registered tables. Throws {@link IllegalStateException} once the engine is disposed.
     *
     * @return the names, in lower case, in registration order
     */
    public List<String> tables() {
        check();
        return catalog.names();
    }

    /**
     * The schema of the table registered as {@code name}. Throws {@link IllegalStateException} once the engine is
     * disposed.
     *
     * @param name the table's name, in any case
     * @return the schema, or an Err of kind MISSING when no table has the name
     */
    public Result<Schema, ErrorDetails> schema(final String name) {
        check();
        return Malformed.caught(() -> catalog.table(name).map(table -> Result.<Schema, ErrorDetails>ok(table
                .schema())).orElseGet(() -> Result.fail(Kind.MISSING, "Table not found: " + name)));
    }

    /**
     * Dispose of the engine: refuse new queries, wait at most {@code timeout} for those in flight to finish, then
     * remove the spill session directory. Idempotent. The engine of {@link #shared} is left open. Each open
     * {@link Session} is closed first, rolling back its transaction; then the recovery of the transaction log takes on
     * no transaction after the one it is on, and is waited for within the same {@code timeout}.
     *
     * @param timeout the longest to wait
     * @return Ok, or an Err of kind TIMEOUT naming the operations still in flight, a stream read but not closed or
     * drained among them, or IO when the spill session directory cannot be removed
     */
    public Result<Void, ErrorDetails> dispose(final Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        if (shared) {
            // The shared engine lasts as long as the process: disposing of it would fail every later
            // caller of shared().
            return Result.ok(null);
        }
        final var end = System.nanoTime() + Durations.nanos(timeout);
        final List<Session> open;
        synchronized (idle) {
            disposed = true;
            open = List.copyOf(sessions);
        }
        // Each rolls back its open transaction, outside the monitor; one whose call in flight outlasts the timeout
        // stays open, with the spill directory, for a later dispose to finish.
        for (final var session : open) {
            if (!session.close(end)) {
                return Result.fail(Kind.TIMEOUT, "SQLEngine.dispose() timed out after " + timeout + " waiting for a "
                        + "session's call in flight");
            }
        }
        // Recovery takes on no transaction after the one it is on; the wait for it counts against the timeout.
        if (recovery != null) {
            recovery.close();
        }
        if (recovering != null) {
            try {
                recovering.join(Duration.ofNanos(Math.max(0, end - System.nanoTime())));
                if (recovering.isAlive()) {
                    return Result.fail(Kind.TIMEOUT, "SQLEngine.dispose() timed out waiting for recovery");
                }
            } catch (final InterruptedException error) {
                Thread.currentThread().interrupt();
                return Result.fail(Kind.TIMEOUT, "SQLEngine.dispose() was interrupted waiting for recovery", error);
            }
        }
        synchronized (idle) {
            // Under the lock an operation is counted under, so none starts once this has seen none in flight.
            disposed = true;
            while (active > 0) {
                final var left = end - System.nanoTime();
                if (left <= 0) {
                    return Result.fail(Kind.TIMEOUT, "SQLEngine.dispose() timed out after " + timeout + " with "
                            + active + " operation(s) still active (likely an undrained stream); drain or close them "
                            + "before disposing.");
                }
                try {
                    TimeUnit.NANOSECONDS.timedWait(idle, left);
                } catch (final InterruptedException error) {
                    Thread.currentThread().interrupt();
                    return Result.fail(Kind.TIMEOUT, "SQLEngine.dispose() was interrupted with " + active
                            + " operation(s) still active", error);
                }
            }
        }
        return spill.remove();
    }

    /**
     * End the statements and streams in flight, so a {@link #dispose} after it finds nothing running. Each statement
     * or stream read running now fails with {@link Kind#CANCELLED} {@code Query was cancelled} at its next
     * deadline check, as past its deadline, and a spilling operator removes its files as it does then. A stream read but not
     * closed and not being read now is closed: it gives no more batches. The engine stays open, and a statement or
     * stream started after the call runs as usual. A wait that checks no deadline (a slow read) ends only when it
     * returns, as a timeout does.
     */
    public void cancel() {
        running.forEach(Deadline::cancel);
        final List<Batches> open;
        synchronized (streams) {
            open = List.copyOf(streams);
        }
        open.forEach(Batches::cancel);
    }

    /**
     * Dispose of the engine, waiting at most 30 seconds; a failure is logged.
     */
    @Override
    public void close() {
        final var disposal = dispose(DISPOSE);
        if (!disposal.ok()) {
            LOGGER.warn("Failed to dispose of the engine: {}", disposal.error());
        }
    }

    private void check() {
        if (disposed) {
            throw new IllegalStateException(DISPOSED);
        }
    }

    /**
     * Count an operation in flight, unless the engine is disposed: checked and counted as one step.
     */
    private boolean enter() {
        synchronized (idle) {
            if (disposed) {
                return false;
            }
            active++;
            return true;
        }
    }

    /**
     * Count one more operation in flight, for one already counted, so whether the engine is disposed is moot.
     */
    private void hold() {
        synchronized (idle) {
            active++;
        }
    }

    private void leave() {
        synchronized (idle) {
            active--;
            if (active <= 0) {
                idle.notifyAll();
            }
        }
    }

    /**
     * Run {@code body} on {@code worker}'s thread, with its {@link Worker#STACK} stack, and wait for it. When
     * {@code deadline} is given, the wait after the body has run the action it is passed (once it holds the engine
     * lock) lasts at most until the deadline. Operators check the deadline themselves, but a
     * wait that makes no operator progress, such as a slow read, does not; past the deadline the caller is answered
     * with {@link Kind#TIMEOUT} naming the deadline's {@link Deadline#phase}, and the body, which cannot be stopped, runs on: it keeps the engine lock until it
     * ends, counts as in flight for {@link #dispose}, and {@code late} disposes of a result it gives after that. An
     * interrupt of the waiting thread is passed on to the body's thread, whose lock wait then ends, and is kept on
     * the waiting thread. An {@link Error} the body throws while waited for is rethrown here.
     */
    private <T> Result<T, ErrorDetails> deep(final Worker worker, final Deadline deadline,
            final Function<Runnable, Result<T, ErrorDetails>> body, final Consumer<T> late) {
        return deep(worker, deadline, body, late, new Handoff());
    }

    private <T> Result<T, ErrorDetails> deep(final Worker worker, final Deadline deadline,
            final Function<Runnable, Result<T, ErrorDetails>> body, final Consumer<T> late, final Handoff handoff) {
        final var result = new AtomicReference<Result<T, ErrorDetails>>();
        final var failure = new AtomicReference<Throwable>();
        // Counted down once the body holds the lock, or has ended without it: the lock wait has its own bound.
        final var locked = new CountDownLatch(1);
        // Counted down once the body, and any disposal of its late result, has ended.
        final var finished = new CountDownLatch(1);
        worker.submit(() -> {
            try {
                try {
                    result.set(body.apply(locked::countDown));
                } catch (final Throwable error) {
                    failure.set(error);
                }
                locked.countDown();
                if (!handoff.finish()) {
                    abandoned(result.get(), failure.get(), late);
                }
            } finally {
                finished.countDown();
            }
        });
        var interrupted = false;
        while (deadline != null && deadline.timeout().isPresent()) {
            try {
                locked.await();
                break;
            } catch (final InterruptedException error) {
                interrupted = true;
                worker.interrupt();
            }
        }
        final var limit = deadline == null ? Optional.<Duration>empty() : deadline.remaining();
        final var end = System.nanoTime() + limit.map(Durations::nanos).orElse(0L);
        while (true) {
            try {
                if (limit.isEmpty()) {
                    finished.await();
                    break;
                }
                if (finished.await(Math.max(end - System.nanoTime(), 0), TimeUnit.NANOSECONDS)) {
                    break;
                }
                // The thread ends the operation counted here once it finishes, unless it finished first.
                hold();
                if (handoff.abandon()) {
                    if (interrupted) {
                        Thread.currentThread().interrupt();
                    }
                    return Result.fail(Kind.TIMEOUT, "Query exceeded its deadline " + deadline.phase());
                }
                leave();
                // A decision started before the deadline is waited for, within the grace period.
                if (handoff.deciding() && !finished.await(Durations.nanos(GRACE), TimeUnit.NANOSECONDS)) {
                    hold();
                    if (handoff.expire()) {
                        if (interrupted) {
                            Thread.currentThread().interrupt();
                        }
                        return Result.fail(Kind.INDETERMINATE, "The commit decision did not answer within the "
                                + "deadline and " + GRACE + " after it; recovery finishes it");
                    }
                    leave();
                }
                finished.await();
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
            case RuntimeException error -> throw error;
            default -> throw new IllegalStateException(failure.get());
        }
    }

    /**
     * End an operation whose caller {@link #deep} answered at the deadline, disposing of its late result.
     */
    private <T> void abandoned(final Result<T, ErrorDetails> result, final Throwable failure, final Consumer<T> late) {
        try {
            if (failure != null) {
                LOGGER.warn("A statement answered at its deadline failed afterwards", failure);
            } else if (late != null && result instanceof Ok<T, ErrorDetails>(var value)) {
                late.accept(value);
            }
        } finally {
            leave();
        }
    }

    /**
     * Run {@code body} as a statement started {@code at}, with the engine's spill session in force, and its memory
     * budget while spilling is on ({@code options.spills() ? options.memory() : null}).
     */
    private <T> T scoped(final Instant at, final Supplier<T> body) {
        return Started.run(at, () -> scope.run(body));
    }

    /**
     * Run {@code body} once every earlier query on this engine has finished, calling {@code locked} first. The wait
     * is bounded by the query's deadline and by the lock timeout, whichever is sooner.
     */
    private <T> Result<T, ErrorDetails> serialized(final Runnable locked,
            final Supplier<Result<T, ErrorDetails>> body) {
        Malformed.unwrap(acquire());
        try {
            locked.run();
            return body.get();
        } finally {
            lock.unlock();
        }
    }

    private Result<Void, ErrorDetails> acquire() {
        final var wait = options.lock();
        final var left = Deadline.current().flatMap(Deadline::remaining);
        try {
            if (left.isPresent() && (wait == null || left.get().compareTo(wait) < 0)) {
                if (!lock.tryLock(Durations.nanos(left.get()), TimeUnit.NANOSECONDS)) {
                    return Result.fail(Kind.TIMEOUT,
                            "Query exceeded its deadline waiting for an earlier query on this SQLEngine");
                }
                return Result.ok(null);
            }
            if (wait == null) {
                lock.lockInterruptibly();
                return Result.ok(null);
            }
            if (!lock.tryLock(Durations.nanos(wait), TimeUnit.NANOSECONDS)) {
                return Result.fail(Kind.TIMEOUT, "Timed out waiting for a prior query on this SQLEngine to finish "
                        + "after " + wait + "; a stream result may not have been drained or closed.");
            }
            return Result.ok(null);
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            return Result.fail(Kind.TIMEOUT, "Interrupted waiting for an earlier query on this SQLEngine", error);
        }
    }

    /**
     * Parse, bind, check, plan and run one statement: the body of {@code execute}.
     */
    private Result<Table, ErrorDetails> run(final String sql, final List<?> parameters, final ScanOptions caps) {
        final var statement = Malformed.unwrap(Deadline.during("while parsing", () -> parser.parse(sql)));
        return bound(catalog, statement, parameters, caps);
    }

    /**
     * Bind {@code parameters} to {@code statement}, then check, plan and run it.
     */
    private Result<Table, ErrorDetails> bound(final Catalog catalog, final Statement statement,
            final List<?> parameters, final ScanOptions caps) {
        final var values = Malformed.unwrap(Bindings.of(statement, parameters));
        return Followed.run(Followed.current().orElseGet(this::followed), () -> Pins.run(catalog.lakes(),
                () -> Bindings.run(values, () -> Bodies.run(options.bodies(),
                        () -> run(catalog, statement, caps)))));
    }

    /**
     * Check, plan and run one parsed statement, its parameters bound.
     */
    private Result<Table, ErrorDetails> run(final Catalog catalog, final Statement statement,
            final ScanOptions caps) {
        Malformed.unwrap(writable(statement));
        return switch (statement) {
            case Statement.Select select -> new Materializer(catalog, options).run(List.of(), select,
                    caps.maxRows(), caps.maxBytes());
            case Statement.Query query -> new Materializer(catalog, options).run(query.ctes(),
                    query.select(), caps.maxRows(), caps.maxBytes());
            case Statement.Insert _,Statement.Update _,Statement.Delete _,Statement.Merge _ -> held(catalog,
                    statement, () -> new DML(catalog, options).run(statement));
            case Statement.CreateView view -> create(catalog, view);
            case Statement.DropView view -> drop(catalog, view);
            case Statement.CreateTable table -> create(catalog, table);
            case Statement.DropTable table -> drop(catalog, table);
            case Statement.Explain explain -> new Materializer(catalog, options).explain(explain.query());
            case Statement.CopyTo copy -> new Copy(catalog, options).run(copy);
            case Statement.CopyFrom copy -> held(catalog, statement, () -> new Copy(catalog, options).run(copy));
            case Statement.AlterTable alter -> held(catalog, statement, () -> new Alter(catalog, options).run(alter));
            case Statement.Begin _,Statement.Commit _,Statement.Rollback _ -> sessional();
        };
    }

    /**
     * The answer to a transaction statement run outside a session.
     */
    private static <T> Result<T, ErrorDetails> sessional() {
        return Result.fail(Kind.UNSUPPORTED, "use SQLEngine.session() for transactions");
    }

    /**
     * Parse, bind and check one statement, then run it when it is DML or a CREATE or DROP VIEW, or plan it and open
     * its operators when it is a query: the setup of a stream. The plan is built with the
     * parameters bound, so its operators hold their values as literals.
     */
    private Result<Opened, ErrorDetails> open(final String sql, final List<?> parameters) {
        final var statement = Malformed.unwrap(Deadline.during("while parsing", () -> parser.parse(sql)));
        return open(catalog, statement, parameters);
    }

    /**
     * Bind {@code parameters} to {@code statement}, then run it or open its operators, as {@link #open(String, List)}.
     */
    private Result<Opened, ErrorDetails> open(final Catalog catalog, final Statement statement,
            final List<?> parameters) {
        final var values = Malformed.unwrap(Bindings.of(statement, parameters));
        return Followed.run(Followed.current().orElseGet(this::followed), () -> Pins.run(catalog.lakes(),
                () -> Bindings.run(values, () -> Bodies.run(options.bodies(),
                        () -> open(catalog, statement)))));
    }

    /**
     * Check one parsed statement, its parameters bound, and run it or open its operators, as {@link #open}.
     */
    private Result<Opened, ErrorDetails> open(final Catalog catalog, final Statement statement) {
        Malformed.unwrap(writable(statement));
        return switch (statement) {
            case Statement.Select select -> new Materializer(catalog, options).open(List.of(), select)
                    .map(cursor -> new Opened(null, cursor));
            case Statement.Query query -> new Materializer(catalog, options).open(query.ctes(),
                    query.select()).map(cursor -> new Opened(null, cursor));
            case Statement.Insert _,Statement.Update _,Statement.Delete _,Statement.Merge _ -> held(catalog,
                    statement, () -> new DML(catalog, options).run(statement)).map(table -> new Opened(table, null));
            case Statement.CreateView view -> create(catalog, view).map(table -> new Opened(table, null));
            case Statement.DropView view -> drop(catalog, view).map(table -> new Opened(table, null));
            case Statement.CreateTable table -> create(catalog, table).map(created -> new Opened(created, null));
            case Statement.DropTable table -> drop(catalog, table).map(dropped -> new Opened(dropped, null));
            case Statement.Explain explain -> new Materializer(catalog, options).explain(explain.query())
                    .map(table -> new Opened(table, null));
            case Statement.CopyTo copy -> new Copy(catalog, options).run(copy).map(table -> new Opened(table, null));
            case Statement.CopyFrom copy -> held(catalog, statement, () -> new Copy(catalog, options).run(copy))
                    .map(table -> new Opened(table, null));
            case Statement.AlterTable alter -> held(catalog, statement, () -> new Alter(catalog, options).run(alter))
                    .map(table -> new Opened(table, null));
            case Statement.Begin _,Statement.Commit _,Statement.Rollback _ -> sessional();
        };
    }

    /**
     * {@link Kind#DENIED} when the engine is read-only and {@code statement} writes.
     */
    private Result<Void, ErrorDetails> writable(final Statement statement) {
        if (!options.readOnly()) {
            return Result.ok(null);
        }
        return switch (statement) {
            case Statement.Insert _,Statement.Update _,Statement.Delete _,Statement.Merge _,Statement.CreateView _,Statement.DropView _,Statement.CreateTable _,Statement.DropTable _,Statement.CopyTo _,Statement.CopyFrom _,Statement.AlterTable _ -> Result
                    .fail(Kind.DENIED,
                            "Access denied: " + LogicalPlanBuilder.name(statement) + " on a read-only engine");
            default -> Result.ok(null);
        };
    }

    /**
     * Run a CREATE or DROP VIEW against the engine's views, giving a one-row status. A view
     * is checked by planning its body when created ({@link Materializer#check}), stored unplanned, and planned again
     * each time a query references it.
     */
    private Result<Table, ErrorDetails> create(final Catalog catalog, final Statement.CreateView statement) {
        final var exists = catalog.view(statement.name()).isPresent();
        if (exists && statement.ifNotExists()) {
            return status("view exists: " + statement.name());
        }
        // A registered table's name, in any case, is not a view's, with OR REPLACE too.
        if (catalog.table(statement.name()).isPresent()) {
            return Result.fail(Kind.INVALID, "Table with name " + statement.name() + " already exists; a view "
                    + "cannot take its name");
        }
        if (exists && !statement.orReplace()) {
            return Result.fail(Kind.INVALID, "View already exists: " + statement.name());
        }
        // The body is planned now, over the catalog as it stands: a new view over itself names
        // an unknown table, and a replacement that makes two views read each other is stored and fails when read.
        Malformed.unwrap(new Materializer(catalog, options).check(statement));
        catalog.register(statement.name(), statement);
        return status("CREATE VIEW " + statement.name());
    }

    /**
     * As {@link #create}, for DROP VIEW.
     */
    private Result<Table, ErrorDetails> drop(final Catalog catalog, final Statement.DropView statement) {
        if (catalog.view(statement.name()).isEmpty()) {
            if (statement.ifExists()) {
                return status("view absent: " + statement.name());
            }
            return Result.fail(Kind.MISSING, "View not found: " + statement.name());
        }
        catalog.removeView(statement.name());
        return status("DROP VIEW " + statement.name());
    }

    /**
     * {@code CREATE TABLE}: the query's result, held within {@code maxMaterializedRows} and
     * {@code maxMaterializedBytes} through the {@link Materializer}, or an empty table of the columns, registered as
     * the statement's name as {@link #register(String, Table)} registers a table. A view's
     * name is not taken, as in DuckDB; a registered table, file or DataFrame's only with OR REPLACE.
     */
    private Result<Table, ErrorDetails> create(final Catalog catalog, final Statement.CreateTable statement) {
        if (!statement.registered()) {
            return created(catalog, statement);
        }
        final var name = statement.name();
        if (catalog.view(name).isPresent()) {
            return Result.fail(Kind.INVALID, name + " is a view, not a table");
        }
        if (catalog.table(name).isPresent() || catalog.source(name).isPresent() || catalog.frame(name).isPresent()) {
            if (statement.ifNotExists()) {
                return status("table exists: " + name);
            }
            if (!statement.orReplace()) {
                return Result.fail(Kind.INVALID, "Table already exists: " + name);
            }
        }
        final Result<Table, ErrorDetails> made;
        if (statement.query() != null) {
            made = new Materializer(catalog, options).held(statement.query())
                    .then(result -> Table.of(name, result.columns(), result.schema()));
        } else {
            made = empty(name, statement.columns());
        }
        if (!(made instanceof Ok<Table, ErrorDetails>(var table))) {
            return made.cast();
        }
        // The statement holds the engine lock, so the table goes in directly: taking the lock again would fail on an
        // interrupted worker after the query ran.
        put(catalog, name, table);
        return status("CREATE TABLE " + name);
    }

    /**
     * {@code CREATE TABLE [IF NOT EXISTS] 'path' AS query}: a Delta table of the query's rows at a path that is missing
     * or an empty directory ({@link Sources#create}). A table a table format holds there is an error, or with IF NOT
     * EXISTS a status that changes nothing. OR REPLACE and a column list on a path are UNSUPPORTED.
     */
    private Result<Table, ErrorDetails> created(final Catalog catalog, final Statement.CreateTable statement) {
        final var path = statement.name();
        if (catalog.transactional()) {
            return Result.fail(Kind.UNSUPPORTED, "CREATE TABLE of the lake table " + path + " in a transaction is not "
                    + "supported: create it before BEGIN");
        }
        if (statement.orReplace()) {
            return Result.fail(Kind.UNSUPPORTED, "CREATE OR REPLACE TABLE is not supported on a path: " + path);
        }
        if (statement.query() == null) {
            return Result.fail(Kind.UNSUPPORTED, "CREATE TABLE on a path needs AS query: " + path);
        }
        final var target = Malformed.unwrap(Sources.resolve(path, options));
        if (Malformed.unwrap(options.formats().table(target.storage(), target.location()))) {
            return statement.ifNotExists() ? status("table exists: " + path)
                    : Result.fail(Kind.INVALID, "A table already exists at " + path);
        }
        final var rows = Malformed.unwrap(new Materializer(catalog, options).held(statement.query()));
        return Sources.create(target, rows, options).then(_ -> status("CREATE TABLE " + path));
    }

    /**
     * {@code DROP TABLE}: the name, a registered table, file or DataFrame, is no longer registered.
     */
    private Result<Table, ErrorDetails> drop(final Catalog catalog, final Statement.DropTable statement) {
        final var name = statement.name();
        if (catalog.view(name).isPresent()) {
            return Result.fail(Kind.INVALID, name + " is a view: use DROP VIEW");
        }
        if (catalog.transactional() && catalog.source(name).isPresent()) {
            return Result.fail(Kind.UNSUPPORTED, "DROP TABLE " + name + " in a transaction: " + name + " is attached "
                    + "from a table, and the engine's attachments change outside a transaction only");
        }
        synchronized (catalog) {
            if (catalog.table(name).isPresent() || catalog.source(name).isPresent()) {
                catalog.removeTable(name);
                catalog.removeSource(name);
            } else if (catalog.frame(name).isPresent()) {
                catalog.removeFrame(name);
            } else if (statement.ifExists()) {
                return status("table absent: " + name);
            } else {
                return Result.fail(Kind.MISSING, "Table not found: " + name);
            }
        }
        return status("DROP TABLE " + name);
    }

    /**
     * Holds the engine of {@link #shared}, opened when the class is first used.
     */
    private static final class Shared {

        private static final Result<SQLEngine, ErrorDetails> ENGINE = Malformed.caught(() -> open(
                EngineOptions.builder().lock(Duration.ofSeconds(30)).build(), true));
    }

    /**
     * A stream's setup: the one table of a statement that runs directly, or the open operators of a query.
     */
    private record Opened(Table table, Cursor cursor) {

        /**
         * Close the operators, for a setup that finished after its stream was answered at the deadline.
         */
        void close() {
            if (cursor != null) {
                cursor.close();
            }
        }
    }

    /**
     * The batches of one {@link #stream}. Not safe for use from several threads at once, as no {@link Stream} is; only
     * {@link #cancel} comes from another thread.
     */
    private final class Batches extends Spliterators.AbstractSpliterator<Result<Table, ErrorDetails>> {

        // Parses and binds the statement, then runs it or opens its operators, under the engine lock.
        private final Supplier<Result<Opened, ErrorDetails>> setup;
        private final Deadline deadline;
        // Told the planned schema of a query, or null.
        private final Consumer<Schema> planned;
        // The pins of the transaction the stream reads in, or null: a scan opens at its first batch.
        private final Pins pins;
        // The writes in the transaction log its reads follow, listed once for the stream; null without a log.
        private final Followed followed = followed();
        // Held while a read or the close runs, so a cancel closes the stream only between reads.
        private final ReentrantLock guard = new ReentrantLock();
        // Set while a pull's read runs on the worker; a pull answered at the deadline leaves it set.
        private final AtomicBoolean reading = new AtomicBoolean();
        private Opened opened;
        // The stream's one thread, from the first read: its setup, each batch and its close run there in turn.
        private Worker worker;
        // What a collection of this stream, dropped unclosed, closes: its operators and its count in flight.
        private Cleanup cleanup;
        private Cleaner.Cleanable cleanable;
        private boolean started;
        private boolean done;
        // A pull was answered at the deadline while its read ran on: the worker is busy until the read returns.
        private boolean stalled;

        Batches(final Supplier<Result<Opened, ErrorDetails>> setup, final Deadline deadline,
                final Consumer<Schema> planned, final Pins pins) {
            super(Long.MAX_VALUE, Spliterator.ORDERED | Spliterator.NONNULL);
            this.setup = setup;
            this.deadline = deadline;
            this.planned = planned;
            this.pins = pins;
        }

        @Override
        public boolean tryAdvance(final Consumer<? super Result<Table, ErrorDetails>> action) {
            final Result<Table, ErrorDetails> next;
            guard.lock();
            try {
                if (done) {
                    return false;
                }
                final var pulled = pull();
                if (pulled.isEmpty()) {
                    close();
                    return false;
                }
                next = pulled.get();
                // A cancel during the read could not close the stream then: it closes now, the read done.
                if (!(next instanceof Ok<Table, ErrorDetails>) || opened == null || opened.cursor() == null
                        || deadline.cancelled()) {
                    // An Err, the one table of DML or a CREATE or DROP VIEW, or a cancel ends the stream.
                    close();
                }
            } finally {
                guard.unlock();
            }
            // Outside the guard, so a cancel can close the stream while its reader is busy with the batch.
            action.accept(next);
            return true;
        }

        /**
         * End the stream for {@link SQLEngine#cancel}: it closes now when no read is under way, else when that read
         * ends, and a later read fails.
         */
        void cancel() {
            deadline.cancel();
            if (guard.tryLock()) {
                try {
                    close();
                } finally {
                    guard.unlock();
                }
            }
        }

        /**
         * The next element, or empty once the operators are exhausted.
         */
        private Optional<Result<Table, ErrorDetails>> pull() {
            if (!started) {
                started = true;
                if (!enter()) {
                    done = true;
                    return Optional.of(Result.fail(Kind.INVALID,
                            "SQLEngine was disposed before the stream was read"));
                }
                streams.add(this);
                worker = new Worker("sql-engine-stream");
                // A stream dropped without being closed or drained ends its operation, once collected: the engine,
                // not this stream, is what the action refers to, so the stream can be collected.
                final var engine = SQLEngine.this;
                cleanup = new Cleanup(worker);
                cleanup.hold(engine::leave);
                cleanable = CLEANER.register(this, cleanup);
                // Planned under the engine lock, released before the first batch. The plan binds its sources when
                // built and no operator reads the catalog afterwards, so a stream read slowly, or never, cannot hold
                // up later queries.
                final var made = deep(worker, deadline, locked -> Runner.report(() -> deadline.run(() -> serialized(
                        locked, () -> Followed.run(followed, () -> scoped(options.clock().instant(), setup))))),
                        Opened::close);
                if (!(made instanceof Ok<Opened, ErrorDetails>(var value))) {
                    return Optional.of(made.cast());
                }
                opened = value;
                cleanup.hold(() -> {
                    try {
                        value.close();
                    } finally {
                        engine.leave();
                    }
                });
                if (value.cursor() == null) {
                    return Optional.of(Result.ok(value.table()));
                }
                if (planned != null) {
                    // Numbered as each batch is below, so the names are the batches'.
                    final var numbered = Kernels.number(Table.empty("result", value.cursor().operator().schema()));
                    if (!numbered.ok()) {
                        return Optional.of(numbered);
                    }
                    planned.accept(numbered.value().schema());
                }
            }
            final var cursor = opened.cursor();
            // The deadline is bound, which each operator checks, and the cursor reads under the engine's session and
            // budget it was opened under; the planner made the current-time functions literals.
            // Under the hard deadline too, so a read that stalls is answered at it, as execute's is. The engine lock is
            // not taken, so the wait for it ends at once.
            reading.set(true);
            final var pulled = deep(worker, deadline, locked -> {
                try {
                    locked.run();
                    return Runner.report(() -> deadline.run(() -> Deadline.during("reading a batch",
                            () -> Followed.run(followed, () -> Pins.run(pins, cursor::next)))));
                } finally {
                    reading.set(false);
                }
            }, null);
            if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
                // Still reading: abandoned at the deadline, so the close leaves the operators to the worker.
                stalled = reading.get();
                return Optional.of(pulled.cast());
            }
            return next.map(batch -> Table.of("result", batch.columns(), batch.schema()).then(Kernels::number));
        }

        /**
         * Close the operators and end the operation, once: on the last batch, an Err, or {@link Stream#close}.
         */
        void close() {
            guard.lock();
            try {
                if (done) {
                    return;
                }
                done = true;
                if (!started) {
                    return;
                }
                if (stalled) {
                    // The worker is still in the abandoned read: the held close (the operators, then the operation's
                    // count) runs on it once the read returns, and the worker ends then, as a collection would do.
                    streams.remove(this);
                    cleanable.clean();
                    return;
                }
                try {
                    if (opened != null) {
                        // On a large stack too: closing walks the operator tree as reading it does.
                        deep(worker, null, _ -> {
                            opened.close();
                            return Result.ok(null);
                        }, null);
                    }
                } finally {
                    // The thread ends once a setup still running past the deadline has ended too; this close has
                    // done what a collection would.
                    cleanup.release();
                    cleanable.clean();
                    streams.remove(this);
                    leave();
                }
            } finally {
                guard.unlock();
            }
        }
    }
}

package com.libdbm.bigdata.dataframe.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.Cleanup;
import com.libdbm.bigdata.sql.internal.Cursor;
import com.libdbm.bigdata.sql.internal.Execution;
import com.libdbm.bigdata.sql.internal.Kernels;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;
import com.libdbm.bigdata.sql.internal.Runner;
import com.libdbm.bigdata.sql.internal.Worker;

import java.lang.ref.Cleaner;
import java.util.Objects;
import java.util.Optional;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Stream;

/**
 * The batches of one frame's stream, for a frame with operations. Nothing runs until the first element is read. The
 * stream has one {@link Worker}, with the engine's large stack, which builds the plan, reads each batch and closes the
 * operators in turn, all under the execution's spill session and memory budget ({@link Runner#scope}), the batches
 * through the {@link Cursor} a SQL stream reads. Each batch is an Ok table, numbered as a result is; an empty result is
 * one empty table of the plan's schema; a failure is one Err, which ends the stream. The operators are closed and the
 * session removed on the last batch, an Err, or {@link Stream#close}; a stream dropped without either closes its
 * operators, removes its session and ends its thread once it is garbage collected ({@link Cleanup}). Not safe for use
 * from several threads at once, as no {@link Stream} is.
 */
public final class Batches extends Spliterators.AbstractSpliterator<Result<Table, ErrorDetails>> {

    // Closes the operators, removes the session and ends the worker of a stream collected without being closed or
    // drained.
    private static final Cleaner CLEANER = Cleaner.create();

    private final String name;
    private final EngineOptions options;
    private final Supplier<Result<PhysicalPlan, ErrorDetails>> planner;
    // The deadline, counted from the call that made the stream, and the start instant, of every step.
    private final Execution execution;
    private Worker worker;
    private Runner.Scope scope;
    private Cleanup cleanup;
    private Cleaner.Cleanable cleanable;
    private PhysicalPlan plan;
    private Cursor cursor;
    private boolean started;
    private boolean any;
    private boolean done;
    // Whether a step outlasted the deadline and still runs on the worker, which then closes what is open.
    private boolean abandoned;

    /**
     * The batches of the plan {@code planner} builds.
     *
     * @param name    the name of each batch's table
     * @param options the settings of the operators, whose spill session and memory budget the stream runs under
     * @param planner builds the plan, on the stream's thread
     */
    public Batches(final String name, final EngineOptions options,
            final Supplier<Result<PhysicalPlan, ErrorDetails>> planner) {
        super(Long.MAX_VALUE, Spliterator.ORDERED | Spliterator.NONNULL);
        this.name = Objects.requireNonNull(name, "name");
        this.options = Objects.requireNonNull(options, "options");
        this.planner = Objects.requireNonNull(planner, "planner");
        this.execution = Execution.of(options);
    }

    /**
     * Run {@code body} on the worker under the execution, waiting at most until its deadline.
     */
    private <T> Result<T, ErrorDetails> step(final Supplier<Result<T, ErrorDetails>> body) {
        final var finished = new AtomicBoolean();
        final var result = Runner.deep(worker, execution.deadline(), () -> {
            try {
                return execution.run(body);
            } finally {
                finished.set(true);
            }
        });
        if (!finished.get()) {
            abandoned = true;
        }
        return result;
    }

    @Override
    public boolean tryAdvance(final Consumer<? super Result<Table, ErrorDetails>> action) {
        if (done) {
            return false;
        }
        final var next = pull();
        if (next.isEmpty()) {
            close();
            return false;
        }
        if (!next.get().ok()) {
            // An Err ends the stream.
            close();
        }
        action.accept(next.get());
        return true;
    }

    /**
     * The next element, or empty once the operators are exhausted.
     */
    private Optional<Result<Table, ErrorDetails>> pull() {
        if (!started) {
            started = true;
            worker = new Worker("dataframe-stream");
            final var session = Runner.scope(options);
            scope = session;
            // The action refers to the worker and the session, never this stream, so the stream can be collected.
            cleanup = new Cleanup(worker);
            cleanup.hold(session::close);
            cleanable = CLEANER.register(this, cleanup);
            final var planned = step(() -> scope.run(() -> execution.plan(planner)));
            if (!(planned instanceof Ok<PhysicalPlan, ErrorDetails>(var value))) {
                return Optional.of(planned.cast());
            }
            plan = value;
            final var opened = step(() -> scope.run(() -> Result.ok(Cursor.open(value))));
            if (!(opened instanceof Ok<Cursor, ErrorDetails>(var open))) {
                return Optional.of(opened.cast());
            }
            cursor = open;
            // The cursor closes before the session goes, as close() closes them.
            cleanup.hold(() -> {
                try {
                    open.close();
                } finally {
                    session.close();
                }
            });
        }
        final var pulled = step(cursor::next);
        if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
            return Optional.of(pulled.cast());
        }
        if (next.isEmpty()) {
            if (any) {
                return Optional.empty();
            }
            // An empty result is still one table, so a consumer has the schema.
            close();
            return Optional.of(Kernels.number(Table.empty(name, plan.schema())));
        }
        any = true;
        final var batch = next.get();
        return Optional.of(Table.of(name, batch.columns(), batch.schema()).then(Kernels::number));
    }

    /**
     * Close the operators and remove the session, once: on the last batch, an Err, or {@link Stream#close}.
     */
    public void close() {
        if (done) {
            return;
        }
        done = true;
        if (!started) {
            return;
        }
        if (abandoned) {
            // The step past the deadline still runs: what is open is closed on the worker after it, then the worker
            // ends.
            cleanable.clean();
            return;
        }
        try {
            if (cursor != null) {
                // On the large stack too: closing walks the operator tree as reading it does.
                Runner.deep(worker, () -> {
                    cursor.close();
                    return Result.ok(null);
                });
            }
        } finally {
            // The session goes here, so it is gone when close returns; the clean then only ends the thread.
            cleanup.release();
            scope.close();
            cleanable.clean();
        }
    }
}

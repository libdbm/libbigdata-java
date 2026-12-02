package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.*;
import com.libdbm.bigdata.core.internal.Key;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.internal.*;
import com.libdbm.bigdata.sql.internal.Runner.Scope;
import com.libdbm.bigdata.sql.internal.spill.Codec;
import com.libdbm.bigdata.sql.internal.spill.Rows;
import com.libdbm.bigdata.sql.internal.spill.Session;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.function.Supplier;

/**
 * A recursive CTE (WITH RECURSIVE, {@code LogicalPlan.Recursive}): the rows of {@code anchor}, then the rows
 * {@code step} gives over the rows the iteration before gave, which it reads through {@code working}, until an
 * iteration gives none. With {@code distinct} (UNION) a row already given is dropped. Each iteration's rows are held
 * for the next under the memory budget and spill past it; the iterations are bounded by {@code maxRecursion} and the
 * rows by {@code maxOutputRows}. The rows are given as they are found, so a LIMIT above stops a step that never ends.
 *
 * @param anchor   the rows of the first iteration
 * @param step     the rows of each iteration after, reading {@code working}
 * @param working  the rows the step reads
 * @param distinct whether UNION, not UNION ALL
 * @param schema   the output schema, the anchor's types
 * @param options  the engine's settings, for the caps and the spill threshold
 */
public record PhysicalRecursive(PhysicalPlan anchor, PhysicalPlan step, Working working, boolean distinct,
                                Schema schema, EngineOptions options) implements PhysicalPlan {

    private static final Logger LOGGER = LoggerFactory.getLogger(PhysicalRecursive.class);

    /**
     * Checks the components.
     *
     * @param anchor   the first rows
     * @param step     the rows after
     * @param working  the working table
     * @param distinct whether UNION
     * @param schema   the output schema
     * @param options  the engine's settings
     */
    public PhysicalRecursive {
        Objects.requireNonNull(anchor, "anchor");
        Objects.requireNonNull(step, "step");
        Objects.requireNonNull(working, "working");
        Objects.requireNonNull(schema, "schema");
        Objects.requireNonNull(options, "options");
    }

    @Override
    public OptionalLong estimate() {
        return OptionalLong.empty();
    }

    @Override
    public Operator execute() {
        return new Recurser(this);
    }

    /**
     * The rows a recursive CTE's working table holds while its step runs, the rows the iteration before gave.
     */
    public static final class Working {

        private Rows rows;
    }

    /**
     * The working table of a recursive CTE's step ({@code LogicalPlan.Working}): the rows its {@code working} holds,
     * read as often as the step reads it.
     *
     * @param working the rows
     * @param schema  the schema of the batches
     */
    public record Scan(Working working, Schema schema) implements PhysicalPlan {

        /**
         * Checks the components.
         *
         * @param working the rows
         * @param schema  the schema
         */
        public Scan {
            Objects.requireNonNull(working, "working");
            Objects.requireNonNull(schema, "schema");
        }

        @Override
        public OptionalLong estimate() {
            return OptionalLong.empty();
        }

        @Override
        public Operator execute() {
            return new Reader(this);
        }
    }

    /**
     * The working table's iterator.
     */
    private static final class Reader implements Operator {

        private final Scan plan;
        private Codec.Reader rows;

        Reader(final Scan plan) {
            this.plan = plan;
        }

        @Override
        public Schema schema() {
            return plan.schema();
        }

        @Override
        public Result<Optional<Batch>, ErrorDetails> next() {
            if (rows == null) {
                final var held = plan.working().rows;
                if (held == null) {
                    throw new IllegalStateException("A working table read outside its step");
                }
                final var opened = held.read();
                if (!(opened instanceof Ok<Codec.Reader, ErrorDetails>(var reader))) {
                    return opened.cast();
                }
                rows = reader;
            }
            // A spilled batch comes back under the run's schema: restated, it keeps the working table's.
            return rows.next().map(next -> next.map(batch -> new Batch(batch.columns(), plan.schema(),
                    batch.rows())));
        }

        @Override
        public void close() {
            final var open = rows;
            rows = null;
            if (open != null) {
                open.close();
            }
        }
    }

    /**
     * The recursive CTE's iterator.
     */
    private static final class Recurser implements Operator {

        private final PhysicalRecursive plan;
        // The spill session and the memory budget in force when the CTE was built, as a stream reads its batches
        // outside them: the anchor, each step and each iteration's rows are opened under them.
        private final Scope scope = Scope.current();
        private final Session session = scope.session();
        private final MemoryManager.Reservation reservation = MemoryManager.reservation();
        // Every row given so far, under UNION.
        private final Set<Key> seen = new HashSet<>();
        // The rows of the iteration before, and of the one running.
        private Rows delta;
        private Rows fresh;
        // The input running: the anchor, then each iteration's step.
        private Operator input;
        private boolean started;
        private boolean done;
        private long total;
        private long count;

        Recurser(final PhysicalRecursive plan) {
            this.plan = plan;
        }

        @Override
        public Schema schema() {
            return plan.schema();
        }

        @Override
        public Result<Optional<Batch>, ErrorDetails> next() {
            while (!done) {
                final var checked = Deadline.check();
                if (!checked.ok()) {
                    return checked.cast();
                }
                if (!started) {
                    started = true;
                    fresh = rows();
                    input = scope.run(plan.anchor()::execute);
                }
                if (input == null) {
                    final var begun = iterate();
                    if (!begun.ok()) {
                        return begun.cast();
                    }
                    continue;
                }
                final var pulled = input.next();
                if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
                    return pulled;
                }
                if (next.isEmpty()) {
                    final var ended = end();
                    if (!ended.ok()) {
                        return ended.cast();
                    }
                    continue;
                }
                final var kept = kept(next.get());
                if (!(kept instanceof Ok<Batch, ErrorDetails>(var batch))) {
                    return kept.cast();
                }
                if (batch.rows() == 0) {
                    continue;
                }
                total += batch.rows();
                final var max = plan.options().rows();
                if (max != null && total > max) {
                    return Result.fail(Kind.LIMIT, "A recursive CTE produced more than maxOutputRows=" + max
                            + " rows");
                }
                final var added = fresh.add(batch);
                if (!added.ok()) {
                    return added.cast();
                }
                return Result.ok(Optional.of(batch));
            }
            return Result.ok(Optional.empty());
        }

        /**
         * The input ran out: its rows are the next iteration's working table.
         */
        private Result<Void, ErrorDetails> end() {
            input.close();
            input = null;
            plan.working().rows = null;
            final var before = delta;
            delta = fresh;
            fresh = null;
            return before == null ? Result.ok(null) : before.release();
        }

        /**
         * Start the next iteration over the rows the last gave, or finish when it gave none.
         */
        private Result<Void, ErrorDetails> iterate() {
            if (delta.empty()) {
                done = true;
                final var held = delta;
                delta = null;
                return held.release();
            }
            final var max = plan.options().recursion();
            if (max != null && ++count > max) {
                return Result.fail(Kind.LIMIT, "A recursive CTE ran more than maxRecursion=" + max + " iterations");
            }
            fresh = rows();
            plan.working().rows = delta;
            input = scope.run(plan.step()::execute);
            return Result.ok(null);
        }

        /**
         * An iteration's rows, reserving from the budget the CTE was built under.
         */
        private Rows rows() {
            // The memory manager is in force only while spilling is on.
            final var options = plan.options();
            return scope.run(() -> Rows.of(plan.schema(), session, options.spills() ? options.partition()
                    : Long.MAX_VALUE));
        }

        /**
         * {@code batch} under the CTE's schema, without the rows already given when the CTE is a UNION.
         */
        private Result<Batch, ErrorDetails> kept(final Batch batch) {
            final var restated = new Batch(batch.columns(), plan.schema(), batch.rows());
            if (!plan.distinct()) {
                return Result.ok(restated);
            }
            final var indices = new int[batch.rows()];
            var size = 0;
            for (var row = 0; row < batch.rows(); row++) {
                final var key = Key.of(batch.columns(), row);
                if (seen.add(key)) {
                    indices[size++] = row;
                    if (!reservation.reserve(key.bytes())) {
                        return Result.fail(Kind.LIMIT, "A recursive UNION exceeded the shared memory budget holding "
                                + "the rows it has given");
                    }
                }
            }
            return Result.ok(size == batch.rows() ? restated : restated.gather(Arrays.copyOf(indices, size)));
        }

        @Override
        public void close() {
            done = true;
            final var steps = new ArrayList<Supplier<Result<Void, ErrorDetails>>>();
            final var open = input;
            input = null;
            if (open != null) {
                steps.add(() -> {
                    open.close();
                    return Result.ok(null);
                });
            }
            steps.add(() -> {
                plan.working().rows = null;
                return Result.ok(null);
            });
            final var before = delta;
            final var running = fresh;
            delta = null;
            fresh = null;
            if (before != null) {
                steps.add(before::release);
            }
            if (running != null) {
                steps.add(running::release);
            }
            steps.add(() -> {
                seen.clear();
                reservation.release();
                return Result.ok(null);
            });
            final var released = Operator.release(steps);
            if (!released.ok()) {
                LOGGER.warn("Failed to remove a recursive CTE's spill files: {}", released.error().message());
            }
        }
    }
}

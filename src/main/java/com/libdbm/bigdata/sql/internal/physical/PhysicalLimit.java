package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.Deadline;
import com.libdbm.bigdata.sql.internal.MemoryManager;
import com.libdbm.bigdata.sql.internal.Operator;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * LIMIT and OFFSET. The first {@code offset} rows are skipped, then at most {@code limit} are yielded, and the input is
 * read no further once they have been.
 *
 * <p>{@code LIMIT p%}: the input is read whole first, to count it, then the first p percent of its rows (rounded down)
 * after the offset are yielded, as in DuckDB. The input is held under the options' materialized row cap, their byte cap
 * (else the library's) and the shared memory budget, which it cannot spill to relieve, so a refused reservation is
 * LIMIT; with spilling off, under the options' own budget, as {@link PhysicalSample} holds its input.
 *
 * @param input   the rows
 * @param limit   the most rows to yield, or null for no limit
 * @param offset  the rows to skip first, or null for none
 * @param percent the percentage of the rows to yield in place of {@code limit}, or null for none
 * @param options the engine's settings, for the caps and the memory budget of a percentage
 */
public record PhysicalLimit(PhysicalPlan input, Long limit, Long offset, Double percent, EngineOptions options)
        implements
            PhysicalPlan {

    /**
     * Checks the components. Throws {@link IllegalArgumentException} for a negative limit or offset, or a percentage
     * outside {@code [0, 100]}; the planner reports those as INVALID first.
     *
     * @param input   the rows
     * @param limit   the limit, or null
     * @param offset  the offset, or null
     * @param percent the percentage, or null
     * @param options the engine's settings
     */
    public PhysicalLimit {
        Objects.requireNonNull(input, "input");
        Objects.requireNonNull(options, "options");
        if (limit != null && limit < 0 || offset != null && offset < 0) {
            throw new IllegalArgumentException("A negative LIMIT or OFFSET");
        }
        if (percent != null && !(percent >= 0 && percent <= 100)) {
            throw new IllegalArgumentException("A LIMIT percentage outside [0, 100]");
        }
    }

    @Override
    public Schema schema() {
        return input.schema();
    }

    @Override
    public OptionalLong estimate() {
        final var rows = input.estimate();
        if (rows.isEmpty()) {
            return limit == null ? OptionalLong.empty() : OptionalLong.of(limit);
        }
        final var after = Math.max(0, rows.getAsLong() - (offset == null ? 0 : offset));
        return OptionalLong.of(limit == null ? after : Math.min(limit, after));
    }

    @Override
    public Operator execute() {
        return percent != null ? new Percent(this, input.execute())
                : new Limiter(input.execute(), limit, offset == null ? 0 : offset);
    }

    /**
     * A percent limit's iterator: buffers the input, counts it, then yields its share through a limiter.
     */
    private static final class Percent implements Operator {

        private final PhysicalLimit plan;
        private final Operator input;
        // Bytes held from the shared memory budget, or with spilling off from the options' own, returned by close.
        private final MemoryManager.Reservation reservation;
        private Limiter limited;

        Percent(final PhysicalLimit plan, final Operator input) {
            this.plan = plan;
            this.input = input;
            this.reservation = MemoryManager.reservation(plan.options());
        }

        @Override
        public Schema schema() {
            return plan.schema();
        }

        @Override
        public Result<Optional<Batch>, ErrorDetails> next() {
            final var checked = Deadline.check();
            if (!(checked instanceof Ok<Void, ErrorDetails>)) {
                return checked.cast();
            }
            if (limited == null) {
                Malformed.unwrap(read());
            }
            return limited.next();
        }

        /**
         * Buffer the input under the caps, then limit it to its share.
         */
        private Result<Void, ErrorDetails> read() {
            final var options = plan.options();
            final var bytes = options.maxMaterializedBytes() == null ? Limits.BYTES : options.maxMaterializedBytes();
            final var batches = new ArrayList<Batch>();
            var rows = 0L;
            var held = 0L;
            while (true) {
                final var next = Malformed.unwrap(input.next());
                if (next.isEmpty()) {
                    break;
                }
                final var batch = next.get();
                rows += batch.rows();
                held += batch.memory();
                Malformed.unwrap(Limits.enforce(rows, held, options.maxMaterializedRows(), bytes,
                        "LIMIT percent input"));
                if (!reservation.reserve(batch.memory())) {
                    return Result.fail(Kind.LIMIT, "LIMIT percent input exceeds the memory budget");
                }
                batches.add(batch);
                Malformed.unwrap(Deadline.check());
            }
            limited = new Limiter(new Replay(plan.schema(), batches.iterator()),
                    (long) Math.floor(rows * plan.percent() / 100),
                    plan.offset() == null ? 0 : plan.offset());
            return Result.ok(null);
        }

        @Override
        public void close() {
            reservation.release();
            limited = null;
            input.close();
        }
    }

    /**
     * Batches already read, given again.
     *
     * @param schema  the batches' schema
     * @param batches the batches left
     */
    private record Replay(Schema schema, Iterator<Batch> batches) implements Operator {

        @Override
        public Result<Optional<Batch>, ErrorDetails> next() {
            return Result.ok(batches.hasNext() ? Optional.of(batches.next()) : Optional.empty());
        }

        @Override
        public void close() {
        }
    }

    /**
     * The limit's iterator: slices the batches that straddle the offset or the limit.
     */
    private static final class Limiter implements Operator {

        private final Operator input;
        private final Long limit;
        private final long offset;
        private long returned;
        private long skipped;

        Limiter(final Operator input, final Long limit, final long offset) {
            this.input = input;
            this.limit = limit;
            this.offset = offset;
        }

        @Override
        public Schema schema() {
            return input.schema();
        }

        @Override
        public Result<Optional<Batch>, ErrorDetails> next() {
            final var checked = Deadline.check();
            if (!(checked instanceof Ok<Void, ErrorDetails>)) {
                return checked.cast();
            }
            if (limit != null && returned >= limit) {
                return Result.ok(Optional.empty());
            }
            while (true) {
                final var pulled = input.next();
                if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next)) || next.isEmpty()) {
                    return pulled;
                }
                var batch = next.get();
                if (skipped < offset) {
                    final var skip = (int) Math.min(batch.rows(), offset - skipped);
                    skipped += skip;
                    if (skip >= batch.rows()) {
                        continue; // the whole batch is skipped
                    }
                    batch = batch.slice(skip, batch.rows());
                }
                if (limit == null) {
                    return Result.ok(Optional.of(batch));
                }
                final var remaining = limit - returned;
                if (batch.rows() <= remaining) {
                    returned += batch.rows();
                    return Result.ok(Optional.of(batch));
                }
                returned += remaining;
                return Result.ok(Optional.of(batch.slice(0, (int) remaining)));
            }
        }

        @Override
        public void close() {
            input.close();
        }
    }
}

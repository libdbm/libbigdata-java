package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.Deadline;
import com.libdbm.bigdata.sql.internal.Kernels;
import com.libdbm.bigdata.sql.internal.MemoryManager;
import com.libdbm.bigdata.sql.internal.Operator;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * The first {@code count} rows of the input in key order. They are the rows a full sort cut to {@code count} gives,
 * ties included, but it holds about {@code count} rows rather than the whole input. The planner puts it in place of a
 * sort under a small LIMIT.
 *
 * @param input the rows
 * @param keys  the sort keys, in order
 * @param count the rows to keep, at least 1
 */
public record PhysicalTopN(PhysicalPlan input, List<PhysicalSort.Key> keys, int count) implements PhysicalPlan {

    /**
     * Checks the components. Throws {@link IllegalArgumentException} for a count below 1.
     *
     * @param input the rows
     * @param keys  the sort keys
     * @param count the rows to keep
     */
    public PhysicalTopN {
        Objects.requireNonNull(input, "input");
        keys = List.copyOf(keys);
        if (count < 1) {
            throw new IllegalArgumentException("A top-n keeps at least one row, not " + count);
        }
    }

    @Override
    public Schema schema() {
        return input.schema();
    }

    @Override
    public OptionalLong estimate() {
        final var rows = input.estimate();
        return OptionalLong.of(rows.isPresent() ? Math.min(rows.getAsLong(), count) : count);
    }

    @Override
    public Operator execute() {
        return new Ranker(input.execute(), keys, count);
    }

    /**
     * The top-N's iterator: keeps the best {@code count} rows seen so far. A row of a new batch is a candidate
     * only if it sorts strictly before the last kept row, so a later equal row loses, as in a stable full sort.
     * Candidates are buffered with their keys, and once the buffer holds {@code max(count, 1024)} rows the kept rows
     * and the buffer are sorted together, kept rows first so ties stay in input order, and cut back to
     * {@code count}. Each row is sorted a bounded number of times. The kept rows, the buffer, their sort keys where
     * those are stored apart from the rows, and a sort's scratch are reserved from the shared memory budget before
     * they are held, and a refused reservation sorts the buffer in early, which shrinks it to {@code count}. Under a
     * strict budget a reservation still refused then is LIMIT; otherwise the rows are held uncounted, as the answer
     * needs them.
     */
    private static final class Ranker implements Operator {

        private final Operator input;
        private final List<PhysicalSort.Key> keys;
        private final int count;
        private final int limit;
        private final List<Batch> buffer = new ArrayList<>();
        private final List<List<Column>> buffered = new ArrayList<>();
        // The kept rows' and the buffer's share of the shared memory budget.
        private final MemoryManager.Reservation reservation = MemoryManager.reservation();
        private int rows;
        private Batch kept;
        private List<Column> held = List.of();
        private boolean done;

        Ranker(final Operator input, final List<PhysicalSort.Key> keys, final int count) {
            this.input = input;
            this.keys = keys;
            this.count = count;
            this.limit = Math.max(count, 1024);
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
            if (done) {
                return Result.ok(Optional.empty());
            }
            done = true;
            while (true) {
                final var next = Malformed.unwrap(input.next());
                if (next.isEmpty()) {
                    break;
                }
                Malformed.unwrap(add(next.get()));
            }
            final var flushed = flush();
            // The result is the caller's now.
            reservation.release();
            if (!flushed.ok()) {
                return flushed.cast();
            }
            return Result.ok(Optional.ofNullable(kept));
        }

        /**
         * Buffer the rows of {@code batch} that may enter the top {@code count}, and sort them in when full.
         */
        private Result<Void, ErrorDetails> add(final Batch batch) {
            if (batch.rows() == 0) {
                return Result.ok(null);
            }
            final var columns = Malformed.unwrap(PhysicalSort.evaluate(keys, batch));
            var candidates = batch;
            var candidateKeys = columns;
            if (kept != null && kept.rows() == count) {
                final var last = count - 1;
                final var before = Ordering.rows(keys, Ordering.parts(columns), Ordering.parts(held));
                final var picked = new int[batch.rows()];
                var size = 0;
                for (var i = 0; i < batch.rows(); i++) {
                    if (before.applyAsInt(i, last) < 0) {
                        picked[size++] = i;
                    }
                }
                if (size == 0) {
                    return Result.ok(null);
                }
                if (size < batch.rows()) {
                    final var indices = Arrays.copyOf(picked, size);
                    candidates = batch.gather(indices);
                    candidateKeys = columns.stream().map(column -> Kernels.gather(column, indices)).toList();
                }
            }
            final var need = candidates.memory() + apart(candidateKeys, candidates);
            if (!reservation.reserve(need)) {
                // Sorting the buffer in shrinks it to the kept rows; then the candidates are asked for again.
                final var flushed = flush();
                if (!flushed.ok()) {
                    return flushed;
                }
                if (!reservation.reserve(need) && reservation.strict()) {
                    return refused();
                }
            }
            buffer.add(candidates);
            buffered.add(candidateKeys);
            rows += candidates.rows();
            return rows >= limit ? flush() : Result.ok(null);
        }

        /**
         * The bytes of {@code columns} stored apart from {@code batch}'s: a key that is one of its columns is counted
         * once, with the rows.
         */
        private static long apart(final List<Column> columns, final Batch batch) {
            var bytes = 0L;
            for (final var column : columns) {
                if (batch.columns().stream().noneMatch(owned -> owned == column)) {
                    bytes += column.memory();
                }
            }
            return bytes;
        }

        private Result<Void, ErrorDetails> refused() {
            return Result.fail(Kind.LIMIT, "TOP-N of " + count + " rows does not fit in the strict memory budget");
        }

        /**
         * Sort the kept rows and the buffer together, kept rows first, and keep the first {@code count}.
         */
        private Result<Void, ErrorDetails> flush() {
            if (buffer.isEmpty()) {
                return Result.ok(null);
            }
            final var parts = new ArrayList<Batch>();
            if (kept != null) {
                parts.add(kept);
            }
            parts.addAll(buffer);
            // The sort's scratch: the pool and its keys, copies of what is held, and the order.
            final var scratch = reservation.held() + 4L * (rows + (kept == null ? 0 : kept.rows()));
            if (!reservation.reserve(scratch) && reservation.strict()) {
                return refused();
            }
            final var pool = Malformed.unwrap(Batch.concat(parts, parts.getFirst().schema()));
            final var poolKeys = new ArrayList<Column>(keys.size());
            for (var k = 0; k < keys.size(); k++) {
                final var pieces = new ArrayList<Column>();
                if (kept != null) {
                    pieces.add(held.get(k));
                }
                for (final var columns : buffered) {
                    pieces.add(columns.get(k));
                }
                final var column = Malformed.unwrap(Kernels.concat(pieces));
                poolKeys.add(column);
            }
            // Stable, so the kept rows, first in the pool, win ties, and the buffer's rows keep their input order.
            final var order = Malformed.unwrap(Ordering.sorted(keys, poolKeys, pool.rows(), "top-n"));
            final var top = Arrays.copyOf(order, Math.min(count, order.length));
            kept = pool.gather(top);
            held = poolKeys.stream().map(column -> Kernels.gather(column, top)).toList();
            buffer.clear();
            buffered.clear();
            rows = 0;
            // What was held is kept for the new rows until they are counted: the rest goes back.
            final var size = kept.memory() + apart(held, kept);
            if (size <= reservation.held()) {
                reservation.keep(size);
                return Result.ok(null);
            }
            final var more = size - reservation.held();
            if (!reservation.reserve(more) && reservation.strict()) {
                return refused();
            }
            // Refused under a soft budget, the kept rows are held all the same, uncounted: they are the answer.
            return Result.ok(null);
        }

        @Override
        public void close() {
            reservation.release();
            input.close();
        }
    }
}

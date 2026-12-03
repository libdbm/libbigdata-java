package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.Deadline;
import com.libdbm.bigdata.sql.internal.MemoryManager;
import com.libdbm.bigdata.sql.internal.Operator;
import com.libdbm.bigdata.sql.internal.spill.Run;
import com.libdbm.bigdata.sql.internal.spill.Spill;
import com.libdbm.bigdata.sql.internal.spill.Spills;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.function.Supplier;

/**
 * A join's work as a stack of tasks, run a step at a time as its operator is pulled, with the batches they queue; and
 * the Grace partitioning a join spills by. The hash join and the mark join share it.
 */
final class Tasks {

    /**
     * The partitions of a spill and of each re-partition.
     */
    static final int FANOUT = 16;

    /**
     * How often a partition is partitioned again before it is joined in blocks.
     */
    static final int DEPTH = 6;

    private static final Logger LOGGER = LoggerFactory.getLogger(Tasks.class);

    private final ArrayDeque<Task> stack = new ArrayDeque<>();
    private final ArrayDeque<Batch> queue = new ArrayDeque<>();
    private boolean started;
    private boolean done;

    /**
     * One piece of a join's work, done a step at a time.
     */
    interface Task {

        /**
         * Do one unit of work: queue output batches, or push tasks that run before this one.
         *
         * @return true once this task is finished, or an Err that ends the join
         */
        Result<Boolean, ErrorDetails> step();

        /**
         * Close what the task holds open; idempotent.
         */
        void close();
    }

    /**
     * Routes the rows of a batch to partitions by a hash of their key salted with a depth.
     */
    interface Router {

        /**
         * Route {@code batch}'s rows to {@code partitions}.
         *
         * @param batch      the rows
         * @param partitions the partitions, {@link #FANOUT} of them
         * @param salt       the depth that salts the hash
         * @return Ok, or the failure to key or write a row
         */
        Result<Void, ErrorDetails> route(Batch batch, List<Spill> partitions, int salt);
    }

    /**
     * Push {@code task}, to run before the tasks already pushed.
     */
    void push(final Task task) {
        stack.push(task);
    }

    /**
     * Queue {@code batch} for the join's caller.
     */
    void add(final Batch batch) {
        queue.add(batch);
    }

    /**
     * Whether the join has been pulled.
     */
    boolean started() {
        return started;
    }

    /**
     * The join's next batch. The first pull runs {@code start}; each pull then steps the task on top of the stack
     * until a batch is queued, checking the deadline between steps. A failure ends the join: nothing more is read or
     * queued.
     */
    Result<Optional<Batch>, ErrorDetails> next(final Supplier<Result<Void, ErrorDetails>> start) {
        Malformed.unwrap(Deadline.check());
        if (!started) {
            started = true;
            final var begun = start.get();
            if (!begun.ok()) {
                return failed(begun);
            }
        }
        while (queue.isEmpty() && !done && !stack.isEmpty()) {
            final var task = stack.peek();
            final var stepped = task.step();
            if (!(stepped instanceof Ok<Boolean, ErrorDetails>(var finished))) {
                return failed(stepped.cast());
            }
            if (finished) {
                stack.remove(task);
                task.close();
            }
            final var deadline = Deadline.check();
            if (!deadline.ok()) {
                return failed(deadline);
            }
        }
        return Result.ok(Optional.ofNullable(queue.poll()));
    }

    private Result<Optional<Batch>, ErrorDetails> failed(final Result<Void, ErrorDetails> failure) {
        done = true;
        queue.clear();
        return failure.cast();
    }

    /**
     * Close the tasks, then the inputs, the reservations and the spills, each even when an earlier one fails. A
     * failure to remove the spill files is logged under {@code name}, the join's.
     */
    void close(final String name, final Operator left, final Operator right, final Spills spills,
            final MemoryManager.Reservation... held) {
        final var steps = new ArrayList<Supplier<Result<Void, ErrorDetails>>>();
        for (final var task : List.copyOf(stack)) {
            steps.add(() -> {
                task.close();
                return Result.ok(null);
            });
        }
        steps.add(() -> {
            left.close();
            return Result.ok(null);
        });
        steps.add(() -> {
            right.close();
            return Result.ok(null);
        });
        steps.add(() -> {
            for (final var reservation : held) {
                reservation.release();
            }
            return Result.ok(null);
        });
        steps.add(spills::release);
        final var released = Operator.release(steps);
        if (!released.ok()) {
            LOGGER.warn("Failed to remove {}'s spill files: {}", name, released.error().message());
        }
        stack.clear();
        queue.clear();
        done = true;
    }

    /**
     * Partition {@code first} and {@code second} again by a hash salted with {@code salt}, push the task
     * {@code child} makes of each pair of partitions, and delete the two runs, whose rows the children hold now.
     */
    Result<Boolean, ErrorDetails> repartition(final Spills spills, final Run first, final Router one,
            final Run second, final Router two, final int salt,
            final BiFunction<Run, Run, Task> child) {
        final var firsts = spills.open(FANOUT, first.schema());
        Malformed.unwrap(PhysicalHashJoin.Joiner.scan(first, batch -> one.route(batch, firsts, salt)
                .map(ignored -> true)));
        final var seconds = spills.open(FANOUT, second.schema());
        Malformed.unwrap(PhysicalHashJoin.Joiner.scan(second, batch -> two.route(batch, seconds, salt)
                .map(ignored -> true)));
        final var a = Malformed.unwrap(spills.finish(firsts));
        final var b = Malformed.unwrap(spills.finish(seconds));
        for (var p = FANOUT - 1; p >= 0; p--) {
            stack.push(child.apply(a.get(p), b.get(p)));
        }
        return spills.delete(first).then(ignored -> spills.delete(second)).map(ignored -> true);
    }
}

package com.libdbm.bigdata.sql.internal.spill;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.sql.internal.Operator;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

/**
 * The spills an operator is writing and the runs it has not yet deleted, in one session's directory: the partitions
 * of an aggregate and of a hash or mark join, and a join's spilled right side. {@link #release} removes them all, so
 * an operator that fails, times out or is closed part way leaves no spill file.
 */
public final class Spills {

    private final Session session;
    private final String owner;
    private final List<Spill> spills = new ArrayList<>();
    private final List<Run> runs = new ArrayList<>();

    /**
     * The spills of one operator.
     *
     * @param session the spill session, or null when there is none
     * @param owner   the operator, as the start of a sentence ("A join"), for the message of a spill with no session
     */
    public Spills(final Session session, final String owner) {
        this.session = session;
        this.owner = owner;
    }

    /**
     * {@code count} new spills of {@code schema} in the session's directory. Throws {@link IllegalStateException}
     * without a session, a planning bug.
     *
     * @param count  the spills
     * @param schema their schema
     * @return the spills, released by {@link #release} unless finished
     */
    public List<Spill> open(final int count, final Schema schema) {
        if (session == null) {
            throw new IllegalStateException(owner + " spills only with a spill session in force");
        }
        final var opened = new ArrayList<Spill>(count);
        for (var i = 0; i < count; i++) {
            opened.add(Spill.open(session.directory(), schema, session.budget()));
        }
        spills.addAll(opened);
        return opened;
    }

    /**
     * Finish {@code partitions} as runs, in order.
     *
     * @param partitions spills from {@link #open}
     * @return the runs, each deleted by {@link #release} unless deleted before, or the first Err of a finish
     */
    public Result<List<Run>, ErrorDetails> finish(final List<Spill> partitions) {
        final var finished = new ArrayList<Run>(partitions.size());
        for (final var partition : partitions) {
            final var run = partition.finish();
            spills.remove(partition);
            if (!(run instanceof Ok<Run, ErrorDetails>(var value))) {
                return run.cast();
            }
            runs.add(value);
            finished.add(value);
        }
        return Result.ok(finished);
    }

    /**
     * Delete {@code run} now.
     *
     * @param run a run from {@link #finish}
     * @return Ok, or the Err of deleting it
     */
    public Result<Void, ErrorDetails> delete(final Run run) {
        runs.remove(run);
        return run.delete();
    }

    /**
     * Close every spill and delete every run, each even when one before fails.
     *
     * @return Ok, or the first Err
     */
    public Result<Void, ErrorDetails> release() {
        final var steps = new ArrayList<Supplier<Result<Void, ErrorDetails>>>();
        for (final var spill : List.copyOf(spills)) {
            steps.add(() -> {
                spill.close();
                return Result.ok(null);
            });
        }
        for (final var run : List.copyOf(runs)) {
            steps.add(run::delete);
        }
        spills.clear();
        runs.clear();
        return Operator.release(steps);
    }
}

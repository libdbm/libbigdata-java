package com.libdbm.bigdata.sql.internal.spill;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.MemoryManager;

import java.util.ArrayList;
import java.util.List;

/**
 * Rows held for a second read: a window's partition or peer group and a recursive CTE's iteration. They stay in memory
 * within {@code limit} bytes and the reservation of the memory manager in force when they were made; past either, every
 * row so far and every row after goes to one spill run in the session's directory, under the types of the columns of
 * the first batch spilled ({@link Batch#schema}), the plan's schema giving only the field metadata a column cannot
 * carry. Throws {@link IllegalStateException} when they must spill and there is no session, a planning bug.
 */
public final class Rows {

    private final Schema template;
    private final Session session;
    private final long limit;
    private final List<Batch> batches = new ArrayList<>();
    private final MemoryManager.Reservation reservation = MemoryManager.reservation();
    private Spill spill;
    private Run run;
    private long bytes;
    private long count;

    private Rows(final Schema template, final Session session, final long limit) {
        this.template = template;
        this.session = session;
        this.limit = limit;
    }

    /**
     * Empty rows, spilled under the types of the columns of the first batch spilled, with {@code template}'s field
     * metadata.
     *
     * @param template the plan's schema
     * @param session  the spill session, or null when spilling is off
     * @param limit    the bytes held in memory before the rows spill
     * @return the rows
     */
    public static Rows of(final Schema template, final Session session, final long limit) {
        return new Rows(template, session, limit);
    }

    /**
     * Whether no row is held.
     *
     * @return true when empty
     */
    public boolean empty() {
        return count == 0;
    }

    /**
     * The rows held.
     *
     * @return the count
     */
    public long count() {
        return count;
    }

    /**
     * Whether the rows are in a spill run.
     *
     * @return true once spilled
     */
    public boolean spilled() {
        return spill != null || run != null;
    }

    /**
     * The rows held in memory.
     *
     * @return the batches, none once spilled
     */
    public List<Batch> batches() {
        return batches;
    }

    /**
     * Add {@code batch}, spilling every row once past the limit or the reservation. Throws
     * {@link IllegalStateException} once spilled rows were {@link #read}, as the batch would be lost.
     *
     * @param batch the rows
     * @return Ok, or the spill's Err
     */
    public Result<Void, ErrorDetails> add(final Batch batch) {
        if (run != null) {
            throw new IllegalStateException("Held rows were read: a batch added now would be lost");
        }
        if (batch.rows() == 0) {
            return Result.ok(null);
        }
        count += batch.rows();
        if (spill != null) {
            return spill.add(batch);
        }
        final var usage = batch.memory();
        bytes += usage;
        final var reserved = reservation.reserve(usage);
        if (reserved && bytes <= limit) {
            batches.add(batch);
            return Result.ok(null);
        }
        if (session == null) {
            throw new IllegalStateException("Held rows spill only with a spill session in force");
        }
        // Past the budget: everything so far and everything after goes to a run.
        spill = Spill.open(session.directory(), Batch.schema(batch.columns(), template), session.budget());
        for (final var held : batches) {
            final var added = spill.add(held);
            if (!added.ok()) {
                return added;
            }
        }
        batches.clear();
        reservation.release();
        return spill.add(batch);
    }

    /**
     * A reader of the rows from the start, as often as asked.
     *
     * @return the reader, or the spill's Err
     */
    public Result<Codec.Reader, ErrorDetails> read() {
        if (spill != null) {
            final var finished = spill.finish();
            spill = null;
            if (!(finished instanceof Ok<Run, ErrorDetails>(var value))) {
                return finished.cast();
            }
            run = value;
        }
        return run != null ? run.read() : Result.ok(Codec.Reader.of(batches));
    }

    /**
     * Drop the rows, their reservation and any spill file. Idempotent.
     *
     * @return Ok, or the Err of deleting the run
     */
    public Result<Void, ErrorDetails> release() {
        batches.clear();
        reservation.release();
        if (spill != null) {
            spill.close();
            spill = null;
        }
        final var held = run;
        run = null;
        return held == null ? Result.ok(null) : held.delete();
    }
}

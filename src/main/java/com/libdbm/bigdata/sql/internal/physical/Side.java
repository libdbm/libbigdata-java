package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.MemoryManager;
import com.libdbm.bigdata.sql.internal.Operator;
import com.libdbm.bigdata.sql.internal.spill.Codec;
import com.libdbm.bigdata.sql.internal.spill.Run;
import com.libdbm.bigdata.sql.internal.spill.Spill;
import com.libdbm.bigdata.sql.internal.spill.Spills;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * The right side of a cross join, a nested loop or a mark that compares every pair, read again for each left batch:
 * one batch in memory, or a spill run when it passed the threshold or the memory manager denied it.
 *
 * @param batch the rows in memory, or null when spilled
 * @param run   the spill run, or null when in memory
 */
record Side(Batch batch, Run run) {

    /**
     * {@code input} read whole, buffered as one batch or, past {@code limit} or a memory denial, spilled to one run.
     * A side in memory stays reserved in {@code reservation} until the join is closed.
     */
    static Result<Side, ErrorDetails> of(final Operator input, final Spills spills,
                                         final MemoryManager.Reservation reservation, final long limit) {
        final var buffer = new ArrayList<Batch>();
        var bytes = 0L;
        Spill spill = null;
        while (true) {
            final var pulled = input.next();
            if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
                return pulled.cast();
            }
            if (next.isEmpty()) {
                break;
            }
            final var batch = next.get();
            if (spill == null) {
                if (!reservation.over(bytes, batch.memory(), limit)) {
                    buffer.add(batch);
                    bytes += batch.memory();
                    continue;
                }
                spill = spills.open(1, Batch.schema(batch.columns(), input.schema())).getFirst();
                for (final var buffered : buffer) {
                    final var added = spill.add(buffered);
                    if (!added.ok()) {
                        return added.cast();
                    }
                }
                // The buffered rows are on disk now.
                buffer.clear();
                reservation.release();
            }
            final var added = spill.add(batch);
            if (!added.ok()) {
                return added.cast();
            }
        }
        if (spill == null) {
            return PhysicalHashJoin.Joiner.whole(buffer, input.schema()).map(batch -> new Side(batch, null));
        }
        return spills.finish(List.of(spill)).map(finished -> new Side(null, finished.getFirst()));
    }

    /**
     * A reader of the rows from the start, as often as asked.
     */
    Result<Codec.Reader, ErrorDetails> read() {
        if (run != null) {
            return run.read();
        }
        return Result.ok(Codec.Reader.of(batch.rows() > 0 ? List.of(batch) : List.of()));
    }
}

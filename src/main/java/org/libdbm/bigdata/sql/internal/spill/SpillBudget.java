package org.libdbm.bigdata.sql.internal.spill;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.Result;

import java.util.concurrent.atomic.AtomicLong;

/**
 * A ceiling on the combined size of live spill files, across every blocking operator sharing it. A full disk would
 * otherwise fail a query part way through a spill; this fails it early and deterministically, before the disk fills, by
 * capping what the engine writes. It has {@code MemoryManager}'s shape: {@link #charge} before writing,
 * {@link #release} when a file is deleted.
 *
 * <p>It counts with an atomic, so operators on several threads may share it.
 */
public final class SpillBudget {

    private final long cap;
    private final AtomicLong used = new AtomicLong();

    /**
     * A budget of {@code cap} bytes.
     *
     * @param cap the most bytes of live spill files; {@link Long#MAX_VALUE} for no cap
     */
    public SpillBudget(final long cap) {
        this.cap = cap;
    }

    /**
     * The most bytes of live spill files.
     *
     * @return the cap
     */
    public long cap() {
        return cap;
    }

    /**
     * The bytes live spill files hold now.
     *
     * @return the bytes
     */
    public long used() {
        return used.get();
    }

    /**
     * Account for {@code bytes} about to be spilled, counting them only if they keep the total within the cap.
     *
     * @param bytes the bytes; nothing is counted for zero or fewer, which always succeed
     * @return Ok, or an Err of kind LIMIT, charging nothing, when the total would pass the cap
     */
    public Result<Void, ErrorDetails> charge(final long bytes) {
        if (bytes <= 0) {
            return Result.ok(null);
        }
        while (true) {
            final var now = used.get();
            if (bytes > cap - now) {
                return Result.fail(Kind.LIMIT, "spill exceeded maxSpillBytes=" + cap + " (used " + now + ", +"
                        + bytes + "); raise maxSpillBytes or reduce the query");
            }
            if (used.compareAndSet(now, now + bytes)) {
                return Result.ok(null);
            }
        }
    }

    /**
     * Return {@code bytes} when a spill file is deleted. The count stops at zero.
     *
     * @param bytes the bytes; zero or fewer return nothing
     */
    public void release(final long bytes) {
        if (bytes > 0) {
            used.updateAndGet(now -> Math.max(0, now - bytes));
        }
    }

    /**
     * Reconcile an earlier charge with the bytes actually written. A negative {@code delta} refunds the difference;
     * a positive one is charged, with the cap checked, so the caller deletes the file rather than let the total pass
     * the cap.
     *
     * @param delta the bytes written less the bytes charged
     * @return Ok, or an Err of kind LIMIT, charging nothing, when a positive delta would pass the cap
     */
    public Result<Void, ErrorDetails> adjust(final long delta) {
        if (delta < 0) {
            release(-delta);
            return Result.ok(null);
        }
        return charge(delta);
    }
}

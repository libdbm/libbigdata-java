package com.libdbm.bigdata.scan.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.Prepared;
import com.libdbm.bigdata.storage.internal.Commits;

import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

/**
 * One participant of a transaction's two-phase commit: a lake table, or the engine's catalog. Internal, shaped so
 * that an outside coordinator could drive it later.
 */
public interface Participant {

    /**
     * {@code prepare} run again in place of {@code old}, a prepared commit whose version a commit made outside the
     * transaction took. What {@code old}'s backend holds, a lock or a reservation, is released first, and its staged
     * object is kept, so the record that names {@code old} still reads it whenever the process stops: recovery finds
     * it there. The caller aborts {@code old} once the new commit lands. When {@code prepare} fails, {@code restore}
     * puts {@code old} back.
     *
     * @param old     the commit prepared first
     * @param prepare the prepare to run again
     * @param restore puts {@code old} back
     * @return Ok, or the failure of the release or of {@code prepare}
     */
    static Result<Void, ErrorDetails> rebased(final Prepared old, final Supplier<Result<Void, ErrorDetails>> prepare,
            final Runnable restore) {
        final var released = Commits.Holding.released(old);
        if (!released.ok()) {
            return released;
        }
        final var outcome = prepare.get();
        if (!outcome.ok()) {
            restore.run();
        }
        return outcome;
    }

    /**
     * Aborts each of {@code stale}, the commits a rebase left staged, once the commit that replaced them landed or the
     * transaction is aborted, and forgets them. One whose abort fails is named by no record once the transaction is
     * finished, and is left for vacuum.
     *
     * @param stale the commits
     */
    static void clear(final List<Prepared> stale) {
        stale.forEach(Prepared::abort);
        stale.clear();
    }

    /**
     * What the participant writes: a lake table's location.
     *
     * @return the key
     */
    String key();

    /**
     * Builds the participant's commit, checks it for conflicts, holds its lock, and votes.
     *
     * @return Ok for yes, or the failure that is a no
     */
    Result<Void, ErrorDetails> prepare();

    /**
     * Writes the prepared commit. Safe to repeat.
     *
     * @return Ok, or the failure
     */
    Result<Void, ErrorDetails> commit();

    /**
     * Discards the commit and what was staged for it. Safe to repeat.
     *
     * @return Ok, or the failure
     */
    Result<Void, ErrorDetails> abort();

    /**
     * Whether the commit is already written.
     *
     * @return whether it is, or the failure finding out
     */
    Result<Boolean, ErrorDetails> committed();

    /**
     * Frees what the backend holds for the prepared commit, a lock or a reservation, and keeps what was staged: the
     * commit is left to recovery, which takes them again.
     *
     * @return Ok, or the failure
     */
    Result<Void, ErrorDetails> release();

    /**
     * After the decision, when {@link #commit} found the version it was prepared for taken by a commit made outside
     * the transaction: prepares again over the table as it is now, under the conflict rule, keeping what was staged.
     * CONFLICT when the two conflict; the commit prepared first is then staged again as it was, so the record that
     * names it still reads it.
     *
     * @return Ok, or the failure
     */
    Result<Void, ErrorDetails> rebase();

    /**
     * What the transaction's records keep of the participant for recovery: its {@code key}, its {@code kind}
     * ({@code delta} or {@code iceberg}), its commit {@code backend} as the records name it, and, once {@link #prepare}
     * voted yes with something to write, the {@code token} of its prepared write.
     *
     * @return the record
     */
    Map<String, Object> record();
}

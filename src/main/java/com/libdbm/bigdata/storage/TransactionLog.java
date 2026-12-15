package com.libdbm.bigdata.storage;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;

import java.time.Duration;
import java.util.Collection;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Stream;

/**
 * The durable state of the two-phase commits of the engines that share it: one record per transaction, each step
 * written at most once, so a coordinator that crashes leaves what recovery needs to finish or undo its transaction.
 * The records are JSON-ready maps, built by the coordinator.
 */
public interface TransactionLog {

    /**
     * Records what transaction {@code id} will write, before its first prepare, and starts its lease.
     *
     * @param id     the transaction
     * @param intent what it will write
     * @return Ok, or an Err of kind CONFLICT when {@code id} already has an intent
     */
    Result<Void, ErrorDetails> intend(String id, Map<String, Object> intent);

    /**
     * Extends {@code id}'s lease from now. A transaction past its lease and undecided may be aborted by any other user
     * of the log.
     *
     * @param id the transaction
     * @return Ok, or the failure
     */
    Result<Void, ErrorDetails> renew(String id);

    /**
     * How long a lease lasts from an intent or a renewal; a coordinator renews within it.
     *
     * @return the lease
     */
    Duration lease();

    /**
     * Takes the lock of each of {@code keys} for {@code id}, in sorted order, so two transactions locking overlapping
     * keys never wait on each other in a cycle. A lock is free once its holder is finished or aborted; a holder past
     * its lease and undecided is aborted, and one past its lease and committed is passed to {@code forward}, which
     * finishes it. A lock held by {@code id} already is held again at once. Locks taken before a failure stay held
     * until {@code id} is finished or aborted.
     *
     * @param id      the transaction
     * @param keys    the keys to lock
     * @param wait    how long to wait for a lock another holds; null for no limit
     * @param forward what finishes a committed holder past its lease; null to wait for it instead
     * @return Ok when every lock is held, or an Err of kind CONFLICT naming the holder: at once for a key a commit
     * made outside the log blocked, or past {@code wait}
     */
    Result<Void, ErrorDetails> lock(String id, Collection<String> keys, Duration wait,
            Function<Logged, Result<Void, ErrorDetails>> forward);

    /**
     * Takes the locks of {@code keys} for {@code id}, waiting without a limit, as
     * {@link #lock(String, Collection, Duration, Function)} with no wait and no way forward.
     *
     * @param id   the transaction
     * @param keys the keys to lock
     * @return Ok when every lock is held, or the failure
     */
    default Result<Void, ErrorDetails> lock(final String id, final Collection<String> keys) {
        return lock(id, keys, null, null);
    }

    /**
     * Records {@code id}'s prepared record, once every participant voted yes.
     *
     * @param id     the transaction
     * @param record its prepared record
     * @return Ok, or an Err of kind CONFLICT when {@code id} already has one, is decided, or has no intent: it was
     * finished
     */
    Result<Void, ErrorDetails> prepare(String id, Map<String, Object> record);

    /**
     * Decides {@code id} as {@code decision} unless it is already decided.
     *
     * @param id       the transaction
     * @param decision the decision to record
     * @return the decision that holds: the first one written; an Err of kind CONFLICT for {@link Decision#COMMITTED}
     * of an {@code id} with no intent: it was finished
     */
    Result<Decision, ErrorDetails> decide(String id, Decision decision);

    /**
     * Records that the commit of {@code key} in {@code id} is written; again is Ok.
     *
     * @param id  the transaction
     * @param key the participant's key
     * @return Ok, or the failure
     */
    Result<Void, ErrorDetails> applied(String id, String key);

    /**
     * Records that a commit made outside the log blocked {@code key} in the committed transaction {@code id}; again is
     * Ok. Every lock of {@code key} by another transaction is then CONFLICT, naming {@code id}, at once, until
     * {@code key} is applied.
     *
     * @param id  the transaction
     * @param key the participant's key
     * @return Ok, or the failure
     */
    Result<Void, ErrorDetails> block(String id, String key);

    /**
     * Resolves the blocked {@code key} of {@code id} as {@code resolution} unless it is already resolved. The engines
     * on the log carry it out.
     *
     * @param id         the transaction
     * @param key        the blocked key
     * @param resolution the resolution to record
     * @return the resolution that holds: the first one written; an Err of kind INVALID when {@code key} is not blocked
     * in {@code id}, or of kind MISSING when {@code id} is not pending
     */
    Result<Resolution, ErrorDetails> resolve(String id, String key, Resolution resolution);

    /**
     * Records {@code id} as finished and deletes its records. Its decision still holds: a later {@link #decide} gives
     * it, and a later {@link #prepare} fails.
     *
     * @param id the transaction
     * @return Ok, or the failure
     */
    Result<Void, ErrorDetails> finish(String id);

    /**
     * Every transaction not finished.
     *
     * @return the transactions; a failure ends the stream with an Err
     */
    Stream<Result<Logged, ErrorDetails>> pending();
}

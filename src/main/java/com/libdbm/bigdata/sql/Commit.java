package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.scan.internal.Participant;
import com.libdbm.bigdata.scan.internal.Pins;
import com.libdbm.bigdata.sql.internal.Catalog;
import com.libdbm.bigdata.sql.internal.Deadline;
import com.libdbm.bigdata.storage.Decision;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Supplier;

/**
 * The COMMIT of a session's transaction, as the Dart library's {@code _Transaction.commit} runs it. One that changed
 * no lake table commits the engine's catalog alone ({@link SQLEngine#commit}), writing nothing to the log. Otherwise,
 * under the engine's transaction log:
 * <ol>
 * <li>under the engine lock, with the deadline checked, the intent is written, the lock of every lake table the
 * transaction changed is taken, and each is prepared in sorted key order, the lease renewed meanwhile;</li>
 * <li>the engine's names are checked, the prepared record and the decision {@code committed} are written, and the
 * names are swapped in, so no statement changes a name between the check and the swap;</li>
 * <li>with the deadline no longer checked, each table is committed in sorted key order and recorded {@code applied},
 * and the record is finished, which releases the locks.</li>
 * </ol>
 * A no vote, or a failure before the decision, aborts every participant, deleting what was staged, and is the Err. A
 * failure after the decision does not undo it: a commit still failing after its retries is logged and left to
 * recovery. A table whose version a commit made outside the log took is prepared again over it; one that conflicts
 * with it is blocked, and the result is INDETERMINATE, naming it. The engine lock is acquired before lake locks,
 * matching autocommit writes; the engine remains serialized while a commit waits for lake locks, then is released
 * before table apply.
 *
 * <p>A decision once started is waited for past the deadline, up to {@link SQLEngine#GRACE}; one still unanswered
 * then is INDETERMINATE, and the commit finishes on its own. A decision whose outcome cannot be learned (its answer
 * and the abort's both lost) is INDETERMINATE too: the engine holds the transaction's catalog changes, and the names
 * they touch, until {@link SQLEngine#recover} learns the decision.
 */
final class Commit {

    private static final Logger LOGGER = LoggerFactory.getLogger(Commit.class);

    // How often a commit is tried after the decision.
    private static final int ATTEMPTS = 3;

    private final SQLEngine engine;
    private final Catalog catalog;
    private final String id;
    private final Deadline deadline;
    // Whether the intent is written, so the record must be finished to release the locks.
    private boolean intended;
    // Whether the prepared record is written, so a failure must decide the transaction aborted.
    private volatile boolean recorded;
    // Whether the engine's names are swapped in; set under the engine lock.
    private boolean swapped;

    private Commit(final SQLEngine engine, final Catalog catalog, final String id, final Deadline deadline) {
        this.engine = engine;
        this.catalog = catalog;
        this.id = id;
        this.deadline = deadline;
    }

    /**
     * Commit the transaction {@code id}, whose catalog is {@code catalog}, under {@code deadline} up to the decision.
     *
     * @param engine   the engine
     * @param catalog  the transaction's catalog
     * @param id       the transaction
     * @param deadline the call's deadline
     * @return Ok; INDETERMINATE when a table is blocked; CONFLICT when the lease ran out or a name changed; or the
     * failure of a step before the decision
     */
    static Result<Void, ErrorDetails> run(final SQLEngine engine, final Catalog catalog, final String id,
            final Deadline deadline) {
        final var changed = catalog.lakes().pinned().stream().filter(Pins.Pinned::changed).toList();
        if (changed.isEmpty()) {
            return engine.commit(catalog, deadline);
        }
        return engine.tracked(deadline, () -> new Commit(engine, catalog, id, deadline).lakes(changed));
    }

    private Result<Void, ErrorDetails> lakes(final List<Pins.Pinned> changed) {
        final var log = engine.transactions();
        final var participants = new ArrayList<Participant>();
        changed.forEach(pinned -> participants.add(pinned.participant(id)));
        participants.sort(Comparator.comparing(Participant::key));
        final var keys = participants.stream().map(Participant::key).toList();
        final var written = changed.stream().flatMap(pinned -> pinned.written().stream()).map(Object::toString)
                .toList();
        final var handoff = new Handoff();
        final var decided = engine.locked(deadline, handoff, (Boolean _) -> late(participants), () -> {
            final Result<Boolean, ErrorDetails> outcome;
            try (var lease = new Lease(log, id)) {
                final Result<Decision, ErrorDetails> decision = guard(() -> Malformed.capture(() -> {
                    // What a stopped engine left on these tables is finished or undone first.
                    Malformed.unwrap(engine.pass());
                    Malformed.unwrap(Deadline.check());
                    Malformed.unwrap(log.intend(id, Map.of("keys", keys, "targets", records(participants),
                            "written", written)));
                    intended = true;
                    return null;
                }).then(_ -> {
                    lease.start();
                    return Deadline.during("while waiting for the locks of the transaction", () -> log.lock(id,
                            keys, deadline.remaining().orElse(null), engine.recovery()::forward));
                }).then(_ -> Deadline.during("while preparing the transaction", () -> Malformed.capture(() -> {
                    for (final var participant : participants) {
                        Malformed.unwrap(Deadline.check());
                        Malformed.unwrap(participant.prepare());
                        Malformed.unwrap(log.renew(id));
                    }
                    return null;
                }))).then(_ -> Malformed.capture(() -> {
                    if (catalog.changed()) {
                        stale();
                    }
                    Malformed.unwrap(log.prepare(id, Map.of("participants", records(participants), "written",
                            written)));
                    recorded = true;
                    // The last check: from the decision on, nothing is undone. A caller that gave up first wins.
                    Malformed.unwrap(Deadline.check());
                    if (!handoff.decide()) {
                        throw new Malformed(new ErrorDetails(Kind.TIMEOUT, "Query exceeded its deadline before "
                                + "the decision of transaction " + id));
                    }
                    final var committed = Malformed.unwrap(log.decide(id, Decision.COMMITTED));
                    if (committed == Decision.COMMITTED) {
                        swap();
                    }
                    return committed;
                })));
                outcome = switch (decision) {
                    case Ok<Decision, ErrorDetails>(var value) when value == Decision.COMMITTED -> Result.ok(true);
                    case Ok<Decision, ErrorDetails> _ -> {
                        // A recoverer aborted the transaction past its lease.
                        abort(participants);
                        yield Result.fail(Kind.CONFLICT, "Transaction " + id + " was aborted while it committed: "
                                + "its lease ran out");
                    }
                    case Result<Decision, ErrorDetails> failed -> failed(failed.error(), participants);
                };
            }
            return outcome;
        });
        if (!decided.ok() && handoff.abandoned() && decided.error().kind() == Kind.INDETERMINATE) {
            return Result.fail(Kind.INDETERMINATE, "Transaction " + id + ": " + decided.error().message());
        }
        return decided.then(_ -> blocked(apply(participants)));
    }

    /**
     * Applies a committed transaction whose caller stopped waiting for its decision.
     */
    private void late(final List<Participant> participants) {
        final var blocked = apply(participants);
        if (!blocked.isEmpty()) {
            LOGGER.warn("Transaction {} committed after its caller stopped waiting; blocked on {}", id, blocked);
        }
    }

    /**
     * Swaps the engine's names in, once; the caller holds the engine lock.
     */
    private void swap() {
        if (!swapped) {
            swapped = true;
            catalog.apply();
        }
    }

    /**
     * Fails with CONFLICT when another session changed a name the transaction read or changed.
     */
    private void stale() {
        catalog.stale().ifPresent(name -> {
            throw new Malformed(new ErrorDetails(Kind.CONFLICT, "Another session changed " + name + " after this "
                    + "transaction read it; the transaction was rolled back"));
        });
    }

    /**
     * The outcome of a failure before the decision: the decision {@code aborted}, when the prepared record was
     * written, unless {@code committed} was written first, which then holds.
     */
    private Result<Boolean, ErrorDetails> failed(final ErrorDetails error, final List<Participant> participants) {
        if (recorded) {
            final var decision = guard(() -> engine.transactions().decide(id, Decision.ABORTED));
            if (decision instanceof Ok<Decision, ErrorDetails>(var held) && held == Decision.COMMITTED) {
                // The decision was written before the failure: it holds.
                // The caller holds the engine lock through decision reconciliation.
                swap();
                return Result.ok(true);
            }
            if (!decision.ok()) {
                // Either decision may be written: the engine holds the catalog changes until it learns which.
                LOGGER.warn("Transaction {} is left to recovery: its abort was not recorded ({})", id,
                        decision.error().message());
                // What each backend holds is freed for recovery, which finishes or undoes the tables.
                participants.forEach(this::left);
                engine.unresolved(id, catalog);
                return Result.fail(Kind.INDETERMINATE, "Transaction " + id + " may or may not have committed ("
                        + error.message() + "); its changes are held until SQLEngine.recover learns its decision");
            }
        }
        abort(participants);
        return Result.err(error);
    }

    /**
     * Ok, or INDETERMINATE naming the {@code blocked} keys.
     */
    private Result<Void, ErrorDetails> blocked(final List<String> blocked) {
        if (blocked.isEmpty()) {
            return Result.ok(null);
        }
        return Result.fail(Kind.INDETERMINATE, "Transaction " + id + " is committed, but a commit made outside the "
                + "transaction log conflicts with it on " + String.join(", ", blocked) + ": each is blocked until it "
                + "is resolved with SQLEngine.resolve");
    }

    /**
     * Writes each participant's commit, after the decision, and records it {@code applied}; finishes the record. A
     * commit that still fails after its attempts is logged and left to recovery, as is the record. A commit that
     * conflicts with one made outside the log is blocked in the record. A blocked or failed commit frees what its
     * backend holds, which recovery or a resolve takes again.
     *
     * @return the keys blocked
     */
    private List<String> apply(final List<Participant> participants) {
        final var log = engine.transactions();
        var finished = true;
        final var blocked = new ArrayList<String>();
        for (final var participant : participants) {
            // The lease is renewed while the commits are written.
            final var renewed = guard(() -> log.renew(id));
            if (!renewed.ok()) {
                LOGGER.warn("Transaction {} could not renew its lease while it applied: {}", id,
                        renewed.error().message());
            }
            final var outcome = commit(participant);
            if (!outcome.ok()) {
                finished = false;
                if (outcome.error().kind() == Kind.CONFLICT) {
                    blocked.add(participant.key());
                    final var block = guard(() -> log.block(id, participant.key()));
                    if (!block.ok()) {
                        LOGGER.warn("Transaction {} could not record {} blocked, which recovery does: {}", id,
                                participant.key(), block.error().message());
                    }
                } else {
                    LOGGER.warn("Transaction {} is committed, but its commit of {} failed and is left to recovery: "
                            + "{}", id, participant.key(), outcome.error().message());
                }
                left(participant);
                continue;
            }
            final var applied = guard(() -> log.applied(id, participant.key()));
            if (!applied.ok()) {
                LOGGER.warn("Transaction {} committed {}, but could not record it: {}", id, participant.key(),
                        applied.error().message());
            }
        }
        if (finished) {
            final var done = guard(() -> log.finish(id));
            if (!done.ok()) {
                LOGGER.warn("Transaction {} is committed, but its record is left to recovery: {}", id,
                        done.error().message());
            }
        }
        return blocked;
    }

    /**
     * {@code participant}'s commit, tried {@link #ATTEMPTS} times. A version a commit made outside the log took
     * (CONFLICT) is passed by preparing again over it, unless the two conflict, which is the CONFLICT result.
     */
    private static Result<Void, ErrorDetails> commit(final Participant participant) {
        var outcome = guard(participant::commit);
        for (var attempt = 1; attempt < ATTEMPTS && !outcome.ok(); attempt++) {
            if (outcome.error().kind() == Kind.CONFLICT) {
                final var rebased = guard(participant::rebase);
                if (!rebased.ok()) {
                    return rebased;
                }
            } else {
                LockSupport.parkNanos(Duration.ofMillis(50L * attempt).toNanos());
            }
            outcome = guard(participant::commit);
        }
        return outcome;
    }

    /**
     * Frees what {@code participant}'s backend holds, its commit left to recovery or a resolve.
     */
    private void left(final Participant participant) {
        final var released = guard(participant::release);
        if (!released.ok()) {
            LOGGER.warn("Transaction {} could not free what the backend holds for {}: {}", id, participant.key(),
                    released.error().message());
        }
    }

    /**
     * Aborts every participant, deleting what was staged, and, when the intent was written, finishes the record,
     * which releases the locks.
     */
    private void abort(final List<Participant> participants) {
        for (final var participant : participants) {
            final var aborted = guard(participant::abort);
            if (!aborted.ok()) {
                LOGGER.warn("Transaction {} could not undo all of {}, which is left for vacuum: {}", id,
                        participant.key(), aborted.error().message());
            }
        }
        if (!intended) {
            return;
        }
        final var done = guard(() -> engine.transactions().finish(id));
        if (!done.ok()) {
            LOGGER.warn("The locks of transaction {} stay held until its lease runs out: {}", id,
                    done.error().message());
        }
    }

    /**
     * What {@code body} gives, or its throw as an Err: a log or a participant that throws is a failure like any
     * other, so the commit goes on to its outcome.
     */
    private static <T> Result<T, ErrorDetails> guard(final Supplier<Result<T, ErrorDetails>> body) {
        try {
            return Malformed.caught(body);
        } catch (final RuntimeException error) {
            return Result.fail(Kind.IO, error.toString());
        }
    }

    private static List<Map<String, Object>> records(final List<Participant> participants) {
        return participants.stream().map(Participant::record).toList();
    }
}

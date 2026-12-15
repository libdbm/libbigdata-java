package com.libdbm.bigdata.format.delta.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.delta.DeltaCoordinator;
import com.libdbm.bigdata.format.delta.DeltaLog;
import com.libdbm.bigdata.format.delta.DeltaLog.Action;
import com.libdbm.bigdata.format.delta.DeltaLog.Domain;
import com.libdbm.bigdata.format.delta.DeltaLog.Snapshot;
import com.libdbm.bigdata.format.delta.DeltaLog.Transaction;
import com.libdbm.bigdata.scan.internal.Participant;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Prepared;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.internal.Commits;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * A Delta table as a participant of a transaction's two-phase commit: the statements transaction {@code id} staged
 * over {@code pin}, whose net {@code actions} one commit at the table's next version writes, through the
 * coordinator's prepared write. {@code footprints} are what each statement read, for the conflict rule;
 * {@code written} the files they staged; {@code blind} whether every statement was a blind append. With
 * {@code check} false the conflict rule is not run: a blocked table resolved by committing.
 */
public final class DeltaParticipant implements Participant {

    private final Storage storage;
    private final Location root;
    private final DeltaCoordinator coordinator;
    private final String id;
    private final Snapshot pin;
    private final List<Action> actions;
    private final List<Footprint> footprints;
    private final List<Location> written;
    private final boolean blind;
    private final boolean check;

    // The commits prepared before a rebase, each staged again until the commit lands.
    private final List<Prepared> stale = new ArrayList<>();

    // The prepared commit, once prepare voted yes, and the version it was built for.
    private Prepared prepared;
    private long version = -1;

    /**
     * The participant of the table at {@code root}.
     *
     * @param storage     where the table is
     * @param root        the table's root
     * @param coordinator the table's coordinator
     * @param id          the transaction
     * @param pin         the snapshot the transaction pinned
     * @param actions     the net actions staged
     * @param footprints  what each statement read
     * @param written     the files the statements staged
     * @param blind       whether every statement was a blind append
     * @param check       whether the conflict rule is run
     */
    public DeltaParticipant(final Storage storage, final Location root, final DeltaCoordinator coordinator,
            final String id, final Snapshot pin, final List<Action> actions, final List<Footprint> footprints,
            final List<Location> written, final boolean blind, final boolean check) {
        this.storage = storage;
        this.root = root;
        this.coordinator = coordinator;
        this.id = id;
        this.pin = pin;
        this.actions = List.copyOf(actions);
        this.footprints = List.copyOf(footprints);
        this.written = List.copyOf(written);
        this.blind = blind;
        this.check = check;
    }

    /**
     * The participant of what {@code pin} staged, committed through {@code coordinator}, under the conflict rule.
     *
     * @param pin         the table as the transaction has it
     * @param storage     where the table is
     * @param root        the table's root
     * @param coordinator the table's coordinator
     * @param id          the transaction
     * @return the participant
     */
    public static DeltaParticipant of(final Pin pin, final Storage storage, final Location root,
            final DeltaCoordinator coordinator, final String id) {
        return new DeltaParticipant(storage, root, coordinator, id, pin.pinned(), pin.actions(), pin.footprints(),
                pin.written(), pin.blind(), true);
    }

    /**
     * The participant that writes the change of transaction {@code id}'s prepared commit {@code prepared} at the
     * table's next version through {@code coordinator}, without the conflict rule: a blocked table resolved by
     * committing. Empty when a version at or after the one {@code prepared} was for already carries the transaction's
     * {@code txn}.
     *
     * @param storage     where the table is
     * @param root        the table's root
     * @param coordinator the table's coordinator
     * @param id          the transaction
     * @param prepared    the commit prepared first, resumed
     * @return the participant, empty, or the failure reading the log or the staged commit
     */
    public static Result<Optional<DeltaParticipant>, ErrorDetails> resolved(final Storage storage,
            final Location root, final DeltaCoordinator coordinator, final String id, final Prepared prepared) {
        return Malformed.capture(() -> {
            final var log = new DeltaLog(storage, root);
            final var taken = Long.parseLong(prepared.location().name().split("\\.")[0]);
            final var directory = Malformed.unwrap(root.child("_delta_log"));
            for (final var version : Malformed.unwrap(log.versions())) {
                if (version < taken) {
                    continue;
                }
                final var carried = new boolean[1];
                Replay.commit(storage, Malformed.unwrap(directory.child(Replay.name(version))), line -> {
                    if (!line.isBlank() && Actions.object(line).get("txn") instanceof Map<?, ?> txn
                            && Actions.transaction(txn).app().equals(id)) {
                        carried[0] = true;
                    }
                });
                if (carried[0]) {
                    return Optional.<DeltaParticipant>empty();
                }
            }
            final var actions = new ArrayList<Action>();
            Replay.commit(storage, prepared.staged(), line -> {
                if (line.isBlank()) {
                    return;
                }
                // Actions.read passes over txn and domainMetadata: the transaction's txn is added again by prepare.
                final var object = Actions.object(line);
                if (object.get("domainMetadata") instanceof Map<?, ?> domain) {
                    final var fields = Actions.domain(domain);
                    actions.add(new Domain((String) fields.get("domain"), (String) fields.get("configuration"),
                            Boolean.TRUE.equals(fields.get("removed"))));
                } else {
                    Actions.read(object).ifPresent(actions::add);
                }
            });
            final var pin = Malformed.unwrap(log.snapshot(taken - 1, null));
            return Optional.of(new DeltaParticipant(storage, root, coordinator, id, pin, actions, List.of(),
                    List.of(), false, false));
        });
    }

    /**
     * The version the commit was prepared for, or -1 before {@link #prepare} voted yes.
     *
     * @return the version
     */
    public long version() {
        return version;
    }

    @Override
    public String key() {
        return root.toString();
    }

    /**
     * Checks every staged file exists (MISSING when one is gone), runs the conflict rule against the pin with every
     * statement's footprint (CONFLICT "Transaction T aborted: a commit ... since the transaction read L"), and prepares
     * the commit of the next version: a {@code commitInfo} naming the transaction, a {@code txn} action with the
     * transaction as its {@code appId}, then the actions.
     */
    @Override
    public Result<Void, ErrorDetails> prepare() {
        return Malformed.capture(() -> {
            for (final var file : written) {
                if (Malformed.unwrap(storage.stat(file)).isEmpty()) {
                    throw new Malformed(new ErrorDetails(Kind.MISSING, "A file transaction " + id + " staged in "
                            + root + " is gone: " + file));
                }
            }
            final var log = new DeltaLog(storage, root);
            if (check) {
                final var why = Malformed.unwrap(Conflicts.check(log, pin, actions, footprints));
                if (why.isPresent()) {
                    throw new Malformed(new ErrorDetails(Kind.CONFLICT, "Transaction " + id + " aborted: a commit "
                            + why.get() + " since the transaction read " + root));
                }
            }
            log.refresh();
            final var versions = Malformed.unwrap(log.versions());
            final var next = versions.isEmpty() ? 0L : versions.getLast() + 1;
            final var info = new LinkedHashMap<String, Object>();
            info.put("operation", "TRANSACTION");
            info.put("transaction", id);
            info.put("isBlindAppend", blind);
            final var all = new ArrayList<Action>();
            all.add(new Transaction(id, 0, System.currentTimeMillis()));
            all.addAll(actions);
            prepared = Malformed.unwrap(coordinator.prepare(log, next, info, all, id));
            version = next;
            return null;
        });
    }

    @Override
    public Result<Void, ErrorDetails> commit() {
        if (prepared == null) {
            return Result.fail(Kind.INVALID, "The commit of " + root + " is not prepared");
        }
        final var outcome = prepared.commit();
        if (outcome.ok()) {
            Participant.clear(stale);
        }
        return outcome;
    }

    /**
     * Aborts the prepared commit, those a rebase left, and deletes every file staged: IO naming those that could not
     * be.
     */
    @Override
    public Result<Void, ErrorDetails> abort() {
        if (prepared != null) {
            final var aborted = prepared.abort();
            if (!aborted.ok()) {
                return aborted;
            }
        }
        Participant.clear(stale);
        final var failed = new ArrayList<String>();
        for (final var file : written) {
            final var deleted = storage.delete(file);
            if (!deleted.ok() && deleted.error().kind() != Kind.MISSING) {
                failed.add(file + " (" + deleted.error().message() + ")");
            }
        }
        if (!failed.isEmpty()) {
            return Result.fail(Kind.IO, "Transaction " + id + " could not delete what it staged in " + root + ": "
                    + String.join("; ", failed));
        }
        return Result.ok(null);
    }

    @Override
    public Result<Boolean, ErrorDetails> committed() {
        return prepared == null ? Result.ok(false) : prepared.committed();
    }

    @Override
    public Result<Void, ErrorDetails> release() {
        return prepared == null ? Result.ok(null) : Commits.Holding.released(prepared);
    }

    @Override
    public Result<Void, ErrorDetails> rebase() {
        final var old = prepared;
        if (old == null) {
            return prepare();
        }
        final var first = version;
        prepared = null;
        final var outcome = Participant.rebased(old, this::prepare, () -> {
            prepared = old;
            version = first;
        });
        if (outcome.ok()) {
            stale.add(old);
        }
        return outcome;
    }

    @Override
    public Map<String, Object> record() {
        final var record = new LinkedHashMap<String, Object>();
        record.put("key", key());
        record.put("kind", "delta");
        record.put("backend", Coordinators.describe(coordinator));
        if (prepared != null) {
            record.put("token", prepared.token());
        }
        return record;
    }
}

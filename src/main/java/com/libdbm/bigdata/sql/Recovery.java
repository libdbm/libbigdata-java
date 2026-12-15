package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.delta.DeltaCoordinator;
import com.libdbm.bigdata.format.delta.DeltaLog;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.internal.Commits;
import com.libdbm.bigdata.format.delta.internal.Coordinators;
import com.libdbm.bigdata.format.delta.internal.DeltaParticipant;
import com.libdbm.bigdata.format.iceberg.IcebergBackend;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.internal.Backends;
import com.libdbm.bigdata.format.iceberg.internal.IcebergParticipant;
import com.libdbm.bigdata.scan.internal.Participant;
import com.libdbm.bigdata.storage.Decision;
import com.libdbm.bigdata.storage.Entry;
import com.libdbm.bigdata.storage.LocalCatalog;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Logged;
import com.libdbm.bigdata.storage.Prepared;
import com.libdbm.bigdata.storage.Resolution;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.StorageTransactionLog;
import com.libdbm.bigdata.storage.TransactionLog;
import com.libdbm.bigdata.storage.internal.Commits.Holding;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Finishes or undoes what an engine left in its transaction log, as the Dart library's engine does: a committed
 * transaction is rolled forward, one undecided past its lease is aborted, and an aborted one is undone, each through
 * the coordinator or backend its record names, rebuilt, or the engine's own for a custom one. One undecided within its
 * lease is left alone: it may still be preparing. Passes run one at a time, so the one an engine starts when it opens
 * and the ones it is asked for never roll a table forward concurrently.
 */
final class Recovery {

    private static final Logger LOGGER = LoggerFactory.getLogger(Recovery.class);
    private static final Duration COMPACTION = Duration.ofHours(1);

    private final TransactionLog log;
    private final EngineOptions options;
    private final ReentrantLock passes = new ReentrantLock(true);
    // Set by dispose: a pass takes on no more of the log.
    private volatile boolean closing;
    // When a pass last compacted the log, or null.
    private Instant compacted;

    Recovery(final TransactionLog log, final EngineOptions options) {
        this.log = log;
        this.options = options;
    }

    /**
     * Stops the pass running after the transaction it is on, and every later one.
     */
    void close() {
        closing = true;
    }

    /**
     * One pass over the log, once the pass before it ends, which at most once an hour also removes the tombstones of
     * transactions finished long ago from a {@link StorageTransactionLog}. A transaction that cannot be recovered now
     * is logged and left for the next pass.
     *
     * @return Ok, or the failure reading the log
     */
    Result<Void, ErrorDetails> pass() {
        passes.lock();
        try {
            final var now = options.clock().instant();
            if (log instanceof StorageTransactionLog storage && (compacted == null || !now.isBefore(compacted.plus(
                    COMPACTION)))) {
                compacted = now;
                final var compaction = storage.compact();
                if (!compaction.ok()) {
                    LOGGER.warn("Recovery could not compact the transaction log: {}", compaction.error().message());
                }
            }
            final List<Logged> listed = new ArrayList<>();
            try (var pending = log.pending()) {
                for (final var result : (Iterable<Result<Logged, ErrorDetails>>) pending::iterator) {
                    if (!result.ok()) {
                        LOGGER.warn("Recovery could not read the transaction log: {}", result.error().message());
                        return result.cast();
                    }
                    listed.add(result.value());
                }
            }
            for (final var logged : listed) {
                if (closing) {
                    break;
                }
                final var outcome = Malformed.caught(() -> recover(logged));
                if (!outcome.ok()) {
                    LOGGER.warn("Transaction {} is left for a later recovery: {}", logged.id(), outcome.error()
                            .message());
                }
            }
            return Result.ok(null);
        } finally {
            passes.unlock();
        }
    }

    private Result<Void, ErrorDetails> recover(final Logged logged) {
        var decision = logged.decision().orElse(null);
        var current = logged;
        if (decision == null) {
            final var lease = logged.lease();
            if (lease.isEmpty() || lease.get().isAfter(options.clock().instant())) {
                return Result.ok(null);
            }
            decision = Malformed.unwrap(log.decide(logged.id(), Decision.ABORTED));
            // Committed after it was listed: read it again, with the prepared record it wrote before its decision.
            if (decision == Decision.COMMITTED) {
                final var reread = reread(logged.id());
                if (reread.isEmpty()) {
                    return Result.ok(null);
                }
                current = reread.get();
            }
        }
        return decision == Decision.COMMITTED ? forward(current) : undo(logged);
    }

    /**
     * Transaction {@code id} as the log holds it now, or empty once it is finished.
     */
    private Optional<Logged> reread(final String id) {
        try (var pending = log.pending()) {
            for (final var result : (Iterable<Result<Logged, ErrorDetails>>) pending::iterator) {
                final var logged = Malformed.unwrap(result);
                if (logged.id().equals(id)) {
                    return Optional.of(logged);
                }
            }
        }
        return Optional.empty();
    }

    /**
     * Rolls the committed transaction {@code logged} forward: under its locks, each prepared write not yet applied is
     * resumed from its token, through the backend its record names, and committed, or carried out as it was resolved;
     * then the record is finished, which frees the locks. A table whose version a commit made outside the log took is
     * blocked, and left until it is resolved, unless a later version already holds the transaction (a crash after a
     * rebase): recovery has no footprints to run the conflict rule with.
     *
     * @param logged the transaction
     * @return Ok, CORRUPT when it is committed with no prepared record, or the failure
     */
    Result<Void, ErrorDetails> forward(final Logged logged) {
        return Malformed.caught(() -> {
            final var id = logged.id();
            if (logged.prepared().isEmpty()) {
                return Result.fail(Kind.CORRUPT, "Transaction " + id + " is committed with no prepared record");
            }
            final var entries = entries(logged.prepared().get(), "participants");
            Malformed.unwrap(log.lock(id, entries.stream().map(entry -> (String) entry.get("key")).toList()));
            var finished = true;
            for (final var entry : entries) {
                final var key = (String) entry.get("key");
                if (logged.applied().contains(key) || entry.get("token") == null) {
                    continue;
                }
                final var resolution = logged.resolved().get(key);
                if (resolution != null) {
                    settle(id, entry, resolution, logged.intent());
                } else if (logged.blocked().contains(key)) {
                    finished = false;
                    continue;
                } else {
                    final var prepared = resume(entry);
                    final var committed = prepared.commit();
                    if (!committed.ok() && committed.error().kind() == Kind.CONFLICT) {
                        if (checked(id, entry, prepared).isPresent()) {
                            free(id, key, prepared);
                            Malformed.unwrap(log.block(id, key));
                            LOGGER.warn("Transaction {} is committed, but a commit made outside the transaction log "
                                    + "took the version of {}; it is blocked until it is resolved with "
                                    + "SQLEngine.resolve", id, key);
                            finished = false;
                            continue;
                        }
                        // A rebase committed it at a later version.
                        Malformed.unwrap(prepared.abort());
                        unstage(id, entry);
                    } else if (!committed.ok()) {
                        free(id, key, prepared);
                        return committed;
                    }
                }
                Malformed.unwrap(log.applied(id, key));
            }
            if (finished) {
                Malformed.unwrap(log.finish(id));
            }
            return Result.ok(null);
        });
    }

    /**
     * Resolves the table {@code key} that a commit made outside the log blocked in the committed transaction
     * {@code id}: a {@link Resolution#COMMIT} is tried first, so one the table refuses records nothing; then the
     * resolution is recorded, the first recorded holding, and carried out.
     *
     * @return Ok, or the failure
     */
    Result<Void, ErrorDetails> resolve(final String id, final String key, final Resolution resolution) {
        return Malformed.caught(() -> {
            if (resolution == Resolution.COMMIT) {
                attempt(id, key);
            }
            Malformed.unwrap(log.resolve(id, key, resolution));
            final var logged = reread(id);
            if (logged.isPresent()) {
                Malformed.unwrap(forward(logged.get()));
            }
            return Result.ok(null);
        });
    }

    /**
     * Prepares the commit of the blocked table {@code key} of transaction {@code id} over the table as it is, and
     * undoes it: a failure when the table refuses it. Nothing when {@code key} is not blocked, or already resolved.
     */
    private void attempt(final String id, final String key) {
        final var found = reread(id);
        if (found.isEmpty()) {
            return;
        }
        final var logged = found.get();
        if (!logged.blocked().contains(key) || logged.resolved().containsKey(key)) {
            return;
        }
        for (final var entry : entries(logged.prepared().orElse(Map.of()), "participants")) {
            if (!key.equals(entry.get("key"))) {
                continue;
            }
            final var prepared = resume(entry);
            final var participant = checked(id, entry, prepared);
            if (participant.isEmpty()) {
                free(id, key, prepared);
                return;
            }
            Malformed.unwrap(Participant.rebased(prepared, participant.get()::prepare, () -> {
            }));
            Malformed.unwrap(participant.get().abort());
        }
    }

    /**
     * Carries out {@code resolution} of the blocked table {@code entry} of transaction {@code id}: COMMIT writes its
     * change at the table's next version, unless a version already holds it; ABANDON deletes the data files the
     * transaction staged in it, as {@code intent} lists them. Either aborts its prepared write, which clears a
     * registry's reservation, and deletes every staged object named for {@code id} where its commit goes.
     */
    private void settle(final String id, final Map<String, Object> entry, final Resolution resolution,
            final Map<String, Object> intent) {
        final var prepared = resume(entry);
        if (resolution == Resolution.COMMIT) {
            final var participant = checked(id, entry, prepared);
            if (participant.isPresent()) {
                // Its staged object is kept until the new commit lands.
                Malformed.unwrap(Participant.rebased(prepared, participant.get()::prepare, () -> {
                }));
                Malformed.unwrap(participant.get().commit());
            }
        } else {
            final var location = Malformed.unwrap(Location.parse((String) entry.get("key")));
            for (final var path : strings(intent.get("written"))) {
                final var file = Malformed.unwrap(Location.parse(path));
                if (location.within(file).isPresent()) {
                    Malformed.unwrap(storage(file).delete(file));
                }
            }
        }
        Malformed.unwrap(prepared.abort());
        unstage(id, entry);
    }

    /**
     * The participant that commits {@code prepared} over a commit made outside the log that took its version, without
     * the conflict rule; empty when the table already holds it. What the backend holds for {@code prepared} is freed
     * when the table cannot be read.
     */
    private Optional<? extends Participant> checked(final String id, final Map<String, Object> entry,
            final Prepared prepared) {
        final var location = Malformed.unwrap(Location.parse((String) entry.get("key")));
        final var storage = storage(location);
        final var owner = prepared.token().get("id") instanceof String text ? text : "";
        final Result<? extends Optional<? extends Participant>, ErrorDetails> over = switch (String
                .valueOf(entry.get("kind"))) {
            case "delta" -> DeltaParticipant.resolved(storage, location, coordinator(entry, storage, location), owner,
                    prepared);
            case "iceberg" -> IcebergParticipant.resolved(storage, location, backend(entry, storage), iceberg(),
                    owner, prepared, token(entry));
            default -> Result.<Optional<Participant>>fail(Kind.CORRUPT, "A participant of kind "
                    + entry.get("kind") + " has no versions to take");
        };
        if (!over.ok()) {
            free(id, (String) entry.get("key"), prepared);
        }
        return Malformed.unwrap(over);
    }

    /**
     * Frees what the backend holds for {@code prepared} (a lock, a reservation), its commit left to recovery or a
     * resolve.
     */
    private static void free(final String id, final String key, final Prepared prepared) {
        final var released = Holding.released(prepared);
        if (!released.ok()) {
            LOGGER.warn("Transaction {} could not free what the backend holds for {}: {}", id, key, released.error()
                    .message());
        }
    }

    /**
     * Undoes the aborted transaction {@code logged}: each prepared write in its record is resumed and aborted; with no
     * prepared record, each target's staged object is found by its name and deleted, and a registry's reservation for
     * it cleared; the data files it staged are deleted; then the record is finished, which frees the locks.
     */
    private Result<Void, ErrorDetails> undo(final Logged logged) {
        final var id = logged.id();
        if (logged.prepared().isPresent()) {
            for (final var entry : entries(logged.prepared().get(), "participants")) {
                if (entry.get("token") != null) {
                    Malformed.unwrap(resume(entry).abort());
                }
            }
        } else {
            for (final var entry : entries(logged.intent(), "targets")) {
                unstage(id, entry);
            }
        }
        for (final var path : strings(logged.intent().get("written"))) {
            final var location = Malformed.unwrap(Location.parse(path));
            Malformed.unwrap(storage(location).delete(location));
        }
        return log.finish(id);
    }

    /**
     * The prepared write {@code entry} records, resumed from its token through the backend it names: a built-in one
     * rebuilt, a custom one this engine's.
     */
    private Prepared resume(final Map<String, Object> entry) {
        final var location = Malformed.unwrap(Location.parse((String) entry.get("key")));
        final var storage = storage(location);
        return Malformed.unwrap(switch (String.valueOf(entry.get("kind"))) {
            case "delta" -> coordinator(entry, storage, location).resume(new DeltaLog(storage, location), token(
                    entry));
            case "iceberg" -> backend(entry, storage).resume(storage, location, token(entry));
            case "file" -> storage.resume(token(entry));
            default -> Result.<Prepared>fail(Kind.CORRUPT, "An unknown participant kind: " + entry
                    .get("kind"));
        });
    }

    /**
     * Deletes what transaction {@code id} may have staged for the target {@code entry} before its prepared record was
     * written: the staged objects named for {@code id} where its commit goes, and a registry's reservation of it.
     */
    private void unstage(final String id, final Map<String, Object> entry) {
        final var location = Malformed.unwrap(Location.parse((String) entry.get("key")));
        final var storage = storage(location);
        final var folder = switch (String.valueOf(entry.get("kind"))) {
            case "delta" -> Malformed.unwrap(location.child("_delta_log"));
            case "iceberg" -> Malformed.unwrap(location.child("metadata"));
            default -> location.parent();
        };
        final var suffix = "." + id + ".staged";
        final List<Location> found = new ArrayList<>();
        try (var listed = storage.list(folder)) {
            for (final var result : (Iterable<Result<Entry, ErrorDetails>>) listed::iterator) {
                if (!result.ok() && result.error().kind() == Kind.MISSING) {
                    return;
                }
                final var file = Malformed.unwrap(result).location();
                if (file.name().endsWith(suffix)) {
                    found.add(file);
                }
            }
        }
        for (final var file : found) {
            Malformed.unwrap(storage.delete(file));
        }
        final var registry = registry(entry.get("backend"));
        if (registry != null) {
            final var key = location.toString();
            Malformed.unwrap(new LocalCatalog(Malformed.unwrap(Location.parse(registry))).guarded(key,
                    transaction -> {
                        if (transaction.reservation(key).filter(held -> held.id().equals(id)).isPresent()) {
                            transaction.unreserve(key);
                        }
                        return Result.ok(null);
                    }));
        }
    }

    /**
     * The registry a described backend reserves in, its own or one it wraps, or null.
     */
    private static String registry(final Object described) {
        if (described instanceof Map<?, ?> map) {
            if (map.get("registry") instanceof String registry) {
                return registry;
            }
            return registry(map.get("inner"));
        }
        return null;
    }

    /**
     * The coordinator {@code entry} names, rebuilt; a custom one is this engine's.
     */
    private DeltaCoordinator coordinator(final Map<String, Object> entry, final Storage storage,
            final Location root) {
        return Coordinators.rebuild(described(entry)).orElseGet(() -> {
            final var builder = options.context().find(DeltaOptions.class).orElse(DeltaOptions.defaults())
                    .toBuilder();
            options.context().find(DeltaCoordinator.class).ifPresent(builder::coordinator);
            return new Commits(storage, root, builder.build()).coordinator();
        });
    }

    /**
     * The backend {@code entry} names, rebuilt; a custom one is this engine's.
     */
    private IcebergBackend backend(final Map<String, Object> entry, final Storage storage) {
        return Backends.rebuild(described(entry)).orElseGet(() -> Backends.of(iceberg(), storage));
    }

    /**
     * The engine's Iceberg options, with its backend.
     */
    private IcebergOptions iceberg() {
        final var builder = options.context().find(IcebergOptions.class).orElse(IcebergOptions.defaults())
                .toBuilder();
        options.context().find(IcebergBackend.class).ifPresent(builder::backend);
        return builder.build();
    }

    private static Map<?, ?> described(final Map<String, Object> entry) {
        return entry.get("backend") instanceof Map<?, ?> map ? map : Map.of();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> token(final Map<String, Object> entry) {
        return (Map<String, Object>) entry.get("token");
    }

    /**
     * The participants a record lists under {@code name}.
     */
    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> entries(final Map<String, Object> record, final String name) {
        return record.get(name) instanceof List<?> list ? list.stream().map(entry -> (Map<String, Object>) entry)
                .toList() : List.of();
    }

    private static List<String> strings(final Object value) {
        return value instanceof List<?> list ? list.stream().map(String.class::cast).toList() : List.of();
    }

    /**
     * The mounted storage of {@code location}: the mount of its scheme whose root holds it, else the first mount of
     * its scheme.
     */
    private Storage storage(final Location location) {
        final var mounted = options.mounts().stream().filter(mount -> mount.root().scheme().equals(location
                .scheme())).toList();
        if (mounted.isEmpty()) {
            throw new Malformed(new ErrorDetails(Kind.DENIED, location + " names no mounted storage"));
        }
        return mounted.stream().filter(mount -> mount.root().within(location).isPresent()).findFirst().orElse(
                mounted.getFirst()).storage();
    }
}

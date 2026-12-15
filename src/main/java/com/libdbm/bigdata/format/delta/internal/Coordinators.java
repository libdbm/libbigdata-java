package com.libdbm.bigdata.format.delta.internal;

import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Backoff;
import com.libdbm.bigdata.format.delta.DeltaCoordinator;
import com.libdbm.bigdata.format.delta.DeltaLog;
import com.libdbm.bigdata.storage.LocalCatalog;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Pending;
import com.libdbm.bigdata.storage.Prepared;
import com.libdbm.bigdata.storage.internal.Commits;
import com.libdbm.bigdata.storage.internal.StorageInternals;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;

/**
 * The three commit loops behind {@link DeltaCoordinator}.
 */
public final class Coordinators {

    private static final Logger LOGGER = LoggerFactory.getLogger(Coordinators.class);

    /**
     * The retries of a rebuilt filesystem coordinator: the options' default.
     */
    private static final int RETRIES = 16;

    private Coordinators() {
    }

    /**
     * {@code coordinator} as a transaction's records name it, as the Dart library names it: a built-in coordinator by
     * its kind and what it holds ({@code filesystem}; {@code locked} with its {@code timeout} in milliseconds, or null,
     * and its {@code inner}; {@code catalog} with its {@code registry} and {@code inner}), so recovery resumes a
     * prepared commit through the same one; any other as {@code custom}.
     *
     * @param coordinator the coordinator
     * @return its description
     */
    public static Map<String, Object> describe(final DeltaCoordinator coordinator) {
        final var described = new LinkedHashMap<String, Object>();
        switch (coordinator) {
            case Filesystem ignored -> described.put("name", "filesystem");
            case Locked(var inner, var timeout) -> {
                described.put("name", "locked");
                described.put("timeout", timeout == null ? null : timeout.toMillis());
                described.put("inner", describe(inner));
            }
            case Catalog(var catalog, var inner, var ignored) -> {
                described.put("name", "catalog");
                described.put("registry", catalog.registry().toString());
                described.put("inner", describe(inner));
            }
            default -> described.put("name", "custom");
        }
        return described;
    }

    /**
     * The built-in coordinator {@code described} names ({@link #describe}), with the default retries and reservation
     * wait; empty for a {@code custom} one, one that holds one, or a description this library does not read.
     *
     * @param described the description
     * @return the coordinator, or empty
     */
    public static Optional<DeltaCoordinator> rebuild(final Map<?, ?> described) {
        final var inner = described.get("inner") instanceof Map<?, ?> map ? rebuild(map)
                : Optional.<DeltaCoordinator>empty();
        final var name = described.get("name");
        if ("filesystem".equals(name)) {
            return Optional.of(DeltaCoordinator.filesystem(RETRIES));
        }
        if ("locked".equals(name) && described.containsKey("timeout")) {
            final var timeout = described.get("timeout");
            if (timeout == null) {
                return inner.map(held -> DeltaCoordinator.locked(held, null));
            }
            if (timeout instanceof Number millis) {
                return inner.map(held -> DeltaCoordinator.locked(held, Duration.ofMillis(millis.longValue())));
            }
        }
        if ("catalog".equals(name) && described.get("registry") instanceof String registry
                && Location.parse(registry) instanceof Ok<Location, ErrorDetails>(var location)) {
            return inner.map(held -> DeltaCoordinator.catalog(new LocalCatalog(location), held));
        }
        return Optional.empty();
    }

    /**
     * UNSUPPORTED for a coordinator relying on {@code what} the local filesystem provides.
     */
    private static Result<Long, ErrorDetails> unsupported(final String what, final DeltaLog log) {
        return Result.err(refused(what, log));
    }

    /**
     * The UNSUPPORTED failure of a coordinator relying on {@code what} the local filesystem provides.
     */
    private static ErrorDetails refused(final String what, final DeltaLog log) {
        return new ErrorDetails(Kind.UNSUPPORTED, "Delta commit coordination by " + what + " needs a local table; "
                + log.root() + " is on " + log.storage().scheme() + " storage");
    }

    /**
     * The lock file of the table {@code log} keeps.
     */
    private static Location lock(final DeltaLog log) {
        return log.root().child("_delta_log").value().child("_commit.lock").value();
    }

    /**
     * The INDETERMINATE failure of a commit of {@code version} whose registry record failed after it landed.
     */
    private static ErrorDetails indeterminate(final long version, final ErrorDetails cause) {
        return new ErrorDetails(Kind.INDETERMINATE, "Delta commit " + version + " outcome indeterminate: the commit "
                + "may have landed (staged files retained; resolve the log before any cleanup)", cause);
    }

    /**
     * The filesystem loop: refresh, next version, build, publish, retrying a lost race
     * after a full-jitter backoff.
     *
     * @param retries how many lost races are retried
     */
    public record Filesystem(int retries) implements DeltaCoordinator {

        private static Result<List<Long>, ErrorDetails> versions(final DeltaLog log) {
            return log.exists().then(present -> present ? log.versions() : Result.ok(List.of()));
        }

        @Override
        public Result<Long, ErrorDetails> commit(final DeltaLog log, final DeltaCoordinator.Build build,
                final String label) {
            for (var attempt = 0;; attempt++) {
                log.refresh();
                final var existing = versions(log);
                if (!(existing instanceof Ok<List<Long>, ErrorDetails>(var listed))) {
                    return existing.cast();
                }
                final var version = listed.isEmpty() ? 0L : listed.getLast() + 1;
                // The build re-derives the actions for this version on every attempt; its failure (a schema
                // mismatch, a stale basis) is not retried.
                final var actions = build.actions(version);
                if (!(actions instanceof Ok<List<DeltaLog.Action>, ErrorDetails>(var built))) {
                    return actions.cast();
                }
                final var outcome = log.commit(version, built);
                if (!(outcome instanceof Err<Long, ErrorDetails>(var conflict)) || conflict.kind() != Kind.CONFLICT) {
                    return outcome;
                }
                if (attempt >= retries) {
                    return Result.fail(Kind.CONFLICT, "Delta " + label + " aborted after " + retries
                            + " commit conflicts on " + log.root() + "; the last: " + conflict.message());
                }
                LOGGER.info("Delta {} on {}: version {} lost a commit race, retrying (attempt {} of {})", label,
                        log.root(), version, attempt + 1, retries);
                try {
                    Thread.sleep(Backoff.delay(attempt, ThreadLocalRandom.current()));
                } catch (final InterruptedException error) {
                    Thread.currentThread().interrupt();
                    return Result.fail(Kind.CONFLICT, "Delta " + label + " on " + log.root()
                            + " interrupted while retrying a lost commit race; the last: " + conflict.message(), error);
                }
            }
        }

        @Override
        public Result<Prepared, ErrorDetails> prepare(final DeltaLog log, final long version,
                final Map<String, Object> info, final List<DeltaLog.Action> actions, final String id) {
            log.refresh();
            final var existing = versions(log);
            if (!(existing instanceof Ok<List<Long>, ErrorDetails>(var listed))) {
                return existing.cast();
            }
            final var next = listed.isEmpty() ? 0L : listed.getLast() + 1;
            if (version != next) {
                return Result.fail(Kind.CONFLICT, "Delta version " + version + " of " + log.root()
                        + " is not its next, " + next);
            }
            final var file = log.root().child("_delta_log").value().child(Replay.name(version)).value();
            final var pending = log.storage().prepare(file, id, true);
            if (!(pending instanceof Ok<Pending, ErrorDetails>(var output))) {
                return pending.cast();
            }
            try (output) {
                final var written = output.write(Actions.commit(info, actions));
                return written.ok() ? output.stage().map(prepared -> logged(log, prepared)) : written.cast();
            }
        }

        @Override
        public Result<Prepared, ErrorDetails> resume(final DeltaLog log, final Map<String, Object> token) {
            return log.storage().resume(token).map(prepared -> logged(log, prepared));
        }

        /**
         * {@code prepared}, whose commit makes {@code log} list its versions again.
         */
        private static Prepared logged(final DeltaLog log, final Prepared prepared) {
            return new Commits.Holding(prepared, inner -> {
                final var outcome = inner.commit();
                log.refresh();
                return outcome;
            }, null, null, null);
        }
    }

    /**
     * The file lock loop: {@code inner} under the storage's lock on
     * {@code _delta_log/_commit.lock}.
     *
     * @param inner   the coordinator run under the lock
     * @param timeout how long to wait for the lock, or null for as long as it takes
     */
    public record Locked(DeltaCoordinator inner, Duration timeout) implements DeltaCoordinator {

        @Override
        public Result<Long, ErrorDetails> commit(final DeltaLog log, final DeltaCoordinator.Build build,
                final String label) {
            if (!(log.storage() instanceof LocalStorage)) {
                return unsupported("a file lock", log);
            }
            return StorageInternals.access().lock(lock(log), timeout, () -> inner.commit(log, build, label));
        }

        @Override
        public Result<Prepared, ErrorDetails> prepare(final DeltaLog log, final long version,
                final Map<String, Object> info, final List<DeltaLog.Action> actions, final String id) {
            return Commits.held(log.storage(), lock(log), () -> inner.prepare(log, version, info, actions, id),
                    refused("a file lock", log), timeout);
        }

        @Override
        public Result<Prepared, ErrorDetails> resume(final DeltaLog log, final Map<String, Object> token) {
            return Commits.held(log.storage(), lock(log), () -> inner.resume(log, token), refused("a file lock", log),
                    timeout);
        }
    }

    /**
     * The catalog loop: {@code inner} under {@code catalog}'s lock for the table,
     * the committed version recorded under the table's root.
     *
     * @param catalog the registry
     * @param inner   the coordinator run under the registry's lock
     * @param timeout how long to wait for another transaction's reservation of the table
     */
    public record Catalog(LocalCatalog catalog, DeltaCoordinator inner, Duration timeout)
            implements
                DeltaCoordinator {

        @Override
        public Result<Long, ErrorDetails> commit(final DeltaLog log, final DeltaCoordinator.Build build,
                final String label) {
            if (!(log.storage() instanceof LocalStorage)) {
                return unsupported("a local catalog", log);
            }
            // The registry is written after the body returns, so its failure lands after the commit has published:
            // the commit stands and only the pointer is unrecorded, so the writer must keep its staged files.
            return Commits.registered(catalog, log.root().toString(), () -> inner.commit(log, build, label), null,
                    Coordinators::indeterminate, timeout);
        }

        @Override
        public Result<Prepared, ErrorDetails> prepare(final DeltaLog log, final long version,
                final Map<String, Object> info, final List<DeltaLog.Action> actions, final String id) {
            return Commits.reserved(log.storage(), catalog, log.root().toString(),
                    () -> inner.prepare(log, version, info, actions, id), id, version,
                    refused("a local catalog", log), Coordinators::indeterminate, timeout, null);
        }

        /**
         * Resumes a commit this coordinator prepared, its reservation taken again: INVALID for a token without the
         * transaction and the version it reserved.
         */
        @Override
        public Result<Prepared, ErrorDetails> resume(final DeltaLog log, final Map<String, Object> token) {
            if (!(token.get("id") instanceof String id) || !(token.get("version") instanceof Number version)) {
                return Result.fail(Kind.INVALID, "Not a catalog-reserved commit's token: " + token);
            }
            return Commits.reserved(log.storage(), catalog, log.root().toString(), () -> inner.resume(log, token), id,
                    version.longValue(), refused("a local catalog", log), Coordinators::indeterminate, timeout, null);
        }
    }
}

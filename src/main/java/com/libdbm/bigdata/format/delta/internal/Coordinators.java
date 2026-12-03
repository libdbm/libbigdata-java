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
import com.libdbm.bigdata.storage.internal.StorageInternals;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The three commit loops behind {@link DeltaCoordinator}.
 */
public final class Coordinators {

    private static final Logger LOGGER = LoggerFactory.getLogger(Coordinators.class);

    private Coordinators() {
    }

    /**
     * UNSUPPORTED for a coordinator relying on {@code what} the local filesystem provides.
     */
    private static Result<Long, ErrorDetails> unsupported(final String what, final DeltaLog log) {
        return Result.fail(Kind.UNSUPPORTED, "Delta commit coordination by " + what + " needs a local table; "
                + log.root() + " is on " + log.storage().scheme() + " storage");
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
            final var lock = log.root().child("_delta_log").value().child("_commit.lock").value();
            return StorageInternals.access().lock(lock, timeout, () -> inner.commit(log, build, label));
        }
    }

    /**
     * The catalog loop: {@code inner} under {@code catalog}'s lock for the table,
     * the committed version recorded under the table's root.
     *
     * @param catalog the registry
     * @param inner   the coordinator run under the registry's lock
     */
    public record Catalog(LocalCatalog catalog, DeltaCoordinator inner) implements DeltaCoordinator {

        @Override
        public Result<Long, ErrorDetails> commit(final DeltaLog log, final DeltaCoordinator.Build build,
                final String label) {
            if (!(log.storage() instanceof LocalStorage)) {
                return unsupported("a local catalog", log);
            }
            final var key = log.root().toString();
            final var published = new AtomicLong(-1);
            final var recorded = catalog.guarded(key, transaction -> {
                final var outcome = inner.commit(log, build, label);
                if (outcome instanceof Ok<Long, ErrorDetails>(var value)) {
                    published.set(value);
                    transaction.put(key, value, null);
                }
                return outcome;
            });
            // The registry is written after the body returns, so its failure lands after the commit has published:
            // the commit stands and only the pointer is unrecorded, so the writer must keep its staged files.
            if (recorded instanceof Err<Long, ErrorDetails>(var error) && published.get() >= 0) {
                return Result.err(new ErrorDetails(Kind.INDETERMINATE, "Delta commit " + published.get()
                        + " outcome indeterminate: the commit may have landed (staged files retained; resolve the log "
                        + "before any cleanup)", error));
            }
            return recorded;
        }
    }
}

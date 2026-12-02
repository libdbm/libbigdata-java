package org.libdbm.bigdata.format.delta;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Result;
import org.libdbm.bigdata.format.delta.internal.Coordinators;
import org.libdbm.bigdata.storage.LocalCatalog;

import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * Who owns the next version of a Delta table. A coordinator picks the next
 * version, calls the {@link Build} step to derive the commit's actions for it, and publishes them through
 * {@link DeltaLog#commit}, which exactly one writer of a version wins.
 *
 * <p>The publish excludes this library's writers and any engine that writes the log create-if-absent; true
 * cross-engine compare-and-swap needs the caller's catalog service, and this interface is where one is injected: it
 * drives the same build step and installs the commit through its own fenced compare-and-swap.
 */
public interface DeltaCoordinator {

    /**
     * The default loop: refresh the listing, take the next version,
     * build, commit; a lost race backs off with full jitter and retries, up to {@code retries} times, then CONFLICT
     * "Delta &lt;label&gt; aborted after N commit conflicts on &lt;root&gt;; the last: ...".
     *
     * @param retries how many lost races are retried
     * @return the coordinator
     */
    static DeltaCoordinator filesystem(final int retries) {
        return new Coordinators.Filesystem(retries);
    }

    /**
     * {@code inner} run holding an exclusive lock on {@code _delta_log/_commit.lock} over the whole read, build and
     * publish: writers in separate processes on a lock-honoring filesystem, and the threads of this process, never
     * contend
     * for a version. UNSUPPORTED for a table off local storage.
     *
     * @param inner   the coordinator run under the lock
     * @param timeout how long to wait for the lock (TIMEOUT past it), or null to wait as long as it takes
     * @return the coordinator
     */
    static DeltaCoordinator locked(final DeltaCoordinator inner, final Duration timeout) {
        return new Coordinators.Locked(Objects.requireNonNull(inner, "inner"), timeout);
    }

    /**
     * {@code inner} run under {@code catalog}'s lock for the table, recording the committed version in the registry:
     * one registry coordinates Delta and Iceberg tables together
     * across processes. A registry failure after the publish is INDETERMINATE, since the commit landed. UNSUPPORTED
     * for a table off local storage.
     *
     * @param catalog the registry
     * @param inner   the coordinator run under the registry's lock
     * @return the coordinator
     */
    static DeltaCoordinator catalog(final LocalCatalog catalog, final DeltaCoordinator inner) {
        return new Coordinators.Catalog(Objects.requireNonNull(catalog, "catalog"),
                Objects.requireNonNull(inner, "inner"));
    }

    /**
     * Repeatedly picks the next version, calls {@code build} for it and publishes the actions, retrying a lost race.
     * A build failure is never retried.
     *
     * @param log   the table's log
     * @param build derives the commit's actions for a version
     * @param label names the operation in messages ({@code append}, {@code mutation})
     * @return the committed version; CONFLICT when the retries ran out; INDETERMINATE when the publish may have
     * landed (a writer keeps its staged files); TIMEOUT or IO; or what {@code build} failed with
     */
    Result<Long, ErrorDetails> commit(DeltaLog log, Build build, String label);

    /**
     * The build step of a commit: the actions for the version the coordinator picked.
     */
    @FunctionalInterface
    interface Build {

        /**
         * The commit's actions at {@code version}, derived afresh on every attempt, so a commit is tied to the
         * version, and the committed state, it reads.
         *
         * @param version the version being committed
         * @return the actions, or the failure that ends the commit
         */
        Result<List<DeltaLog.Action>, ErrorDetails> actions(long version);
    }
}

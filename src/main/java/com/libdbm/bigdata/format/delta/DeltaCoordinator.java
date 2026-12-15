package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.format.delta.internal.Coordinators;
import com.libdbm.bigdata.storage.LocalCatalog;
import com.libdbm.bigdata.storage.Prepared;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.internal.Commits;

import java.time.Duration;
import java.util.List;
import java.util.Map;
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
     * across processes. A registry failure after the publish is INDETERMINATE, since the commit landed. While another
     * transaction holds the table's reservation, the commit waits for it, for up to 30 seconds (TIMEOUT). UNSUPPORTED
     * for a table off local storage.
     *
     * @param catalog the registry
     * @param inner   the coordinator run under the registry's lock
     * @return the coordinator
     */
    static DeltaCoordinator catalog(final LocalCatalog catalog, final DeltaCoordinator inner) {
        return catalog(catalog, inner, Commits.TIMEOUT);
    }

    /**
     * {@link #catalog(LocalCatalog, DeltaCoordinator)}, waiting up to {@code timeout} for another transaction's
     * reservation of the table: one whose holder ended between prepare and commit stays until recovery resolves it,
     * so past {@code timeout} the commit is TIMEOUT, naming the holder.
     *
     * @param catalog the registry
     * @param inner   the coordinator run under the registry's lock
     * @param timeout how long to wait for another transaction's reservation (30 seconds by default)
     * @return the coordinator
     */
    static DeltaCoordinator catalog(final LocalCatalog catalog, final DeltaCoordinator inner,
            final Duration timeout) {
        return new Coordinators.Catalog(Objects.requireNonNull(catalog, "catalog"),
                Objects.requireNonNull(inner, "inner"), Objects.requireNonNull(timeout, "timeout"));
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
     * The commit of {@code version} with {@code actions}, staged as transaction {@code id}'s two-phase write
     * ({@link Storage#prepare}): nothing is at the version until the {@link Prepared} commits, and the coordinator
     * holds its lock or reservation of the table from now until it commits or aborts. The built-in coordinators
     * prepare; any other is UNSUPPORTED unless it overrides this.
     *
     * @param log     the table's log
     * @param version the version to commit, the table's next
     * @param info    the {@code commitInfo} fields written beside the commit time
     * @param actions the commit's actions
     * @param id      the transaction, which names the staged write
     * @return the prepared commit, or the failure: CONFLICT for a version that is not the table's next ("Delta version
     * N of &lt;root&gt; is not its next, M"), the prepared commit failing with CONFLICT when the version is taken
     * since; UNSUPPORTED for a coordinator that cannot prepare, or a local-only one off local storage
     */
    default Result<Prepared, ErrorDetails> prepare(final DeltaLog log, final long version,
            final Map<String, Object> info, final List<DeltaLog.Action> actions, final String id) {
        return Result.fail(Kind.UNSUPPORTED, "This Delta commit coordinator cannot prepare a commit");
    }

    /**
     * The {@link Prepared} whose {@link Prepared#token} is {@code token}, given by this coordinator's
     * {@link #prepare} of a commit of {@code log}, as it was left: after a restart, its lock or reservation taken
     * again.
     *
     * @param log   the table's log
     * @param token the prepared commit's token
     * @return the prepared commit, or the failure: INVALID for a token this coordinator did not give; UNSUPPORTED for a
     * coordinator that cannot prepare
     */
    default Result<Prepared, ErrorDetails> resume(final DeltaLog log, final Map<String, Object> token) {
        return Result.fail(Kind.UNSUPPORTED, "This Delta commit coordinator cannot resume a prepared commit");
    }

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

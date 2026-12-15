package com.libdbm.bigdata.storage.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Backoff;
import com.libdbm.bigdata.storage.CatalogTransaction;
import com.libdbm.bigdata.storage.LocalCatalog;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Prepared;
import com.libdbm.bigdata.storage.Storage;

import java.security.SecureRandom;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.LongFunction;
import java.util.function.Supplier;

/**
 * The local fences that Delta's coordinators and Iceberg's backends share around a commit: the reservation of a table
 * in the catalog registry, and the OS file lock held from a prepare to its commit or abort.
 */
public final class Commits {

    /**
     * How long a registry commit or prepare waits by default for another transaction's reservation of its table.
     */
    public static final Duration TIMEOUT = Duration.ofSeconds(30);

    private static final SecureRandom RANDOM = new SecureRandom();

    private Commits() {
    }

    /**
     * Waits after {@code attempt} attempts for {@code holder}'s reservation of {@code key}, from {@code start}
     * ({@link System#nanoTime}). A holder that ended between prepare and commit leaves its reservation until recovery
     * resolves it, so a wait without a bound could be endless.
     *
     * @param key     the table key
     * @param holder  the transaction holding the reservation
     * @param attempt the attempts made so far
     * @param start   when the first attempt started
     * @param timeout how long to wait in all
     * @return null once it has waited, or an Err of kind TIMEOUT naming the holder past {@code timeout}, or of kind
     * CANCELLED when the wait is interrupted
     */
    public static ErrorDetails await(final String key, final String holder, final int attempt, final long start,
            final Duration timeout) {
        if (Duration.ofNanos(System.nanoTime() - start).compareTo(timeout) >= 0) {
            return new ErrorDetails(Kind.TIMEOUT, "The table " + key + " is reserved by transaction " + holder
                    + ", which neither committed nor aborted within " + timeout + ": recovery of that transaction "
                    + "clears its reservation");
        }
        try {
            Thread.sleep(Backoff.delay(attempt, RANDOM, 10, 500));
        } catch (final InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return new ErrorDetails(Kind.CANCELLED, "Interrupted waiting for the reservation of " + key);
        }
        return null;
    }

    /**
     * {@code commit}, run under {@code catalog}'s lock for the table {@code key}, which records the version it commits
     * and, when given, the pointer that names it. While another transaction holds {@code key}'s reservation, the
     * commit waits for it to be cleared, for up to {@code timeout}.
     *
     * <p>The registry is written after {@code commit} returns, so a failure to write it follows a publish. Reported
     * as it is, the writer would delete the staged files the published commit names; once the commit is published, a
     * later failure is {@code indeterminate} of the version and that failure instead: the table's own log or metadata
     * stays the truth, and the files are kept.
     *
     * @param catalog       the registry
     * @param key           the table key
     * @param commit        the read-build-publish step, giving the version it published
     * @param pointer       the metadata file that names a version, or null for none
     * @param indeterminate the failure to report when the registry is not written after a publish
     * @param timeout       how long to wait for another transaction's reservation
     * @return the version committed, or the failure: of kind TIMEOUT naming the holder of a reservation not cleared
     * in time
     */
    public static Result<Long, ErrorDetails> registered(final LocalCatalog catalog, final String key,
            final Supplier<Result<Long, ErrorDetails>> commit, final LongFunction<String> pointer,
            final BiFunction<Long, ErrorDetails, ErrorDetails> indeterminate, final Duration timeout) {
        final var start = System.nanoTime();
        for (var attempt = 0;; attempt++) {
            final var published = new long[]{-1};
            final var holder = new String[1];
            final var recorded = catalog.guarded(key, transaction -> {
                final var reservation = transaction.reservation(key);
                if (reservation.isPresent()) {
                    holder[0] = reservation.get().id();
                    return Result.ok(Optional.<Long>empty());
                }
                final var outcome = commit.get();
                if (outcome instanceof Ok<Long, ErrorDetails>(var version)) {
                    published[0] = version;
                    transaction.put(key, version, pointer == null ? null : pointer.apply(version));
                }
                return outcome.map(Optional::of);
            });
            if (!recorded.ok()) {
                return Result.err(published[0] >= 0 ? indeterminate.apply(published[0], recorded.error())
                        : recorded.error());
            }
            if (recorded.value().isPresent()) {
                return Result.ok(recorded.value().get());
            }
            final var error = await(key, holder[0], attempt, start, timeout);
            if (error != null) {
                return Result.err(error);
            }
        }
    }

    /**
     * A prepared write whose commit, abort and release run through the given steps, and whose token may be its own: a
     * coordinator's or backend's lock or reservation around the storage's {@code inner} write.
     */
    public static final class Holding implements Prepared {

        private final Prepared inner;
        private final Function<Prepared, Result<Void, ErrorDetails>> commit;
        private final Function<Prepared, Result<Void, ErrorDetails>> abort;
        private final Function<Prepared, Result<Void, ErrorDetails>> release;
        private final Map<String, Object> token;

        /**
         * {@code inner}, its steps run through the given ones.
         *
         * @param inner   the storage's write
         * @param commit  the commit, or null for {@code inner}'s
         * @param abort   the abort, or null for {@code inner}'s
         * @param release the release, or null for {@link #released} of {@code inner}
         * @param token   the token, or null for {@code inner}'s
         */
        public Holding(final Prepared inner, final Function<Prepared, Result<Void, ErrorDetails>> commit,
                final Function<Prepared, Result<Void, ErrorDetails>> abort,
                final Function<Prepared, Result<Void, ErrorDetails>> release, final Map<String, Object> token) {
            this.inner = inner;
            this.commit = commit == null ? Prepared::commit : commit;
            this.abort = abort == null ? Prepared::abort : abort;
            this.release = release == null ? Holding::released : release;
            this.token = token;
        }

        /**
         * {@code prepared}'s release: a holding's own, and nothing to free for a storage's write, which holds no lock.
         *
         * @param prepared the write
         * @return Ok, or the failure of the release
         */
        public static Result<Void, ErrorDetails> released(final Prepared prepared) {
            return prepared instanceof Holding holding ? holding.release() : Result.ok(null);
        }

        /**
         * Frees what the backend holds for the write until it commits or aborts, a lock or a reservation, and keeps
         * the staged object, which a record may still name.
         *
         * @return Ok, or the failure
         */
        public Result<Void, ErrorDetails> release() {
            return release.apply(inner);
        }

        @Override
        public Location location() {
            return inner.location();
        }

        @Override
        public Location staged() {
            return inner.staged();
        }

        @Override
        public Map<String, Object> token() {
            return token == null ? inner.token() : token;
        }

        @Override
        public Result<Void, ErrorDetails> commit() {
            return commit.apply(inner);
        }

        @Override
        public Result<Void, ErrorDetails> abort() {
            return abort.apply(inner);
        }

        @Override
        public Result<Boolean, ErrorDetails> committed() {
            return inner.committed();
        }
    }

    /**
     * {@code prepare}'s write, holding the exclusive OS file lock at {@code lock} from now until it commits or aborts:
     * the lock a plain locked commit takes, so such a commit waits. A process that ends releases it, and so does a
     * {@code prepare} that fails or throws. A commit that fails keeps the lock for recovery; one that throws frees
     * it, as an abort or a release always does.
     *
     * @param storage     the table's storage
     * @param lock        the lock file
     * @param prepare     the prepare to run under the lock
     * @param unsupported the failure for a table on any storage but local
     * @param timeout     how long to wait for the lock; null to wait as long as it takes
     * @return the write, or the failure: of kind TIMEOUT when the lock was not taken in time
     */
    public static Result<Prepared, ErrorDetails> held(final Storage storage, final Location lock,
            final Supplier<Result<Prepared, ErrorDetails>> prepare, final ErrorDetails unsupported,
            final Duration timeout) {
        if (!(storage instanceof LocalStorage)) {
            return Result.err(unsupported);
        }
        final var taken = StorageInternals.access().hold(lock, timeout);
        if (!(taken instanceof Ok<Hold, ErrorDetails>(var hold))) {
            return taken.cast();
        }
        final Result<Prepared, ErrorDetails> prepared;
        try {
            prepared = prepare.get();
        } catch (final RuntimeException error) {
            hold.close();
            throw error;
        }
        if (!prepared.ok()) {
            hold.close();
            return prepared;
        }
        return Result.ok(new Holding(prepared.value(), inner -> {
            final Result<Void, ErrorDetails> outcome;
            try {
                outcome = inner.commit();
            } catch (final RuntimeException error) {
                hold.close();
                throw error;
            }
            if (outcome.ok()) {
                hold.close();
            }
            return outcome;
        }, inner -> {
            try {
                return inner.abort();
            } finally {
                hold.close();
            }
        }, inner -> {
            try {
                return Holding.released(inner);
            } finally {
                hold.close();
            }
        }, null));
    }

    /**
     * Whether {@code key}'s recorded version is below {@code version}: the compare-and-swap that keeps a resumed
     * commit from recording a version older than one recorded since.
     */
    private static boolean below(final CatalogTransaction transaction, final String key, final long version) {
        return transaction.version(key).orElse(-1L) < version;
    }

    /**
     * {@code prepare}'s write of {@code version} of the table {@code key}, holding its reservation in {@code catalog}
     * for transaction {@code id} until it commits or aborts: a commit through the registry to the table waits for it,
     * and a process that ends leaves it for recovery. A reservation by another transaction is waited for, for up to
     * {@code timeout}. A {@code prepare} that fails or throws clears the reservation. The commit records
     * {@code version}, and the pointer that names it when given, clearing the reservation; a failure to record it
     * after the commit is {@code indeterminate}. When the registry already records {@code version} or a later one, as
     * for a commit resumed after another writer moved on, nothing is reserved and the commit records nothing.
     *
     * @param storage       the table's storage
     * @param catalog       the registry
     * @param key           the table key
     * @param prepare       the prepare to run holding the reservation
     * @param id            the transaction
     * @param version       the version the write commits
     * @param unsupported   the failure for a table on any storage but local
     * @param indeterminate the failure to report when the registry is not written after the commit
     * @param timeout       how long to wait for another transaction's reservation
     * @param pointer       the metadata file that names a version, or null for none
     * @return the write, its token the inner token with {@code version}, or the failure: of kind TIMEOUT naming the
     * holder of a reservation not cleared in time
     */
    public static Result<Prepared, ErrorDetails> reserved(final Storage storage, final LocalCatalog catalog,
            final String key, final Supplier<Result<Prepared, ErrorDetails>> prepare, final String id,
            final long version, final ErrorDetails unsupported,
            final BiFunction<Long, ErrorDetails, ErrorDetails> indeterminate, final Duration timeout,
            final LongFunction<String> pointer) {
        if (!(storage instanceof LocalStorage)) {
            return Result.err(unsupported);
        }
        final var start = System.nanoTime();
        for (var attempt = 0;; attempt++) {
            final var holder = catalog.guarded(key, transaction -> {
                final var reservation = transaction.reservation(key);
                if (reservation.isPresent() && !reservation.get().id().equals(id)) {
                    return Result.ok(Optional.of(reservation.get().id()));
                }
                if (reservation.isPresent() || below(transaction, key, version)) {
                    transaction.reserve(key, id, version);
                }
                return Result.ok(Optional.<String>empty());
            });
            if (!holder.ok()) {
                return holder.cast();
            }
            if (holder.value().isEmpty()) {
                break;
            }
            final var error = await(key, holder.value().get(), attempt, start, timeout);
            if (error != null) {
                return Result.err(error);
            }
        }
        final Supplier<Result<Void, ErrorDetails>> unreserve = () -> catalog.guarded(key, transaction -> {
            if (transaction.reservation(key).map(reservation -> reservation.id().equals(id)).orElse(false)) {
                transaction.unreserve(key);
            }
            return Result.ok(null);
        });
        final Result<Prepared, ErrorDetails> outcome;
        try {
            outcome = prepare.get();
        } catch (final RuntimeException error) {
            unreserve.get();
            throw error;
        }
        if (!outcome.ok()) {
            unreserve.get();
            return outcome;
        }
        final var prepared = outcome.value();
        final var token = new LinkedHashMap<>(prepared.token());
        token.put("version", version);
        return Result.ok(new Holding(prepared, inner -> {
            final var published = new AtomicBoolean();
            final var recorded = catalog.guarded(key, transaction -> {
                final var committed = inner.commit();
                if (committed.ok()) {
                    published.set(true);
                    if (transaction.reservation(key).map(reservation -> reservation.id().equals(id)).orElse(false)) {
                        // A version recorded at or past this one is left as it is.
                        if (below(transaction, key, version)) {
                            transaction.put(key, version, pointer == null ? null : pointer.apply(version));
                        } else {
                            transaction.unreserve(key);
                        }
                    }
                }
                return committed;
            });
            if (recorded.ok() || !published.get()) {
                return recorded;
            }
            return Result.err(indeterminate.apply(version, recorded.error()));
        }, inner -> {
            // The reservation is cleared even when the abort fails.
            final var aborted = inner.abort();
            final var unreserved = unreserve.get();
            return aborted.ok() ? unreserved : aborted;
        }, inner -> {
            final var released = Holding.released(inner);
            return released.ok() ? unreserve.get() : released;
        }, token));
    }
}

package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.format.iceberg.internal.Backends;
import com.libdbm.bigdata.storage.LocalCatalog;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Prepared;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.internal.Commits;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * One object owning both the current-metadata read and the compare-and-swap publish of an Iceberg table.
 * {@link #commit} reads through this backend's own {@link #current}, so a read and its swap
 * can never resolve different pointers, the split-brain a separately injected coordinator and catalog would allow.
 * Each backend takes its retries as {@link Retries} says; there is no separate commit coordinator.
 *
 * <p>A filesystem backend narrows but does not close the cross-engine window: true cross-engine compare-and-swap of
 * the current pointer needs a REST, Glue or Hive catalog, and this interface is where one is injected.
 */
public interface IcebergBackend extends IcebergCatalog {

    /**
     * The filesystem backend with the default retries ({@link Retries#DEFAULTS}).
     *
     * @return the backend
     */
    static IcebergBackend filesystem() {
        return filesystem(Retries.DEFAULTS);
    }

    /**
     * The filesystem backend: the {@link IcebergCatalog#filesystem} listing and the
     * publish-by-version commit, on any storage. A commit reads the current metadata, takes the next version, builds
     * and publishes {@code metadata/v<n>.metadata.json} with {@link Storage#publish}, which exactly one writer of a
     * version wins; a lost publish is retried as {@code retries} says, then CONFLICT "Iceberg commit conflict on
     * &lt;root&gt;: version N is contended by another writer (retry the write); last refusal: ...". After a publish,
     * {@code version-hint.text} is written best effort.
     *
     * @param retries how a lost publish is retried
     * @return the backend
     */
    static IcebergBackend filesystem(final Retries retries) {
        return new Backends.Filesystem(Objects.requireNonNull(retries, "retries"));
    }

    /**
     * The file-lock backend with the default retries ({@link Retries#DEFAULTS}).
     *
     * @param timeout how long to wait for the lock (TIMEOUT past it), or null to wait as long as it takes
     * @return the backend
     */
    static IcebergBackend locked(final Duration timeout) {
        return locked(Retries.DEFAULTS, timeout);
    }

    /**
     * The file-lock backend: {@link #filesystem(Retries)}'s commit run holding an exclusive lock on
     * {@code metadata/_commit.lock} over the whole read, build and publish, so writers in separate processes on a
     * lock-honoring filesystem, and the threads of this process,
     * never contend for a version. Its commit is UNSUPPORTED off local storage ("This Iceberg backend needs a local
     * table; &lt;root&gt; is on &lt;scheme&gt; storage"); its read works anywhere.
     *
     * @param retries how a lost publish is retried
     * @param timeout how long to wait for the lock (TIMEOUT past it), or null to wait as long as it takes
     * @return the backend
     */
    static IcebergBackend locked(final Retries retries, final Duration timeout) {
        return new Backends.Locked(Objects.requireNonNull(retries, "retries"), timeout);
    }

    /**
     * The local-catalog backend with the default retries ({@link Retries#DEFAULTS}).
     *
     * @param catalog the registry
     * @return the backend
     */
    static IcebergBackend catalog(final LocalCatalog catalog) {
        return catalog(catalog, Retries.DEFAULTS);
    }

    /**
     * The local-catalog backend: {@link IcebergCatalog#catalog}'s O(1) pointer, and
     * {@link #filesystem(Retries)}'s commit run under {@code catalog}'s lock for the table, keyed by the root's text,
     * recording the committed version and the pointer {@code v<n>.metadata.json} in the same registry, which
     * coordinates Delta and Iceberg tables together across processes. A registry failure after the publish is
     * INDETERMINATE, caused by the registry's Err, since the commit landed. While another transaction holds the table's
     * reservation, the commit waits for it, for up to 30 seconds (TIMEOUT). Both its read and its commit are
     * UNSUPPORTED off local storage.
     *
     * @param catalog the registry
     * @param retries how a lost publish is retried
     * @return the backend
     */
    static IcebergBackend catalog(final LocalCatalog catalog, final Retries retries) {
        return catalog(catalog, retries, Commits.TIMEOUT);
    }

    /**
     * {@link #catalog(LocalCatalog, Retries)}, waiting up to {@code timeout} for another transaction's reservation of
     * the table: one whose holder ended between prepare and commit stays until recovery resolves it, so past
     * {@code timeout} the commit is TIMEOUT, naming the holder.
     *
     * @param catalog the registry
     * @param retries how a lost publish is retried
     * @param timeout how long to wait for another transaction's reservation (30 seconds by default)
     * @return the backend
     */
    static IcebergBackend catalog(final LocalCatalog catalog, final Retries retries, final Duration timeout) {
        return new Backends.Catalog(Objects.requireNonNull(catalog, "catalog"),
                Objects.requireNonNull(retries, "retries"), Objects.requireNonNull(timeout, "timeout"));
    }

    /**
     * The read-only backend of one named metadata file: the table's current metadata is that file, as an Iceberg
     * REST catalog's {@code loadTable} names it in {@code metadata-location}, rather than the highest-versioned file
     * a listing finds. The file is read confined to the table root, its version taken from its name ({@code v<n>}
     * or {@code <n>-<uuid>}); a pinned snapshot or time is looked up in it. A commit is UNSUPPORTED.
     *
     * @param metadata the metadata file
     * @return the backend
     */
    static IcebergBackend file(final Location metadata) {
        return new Backends.Named(Objects.requireNonNull(metadata, "metadata"));
    }

    /**
     * Commits the metadata {@code build} derives for the next version of the table at {@code root}, the current
     * metadata read through {@link #current} on every attempt. A build failure is never
     * retried.
     *
     * @param storage   where the table is
     * @param root      the table's root
     * @param build     the metadata for a version
     * @param oversized whether the current read may pass the metadata cap, for recovery only
     * @return the committed version; CONFLICT when the retries ran out; INDETERMINATE when the publish may have
     * landed (a writer keeps its staged files); UNSUPPORTED for a local-only backend off local storage;
     * TIMEOUT or IO; or what the current read or {@code build} failed with
     */
    Result<Long, ErrorDetails> commit(Storage storage, Location root, Build build, boolean oversized);

    /**
     * The metadata {@code json} of {@code version} of the table at {@code root}, staged as transaction {@code id}'s
     * two-phase write of {@code metadata/v<version>.metadata.json} ({@link Storage#prepare}): nothing is at that name
     * until the {@link Prepared} commits, and the backend holds its lock or reservation of the table from now until it
     * commits or aborts. The built-in backends that commit prepare; any other is UNSUPPORTED unless it overrides this.
     *
     * @param storage where the table is
     * @param root    the table's root
     * @param version the version to publish, the table's next
     * @param json    the metadata text
     * @param id      the transaction, which names the staged write
     * @return the prepared metadata, its token naming the version, or the failure: CONFLICT for a version that is not
     * the table's next ("Iceberg metadata version N of &lt;root&gt; is not its next, M"), the prepared metadata failing
     * with CONFLICT when the name is taken since; UNSUPPORTED for a backend that cannot prepare, or a local-only one
     * off local storage
     */
    default Result<Prepared, ErrorDetails> prepare(final Storage storage, final Location root, final long version,
            final String json, final String id) {
        return Result.fail(Kind.UNSUPPORTED, "This Iceberg backend cannot prepare a commit");
    }

    /**
     * The {@link Prepared} whose {@link Prepared#token} is {@code token}, given by this backend's {@link #prepare} for
     * the table at {@code root}, as it was left: after a restart, its lock or reservation taken again.
     *
     * @param storage where the table is
     * @param root    the table's root
     * @param token   the prepared metadata's token
     * @return the prepared metadata, or the failure: INVALID for a token this backend did not give; UNSUPPORTED for a
     * backend that cannot prepare
     */
    default Result<Prepared, ErrorDetails> resume(final Storage storage, final Location root,
            final Map<String, Object> token) {
        return Result.fail(Kind.UNSUPPORTED, "This Iceberg backend cannot resume a prepared commit");
    }

    /**
     * The build step of a commit: the metadata text it publishes.
     */
    @FunctionalInterface
    interface Build {

        /**
         * The metadata JSON text to publish as {@code version}, derived afresh on every attempt from the metadata it
         * evolves, so a commit is tied to the state it read.
         *
         * @param previous the current metadata, empty for a new table
         * @param version  the version being committed
         * @return the metadata text, or the failure that ends the commit
         */
        Result<String, ErrorDetails> metadata(Optional<IcebergMetadata> previous, long version);
    }

    /**
     * How a backend retries a lost publish. A lost publish backs off with full jitter, from {@code base} doubling up to
     * {@code cap}, drawn from a {@code SecureRandom}, and is retried up to {@code attempts} times or until
     * {@code elapsed} has passed, whichever comes first.
     *
     * @param attempts how many lost publishes are retried
     * @param base     the first backoff
     * @param cap      the longest backoff
     * @param elapsed  how long to keep retrying, or null for no deadline
     */
    record Retries(int attempts, Duration base, Duration cap, Duration elapsed) {

        /**
         * The defaults: 60 retries, from 25 ms up to 1 s, within 10 s.
         */
        public static final Retries DEFAULTS = new Retries(60, Duration.ofMillis(25), Duration.ofSeconds(1),
                Duration.ofSeconds(10));

        /**
         * The retries; a null {@code base} or {@code cap} throws.
         *
         * @param attempts how many lost publishes are retried
         * @param base     the first backoff
         * @param cap      the longest backoff
         * @param elapsed  how long to keep retrying, or null for no deadline
         */
        public Retries {
            Objects.requireNonNull(base, "base");
            Objects.requireNonNull(cap, "cap");
        }
    }
}

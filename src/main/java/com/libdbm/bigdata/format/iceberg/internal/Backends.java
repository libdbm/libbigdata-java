package com.libdbm.bigdata.format.iceberg.internal;

import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Backoff;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.iceberg.IcebergBackend;
import com.libdbm.bigdata.format.iceberg.IcebergCatalog;
import com.libdbm.bigdata.format.iceberg.IcebergMetadata;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.storage.CatalogEntry;
import com.libdbm.bigdata.storage.LocalCatalog;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.internal.StorageInternals;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The Iceberg backends (filesystem, file lock and local catalog) with their publishing commit, metadata names and
 * version hint, the registry catalog, the fixed catalog of a pinned read and the writer's default backend.
 */
public final class Backends {

    private static final Logger LOGGER = LoggerFactory.getLogger(Backends.class);

    /**
     * Secure entropy, so writers in separate processes do not draw the same jitter and collide in lockstep.
     */
    private static final SecureRandom RANDOM = new SecureRandom();

    private Backends() {
    }

    /**
     * The backend {@code options} name, or the default for {@code storage}:
     * {@link IcebergBackend#locked(Duration)} with no lock timeout on local storage, and
     * {@link IcebergBackend#filesystem()} on any other, each with the default retries.
     *
     * @param options the options
     * @param storage where the table is
     * @return the backend
     */
    public static IcebergBackend of(final IcebergOptions options, final Storage storage) {
        if (options.backend() != null) {
            return options.backend();
        }
        return storage instanceof LocalStorage ? IcebergBackend.locked(null) : IcebergBackend.filesystem();
    }

    /**
     * Whether the backend {@code options} name, or the default, finds the current metadata by listing the table's
     * {@code metadata/} directory, as the filesystem catalog does: the only one an engine's cache serves.
     *
     * @param options the options
     * @return whether it lists
     */
    public static boolean lists(final IcebergOptions options) {
        return options.backend() == null || options.backend() instanceof Filesystem
                || options.backend() instanceof Locked;
    }

    /**
     * The name a commit of {@code version} publishes, the Hadoop catalog form. Every
     * writer of a version uses the same name, so the storage's create-if-absent publish is the compare-and-swap.
     *
     * @param version the version
     * @return {@code v<version>.metadata.json}
     */
    public static String name(final long version) {
        return "v" + version + ".metadata.json";
    }

    /**
     * UNSUPPORTED for a local-only backend given a table off local storage.
     *
     * @param storage the table's storage
     * @param root    the table's root
     * @return the failure
     */
    public static ErrorDetails unsupported(final Storage storage, final Location root) {
        return new ErrorDetails(Kind.UNSUPPORTED, "This Iceberg backend needs a local table; " + root + " is on "
                + storage.scheme() + " storage");
    }

    /**
     * A catalog whose current metadata is always {@code metadata}: a scan reads the metadata
     * it resolved once, so its schema, plan and batches see one snapshot whatever commits meanwhile.
     *
     * @param metadata the metadata
     * @return the catalog
     */
    public static IcebergCatalog fixed(final IcebergMetadata metadata) {
        Objects.requireNonNull(metadata, "metadata");
        return (storage, root, oversized) -> Result.ok(Optional.of(metadata));
    }

    /**
     * The listing's current metadata: {@link IcebergCatalog#filesystem}.
     */
    private static Result<Optional<IcebergMetadata>, ErrorDetails> listed(final Storage storage, final Location root,
            final boolean oversized) {
        return IcebergCatalog.filesystem().current(storage, root, oversized);
    }

    /**
     * The publishing commit over {@code optimistic}: read the current metadata through
     * {@code backend}, take the next version, build, publish {@code metadata/v<n>.metadata.json}, retrying a lost
     * publish after a full-jitter backoff as {@code retries} says. The current read, the build and any failure but a
     * lost publish end the loop unretried.
     */
    private static Result<Long, ErrorDetails> publish(final IcebergBackend backend,
            final IcebergBackend.Retries retries, final Storage storage, final Location root,
            final IcebergBackend.Build build, final boolean oversized) {
        Objects.requireNonNull(build, "build");
        final var directory = root.child("metadata");
        if (!(directory instanceof Ok<Location, ErrorDetails>(var metadata))) {
            return directory.cast();
        }
        final var start = System.nanoTime();
        for (var count = 0;; count++) {
            final var read = backend.current(storage, root, oversized);
            if (!(read instanceof Ok<Optional<IcebergMetadata>, ErrorDetails>(var previous))) {
                return read.cast();
            }
            final var version = previous.map(IcebergMetadata::version).orElse(-1L) + 1;
            final var built = build.metadata(previous, version);
            if (!(built instanceof Ok<String, ErrorDetails>(var text))) {
                return built.cast();
            }
            final var named = metadata.child(name(version));
            if (!(named instanceof Ok<Location, ErrorDetails>(var target))) {
                return named.cast();
            }
            final var published = storage.publish(target, text.getBytes(StandardCharsets.UTF_8));
            if (published.ok()) {
                // Advisory, for Hadoop-catalog readers: the listing is the truth, and the commit has landed whether
                // or not the hint is written.
                hint(storage, metadata, version);
                return Result.ok(version);
            }
            final var error = published.error();
            if (error.kind() == Kind.INDETERMINATE) {
                return Result.err(indeterminate(root, "the publish of " + target + " reported an unknown outcome",
                        error));
            }
            if (error.kind() != Kind.CONFLICT) {
                return Result.err(error);
            }
            final var exhausted = new ErrorDetails(Kind.CONFLICT, "Iceberg commit conflict on " + root + ": version "
                    + version + " is contended by another writer (retry the write); last refusal: "
                    + error.message());
            final var elapsed = retries.elapsed();
            if (count >= retries.attempts() || elapsed != null
                    && Duration.ofNanos(System.nanoTime() - start).compareTo(elapsed) >= 0) {
                return Result.err(exhausted);
            }
            LOGGER.info("Iceberg commit on {}: version {} lost a publish race, retrying (attempt {} of {})", root,
                    version, count + 1, retries.attempts());
            try {
                Thread.sleep(Backoff.delay(count, RANDOM, (int) retries.base().toMillis(),
                        (int) retries.cap().toMillis()));
            } catch (final InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return Result.err(exhausted);
            }
        }
    }

    /**
     * The INDETERMINATE failure: the commit may have landed, so staged files are kept.
     */
    private static ErrorDetails indeterminate(final Location root, final String detail, final ErrorDetails cause) {
        return new ErrorDetails(Kind.INDETERMINATE, "Iceberg commit outcome indeterminate on " + root + ": " + detail
                + ": staged files retained (the commit may have landed; resolve the current-metadata pointer before "
                + "any cleanup)", cause);
    }

    /**
     * Writes {@code version-hint.text} best effort. A failure leaves a stale hint, which
     * Hadoop-catalog readers advance past by probing for later versions.
     */
    private static void hint(final Storage storage, final Location metadata, final long version) {
        final var written = metadata.child("version-hint.text").then(storage::create).then(output -> {
            final var outcome = output.write(String.valueOf(version).getBytes(StandardCharsets.UTF_8))
                    .then(ignored -> output.commit());
            if (!outcome.ok()) {
                output.abort();
            }
            return outcome;
        });
        if (!written.ok()) {
            LOGGER.debug("Iceberg version hint {} under {} not written: {}", version, metadata, written);
        }
    }

    /**
     * The local-catalog catalog: the pointer the registry records for the root's text, or the
     * listing when there is none.
     *
     * @param catalog the registry
     */
    public record Pointer(LocalCatalog catalog) implements IcebergCatalog {

        @Override
        public Result<Optional<IcebergMetadata>, ErrorDetails> current(final Storage storage, final Location root,
                final boolean oversized) {
            Objects.requireNonNull(storage, "storage");
            Objects.requireNonNull(root, "root");
            if (!(storage instanceof LocalStorage)) {
                return Result.err(unsupported(storage, root));
            }
            return catalog.lookup(root.toString()).then(entry -> {
                final var pointer = entry.flatMap(CatalogEntry::pointer);
                if (pointer.isEmpty()) {
                    // No entry, but the table may already exist (a catalog enabled for an existing table, or a lost
                    // registry): adopt the listing's lineage, so a writer does not publish a second version 0.
                    return listed(storage, root, oversized);
                }
                return Malformed.capture(() -> {
                    final var location = Malformed.unwrap(Malformed.unwrap(root.child("metadata"))
                            .child(pointer.get()));
                    return Optional.of(new IcebergMetadata(entry.get().version(), Paths.reference(location),
                            Metadata.confined(storage, root, location, oversized)));
                });
            });
        }
    }

    /**
     * The read-only backend of one named metadata file, as a catalog's {@code loadTable} names it: its current
     * metadata is that file, read confined to the table, its version taken from its name ({@code v<n>} or
     * {@code <n>-<uuid>}). It does not commit: a catalog that names the file is where commits go.
     *
     * @param metadata the metadata file
     */
    public record Named(Location metadata) implements IcebergBackend {

        /**
         * Checks the file is given.
         *
         * @param metadata the metadata file
         */
        public Named {
            Objects.requireNonNull(metadata, "metadata");
        }

        @Override
        public Result<Optional<IcebergMetadata>, ErrorDetails> current(final Storage storage, final Location root,
                final boolean oversized) {
            Objects.requireNonNull(storage, "storage");
            Objects.requireNonNull(root, "root");
            final var match = Listing.NAME.matcher(metadata.name());
            if (!match.matches()) {
                return Result.fail(Kind.INVALID, "Not an Iceberg metadata file name (v<n> or <n>-<uuid>, "
                        + ".metadata.json): " + metadata);
            }
            final var digits = match.group(1) != null ? match.group(1) : match.group(2);
            return Malformed.capture(() -> {
                final long version;
                try {
                    version = Long.parseLong(digits);
                } catch (final NumberFormatException error) {
                    throw Malformed.corrupt("Iceberg metadata " + metadata + " has a version past a 64-bit "
                            + "integer");
                }
                return Optional.of(new IcebergMetadata(version, Paths.reference(metadata),
                        Metadata.confined(storage, root, metadata, oversized)));
            });
        }

        @Override
        public Result<Long, ErrorDetails> commit(final Storage storage, final Location root,
                final IcebergBackend.Build build, final boolean oversized) {
            return Result.fail(Kind.UNSUPPORTED, "This Iceberg backend reads the metadata file " + metadata
                    + " and does not commit; commit through the catalog that names it");
        }
    }

    /**
     * The filesystem backend: the listing and the publish-by-version commit.
     *
     * @param retries how a lost publish is retried
     */
    public record Filesystem(IcebergBackend.Retries retries) implements IcebergBackend {

        @Override
        public Result<Optional<IcebergMetadata>, ErrorDetails> current(final Storage storage, final Location root,
                final boolean oversized) {
            return listed(storage, root, oversized);
        }

        @Override
        public Result<Long, ErrorDetails> commit(final Storage storage, final Location root,
                final IcebergBackend.Build build, final boolean oversized) {
            return publish(this, retries, storage, root, build, oversized);
        }
    }

    /**
     * The file-lock backend: the listing and the commit under the storage's lock on
     * {@code metadata/_commit.lock}.
     *
     * @param retries how a lost publish is retried
     * @param timeout how long to wait for the lock, or null for as long as it takes
     */
    public record Locked(IcebergBackend.Retries retries, Duration timeout) implements IcebergBackend {

        @Override
        public Result<Optional<IcebergMetadata>, ErrorDetails> current(final Storage storage, final Location root,
                final boolean oversized) {
            return listed(storage, root, oversized);
        }

        @Override
        public Result<Long, ErrorDetails> commit(final Storage storage, final Location root,
                final IcebergBackend.Build build, final boolean oversized) {
            Objects.requireNonNull(build, "build");
            if (!(storage instanceof LocalStorage)) {
                return Result.err(unsupported(storage, root));
            }
            return root.child("metadata").then(metadata -> metadata.child("_commit.lock"))
                    .then(lock -> StorageInternals.access().lock(lock, timeout,
                            () -> publish(this, retries, storage, root, build,
                                    oversized)));
        }
    }

    /**
     * The local-catalog backend over {@code registered}: the registry's pointer, and the commit under
     * {@code catalog}'s lock for the root's text, the committed version and its {@link #name} recorded there; one
     * registry for both.
     *
     * @param catalog the registry
     * @param retries how a lost publish is retried
     */
    public record Catalog(LocalCatalog catalog, IcebergBackend.Retries retries) implements IcebergBackend {

        @Override
        public Result<Optional<IcebergMetadata>, ErrorDetails> current(final Storage storage, final Location root,
                final boolean oversized) {
            return new Pointer(catalog).current(storage, root, oversized);
        }

        @Override
        public Result<Long, ErrorDetails> commit(final Storage storage, final Location root,
                final IcebergBackend.Build build, final boolean oversized) {
            Objects.requireNonNull(build, "build");
            if (!(storage instanceof LocalStorage)) {
                return Result.err(unsupported(storage, root));
            }
            final var key = root.toString();
            final var published = new AtomicLong(-1);
            final var recorded = catalog.guarded(key, transaction -> {
                final var outcome = publish(this, retries, storage, root, build, oversized);
                if (outcome instanceof Ok<Long, ErrorDetails>(var version)) {
                    published.set(version);
                    transaction.put(key, version, name(version));
                }
                return outcome;
            });
            // The registry is written after the body returns, so its failure lands after the metadata has
            // published: the commit stands and only the pointer is unrecorded, so the writer must keep its files.
            if (recorded instanceof Err<Long, ErrorDetails>(var error) && published.get() >= 0) {
                return Result.err(indeterminate(root, "the metadata.json published but the catalog registry pointer "
                        + "could not be recorded: " + error, error));
            }
            return recorded;
        }
    }
}

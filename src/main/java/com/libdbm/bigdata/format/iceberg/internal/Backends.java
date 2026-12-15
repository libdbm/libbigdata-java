package com.libdbm.bigdata.format.iceberg.internal;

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
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.LocalCatalog;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Pending;
import com.libdbm.bigdata.storage.Prepared;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.internal.Commits;
import com.libdbm.bigdata.storage.internal.StorageInternals;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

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
     * {@code backend} as a transaction's records name it, as the Dart library names it: a built-in backend by its kind
     * and what it holds ({@code filesystem}; {@code locked} with its {@code timeout} in milliseconds, or null;
     * {@code file} with its metadata {@code location}; {@code catalog} with its {@code registry}), so recovery resumes
     * a prepared commit through the same one; any other as {@code custom}.
     *
     * @param backend the backend
     * @return its description
     */
    public static Map<String, Object> describe(final IcebergBackend backend) {
        final var described = new LinkedHashMap<String, Object>();
        switch (backend) {
            case Filesystem ignored -> described.put("name", "filesystem");
            case Locked(var ignored, var timeout) -> {
                described.put("name", "locked");
                described.put("timeout", timeout == null ? null : timeout.toMillis());
            }
            case Named(var metadata) -> {
                described.put("name", "file");
                described.put("location", metadata.toString());
            }
            case Catalog(var catalog, var ignored, var unused) -> {
                described.put("name", "catalog");
                described.put("registry", catalog.registry().toString());
            }
            default -> described.put("name", "custom");
        }
        return described;
    }

    /**
     * The built-in backend {@code described} names ({@link #describe}), with the default retries and reservation
     * wait; empty for a {@code custom} one or a description this library does not read.
     *
     * @param described the description
     * @return the backend, or empty
     */
    public static Optional<IcebergBackend> rebuild(final Map<?, ?> described) {
        final var name = described.get("name");
        if ("filesystem".equals(name)) {
            return Optional.of(IcebergBackend.filesystem());
        }
        if ("locked".equals(name) && described.containsKey("timeout")) {
            final var timeout = described.get("timeout");
            if (timeout == null) {
                return Optional.of(IcebergBackend.locked(null));
            }
            if (timeout instanceof Number millis) {
                return Optional.of(IcebergBackend.locked(Duration.ofMillis(millis.longValue())));
            }
        }
        if ("file".equals(name) && described.get("location") instanceof String text
                && Location.parse(text) instanceof Ok<Location, ErrorDetails>(var location)) {
            return Optional.of(IcebergBackend.file(location));
        }
        if ("catalog".equals(name) && described.get("registry") instanceof String text
                && Location.parse(text) instanceof Ok<Location, ErrorDetails>(var location)) {
            return Optional.of(IcebergBackend.catalog(new LocalCatalog(location)));
        }
        return Optional.empty();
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
     * Hadoop-catalog readers advance past by probing for later versions. The hint only moves forward: one that names
     * this version or a later one is left, and one that cannot be read as a version is overwritten. A writer racing
     * this one can still move it back on storage with no conditional overwrite; a reader probes past it or lists, so
     * never depends on it.
     */
    private static void hint(final Storage storage, final Location metadata, final long version) {
        if (named(storage, metadata).orElse(-1L) >= version) {
            return;
        }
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
     * The version {@code version-hint.text} names, or empty when it is absent, past 64 bytes or not a version.
     */
    private static Optional<Long> named(final Storage storage, final Location metadata) {
        final var opened = metadata.child("version-hint.text").then(storage::open);
        if (!(opened instanceof Ok<Input, ErrorDetails>(var input))) {
            return Optional.empty();
        }
        try (input) {
            if (input.length() > 64
                    || !(input.read(0, (int) input.length()) instanceof Ok<byte[], ErrorDetails>(var bytes))) {
                return Optional.empty();
            }
            return Optional.of(Long.parseLong(new String(bytes, StandardCharsets.UTF_8).strip()));
        } catch (final NumberFormatException error) {
            return Optional.empty();
        }
    }

    /**
     * {@code backend}'s prepare of {@code json} as {@code version}: CONFLICT for a version that is not the next of the
     * metadata {@code backend} reads, then the staged exclusive write of {@code metadata/v<version>.metadata.json}.
     */
    private static Result<Prepared, ErrorDetails> staged(final IcebergBackend backend, final Storage storage,
            final Location root, final long version, final String json, final String id) {
        final var read = backend.current(storage, root, false);
        if (!(read instanceof Ok<Optional<IcebergMetadata>, ErrorDetails>(var previous))) {
            return read.cast();
        }
        final var next = previous.map(IcebergMetadata::version).orElse(-1L) + 1;
        if (version != next) {
            return Result.fail(Kind.CONFLICT, "Iceberg metadata version " + version + " of " + root
                    + " is not its next, " + next);
        }
        return root.child("metadata").then(metadata -> metadata.child(name(version)).then(target -> {
            final var pending = storage.prepare(target, id, true);
            if (!(pending instanceof Ok<Pending, ErrorDetails>(var output))) {
                return pending.cast();
            }
            try (output) {
                final var written = output.write(json.getBytes(StandardCharsets.UTF_8));
                return written.ok() ? output.stage().map(prepared -> hinted(storage, metadata, version, prepared))
                        : written.<Prepared>cast();
            }
        }));
    }

    /**
     * The write of {@code version} a token names, as {@link #staged} gave it: INVALID for a token without the version.
     */
    private static Result<Prepared, ErrorDetails> resumed(final Storage storage, final Location root,
            final Map<String, Object> token) {
        if (!(token.get("version") instanceof Number version)) {
            return Result.fail(Kind.INVALID, "Not a prepared Iceberg commit's token: " + token);
        }
        return root.child("metadata").then(metadata -> storage.resume(token)
                .map(prepared -> hinted(storage, metadata, version.longValue(), prepared)));
    }

    /**
     * {@code prepared}, the write of {@code version}, whose token names the version and whose commit writes the
     * version hint.
     */
    private static Prepared hinted(final Storage storage, final Location metadata, final long version,
            final Prepared prepared) {
        final var token = new LinkedHashMap<>(prepared.token());
        token.put("version", version);
        return new Commits.Holding(prepared, inner -> {
            final var outcome = inner.commit();
            if (outcome.ok()) {
                hint(storage, metadata, version);
            }
            return outcome;
        }, null, null, token);
    }

    /**
     * The lock file of the table at {@code root}.
     */
    private static Location lock(final Location root) {
        return root.child("metadata").value().child("_commit.lock").value();
    }

    /**
     * The INDETERMINATE failure of a commit whose registry pointer was not recorded after it published.
     */
    private static ErrorDetails unrecorded(final Location root, final ErrorDetails error) {
        return indeterminate(root, "the metadata.json published but the catalog registry pointer could not be "
                + "recorded: " + error, error);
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

        @Override
        public Result<Prepared, ErrorDetails> prepare(final Storage storage, final Location root, final long version,
                final String json, final String id) {
            return Result.fail(Kind.UNSUPPORTED, "This Iceberg backend reads the metadata file " + metadata
                    + " and does not commit; commit through the catalog that names it");
        }

        @Override
        public Result<Prepared, ErrorDetails> resume(final Storage storage, final Location root,
                final Map<String, Object> token) {
            return prepare(storage, root, -1, "", "");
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

        @Override
        public Result<Prepared, ErrorDetails> prepare(final Storage storage, final Location root, final long version,
                final String json, final String id) {
            return staged(this, storage, root, version, json, id);
        }

        @Override
        public Result<Prepared, ErrorDetails> resume(final Storage storage, final Location root,
                final Map<String, Object> token) {
            return resumed(storage, root, token);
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

        @Override
        public Result<Prepared, ErrorDetails> prepare(final Storage storage, final Location root, final long version,
                final String json, final String id) {
            return Commits.held(storage, lock(root), () -> staged(this, storage, root, version, json, id),
                    unsupported(storage, root), timeout);
        }

        @Override
        public Result<Prepared, ErrorDetails> resume(final Storage storage, final Location root,
                final Map<String, Object> token) {
            return Commits.held(storage, lock(root), () -> resumed(storage, root, token), unsupported(storage, root),
                    timeout);
        }
    }

    /**
     * The local-catalog backend over {@code registered}: the registry's pointer, and the commit under
     * {@code catalog}'s lock for the root's text, the committed version and its {@link #name} recorded there; one
     * registry for both.
     *
     * @param catalog the registry
     * @param retries how a lost publish is retried
     * @param timeout how long to wait for another transaction's reservation of the table
     */
    public record Catalog(LocalCatalog catalog, IcebergBackend.Retries retries, Duration timeout)
            implements
                IcebergBackend {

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
            // The registry is written after the body returns, so its failure lands after the metadata has
            // published: the commit stands and only the pointer is unrecorded, so the writer must keep its files.
            return Commits.registered(catalog, root.toString(), () -> publish(this, retries, storage, root, build,
                    oversized), Backends::name, (version, error) -> unrecorded(root, error), timeout);
        }

        @Override
        public Result<Prepared, ErrorDetails> prepare(final Storage storage, final Location root, final long version,
                final String json, final String id) {
            return Commits.reserved(storage, catalog, root.toString(),
                    () -> staged(this, storage, root, version, json, id), id, version, unsupported(storage, root),
                    (committed, error) -> unrecorded(root, error), timeout, Backends::name);
        }

        /**
         * Resumes metadata this backend prepared, its reservation taken again: INVALID for a token without the
         * transaction and the version it reserved.
         */
        @Override
        public Result<Prepared, ErrorDetails> resume(final Storage storage, final Location root,
                final Map<String, Object> token) {
            if (!(token.get("id") instanceof String id) || !(token.get("version") instanceof Number version)) {
                return Result.fail(Kind.INVALID, "Not a catalog-reserved Iceberg commit's token: " + token);
            }
            return Commits.reserved(storage, catalog, root.toString(), () -> resumed(storage, root, token), id,
                    version.longValue(), unsupported(storage, root), (committed, error) -> unrecorded(root, error),
                    timeout, Backends::name);
        }
    }
}

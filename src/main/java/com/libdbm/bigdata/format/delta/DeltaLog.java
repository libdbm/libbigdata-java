package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.delta.internal.Actions;
import com.libdbm.bigdata.format.delta.internal.Checkpoints;
import com.libdbm.bigdata.format.delta.internal.Features;
import com.libdbm.bigdata.format.delta.internal.Logs;
import com.libdbm.bigdata.format.delta.internal.Replay;
import com.libdbm.bigdata.format.delta.internal.Schemas;
import com.libdbm.bigdata.format.delta.internal.Vacuum;
import com.libdbm.bigdata.storage.Entry;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/**
 * The transaction log of a Delta table, and its actions as nested records. A commit is one JSON action per line in
 * {@code _delta_log/NNNNNNNNNNNNNNNNNNNN.json}; the log folds into a {@link Snapshot}.
 *
 * <p>A failure is an Err, never thrown: MISSING for a location with no {@code _delta_log}, a log with no commits, an
 * unknown version or no version at or before a time; CORRUPT for a gap in the log, an empty checkpoint, a malformed
 * log file, a missing or damaged V2 checkpoint sidecar, or no {@code metaData}; LIMIT for a log file over
 * {@code Limits.LOG} or a line over 256 MiB; CONFLICT and INDETERMINATE from {@link #commit}; and the storage's own
 * failures as it reports them. A zero-byte commit is a version with no actions.
 */
public final class DeltaLog {

    private static final Pattern COMMIT = Pattern.compile("^(\\d{20})\\.json$");

    static {
        Logs.install(DeltaLog::new);
    }

    private final Storage storage;
    private final Location root;
    private final Location log;

    // A transaction's view of the table: the snapshot its statements read, in place of the latest; null for none.
    private final Supplier<Snapshot> pinned;

    // The listing memoized for the current operation: dropped by refresh and after a commit.
    private volatile Listing cached;

    // The last fold: a version's state never changes, so it is kept across refresh, and dropped only
    // by recover, which may delete a commit another can write again.
    private volatile Memo memo;

    /**
     * The log of the Delta table at {@code root} in {@code storage}.
     *
     * @param storage where the table is
     * @param root    the table's root
     */
    public DeltaLog(final Storage storage, final Location root) {
        this(storage, root, null);
    }

    /**
     * The log as a transaction reads it ({@link Logs#pinned}): present, its latest version and snapshot those of
     * {@code pinned}.
     */
    private DeltaLog(final Storage storage, final Location root, final Supplier<Snapshot> pinned) {
        this.storage = Objects.requireNonNull(storage, "storage");
        this.root = Objects.requireNonNull(root, "root");
        this.log = root.child("_delta_log").value();
        this.pinned = pinned;
    }

    /**
     * A 20-digit version; one past a {@code long} is CORRUPT.
     */
    private static long version(final String digits) {
        try {
            return Long.parseLong(digits);
        } catch (final NumberFormatException error) {
            throw Malformed.corrupt("Delta log version " + digits + " is out of range");
        }
    }

    private static String key(final String path, final Vector vector) {
        return vector == null ? path : path + "|" + vector.type() + vector.path() + "@" + vector.offset();
    }

    /**
     * An unmodifiable copy of {@code map} in its order, null values kept (a null partition value).
     */
    private static <V> Map<String, V> copy(final Map<String, V> map) {
        return Collections.unmodifiableMap(new LinkedHashMap<>(map));
    }

    /**
     * Where the table is.
     *
     * @return the storage
     */
    public Storage storage() {
        return storage;
    }

    /**
     * The table's root.
     *
     * @return the root
     */
    public Location root() {
        return root;
    }

    /**
     * Whether the log exists: as a {@code _delta_log} directory, or (on an object store, which has none) as any
     * object under it.
     *
     * @return whether the log exists, or the storage's failure
     */
    public Result<Boolean, ErrorDetails> exists() {
        if (pinned != null) {
            return Result.ok(true);
        }
        return Malformed.capture(this::present);
    }

    private boolean present() {
        if (Malformed.unwrap(storage.stat(log)).map(Entry::directory).orElse(false)) {
            return true;
        }
        try (var entries = storage.list(log)) {
            final var first = entries.findFirst();
            first.ifPresent(Malformed::unwrap);
            return first.isPresent();
        }
    }

    /**
     * The commit versions in the log, ascending. The listing is memoized until {@link #refresh}.
     *
     * @return the versions, or MISSING "Not a Delta table (no _delta_log): &lt;root&gt;" without a log
     */
    public Result<List<Long>, ErrorDetails> versions() {
        if (pinned != null) {
            return Result.ok(List.of(pinned.get().version()));
        }
        return Malformed.capture(() -> listing().versions());
    }

    /**
     * The log listed once, for both its commit versions and its checkpoints.
     */
    private Listing listing() {
        final var listed = cached;
        if (listed != null) {
            return listed;
        }
        final var found = new ArrayList<Long>();
        final var names = new ArrayList<Location>();
        var any = false;
        try (var entries = storage.list(log)) {
            final var iterator = entries.iterator();
            while (iterator.hasNext()) {
                final var entry = Malformed.unwrap(iterator.next());
                any = true;
                if (entry.directory()) {
                    continue;
                }
                names.add(entry.location());
                final var matcher = COMMIT.matcher(entry.location().name());
                if (matcher.matches()) {
                    found.add(version(matcher.group(1)));
                }
            }
        }
        if (!any && !present()) {
            throw new Malformed(new ErrorDetails(Kind.MISSING, "Not a Delta table (no _delta_log): " + root));
        }
        Collections.sort(found);
        final var listing = new Listing(List.copyOf(found), Checkpoints.of(log, names));
        cached = listing;
        return listing;
    }

    /**
     * Recovers commit {@code version} after a crash, with {@link LocalStorage#recover(Location, boolean)}. Removes the
     * temp files a crashed publish left and an earlier writer's claim marker, and deletes
     * an empty commit only when no later version follows it, where deleting it leaves no gap in the log (it is then
     * not yet a version any engine built on). Call it only when no writer runs. On a storage other than
     * {@link LocalStorage} there is nothing to recover.
     *
     * @param version the commit to recover
     * @return Ok, or the failure to list the log or to remove what was left
     */
    public Result<Void, ErrorDetails> recover(final long version) {
        if (!(storage instanceof LocalStorage local)) {
            return Result.ok(null);
        }
        refresh();
        // The commit deleted may be written again with other actions: the fold kept of it would be stale.
        memo = null;
        final var recovered = Malformed.capture(() -> {
            final var listed = listing().versions();
            final var last = listed.isEmpty() || listed.getLast() <= version;
            return Malformed.unwrap(local.recover(commit(version), last));
        });
        // The commit may be gone: the memoized listing is stale.
        refresh();
        return recovered;
    }

    /**
     * Drops the memoized listing, so the next {@link #versions} lists the log again: at the top of each commit
     * attempt, so a retry after a concurrent writer sees the new version. The last fold is kept: a version's state
     * never changes, so the next fold reads only the commits past it.
     */
    public void refresh() {
        cached = null;
    }

    /**
     * The table at {@code version}, or at the latest version committed at or before {@code asOf}, or, with
     * neither, the latest: the fold of the commits from version 0. A version's commit time is its first line's
     * {@code commitInfo.timestamp}, else the commit file's modified time, adjusted as Spark's
     * {@code DeltaHistoryManager} does: each at least the one before plus 1 ms, so a writer whose clock ran behind is
     * not passed over. {@code version} wins when both are given. The fold
     * starts at the newest checkpoint at or below the version, found by listing, with the one {@code _last_checkpoint}
     * names when the listing missed it: the JSON form before a Delta-standard Parquet one of the same version.
     *
     * @param version the version, or null
     * @param asOf    the time, or null
     * @return the snapshot; MISSING for a log with no commits, an unknown version ("Version N not found in
     * &lt;root&gt;") or no version at or before {@code asOf}; CORRUPT for a gap in the log, a missing or damaged
     * V2 checkpoint sidecar, or no {@code metaData}
     */
    public Result<Snapshot, ErrorDetails> snapshot(final Long version, final Instant asOf) {
        if (pinned != null && version == null && asOf == null) {
            return Result.ok(pinned.get());
        }
        return Malformed.capture(() -> fold(version, asOf));
    }

    private Snapshot fold(final Long version, final Instant asOf) {
        final var listed = listing();
        final var all = listed.versions();
        if (all.isEmpty()) {
            throw new Malformed(new ErrorDetails(Kind.MISSING, "Delta table has no commits: " + root));
        }
        final long target = target(all, version, asOf);
        // The last fold, when of the target, is this one: a version's state never changes.
        final var last = memo;
        if (last != null && last.snapshot().version() == target) {
            return last.snapshot();
        }
        // Start from the newest checkpoint at or below the target, replaying only the commits after it; without
        // one, fold from version 0.
        Checkpoints.Checkpoint base = null;
        for (final var checkpoint : Checkpoints.find(storage, root, listed.checkpoints())) {
            if (checkpoint.version() <= target) {
                base = checkpoint;
            }
        }
        final var start = base == null ? 0L : base.version() + 1;
        // The last fold behind the target, from the same checkpoint, is carried on: only the commits past it are
        // read, and the state is the one a fold from the checkpoint gives.
        final var resumed = last != null && last.snapshot().version() < target && Objects.equals(last.base(), base);
        final var fold = resumed ? last.fold().copy() : new Replay.Fold();
        if (!resumed && base != null) {
            Checkpoints.fold(storage, root, base, fold);
        }
        // The replay must cover a contiguous run from the start to the target: a missing commit (deleted, or an
        // object-store listing that is not yet complete) would drop its actions silently.
        var expected = start;
        for (final var value : all) {
            if (value < start) {
                continue;
            }
            if (value > target) {
                break;
            }
            if (value != expected) {
                throw Malformed.corrupt("Delta log at " + root + " is non-contiguous: version " + expected
                        + " is missing between the checkpoint and version " + target + " (the log is corrupt or a "
                        + "commit was deleted)");
            }
            expected++;
        }
        final var commits = new ArrayList<Location>();
        for (var value = resumed ? last.snapshot().version() + 1 : start; value < expected; value++) {
            commits.add(commit(value));
        }
        Replay.commits(storage, root, commits, fold::line);
        if (expected != target + 1) {
            throw Malformed.corrupt("Delta log at " + root + " is truncated: versions " + expected + " through "
                    + target + " are missing");
        }
        final var snapshot = fold.snapshot(target);
        // A partition column names a column of the table.
        final var columns = Schemas.fromJSON(snapshot.metadata().schema()).names();
        for (final var column : snapshot.metadata().partitions()) {
            if (!columns.contains(column)) {
                throw Malformed.corrupt("Delta table " + root + " declares partition column " + column
                        + ", which is not a column of its schema");
            }
        }
        memo = new Memo(base, fold, snapshot);
        return snapshot;
    }

    /**
     * Appends a commit at {@code version}: a {@code commitInfo} line with the commit time (which time travel reads,
     * rather than a file's modified time), then one JSON action per line. The commit is one create-if-absent
     * {@link Storage#publish} of {@code NNNNNNNNNNNNNNNNNNNN.json}, which excludes every concurrent writer, this
     * library's or another engine's, racing for the same version. The memoized listing is dropped whatever the
     * outcome.
     *
     * <p>A {@link Domain} needs the {@code domainMetadata} writer feature in the commit's own {@link Protocol}, else in
     * the table's at the version before.
     *
     * @param version the version to commit
     * @param actions the commit's actions
     * @return the version; INVALID for a {@link Domain} starting {@code delta.} ("Delta domain \"X\" is reserved for
     * the protocol"); UNSUPPORTED for a {@link Domain} on a table without the {@code domainMetadata} writer feature
     * ("Delta commit N writes a domainMetadata action, but the table's protocol does not list the domainMetadata
     * writer feature"), nothing written; CONFLICT when another writer committed it ("Delta commit N already claimed by a concurrent
     * writer (...)"); INDETERMINATE when the commit may have landed ("Delta commit N outcome indeterminate: ...",
     * the storage's failure as its cause), so a writer keeps its staged files; or the storage's failure
     */
    public Result<Long, ErrorDetails> commit(final long version, final List<Action> actions) {
        if (Malformed.capture(() -> domains(version, actions)) instanceof Err<Void, ErrorDetails> failure) {
            return failure.cast();
        }
        final var result = storage.publish(commit(version), Actions.commit(Map.of(), actions));
        // A new commit file may now exist: the memoized listing is stale.
        refresh();
        return switch (result) {
            case Ok<Void, ErrorDetails> ignored -> Result.ok(version);
            case Err<Void, ErrorDetails>(var error) when error.kind() == Kind.CONFLICT -> Result.fail(Kind.CONFLICT,
                    "Delta commit " + version + " already claimed by a concurrent writer (" + error.message() + ")");
            case Err<Void, ErrorDetails>(var error) when error.kind() == Kind.INDETERMINATE -> Result.err(
                    new ErrorDetails(Kind.INDETERMINATE, "Delta commit " + version + " outcome indeterminate: the "
                            + "commit may have landed (staged files retained; resolve the log before any cleanup)",
                            error));
            case Err<Void, ErrorDetails> failure -> failure.cast();
        };
    }

    /**
     * Throws INVALID for a reserved domain among {@code actions}, and UNSUPPORTED for a domain when the protocol of
     * the commit, or else of the table at the version before, does not list the {@code domainMetadata} writer
     * feature.
     */
    private Void domains(final long version, final List<Action> actions) {
        Protocol protocol = null;
        var any = false;
        for (final var action : actions) {
            if (action instanceof Protocol value) {
                protocol = value;
            } else if (action instanceof Domain value) {
                if (value.domain().toLowerCase(Locale.ROOT).startsWith("delta.")) {
                    throw new Malformed(new ErrorDetails(Kind.INVALID, "Delta domain \"" + value.domain()
                            + "\" is reserved for the protocol"));
                }
                any = true;
            }
        }
        if (!any) {
            return null;
        }
        if (protocol == null && version > 0) {
            protocol = fold(version - 1, null).protocol().orElse(null);
        }
        if (protocol == null || !Features.lists(protocol, Features.DOMAINS)) {
            throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "Delta commit " + version + " writes a "
                    + "domainMetadata action, but the table's protocol does not list the domainMetadata writer "
                    + "feature"));
        }
        return null;
    }

    /**
     * Writes the Delta-standard checkpoint of the table at {@code version} ({@code NN.checkpoint.parquet}: a row per
     * action, the protocol, the metadata and one {@code add} per live file), as Spark and delta-rs read and write it,
     * then points {@code _last_checkpoint} at it; each is visible only once complete, and the pointer follows the
     * checkpoint.
     *
     * @param version the version
     * @return Ok, or the failure of the snapshot or of the writes
     */
    public Result<Void, ErrorDetails> checkpoint(final long version) {
        return Malformed.capture(() -> {
            Checkpoints.write(storage, log, fold(version, null));
            return null;
        });
    }

    /**
     * Removes crash-orphaned data files, best effort. A {@code part-*.parquet} or
     * {@code deletion_vector_*.bin} file under the root, outside {@code _delta_log/}, is deleted when no {@code add} or
     * {@code remove} of any commit or checkpoint names it (a tombstoned file is history time travel still reads) and
     * it is older than {@code older}, so a live writer's staged file is never touched. Files are compared by identity,
     * through {@link Storage#confine}, so a committed file listed or logged through a link is kept. When the
     * referenced files cannot all be read, nothing is deleted; a file that cannot be resolved is kept. The memoized
     * listing is dropped after a delete. Never fails.
     *
     * @param older the retention; null for Delta's standard 7 days
     * @return the deleted files
     */
    public List<Location> vacuum(final Duration older) {
        // A fresh listing, so a commit landed since this log was last listed counts as a reference.
        refresh();
        if (!(Malformed.capture(this::listing) instanceof Ok<Listing, ErrorDetails>(var listed))) {
            return List.of();
        }
        final var deleted = Vacuum.run(storage, root, listed.versions(), listed.checkpoints(),
                older == null ? Vacuum.RETENTION : older);
        if (!deleted.isEmpty()) {
            refresh();
        }
        return deleted;
    }

    /**
     * The version {@code version} or {@code asOf} selects among {@code all}, or the latest.
     */
    private long target(final List<Long> all, final Long version, final Instant asOf) {
        if (version != null) {
            if (!all.contains(version)) {
                throw new Malformed(new ErrorDetails(Kind.MISSING, "Version " + version + " not found in " + root));
            }
            return version;
        }
        if (asOf != null) {
            // Commit timestamps are searched adjusted, each at least the one before plus 1 ms. An adjusted timestamp
            // depends on every one before it, so the commits are read in order, up to the first past asOf.
            var target = -1L;
            Instant previous = null;
            for (final var value : all) {
                final var raw = Replay.time(storage, confined(commit(value)));
                final var adjusted = previous == null || raw.isAfter(previous) ? raw : previous.plusMillis(1);
                if (adjusted.isAfter(asOf)) {
                    break;
                }
                target = value;
                previous = adjusted;
            }
            if (target < 0) {
                throw new Malformed(new ErrorDetails(Kind.MISSING, "No version at or before timestamp " + asOf));
            }
            return target;
        }
        // An unfinished publish is not listed, so the last listed commit is the latest that took effect.
        return all.getLast();
    }

    /**
     * The commit file of {@code version}.
     */
    private Location commit(final long version) {
        return log.child(Replay.name(version)).value();
    }

    /**
     * {@code file}, a file of this log, once confined to the table's root through any symlink, so a log file linked
     * out of the table is DENIED rather than read. The file is opened as named, so
     * messages name it as the log does.
     */
    private Location confined(final Location file) {
        Malformed.unwrap(storage.confine(root, file));
        return file;
    }

    /**
     * One action of a commit: the actions this library folds or commits; the others are read and ignored.
     */
    public sealed interface Action permits Protocol, Metadata, Add, Remove, Transaction, Domain {
    }

    /**
     * One listing of the log: its commit versions, ascending, and the complete checkpoints it holds.
     */
    private record Listing(List<Long> versions, List<Checkpoints.Checkpoint> checkpoints) {
    }

    /**
     * A fold kept for the next: the checkpoint it started from (null for none), its state and the snapshot of it.
     * Its fold is never applied to again; one carried on is a copy.
     */
    private record Memo(Checkpoints.Checkpoint base, Replay.Fold fold, Snapshot snapshot) {
    }

    /**
     * The {@code protocol} action: the reader and writer versions, and the table features a reader or writer must
     * understand.
     *
     * @param reader         {@code minReaderVersion}
     * @param writer         {@code minWriterVersion}
     * @param readerFeatures {@code readerFeatures}, or null when absent
     * @param writerFeatures {@code writerFeatures}, or null when absent
     */
    public record Protocol(int reader, int writer, List<String> readerFeatures, List<String> writerFeatures)
            implements
                Action {

        /**
         * Copies the feature lists.
         *
         * @param reader         {@code minReaderVersion}
         * @param writer         {@code minWriterVersion}
         * @param readerFeatures {@code readerFeatures}, or null when absent
         * @param writerFeatures {@code writerFeatures}, or null when absent
         */
        public Protocol {
            readerFeatures = readerFeatures == null ? null : List.copyOf(readerFeatures);
            writerFeatures = writerFeatures == null ? null : List.copyOf(writerFeatures);
        }
    }

    /**
     * The {@code metaData} action: the table's identity, schema, partitioning and properties. {@code raw} is the
     * action as it was read, so a rewrite ({@link #with}) keeps the fields this library does not model.
     *
     * @param id            {@code id}, the table's unique id
     * @param name          {@code name}, or null when absent
     * @param schema        {@code schemaString}, the Spark {@code StructType} JSON of the schema
     * @param partitions    {@code partitionColumns}
     * @param configuration {@code configuration}, the table properties
     * @param created       {@code createdTime} in milliseconds since the epoch, or null when absent
     * @param description   {@code description}, or null when absent
     * @param options       {@code format.options}
     * @param raw           the action's fields as read, empty for one made here
     */
    public record Metadata(String id, String name, String schema, List<String> partitions,
            Map<String, String> configuration, Long created, String description,
            Map<String, String> options,
            Map<String, Object> raw) implements Action {

        /**
         * Throws {@link NullPointerException} for a missing id, schema, partition list, configuration, option map or
         * raw map, and copies the list and the maps.
         *
         * @param id            the table's unique id
         * @param name          the table's name, or null
         * @param schema        the schema JSON
         * @param partitions    the partition columns
         * @param configuration the table properties
         * @param created       the creation time, or null
         * @param description   the table's description, or null
         * @param options       the format options
         * @param raw           the fields as read
         */
        public Metadata {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(schema, "schema");
            partitions = List.copyOf(partitions);
            configuration = copy(configuration);
            options = copy(options);
            raw = copy(raw);
        }

        /**
         * A {@code metaData} action made here, with no description, format options or other fields.
         *
         * @param id            the table's unique id
         * @param name          the table's name, or null
         * @param schema        the schema JSON
         * @param partitions    the partition columns
         * @param configuration the table properties
         * @param created       the creation time, or null
         */
        public Metadata(final String id, final String name, final String schema, final List<String> partitions,
                final Map<String, String> configuration, final Long created) {
            this(id, name, schema, partitions, configuration, created, null, Map.of(), Map.of());
        }

        /**
         * This metadata with {@code value} as its schema, {@code columns} as its partitioning and
         * {@code properties} as its configuration, every other field kept.
         *
         * @param value      the schema JSON
         * @param columns    the partition columns
         * @param properties the table properties
         * @return the action
         */
        public Metadata with(final String value, final List<String> columns, final Map<String, String> properties) {
            return new Metadata(id, name, value, columns, properties, created, description, options, raw);
        }

        /**
         * Whether {@code other} is a {@code metaData} action of the same modelled fields; {@link #raw}, which carries
         * what a rewrite writes back, takes no part.
         *
         * @param other the object compared
         * @return whether they are equal
         */
        @Override
        public boolean equals(final Object other) {
            return other instanceof Metadata that && id.equals(that.id) && Objects.equals(name, that.name)
                    && schema.equals(that.schema) && partitions.equals(that.partitions)
                    && configuration.equals(that.configuration) && Objects.equals(created, that.created)
                    && Objects.equals(description, that.description) && options.equals(that.options);
        }

        /**
         * A hash of the fields {@link #equals} compares.
         *
         * @return the hash
         */
        @Override
        public int hashCode() {
            return Objects.hash(id, name, schema, partitions, configuration, created, description, options);
        }
    }

    /**
     * The {@code add} action: a data file that is live from its commit on. {@code raw} is the action as it was read,
     * so a rewrite keeps the fields this library does not model.
     *
     * @param path       {@code path}, relative to the table root (URL-encoded) or absolute
     * @param partitions {@code partitionValues}, a value null for a null partition value
     * @param size       {@code size} in bytes
     * @param modified   {@code modificationTime} in milliseconds since the epoch
     * @param change     {@code dataChange}
     * @param stats      {@code stats}, the file's statistics as JSON text, or null when absent
     * @param vector     {@code deletionVector}, or null when the file has none
     * @param tags       {@code tags}, or null when absent
     * @param raw        the action's fields as read, empty for one made here
     */
    public record Add(String path, Map<String, String> partitions, long size, long modified, boolean change,
            String stats, Vector vector, Map<String, String> tags,
            Map<String, Object> raw) implements Action {

        /**
         * Throws {@link NullPointerException} for a missing path, partition map or raw map, and copies the maps.
         *
         * @param path       the file's path
         * @param partitions the partition values
         * @param size       the file's size
         * @param modified   the file's modified time
         * @param change     whether the commit changes data
         * @param stats      the statistics, or null
         * @param vector     the deletion vector, or null
         * @param tags       the file's tags, or null
         * @param raw        the fields as read
         */
        public Add {
            Objects.requireNonNull(path, "path");
            partitions = copy(partitions);
            tags = tags == null ? null : copy(tags);
            raw = copy(raw);
        }

        /**
         * An {@code add} action made here, with no tags or other fields.
         *
         * @param path       the file's path
         * @param partitions the partition values
         * @param size       the file's size
         * @param modified   the file's modified time
         * @param change     whether the commit changes data
         * @param stats      the statistics, or null
         * @param vector     the deletion vector, or null
         */
        public Add(final String path, final Map<String, String> partitions, final long size, final long modified,
                final boolean change, final String stats, final Vector vector) {
            this(path, partitions, size, modified, change, stats, vector, null, Map.of());
        }

        /**
         * The key of the file and its deletion vector in a snapshot.
         *
         * @return the path, or the path and the vector's identity
         */
        public String key() {
            return DeltaLog.key(path, vector);
        }

        /**
         * This file with {@code value} as its deletion vector, its stats, tags and other fields kept.
         *
         * @param value the deletion vector, or null for none
         * @return the action
         */
        public Add with(final Vector value) {
            return with(value, stats);
        }

        /**
         * This file with {@code value} as its deletion vector and {@code counted} as its stats, its tags and the
         * other fields it was read with kept.
         *
         * @param value   the deletion vector, or null for none
         * @param counted the statistics, or null
         * @return the action
         */
        public Add with(final Vector value, final String counted) {
            final var fields = new LinkedHashMap<>(raw);
            fields.remove("deletionVector");
            return new Add(path, partitions, size, modified, change, counted, value, tags, fields);
        }

        /**
         * Whether {@code other} is an {@code add} action of the same modelled fields; {@link #raw}, which carries what
         * a rewrite writes back, takes no part.
         *
         * @param other the object compared
         * @return whether they are equal
         */
        @Override
        public boolean equals(final Object other) {
            return other instanceof Add that && path.equals(that.path) && partitions.equals(that.partitions)
                    && size == that.size && modified == that.modified && change == that.change
                    && Objects.equals(stats, that.stats) && Objects.equals(vector, that.vector)
                    && Objects.equals(tags, that.tags);
        }

        /**
         * A hash of the fields {@link #equals} compares.
         *
         * @return the hash
         */
        @Override
        public int hashCode() {
            return Objects.hash(path, partitions, size, modified, change, stats, vector, tags);
        }
    }

    /**
     * The {@code remove} action: a data file, with the deletion vector it was live with, that is no longer live.
     * {@code raw} is the action as it was read, which a checkpoint writes back as a tombstone.
     *
     * @param path    {@code path}
     * @param deleted {@code deletionTimestamp} in milliseconds since the epoch, or null when absent
     * @param change  {@code dataChange}
     * @param vector  {@code deletionVector}, or null
     * @param raw     the action's fields as read, empty for one made here
     */
    public record Remove(String path, Long deleted, boolean change, Vector vector, Map<String, Object> raw)
            implements
                Action {

        /**
         * Throws {@link NullPointerException} for a missing path or raw map, and copies the map.
         *
         * @param path    the file's path
         * @param deleted the deletion time, or null
         * @param change  whether the commit changes data
         * @param vector  the deletion vector, or null
         * @param raw     the fields as read
         */
        public Remove {
            Objects.requireNonNull(path, "path");
            raw = copy(raw);
        }

        /**
         * A {@code remove} action made here, with no other fields.
         *
         * @param path    the file's path
         * @param deleted the deletion time, or null
         * @param change  whether the commit changes data
         * @param vector  the deletion vector, or null
         */
        public Remove(final String path, final Long deleted, final boolean change, final Vector vector) {
            this(path, deleted, change, vector, Map.of());
        }

        /**
         * The key of the file and its deletion vector in a snapshot, as {@link Add#key}.
         *
         * @return the path, or the path and the vector's identity
         */
        public String key() {
            return DeltaLog.key(path, vector);
        }

        /**
         * Whether {@code other} is a {@code remove} action of the same modelled fields; {@link #raw} takes no part.
         *
         * @param other the object compared
         * @return whether they are equal
         */
        @Override
        public boolean equals(final Object other) {
            return other instanceof Remove that && path.equals(that.path) && Objects.equals(deleted, that.deleted)
                    && change == that.change && Objects.equals(vector, that.vector);
        }

        /**
         * A hash of the fields {@link #equals} compares.
         *
         * @return the hash
         */
        @Override
        public int hashCode() {
            return Objects.hash(path, deleted, change, vector);
        }
    }

    /**
     * The {@code txn} action: the latest version an application committed, by its id, which an idempotent writer
     * reads to skip a batch it already wrote.
     *
     * @param app     {@code appId}
     * @param version {@code version}
     * @param updated {@code lastUpdated} in milliseconds since the epoch, or null when absent
     */
    public record Transaction(String app, long version, Long updated) implements Action {

        /**
         * Throws {@link NullPointerException} for a missing application id.
         *
         * @param app     the application id
         * @param version the application's version
         * @param updated the time, or null
         */
        public Transaction {
            Objects.requireNonNull(app, "app");
        }
    }

    /**
     * The {@code domainMetadata} action: an application's or a table feature's configuration, by domain, kept apart
     * from the table's properties. A table must list the {@code domainMetadata} writer feature to hold one.
     *
     * @param domain        {@code domain}; one starting {@code delta.} is reserved for the protocol
     * @param configuration {@code configuration}, the domain's own text, often JSON
     * @param removed       {@code removed}: whether the action drops the domain
     */
    public record Domain(String domain, String configuration, boolean removed) implements Action {

        /**
         * Throws {@link NullPointerException} for a missing domain or configuration.
         *
         * @param domain        the domain
         * @param configuration the configuration
         * @param removed       whether the domain is dropped
         */
        public Domain {
            Objects.requireNonNull(domain, "domain");
            Objects.requireNonNull(configuration, "configuration");
        }
    }

    /**
     * A deletion vector descriptor, embedded in {@code add} and {@code remove}.
     *
     * @param type        {@code storageType}: {@code u} (a path relative to the root by UUID), {@code i} (inline, Z85) or
     *                    {@code p} (an absolute path)
     * @param path        {@code pathOrInlineDv}
     * @param offset      {@code offset} of the vector in its file, or null when absent
     * @param size        {@code sizeInBytes} of the serialized vector
     * @param cardinality {@code cardinality}, the count of deleted rows
     */
    public record Vector(String type, String path, Integer offset, int size, long cardinality) {

        /**
         * Throws {@link NullPointerException} for a missing type or path.
         *
         * @param type        the storage type
         * @param path        the path or inline vector
         * @param offset      the offset, or null
         * @param size        the serialized size
         * @param cardinality the count of deleted rows
         */
        public Vector {
            Objects.requireNonNull(type, "type");
            Objects.requireNonNull(path, "path");
        }
    }

    /**
     * A version of the table.
     *
     * @param version      the version
     * @param protocol     the protocol, empty when the log has none (the pre-table-features baseline)
     * @param metadata     the metadata
     * @param files        the live data files
     * @param transactions the latest {@code txn} of each application, by its id
     * @param domains      the live {@code domainMetadata} actions, by domain
     * @param tombstones   the {@code remove} actions of files no longer live, which a checkpoint keeps within the
     *                     table's retention
     */
    public record Snapshot(long version, Optional<Protocol> protocol, Metadata metadata, List<Add> files,
            Map<String, Transaction> transactions, Map<String, Map<String, Object>> domains,
            List<Remove> tombstones) {

        /**
         * Throws {@link NullPointerException} for a missing protocol, metadata, file list, transaction map, domain
         * map or tombstone list, and copies them.
         *
         * @param version      the version
         * @param protocol     the protocol, or empty
         * @param metadata     the metadata
         * @param files        the live data files
         * @param transactions the transactions by application id
         * @param domains      the domains by name
         * @param tombstones   the tombstones
         */
        public Snapshot {
            Objects.requireNonNull(protocol, "protocol");
            Objects.requireNonNull(metadata, "metadata");
            files = List.copyOf(files);
            transactions = Collections.unmodifiableMap(new LinkedHashMap<>(transactions));
            domains = Collections.unmodifiableMap(new LinkedHashMap<>(domains));
            tombstones = List.copyOf(tombstones);
        }

        /**
         * A snapshot with no transactions, domains or tombstones.
         *
         * @param version  the version
         * @param protocol the protocol, or empty
         * @param metadata the metadata
         * @param files    the live data files
         */
        public Snapshot(final long version, final Optional<Protocol> protocol, final Metadata metadata,
                final List<Add> files) {
            this(version, protocol, metadata, files, Map.of(), Map.of(), List.of());
        }
    }
}

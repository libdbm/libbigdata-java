package com.libdbm.bigdata.format.iceberg.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Ids;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.iceberg.IcebergBackend;
import com.libdbm.bigdata.format.iceberg.IcebergMetadata;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Manifest;
import com.libdbm.bigdata.scan.Mutations;
import com.libdbm.bigdata.scan.internal.Participant;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Prepared;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.internal.Commits.Holding;
import com.libdbm.bigdata.storage.internal.Staging;
import com.libdbm.bigdata.util.JSON;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * An Iceberg table as a participant of a transaction's two-phase commit, as the Dart library's: the snapshots
 * transaction {@code id} staged over {@code pin}, ending in the {@code staged} metadata, which one metadata file at the
 * table's next version publishes, through the backend's prepared write. {@code footprints} are what each statement
 * read, for the conflict rule; {@code written} the files they staged.
 *
 * <p>Iceberg's own {@code Transaction} commits the same way: the staged snapshots are kept, one per statement, each
 * naming the transaction in its summary. A table that only had data appended since the pin, none of it rows a
 * statement read, has the staged snapshots rebased onto its head.
 */
public final class IcebergParticipant implements Participant {

    private final Storage storage;
    private final Location root;
    private final IcebergBackend backend;
    private final IcebergOptions options;
    private final String id;
    private final IcebergMetadata pin;
    private final IcebergMetadata staged;
    private final List<Mutations.Where> footprints;
    private final List<Location> written;
    private final boolean check;

    // The commits prepared before a rebase, each staged again until the commit lands, and the lists they name.
    private final List<Prepared> stale = new ArrayList<>();
    private final List<Location> lists = new ArrayList<>();

    // The manifest lists prepare rewrote to rebase the staged snapshots, and the staged ones they replace.
    private final List<Location> rebased = new ArrayList<>();
    private final List<Location> replaced = new ArrayList<>();

    // The prepared metadata, once prepare voted yes, and the metadata file it was prepared over.
    private Prepared prepared;
    private String base;

    /**
     * The participant of the table at {@code root}.
     *
     * @param storage    where the table is
     * @param root       the table's root
     * @param backend    the table's backend
     * @param options    the table's options: its Avro and Parquet settings
     * @param id         the transaction
     * @param pin        the metadata the transaction pinned
     * @param staged     the metadata its last statement built
     * @param footprints what each statement read: its predicate, or null for the whole table
     * @param written    the files the statements staged
     * @param check      whether the conflict rule is run; a change of schema, partitioning or manifests is refused
     *                   either way, since the staged snapshots would not read over it
     */
    public IcebergParticipant(final Storage storage, final Location root, final IcebergBackend backend,
            final IcebergOptions options, final String id, final IcebergMetadata pin, final IcebergMetadata staged,
            final List<Mutations.Where> footprints, final List<Location> written, final boolean check) {
        this.storage = storage;
        this.root = root;
        this.backend = backend;
        this.options = options;
        this.id = id;
        this.pin = pin;
        this.staged = staged;
        this.footprints = new ArrayList<>(footprints);
        this.written = List.copyOf(written);
        this.check = check;
    }

    /**
     * The participant of what {@code pin} staged, committed through {@code backend}, under the conflict rule.
     *
     * @param pin     the table as the transaction has it
     * @param storage where the table is
     * @param root    the table's root
     * @param backend the table's backend
     * @param options the table's options
     * @param id      the transaction
     * @return the participant
     */
    public static IcebergParticipant of(final Pin pin, final Storage storage, final Location root,
            final IcebergBackend backend, final IcebergOptions options, final String id) {
        return new IcebergParticipant(storage, root, backend, options, id, pin.pinned(), pin.metadata(),
                pin.footprints(), pin.written(), true);
    }

    /**
     * The participant that writes the snapshots of transaction {@code id}'s prepared metadata {@code prepared} over
     * the table's current metadata through {@code backend}, without the conflict rule: a blocked table resolved by
     * committing. Empty when the table already holds them. The metadata it was prepared over stands for the pin: the
     * {@code base} of the {@code token} its record keeps, or else the last of the prepared metadata's
     * {@code metadata-log}.
     *
     * @param storage  where the table is
     * @param root     the table's root
     * @param backend  the table's backend
     * @param options  the table's options
     * @param id       the transaction
     * @param prepared the commit prepared first, resumed
     * @param token    the token the record keeps
     * @return the participant, empty, or the failure: CORRUPT when neither names the metadata it was prepared over
     */
    public static Result<Optional<IcebergParticipant>, ErrorDetails> resolved(final Storage storage,
            final Location root, final IcebergBackend backend, final IcebergOptions options, final String id,
            final Prepared prepared, final Map<String, Object> token) {
        return Malformed.capture(() -> {
            final var staged = Metadata.read(storage, prepared.staged(), false);
            final var head = Malformed.unwrap(backend.current(storage, root, false));
            final var top = staged.get("current-snapshot-id");
            if (head.isPresent() && list(head.get().json().get("snapshots")).stream()
                    .anyMatch(snapshot -> Objects.equals(map(snapshot).get("snapshot-id"), top))) {
                return Optional.<IcebergParticipant>empty();
            }
            final var log = list(staged.get("metadata-log"));
            final String file;
            if (token.get("base") instanceof String base) {
                file = base;
            } else if (!log.isEmpty() && map(log.getLast()).get("metadata-file") instanceof String last) {
                file = last;
            } else {
                throw Malformed.corrupt("The prepared commit of transaction " + id + " to " + root
                        + " names no metadata it was prepared over");
            }
            final var location = Paths.confined(storage, root, file, options.external());
            final var pin = new IcebergMetadata(-1, location.toString(), Metadata.read(storage, location, false));
            final var built = new IcebergMetadata(-1, prepared.staged().toString(), staged);
            return Optional.of(new IcebergParticipant(storage, root, backend, options, id, pin, built, List.of(),
                    List.of(), false));
        });
    }

    /**
     * The id of {@code json}'s current snapshot, or null for none.
     */
    private static Object current(final Map<String, Object> json) {
        final var id = json.get("current-snapshot-id");
        return id == null || Long.valueOf(-1).equals(id) ? null : id;
    }

    private static List<Object> list(final Object value) {
        return value instanceof List<?> items ? new ArrayList<>(items) : new ArrayList<>();
    }

    private static Map<String, Object> map(final Object value) {
        final var copy = new LinkedHashMap<String, Object>();
        if (value instanceof Map<?, ?> map) {
            map.forEach((key, item) -> copy.put(String.valueOf(key), item));
        }
        return copy;
    }

    private static long number(final Map<String, Object> json, final String key) {
        return json.get(key) instanceof Number value ? value.longValue() : 0L;
    }

    @Override
    public String key() {
        return root.toString();
    }

    private Malformed conflict(final String why) {
        return new Malformed(new ErrorDetails(Kind.CONFLICT, "Transaction " + id + " aborted: " + root + " " + why
                + " since the transaction read it"));
    }

    /**
     * Checks every staged file exists (MISSING when one is gone), refuses a table that was dropped, changed its schema
     * or partitioning, rewrote its manifests, or, under the conflict rule, had a commit that changes rows the
     * transaction read (CONFLICT), and prepares the next metadata: the staged snapshots, rebased onto the head when it
     * moved, each naming the transaction.
     */
    @Override
    public Result<Void, ErrorDetails> prepare() {
        return Malformed.capture(() -> {
            build();
            return null;
        });
    }

    private void build() {
        for (final var file : written) {
            if (Malformed.unwrap(storage.stat(file)).isEmpty()) {
                throw new Malformed(new ErrorDetails(Kind.MISSING, "A file transaction " + id + " staged in " + root
                        + " is gone: " + file));
            }
        }
        final var found = Malformed.unwrap(backend.current(storage, root, false));
        if (found.isEmpty()) {
            throw conflict("was dropped");
        }
        final var head = found.get();
        final var now = head.json();
        final var then = pin.json();
        if (!Objects.equals(now.get("default-spec-id"), then.get("default-spec-id"))
                || !Objects.equals(now.get("current-schema-id"), then.get("current-schema-id"))) {
            throw conflict("changed its schema or partitioning");
        }
        final var first = current(then);
        final var latest = current(now);
        final var commits = new Commits(storage, root, options);
        if (check && !Objects.equals(latest, first) && !footprints.isEmpty()) {
            final var scan = Planner.plan(storage, root, pin, options, null);
            for (final var where : footprints) {
                if (!Rewrites.isolated(commits, scan, head, latest, first, where)) {
                    throw conflict("had a commit that changes rows the transaction read");
                }
            }
        }
        // The head's manifests a commit since the pin added; one it no longer lists is a rewrite the staged snapshots,
        // which list it, would undo.
        final var avro = options.avro();
        final var external = options.external();
        final var pinned = Manifests.prior(storage, root, then, avro, external);
        final var listed = Manifests.prior(storage, root, now, avro, external);
        final var paths = new HashSet<String>();
        listed.forEach(record -> paths.add(record.path()));
        if (!pinned.stream().allMatch(record -> paths.contains(record.path()))) {
            throw conflict("rewrote its manifests");
        }
        final var before = new HashSet<String>();
        pinned.forEach(record -> before.add(record.path()));
        final var added = listed.stream().filter(record -> !before.contains(record.path())).toList();
        final var last = number(then, "last-sequence-number");
        final var shift = number(now, "last-sequence-number") - last;
        final var ids = new HashSet<Object>();
        list(then.get("snapshots")).forEach(snapshot -> ids.add(map(snapshot).get("snapshot-id")));
        final var time = System.currentTimeMillis();
        final var snapshots = new ArrayList<Map<String, Object>>();
        for (final var item : list(staged.json().get("snapshots"))) {
            final var snapshot = map(item);
            if (ids.contains(snapshot.get("snapshot-id"))) {
                continue;
            }
            final var moved = new LinkedHashMap<>(snapshot);
            moved.put("sequence-number", number(snapshot, "sequence-number") + shift);
            final var summary = map(snapshot.get("summary"));
            summary.put("transaction", id);
            moved.put("summary", summary);
            if (snapshots.isEmpty()) {
                moved.remove("parent-snapshot-id");
                if (latest != null) {
                    moved.put("parent-snapshot-id", latest);
                }
            }
            if (shift != 0 || !added.isEmpty()) {
                moved.put("manifest-list", rebase(snapshot, added, last, shift));
            }
            snapshots.add(moved);
        }
        if (snapshots.isEmpty()) {
            return;
        }
        final var top = snapshots.getLast().get("snapshot-id");
        final var metadata = new LinkedHashMap<>(staged.json());
        final var properties = map(now.get("properties"));
        properties.putAll(map(staged.json().get("properties")));
        metadata.put("properties", properties);
        metadata.put("last-updated-ms", time);
        metadata.put("current-snapshot-id", top);
        metadata.put("last-sequence-number", number(staged.json(), "last-sequence-number") + shift);
        final var all = list(now.get("snapshots"));
        all.addAll(snapshots);
        metadata.put("snapshots", all);
        final var history = list(now.get("snapshot-log"));
        for (final var snapshot : snapshots) {
            final var entry = new LinkedHashMap<String, Object>();
            entry.put("timestamp-ms", time);
            entry.put("snapshot-id", snapshot.get("snapshot-id"));
            history.add(entry);
        }
        metadata.put("snapshot-log", history);
        final var refs = map(now.get("refs"));
        final var main = new LinkedHashMap<String, Object>();
        main.put("snapshot-id", top);
        main.put("type", "branch");
        refs.put("main", main);
        metadata.put("refs", refs);
        metadata.put("metadata-log", Commits.log(head));
        prepared = Malformed.unwrap(backend.prepare(storage, root, head.version() + 1, JSON.write(metadata), id));
        base = head.file();
    }

    /**
     * The location of a copy of staged {@code snapshot}'s manifest list rebased onto the head: each sequence number
     * the transaction gave, those past {@code last}, moved by {@code shift}, and the manifests {@code added} since the
     * pin listed too.
     */
    private String rebase(final Map<String, Object> snapshot, final List<Manifest> added, final long last,
            final long shift) {
        final var list = Paths.confined(storage, root, (String) snapshot.get("manifest-list"), options.external());
        final var records = new ArrayList<Manifest>();
        try (var listed = Manifests.list(storage, list, options.avro())) {
            listed.forEach(record -> records.add(new Manifest(record.path(), record.length(), record.spec(),
                    record.content(), record.sequence() > last ? record.sequence() + shift : record.sequence(),
                    record.minimum() > last ? record.minimum() + shift : record.minimum(), record.snapshot(),
                    record.added(), record.existing(), record.deleted(), record.rows(), record.kept(),
                    record.removed(), record.partitions(), record.key(), record.first())));
        }
        records.addAll(added);
        final var copy = Malformed.unwrap(Malformed.unwrap(root.child("metadata")).child("snap-"
                + snapshot.get("snapshot-id") + "-1-" + Ids.uuid() + ".avro"));
        rebased.add(copy);
        Manifests.write(storage, copy, options.avro(), records);
        replaced.add(list);
        return Paths.reference(copy);
    }

    /**
     * Writes the prepared metadata, then deletes the manifest lists nothing names any more. A transaction whose
     * statements staged no snapshot changes nothing.
     */
    @Override
    public Result<Void, ErrorDetails> commit() {
        if (prepared == null) {
            return written.isEmpty() ? Result.ok(null)
                    : Result.fail(Kind.INVALID, "The commit of " + root + " is not prepared");
        }
        final var outcome = prepared.commit();
        if (outcome.ok()) {
            Participant.clear(stale);
            Staging.discard(storage, lists);
            // The staged lists the rebased ones replace are named by nothing.
            Staging.discard(storage, replaced);
        }
        return outcome;
    }

    @Override
    public Result<Void, ErrorDetails> abort() {
        if (prepared != null) {
            final var aborted = prepared.abort();
            if (!aborted.ok()) {
                return aborted;
            }
        }
        Participant.clear(stale);
        final var files = new ArrayList<>(written);
        files.addAll(rebased);
        files.addAll(lists);
        final var failed = Staging.discard(storage, files);
        if (!failed.isEmpty()) {
            return Result.fail(Kind.IO, "Transaction " + id + " could not delete what it staged in " + root + ": "
                    + String.join("; ", failed));
        }
        return Result.ok(null);
    }

    @Override
    public Result<Boolean, ErrorDetails> committed() {
        return prepared == null ? Result.ok(false) : prepared.committed();
    }

    @Override
    public Result<Void, ErrorDetails> release() {
        return prepared == null ? Result.ok(null) : Holding.released(prepared);
    }

    /**
     * Prepares again from the staged snapshots, so the manifest lists the first prepare rebased are named by nothing
     * once it succeeds.
     */
    @Override
    public Result<Void, ErrorDetails> rebase() {
        final var old = prepared;
        if (old == null) {
            return prepare();
        }
        final var previous = List.copyOf(rebased);
        final var gone = List.copyOf(replaced);
        final var first = base;
        prepared = null;
        rebased.clear();
        replaced.clear();
        final var outcome = Participant.rebased(old, this::prepare, () -> {
            prepared = old;
            base = first;
        });
        if (outcome.ok()) {
            stale.add(old);
            // A stale commit names the lists it was prepared with: they go with it.
            lists.addAll(previous);
        } else {
            final var orphans = List.copyOf(rebased);
            rebased.clear();
            rebased.addAll(previous);
            replaced.clear();
            replaced.addAll(gone);
            Staging.discard(storage, orphans);
        }
        return outcome;
    }

    @Override
    public Map<String, Object> record() {
        final var record = new LinkedHashMap<String, Object>();
        record.put("key", key());
        record.put("kind", "iceberg");
        record.put("backend", Backends.describe(backend));
        if (prepared != null) {
            final var token = new LinkedHashMap<>(prepared.token());
            if (base != null) {
                token.put("base", base);
            }
            record.put("token", token);
        }
        return record;
    }
}

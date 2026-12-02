package org.libdbm.bigdata.format.iceberg.internal;

import org.libdbm.bigdata.core.*;
import org.libdbm.bigdata.core.internal.Backoff;
import org.libdbm.bigdata.core.internal.Columns;
import org.libdbm.bigdata.core.internal.Malformed;
import org.libdbm.bigdata.format.iceberg.IcebergBackend;
import org.libdbm.bigdata.format.iceberg.IcebergMetadata;
import org.libdbm.bigdata.format.iceberg.internal.Plan.DataFile;
import org.libdbm.bigdata.format.iceberg.internal.Plan.Entry;
import org.libdbm.bigdata.format.iceberg.internal.Plan.Manifest;
import org.libdbm.bigdata.format.iceberg.internal.Plan.Summary;
import org.libdbm.bigdata.format.parquet.ParquetWriter;
import org.libdbm.bigdata.scan.Mutations;
import org.libdbm.bigdata.storage.Location;

import java.nio.charset.StandardCharsets;
import java.util.*;

/**
 * The commit of an Iceberg UPDATE, DELETE or MERGE, with the position delete file's schema. Failures throw a
 * {@link Malformed}.
 */
public final class Rewrites {

    /**
     * The field id of a position delete file's {@code file_path} column.
     */
    public static final int PATH = 2147483546;

    /**
     * The field id of a position delete file's {@code pos} column.
     */
    public static final int POSITION = 2147483545;

    /**
     * The schema of a position delete file.
     */
    public static final Schema DELETES = new Schema(List.of(Field.of("file_path", DataType.STRING, false).withId(PATH),
            Field.of("pos", DataType.INT64, false).withId(POSITION)));

    /**
     * The most rows in a batch the isolation check reads, as a statement reads them.
     */
    private static final int BATCH = 10_000;

    private Rewrites() {
    }

    /**
     * Commits a snapshot on top of {@code scan}'s that:
     *
     * <ul>
     *   <li>adds a position delete file ({@code data/<commit>-deletes-<i>.parquet}, sorted, its
     *       {@code referenced_data_file} set) for each data file in {@code deleted}, under that file's spec and
     *       partition, in a new delete manifest for each spec;</li>
     *   <li>removes each data file in {@code removed}, rewriting each manifest that lists one (that file DELETED, the
     *       others EXISTING, sequence numbers made explicit), with the position delete files that apply to it;</li>
     *   <li>adds the data files {@code output} wrote, under the default spec, in one manifest.</li>
     * </ul>
     * <p>
     * Its operation is {@code delete} when it only adds delete files, else {@code overwrite}, with its summary
     * counts. Every change was decided against {@code scan}'s snapshot, default spec and schema, so the build is
     * CONFLICT when the spec or schema moved, when the backend calls it a second time after a lost publish, or when
     * the snapshot moved, unless {@code where} is given and every snapshot since only appended data files none of
     * whose rows {@code where} matches: then the commit is built on the new head without
     * planning again, as Iceberg's serializable isolation allows. {@link Backoff#again} runs the statement again on a
     * CONFLICT. Every file written is recorded in {@code staged} as it is written.
     *
     * @param commits the table's commits
     * @param scan    the scan the changes were decided against
     * @param output  the new data files, not yet closed
     * @param sources the spec {@code output} writes under
     * @param deleted the rows deleted by position
     * @param removed the data files removed whole
     * @param staged  the files written, for the cleanup
     * @param where   the predicate of a DELETE or UPDATE, which appended rows are checked against; null for a MERGE
     * @return the committed version, or the backend's failure: CONFLICT "Iceberg table &lt;root&gt; changed while it
     * was being modified; retry"
     * @throws Malformed a failure before the commit
     */
    public static Result<Long, ErrorDetails> commit(final Commits commits, final Planner.Scan scan,
                                                    final Output output, final List<Specs.Source> sources, final List<Marked> deleted,
                                                    final List<Planner.File> removed, final List<Location> staged, final Mutations.Where where) {
        final var storage = commits.storage();
        final var root = commits.root();
        final var name = root.toString();
        final var options = commits.options();
        final var commit = output.commit();
        final var snapshot = output.snapshot();
        final var now = System.currentTimeMillis();
        final var schema = scan.schema();
        final var json = scan.metadata().json();
        final var data = Malformed.unwrap(root.child("data"));
        final var metadata = Malformed.unwrap(root.child("metadata"));

        // Position delete files, one per data file, grouped by spec.
        final var bySpec = new LinkedHashMap<Integer, List<Entry>>();
        var positions = 0L;
        for (var index = 0; index < deleted.size(); index++) {
            final var marked = deleted.get(index);
            final var file = marked.file().entry().file();
            final var target = file.path();
            final var path = Malformed.unwrap(data.child(commit + "-deletes-" + index + ".parquet"));
            final var sorted = marked.positions().clone();
            Arrays.sort(sorted);
            final var table = deletes(target, sorted);
            staged.add(path);
            Malformed.unwrap(new ParquetWriter(options.parquet()).write(storage, path, table));
            positions += sorted.length;
            final var counts = new Statistics(DELETES).add(table).counts();
            bySpec.computeIfAbsent(marked.file().spec(), spec -> new ArrayList<>()).add(entry(snapshot,
                    new DataFile(Plan.POSITION, Paths.reference(path), "PARQUET", file.partition(), sorted.length,
                            Output.size(storage, path), null, counts.values(), counts.nulls(), null, counts.lower(),
                            counts.upper(), null, null, null, null, target, null, null, null)));
        }
        final var manifests = new ArrayList<Written>();
        for (final var group : bySpec.entrySet()) {
            final var path = Malformed.unwrap(metadata.child(commit + "-d" + group.getKey() + ".avro"));
            staged.add(path);
            Manifests.write(storage, path, options.avro(), fields(json, schema, group.getKey(), name), true,
                    group.getValue());
            manifests.add(new Written(path, group.getKey(), Plan.POSITION, group.getValue().size(),
                    rows(group.getValue()), null));
        }

        // New data files, under the default spec.
        final var resolved = output.resolved();
        final var additions = output.close();
        final var values = output.values();
        if (!additions.isEmpty()) {
            final var path = Malformed.unwrap(metadata.child(commit + "-m0.avro"));
            staged.add(path);
            Manifests.write(storage, path, options.avro(), resolved.fields(), false, additions);
            manifests.add(new Written(path, resolved.id(), Plan.DATA, additions.size(), rows(additions),
                    resolved.fields().isEmpty() ? null : resolved.fields().stream().map(field -> Statistics.summary(
                            field, values.stream().map(value -> value.get(field.name())).toList())).toList()));
        }

        // Manifests that list a removed file, or a position delete file of one, rewritten.
        final var gone = new HashSet<String>();
        removed.forEach(file -> gone.add(file.entry().file().path()));
        final var dropped = scan.positions().stream().filter(file -> gone.contains(target(file.entry().file())))
                .toList();
        final var droppedPaths = new HashSet<String>();
        dropped.forEach(file -> droppedPaths.add(file.entry().file().path()));
        final var affected = new HashSet<Location>();
        removed.forEach(file -> affected.add(file.manifest()));
        dropped.forEach(file -> affected.add(file.manifest()));
        final var external = options.external();
        final var rewritten = new HashMap<Location, Manifest>();
        var removedRows = 0L;
        if (!affected.isEmpty()) {
            final var prior = Manifests.prior(storage, root, json, options.avro(), external);
            for (var index = 0; index < prior.size(); index++) {
                final var record = prior.get(index);
                final var source = Paths.confined(storage, root, record.path(), external);
                if (!affected.contains(source)) {
                    continue;
                }
                final var content = record.content();
                final var entries = new ArrayList<Entry>();
                var existing = 0;
                var existingRows = 0L;
                var deletedFiles = 0;
                var deletedRows = 0L;
                var low = record.sequence();
                try (var listed = Manifests.entries(storage, source, options.avro(), record.sequence())) {
                    for (final var iterator = listed.iterator(); iterator.hasNext(); ) {
                        final var entry = iterator.next();
                        if (entry.status() == Plan.DELETED) {
                            continue;
                        }
                        final var file = entry.file();
                        final var drop = (content == Plan.DATA ? gone : droppedPaths).contains(file.path());
                        if (drop) {
                            deletedFiles++;
                            deletedRows += file.records();
                            if (content == Plan.DATA) {
                                removedRows += file.records();
                            }
                        } else {
                            existing++;
                            existingRows += file.records();
                        }
                        low = Math.min(low, entry.sequence());
                        // Explicit: the rewritten manifest gets a new sequence number, which an entry left to inherit
                        // one would take; so does the snapshot id, which the Iceberg spec inherits from the manifest
                        // list.
                        entries.add(new Entry(drop ? Plan.DELETED : Plan.EXISTING, drop ? Long.valueOf(snapshot)
                                : Objects.requireNonNullElse(entry.snapshot(), record.snapshot()), entry.sequence(),
                                entry.files(), file));
                    }
                }
                final var path = Malformed.unwrap(metadata.child(commit + "-r" + index + ".avro"));
                staged.add(path);
                Manifests.write(storage, path, options.avro(), fields(json, schema, record.spec(), name),
                        content != Plan.DATA, entries);
                rewritten.put(source, new Manifest(Paths.reference(path), Output.size(storage, path), record.spec(),
                        content, record.sequence(), low, record.snapshot(), 0, existing, deletedFiles, 0L,
                        existingRows, deletedRows, record.partitions(), record.key(), record.first()));
            }
        }

        // The snapshot the changes were decided against; null for an empty table, whose metadata may also write that
        // as -1.
        final var head = scan.snapshot() == null ? null : scan.snapshot().get("snapshot-id");
        final var spec = json.get("default-spec-id");
        final var current = json.get("current-schema-id");
        final var list = Malformed.unwrap(metadata.child("snap-" + snapshot + "-0-" + commit + ".avro"));
        final var added = additions.size();
        final var addedRows = rows(additions);
        final var only = removed.isEmpty() && additions.isEmpty();
        final var summary = new LinkedHashMap<String, String>();
        summary.put("operation", only ? "delete" : "overwrite");
        summary.put("added-data-files", String.valueOf(added));
        summary.put("deleted-data-files", String.valueOf(removed.size()));
        summary.put("added-delete-files", String.valueOf(deleted.size()));
        summary.put("added-position-delete-files", String.valueOf(deleted.size()));
        summary.put("removed-delete-files", String.valueOf(dropped.size()));
        summary.put("added-position-deletes", String.valueOf(positions));
        summary.put("added-records", String.valueOf(addedRows));
        summary.put("deleted-records", String.valueOf(removedRows));
        final var called = new boolean[1];
        final IcebergBackend.Build build = (previous, version) -> Malformed.capture(() -> {
            // A second call follows a lost publish, which the statement's next run retries.
            final var prior = previous.map(IcebergMetadata::json).orElse(null);
            final var conflict = new Malformed(new ErrorDetails(Kind.CONFLICT, "Iceberg table " + name + " changed "
                    + "while it was being modified; retry"));
            if (called[0] || prior == null || !Objects.equals(prior.get("default-spec-id"), spec)
                    || !Objects.equals(prior.get("current-schema-id"), current)) {
                throw conflict;
            }
            final var moved = prior.get("current-snapshot-id");
            final var latest = Long.valueOf(-1).equals(moved) ? null : moved;
            if (!Objects.equals(latest, head) && !isolated(commits, scan, previous.get(), latest, head, where)) {
                throw conflict;
            }
            called[0] = true;
            Commits.writable(prior, name);
            final var sequence = Commits.whole(prior, "last-sequence-number", 0L, name) + 1;
            final var records = new ArrayList<Manifest>();
            for (final var manifest : manifests) {
                records.add(new Manifest(Paths.reference(manifest.path()), Output.size(storage, manifest.path()),
                        manifest.spec(), manifest.content(), sequence, sequence, snapshot, manifest.added(), 0, 0,
                        manifest.rows(), 0L, 0L, manifest.partitions(), null, null));
            }
            // A manifest this commit rewrites that the head does not list was rewritten by another
            // commit (a merging append); listing this one's rewrite beside it would carry its files twice.
            final var listed = new ArrayList<Location>();
            final var carried = Manifests.prior(storage, root, prior, options.avro(), external);
            for (final var record : carried) {
                listed.add(Paths.confined(storage, root, record.path(), external));
            }
            if (!listed.containsAll(rewritten.keySet())) {
                throw new Malformed(new ErrorDetails(Kind.CONFLICT, "Iceberg table " + name + " rewrote a manifest "
                        + "this change rewrites; retry"));
            }
            for (var index = 0; index < carried.size(); index++) {
                final var record = carried.get(index);
                final var replaced = rewritten.get(listed.get(index));
                records.add(replaced == null ? record : new Manifest(replaced.path(), replaced.length(),
                        replaced.spec(), replaced.content(), sequence, replaced.minimum(), snapshot, replaced.added(),
                        replaced.existing(), replaced.deleted(), replaced.rows(), replaced.kept(), replaced.removed(),
                        replaced.partitions(), replaced.key(), replaced.first()));
            }
            staged.add(list);
            Manifests.write(storage, list, options.avro(), records);
            final var claimed = Specs.resolve(prior, sources, name);
            final var last = Math.toIntExact(Commits.whole(prior, "last-column-id", 0L, name));
            return commits.publish(commits.metadata(previous.get(), new Commits.Change(schema, snapshot, sequence, now,
                    Paths.reference(list), true, claimed, Map.of(), last, Commits.totals(summary, records))));
        });
        return Backends.of(options, storage).commit(storage, root, build, false);
    }

    /**
     * Whether a commit decided against {@code scan}, whose snapshot is {@code head}, may land on {@code previous},
     * whose snapshot {@code latest} is newer. Every snapshot from {@code latest} back to
     * {@code head} must be an {@code append}, and no live row of a data file {@code scan} did not read may match
     * {@code where}; a chain that does not reach {@code head}, no {@code where} (a MERGE), or no {@code head} (an
     * empty table) is not isolated.
     */
    private static boolean isolated(final Commits commits, final Planner.Scan scan, final IcebergMetadata previous,
                                    final Object latest, final Object head, final Mutations.Where where) {
        if (where == null || head == null || !(latest instanceof Long)) {
            return false;
        }
        final var snapshots = new HashMap<Object, Map<?, ?>>();
        if (previous.json().get("snapshots") instanceof List<?> list) {
            for (final var item : list) {
                if (item instanceof Map<?, ?> snapshot) {
                    snapshots.put(snapshot.get("snapshot-id"), snapshot);
                }
            }
        }
        for (Object id = latest; !Objects.equals(id, head); ) {
            final var snapshot = snapshots.get(id);
            // The chain to the base is gone, or a snapshot since did more than append.
            if (snapshot == null || !(snapshot.get("summary") instanceof Map<?, ?> summary)
                    || !"append".equals(summary.get("operation"))) {
                return false;
            }
            id = snapshot.get("parent-snapshot-id");
        }
        final var known = new HashSet<String>();
        scan.data().forEach(file -> known.add(file.entry().file().path()));
        final var storage = commits.storage();
        final var options = commits.options();
        final var now = Planner.plan(storage, commits.root(), previous, options, null);
        for (final var file : now.data()) {
            if (known.contains(file.entry().file().path())) {
                continue;
            }
            // An append adds no deletes, and no earlier delete applies to a file added after it.
            try (var rows = Files.live(storage, now, Deletes.NONE, file, null, null, options.parquet(), BATCH)) {
                for (final var iterator = rows.iterator(); iterator.hasNext(); ) {
                    final var matched = Changes.matches(where, iterator.next().rows());
                    for (var i = 0; i < matched.size(); i++) {
                        if (Boolean.TRUE.equals(matched.value(i))) {
                            return false;
                        }
                    }
                }
            }
        }
        return true;
    }

    /**
     * The position delete rows of {@code positions} of the data file recorded as {@code target}.
     */
    private static Table deletes(final String target, final long[] positions) {
        final List<Column> columns = List.of(
                Malformed.unwrap(Columns.of(DELETES.fields().getFirst(), Collections.nCopies(positions.length,
                        target))),
                Malformed.unwrap(Columns.of(DELETES.fields().get(1), Arrays.stream(positions).boxed().toList())));
        return Malformed.unwrap(Table.of("deletes", columns, DELETES));
    }

    /**
     * The one data file the position delete file {@code file} applies to, or null when it may apply to several:
     * its {@code referenced_data_file}, or else its {@code file_path} column's bounds when
     * both are the same path, as Iceberg itself reads a format version 2 table, whose writers need not set
     * {@code referenced_data_file}.
     *
     * @param file a position delete file
     * @return the data file's path as recorded, or null
     */
    public static String target(final DataFile file) {
        if (file.referenced() != null) {
            return file.referenced();
        }
        final var low = bound(file.lower());
        return low != null && low.equals(bound(file.upper())) ? low : null;
    }

    private static String bound(final Map<Integer, byte[]> bounds) {
        final var value = bounds == null ? null : bounds.get(PATH);
        return value == null ? null : new String(value, StandardCharsets.UTF_8);
    }

    /**
     * The total {@code record_count} of {@code entries}.
     */
    private static long rows(final List<Entry> entries) {
        return entries.stream().mapToLong(entry -> entry.file().records()).sum();
    }

    /**
     * A manifest entry ADDED by {@code snapshot} for {@code file}.
     */
    private static Entry entry(final long snapshot, final DataFile file) {
        return new Entry(Plan.ADDED, snapshot, null, null, file);
    }

    /**
     * The fields of the spec {@code spec} of {@code json}, with their field ids, as a manifest's partition record
     * declares them, shared with {@link Merges}.
     *
     * @param json   the metadata
     * @param schema its current schema, each top-level field carrying its id
     * @param spec   the spec's id
     * @param table  the table, for the message
     * @return the fields, in order
     * @throws Malformed CORRUPT for a spec the metadata does not declare, or as {@link Specs#current} fails
     */
    static List<Specs.Partition> fields(final Map<String, Object> json, final Schema schema, final int spec,
                                        final String table) {
        final var sources = Specs.current(json, schema, table, spec);
        final var declared = Specs.specs(json, table).stream().filter(found -> found.id() == spec).findFirst()
                .orElseThrow(() -> Malformed.corrupt("Iceberg table " + table + " declares no partition spec "
                        + spec));
        final var fields = new ArrayList<Specs.Partition>(sources.size());
        for (var index = 0; index < sources.size(); index++) {
            final var source = sources.get(index);
            final var identity = source.transform() instanceof Transform.Identity;
            fields.add(new Specs.Partition(source.name(), source.source(), declared.fields().get(index).id(),
                    source.transform(), source.type(), source.precision(), source.scale(), source.uuid() && identity,
                    source.local() && identity));
        }
        return fields;
    }

    /**
     * A data file some of whose rows a merge-on-read statement deletes.
     *
     * @param file      the data file
     * @param positions the positions of the rows it deletes, in any order
     */
    public record Marked(Planner.File file, long[] positions) {

        /**
         * The file, its positions copied.
         *
         * @param file      the data file
         * @param positions the positions
         */
        public Marked {
            positions = positions.clone();
        }
    }

    /**
     * A manifest the commit writes, with what its manifest-list record needs once the sequence number is known.
     */
    private record Written(Location path, int spec, int content, int added, long rows, List<Summary> partitions) {
    }
}

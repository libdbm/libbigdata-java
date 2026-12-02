package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.*;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.iceberg.internal.*;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Entry;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Manifest;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Summary;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.stream.Stream;

/**
 * Writes Apache Iceberg tables at format version 2: a Parquet data file
 * carrying the schema's field ids, an Avro manifest and manifest list with Iceberg's canonical schemas, and the next
 * {@code metadata/v<n>.metadata.json}, published through the options' backend.
 *
 * <p>A failure is an Err, never thrown: INVALID for options that fail {@link IcebergOptions#check}, before storage
 * is touched, for a NULL appended to a required column, and for a partition column the table lacks; SCHEMA for an
 * append whose schema differs from the table's; UNSUPPORTED for a table of format version 1 or 3, or a
 * partition transform this library cannot compute or whose source type it does not take; CORRUPT for metadata this
 * writer cannot build on (a dangling {@code current-schema-id}, a missing manifest list); LIMIT for metadata over
 * {@link IcebergOptions#ceiling} and for more than {@link IcebergOptions#maxPartitions} partitions; CONFLICT when
 * the commit's retries run out or the schema or partition spec changed concurrently; INDETERMINATE when the commit
 * may have landed (the staged files are kept); TIMEOUT and the storage's failures. Staged files are removed on every
 * other failure, and IO, caused by it, reports a file that could not be.
 */
public final class IcebergWriter {

    private static final Logger LOGGER = LoggerFactory.getLogger(IcebergWriter.class);

    private final IcebergOptions options;

    /**
     * A writer with {@code options}: the mode, the backend, the metadata ceiling, whether paths may leave the root,
     * and how the data files and manifests are written.
     *
     * @param options the options, which each entry point checks with {@link IcebergOptions#check}
     */
    public IcebergWriter(final IcebergOptions options) {
        this.options = Objects.requireNonNull(options, "options");
    }

    /**
     * Runs {@code write} into {@code output} and closes it, returning its entries. On a failure every open file is
     * abandoned; either way every file opened is recorded in {@code staged}, so the cleanup removes it, or reports it
     * when it cannot.
     */
    private static List<Entry> stage(final Output output, final List<Location> staged, final Runnable write) {
        try {
            write.run();
            return output.close();
        } catch (final RuntimeException error) {
            output.abort();
            throw error;
        } finally {
            staged.addAll(output.written());
        }
    }

    /**
     * Writes {@code table} as a new snapshot, INT8 and INT16 columns widened to INT32 (Iceberg's smallest integer).
     * On a location with no metadata it creates the table: schema id 0, field ids 1 to N depth first, spec 0 (identity
     * over {@link IcebergOptions#partitions}, partition field ids from 1000), a new {@code table-uuid} and
     * {@code location} the absolute root. An append must match the
     * current schema by structure (names and Iceberg types in order, nested ones too), the rows deciding nullability,
     * and reuses its field ids; a column the table declares {@code timestamp} is written as declared, and one it
     * declares {@code uuid} takes STRING data, each value a UUID's text, stored as the Iceberg spec stores a uuid (a
     * 16-byte fixed of Parquet's UUID logical type, its bounds the 16 bytes; another value is INVALID). An overwrite
     * adds the schema under the next schema id, keeping the ids of columns whose name and type are unchanged, and keeps
     * prior schemas and snapshots for time travel. An append without {@code partitions} writes under the table's
     * current default spec, whatever its transforms; any other write under identity partitions over {@code partitions},
     * an existing spec of the same partitioning reused, a new one registered otherwise. The rows go to one data file
     * per partition, {@code data/00000-<i>-<uuid>.parquet}, the partition columns kept in the data, listed by one new
     * manifest declaring the spec, with each file's partition values and per-column counts and bounds; its
     * manifest-list record summarizes each partition field, and an append's manifest list carries the prior manifests
     * after it, the small data manifests of a spec merged once there are {@code commit.manifest.min-count-to-merge}
     * (100) of them: packed in list order into manifests of at most {@code commit.manifest.target-size-bytes} (8 MiB)
     * of source, named {@code metadata/<token>-merged-<snapshot>.avro}, each entry EXISTING with its snapshot and
     * sequence numbers written out; {@code commit.manifest-merge.enabled} {@code false} turns it off. The new manifest
     * and the delete manifests are never merged.
     *
     * @param storage where the table is
     * @param root    the table's root, made absolute when local
     * @param table   the rows
     * @return the committed version, or the failure
     */
    public Result<Long, ErrorDetails> write(final Storage storage, final Location root, final Table table) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(root, "root");
        Objects.requireNonNull(table, "table");
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        final var commits = new Commits(storage, Paths.absolute(root), options);
        final var staged = new ArrayList<Location>();
        return commits.run(staged, () -> write(commits, Commits.widen(table), staged));
    }

    /**
     * Writes {@code batches} as a new snapshot, as {@link #write(Storage, Location, Table)} writes a table, streaming:
     * the batches go to one Parquet file per open partition, a row group buffered for each, with each
     * file's statistics accumulated as they pass, so a write holds one row group per open partition rather than the
     * whole table. An append checks each batch for a NULL in a column the table declares required as it arrives,
     * against the schema of the version the write began at; the commit is CONFLICT when a concurrent commit changed
     * the table's required columns. The partition cap counts partitions as they open, LIMIT when one past it opens.
     * An empty batch is skipped, so a stream of no rows writes no data file. An Err in the stream, or an exception it
     * throws, abandons every open file and removes those written; the stream is closed.
     *
     * @param storage where the table is
     * @param root    the table's root, made absolute when local
     * @param schema  the schema of every batch
     * @param batches the rows
     * @return the committed version, or the failure: SCHEMA also for a batch whose fields differ from {@code schema}
     * in name, order or exact type, and a failed batch's own Err
     */
    public Result<Long, ErrorDetails> write(final Storage storage, final Location root, final Schema schema,
                                            final Stream<Result<Table, ErrorDetails>> batches) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(root, "root");
        Objects.requireNonNull(schema, "schema");
        Objects.requireNonNull(batches, "batches");
        try (batches) {
            final var checked = options.check();
            if (!checked.ok()) {
                return checked.cast();
            }
            final var commits = new Commits(storage, Paths.absolute(root), options);
            final var staged = new ArrayList<Location>();
            return commits.run(staged, () -> write(commits, schema, batches, staged));
        }
    }

    /**
     * Stages the data files and manifest, then commits, recording each staged file in {@code staged}.
     */
    private Result<Long, ErrorDetails> write(final Commits commits, final Table table, final List<Location> staged) {
        final var start = start(commits, table.schema());
        if (start.append() && start.committed() != null) {
            commits.required(start.committed(), table);
        }
        // The cap is met as the partitions are found, before any file is written.
        final var output = output(commits, start);
        final var entries = stage(output, staged, () -> output.add(table));
        return commit(commits, start, output, entries, staged, prior -> commits.required(prior, table));
    }

    /**
     * Streams {@code batches} to data files, then commits, recording the files in {@code staged} once written, or
     * once the write fails.
     */
    private Result<Long, ErrorDetails> write(final Commits commits, final Schema schema,
                                             final Stream<Result<Table, ErrorDetails>> batches, final List<Location> staged) {
        final var widened = Commits.widen(Table.empty("iceberg", schema)).schema();
        final var start = start(commits, widened);
        final var checks = start.append() && start.committed() != null;
        // The rows are checked for NULLs as they pass, against the required columns the write began with; the commit
        // refuses a version whose required columns differ.
        final var required = checks ? Commits.required(start.committed()) : List.<String>of();
        final var output = output(commits, start);
        final var entries = stage(output, staged, () -> {
            for (final var iterator = batches.iterator(); iterator.hasNext(); ) {
                final var batch = Malformed.unwrap(iterator.next());
                if (!schema.encodes(batch.schema())) {
                    throw new Malformed(new ErrorDetails(Kind.SCHEMA, "An Iceberg write batch's schema does not "
                            + "match the schema of the write; every batch must have the same columns in the same "
                            + "order and exact type:\n  write: " + schema + "\n  batch: " + batch.schema()));
                }
                if (batch.size() == 0) {
                    continue;
                }
                final var data = Commits.widen(batch);
                if (checks) {
                    commits.required(start.committed(), data);
                }
                output.add(data);
            }
        });
        final var root = commits.root();
        return commit(commits, start, output, entries, staged, prior -> {
            if (!Commits.required(prior).equals(required)) {
                throw new Malformed(new ErrorDetails(Kind.CONFLICT, "Iceberg write aborted on " + root + ": a "
                        + "concurrent commit changed the table's required columns since this write checked its rows "
                        + "(retry the write)"));
            }
        });
    }

    /**
     * Reads the current metadata and checks a write of {@code schema} against it. An incompatible append is refused
     * before anything is written: it would rebind the old data files to a new schema.
     */
    private Start start(final Commits commits, final Schema schema) {
        final var root = commits.root();
        final var name = root.toString();
        final var append = options.mode() == IcebergWriteMode.APPEND;
        // The current metadata gives the ids an append reuses and an overwrite keeps.
        final var json = commits.head().map(IcebergMetadata::json).orElse(null);
        Map<String, Integer> reuse = Map.of();
        var last = 0;
        Map<String, Object> committed = null;
        if (json != null) {
            Commits.writable(json, name);
            committed = Metadata.schema(json, name);
            if (append) {
                if (!Schemas.same(committed, Schemas.listed(json), schema)) {
                    throw new Malformed(new ErrorDetails(Kind.SCHEMA, "Iceberg append schema mismatch on " + root
                            + ": the incoming schema differs from the existing table schema (only identical-schema "
                            + "appends are supported; use overwrite to replace the schema)"));
                }
                reuse = Schemas.ids(committed);
            } else {
                reuse = Schemas.reuse(committed, schema);
            }
            last = Math.toIntExact(Commits.whole(json, "last-column-id", 0L, name));
        }
        // The data file's field ids are the metadata's, so engines binding columns by id find them.
        final var built = Schemas.build(schema, 0, reuse, last).schema();
        final var stamped = append && committed != null ? Schemas.declare(built, committed) : built;
        // An append without partitions writes under the table's current spec, whatever its transforms; any other
        // write under the options' identity partitions.
        final var sources = append && json != null && options.partitions().isEmpty()
                ? Specs.current(json, stamped, name, null) : Specs.identity(stamped, options.partitions(), name);
        return new Start(append, json, committed, schema, stamped, sources, reuse, last);
    }

    private Output output(final Commits commits, final Start start) {
        return new Output(commits.storage(), commits.root(), options, start.json(), start.stamped(), start.sources());
    }

    /**
     * Writes the manifest of {@code entries} and commits it through the backend, {@code verify} run against the
     * schema object of each attempt's metadata when the write appends.
     */
    private Result<Long, ErrorDetails> commit(final Commits commits, final Start start, final Output output,
                                              final List<Entry> entries, final List<Location> staged, final Consumer<Map<String, Object>> verify) {
        final var storage = commits.storage();
        final var root = commits.root();
        final var name = root.toString();
        final var append = start.append();
        final var schema = start.schema();
        final var sources = start.sources();
        final var resolved = output.resolved();
        final var snapshot = output.snapshot();
        final var commit = output.commit();
        final var values = output.values();
        // The manifest list summarizes each partition field over the manifest's files, so a reader can skip the
        // manifest without opening it.
        final List<Summary> summaries = resolved.fields().isEmpty() ? null : resolved.fields().stream()
                .map(field -> Statistics.summary(field, values.stream()
                        .map(value -> value.get(field.name())).toList())).toList();
        final var total = entries.stream().mapToLong(entry -> entry.file().records()).sum();
        final var metadata = Malformed.unwrap(root.child("metadata"));
        final var manifest = Malformed.unwrap(metadata.child(commit + "-m0.avro"));
        staged.add(manifest);
        Manifests.write(storage, manifest, options.avro(), resolved.fields(), false, entries);
        final var length = Output.size(storage, manifest);
        final var list = Malformed.unwrap(metadata.child("snap-" + snapshot + "-0-" + commit + ".avro"));
        final var now = System.currentTimeMillis();
        // The manifests the latest attempt merged the small ones into.
        final var merged = new ArrayList<Location>();

        final IcebergBackend.Build build = (previous, version) -> Malformed.capture(() -> {
            final var prior = previous.map(IcebergMetadata::json).orElse(null);
            if (prior != null) {
                Commits.writable(prior, name);
                // The pre-check read a possibly stale version; a schema change landing since would publish this
                // file under a schema it was not written for.
                if (append && !Schemas.same(Metadata.schema(prior, name), Schemas.listed(prior), schema)) {
                    throw new Malformed(new ErrorDetails(Kind.CONFLICT, "Iceberg append schema mismatch on " + root
                            + ": the table schema changed concurrently; retry the write against the new schema"));
                }
                if (append) {
                    verify.accept(Metadata.schema(prior, name));
                }
            }
            // The manifest's partition record was written under the pre-read's spec id and field ids.
            final var claimed = Specs.resolve(prior, sources, name);
            if (claimed.id() != resolved.id() || !Specs.same(claimed.fields(), resolved.fields())) {
                throw new Malformed(new ErrorDetails(Kind.CONFLICT, "Iceberg partition spec changed concurrently on "
                        + root + " (resolved spec " + resolved.id() + ", now " + claimed.id() + "); retry the write"));
            }
            final var sequence = (prior == null ? 0L : Commits.whole(prior, "last-sequence-number", 0L, name)) + 1;
            final var manifests = new ArrayList<Manifest>();
            manifests.add(Manifests.added(Paths.reference(manifest), length, snapshot, sequence, total,
                    entries.size(), claimed.id(), summaries));
            // An attempt that lost its version leaves nothing behind.
            for (final var location : merged) {
                storage.delete(location);
            }
            staged.removeAll(merged);
            merged.clear();
            if (append && prior != null) {
                try {
                    manifests.addAll(Merges.merge(storage, root, options, prior, start.stamped(), Manifests.prior(
                            storage, root, prior, options.avro(), options.external()), snapshot, sequence, merged));
                } finally {
                    staged.addAll(merged);
                }
            }
            if (!staged.contains(list)) {
                staged.add(list);
            }
            Manifests.write(storage, list, options.avro(), manifests);
            final var summary = Commits.totals(Map.of("operation", append ? "append" : "overwrite"), manifests);
            return commits.publish(commits.metadata(previous.orElse(null), new Commits.Change(schema, snapshot,
                    sequence, now, Paths.reference(list), append, claimed, start.reuse(), start.last(), summary)));
        });
        return Backends.of(options, storage).commit(storage, root, build, false);
    }

    /**
     * Expires old snapshots. Kept are the newest {@code retain} snapshots by
     * {@code timestamp-ms}, every snapshot at or after {@code before}, the current snapshot, and every snapshot a ref
     * names (a tag's, and a branch's head with its ancestors up to its {@code min-snapshots-to-keep}). Nothing to
     * expire returns 0 without committing. Otherwise the survivors are re-derived against the version the commit
     * claims, the pruned {@code snapshots} and {@code snapshot-log} are published first, through the options'
     * backend, and then the files only expired snapshots reach (manifest lists, manifests, data and delete files,
     * DELETED entries counted as reached) are deleted, each confined to the root unless
     * {@link IcebergOptions#external}. Schemas are kept: a retained snapshot binds its own. With
     * {@link IcebergOptions#oversized} a table whose metadata is over the read cap is read, so it can be pruned.
     *
     * @param storage where the table is
     * @param root    the table's root, made absolute when local
     * @param retain  the newest snapshots to keep, at least 1
     * @param before  snapshots at or after this time are kept; null for no cutoff
     * @return the number of snapshots expired, or the failure: INVALID for options that fail
     * {@link IcebergOptions#check} or a {@code retain} below 1; MISSING "Cannot expire snapshots: no Iceberg
     * table at &lt;root&gt;"; CONFLICT when the table vanished during the expiry or the commit lost; CORRUPT,
     * deleting nothing, when a snapshot's manifest list or manifest is missing; DENIED for a file outside the
     * root; LIMIT for metadata over the read cap without {@code oversized}; IO when expired files could not be
     * deleted (the expiry has committed)
     */
    public Result<Integer, ErrorDetails> expire(final Storage storage, final Location root, final int retain,
                                                final Instant before) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(root, "root");
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        if (retain < 1) {
            return Result.fail(Kind.INVALID, "retain must be at least 1 (the current snapshot can never be expired): "
                    + retain);
        }
        return Expiry.expire(storage, Paths.absolute(root), options, retain, before);
    }

    /**
     * Removes orphaned files, best effort, as Delta's {@code DeltaLog.vacuum} does. A file under the table's
     * {@code data/} or {@code metadata/} is deleted when no live metadata names it and it is older than {@code older},
     * so a live writer's staged file is never touched. Named are the current metadata file, every file its
     * {@code metadata-log} names, {@code version-hint.text}, the statistics files it lists, and every file a snapshot
     * of the current metadata reaches: manifest lists, manifests, data, delete and Puffin files, DELETED entries
     * included. Files are compared by identity, through {@link Storage#confine}. When the named files cannot all be
     * read (no table, options that fail {@link IcebergOptions#check}, a missing manifest), nothing is deleted; a file
     * that cannot be listed, resolved or deleted is kept, as is a hidden file (a Hadoop {@code .crc} among them). Each
     * such failure is logged at WARN. Never fails.
     *
     * @param storage where the table is
     * @param root    the table's root, made absolute when local
     * @param older   the retention; null for the standard 7 days
     * @return the deleted files
     */
    public List<Location> vacuum(final Storage storage, final Location root, final Duration older) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(root, "root");
        final var checked = options.check();
        if (checked instanceof Err<Void, ErrorDetails>(var error)) {
            LOGGER.warn("Iceberg vacuum of {} deleted nothing: {}", root, error);
            return List.of();
        }
        return Vacuum.run(storage, Paths.absolute(root), options, older == null ? Vacuum.RETENTION : older);
    }

    /**
     * What a write reads before it writes: the current metadata (null for a new table) and its schema object, the
     * incoming schema, the id-stamped schema the data files carry, the spec's fields, the field ids kept and the
     * {@code last-column-id} new ids are assigned above.
     */
    private record Start(boolean append, Map<String, Object> json, Map<String, Object> committed, Schema schema,
                         Schema stamped, List<Specs.Source> sources, Map<String, Integer> reuse, int last) {
    }
}

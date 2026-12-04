package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Ids;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.delta.DeltaLog.Action;
import com.libdbm.bigdata.format.delta.DeltaLog.Add;
import com.libdbm.bigdata.format.delta.DeltaLog.Metadata;
import com.libdbm.bigdata.format.delta.DeltaLog.Protocol;
import com.libdbm.bigdata.format.delta.DeltaLog.Remove;
import com.libdbm.bigdata.format.delta.DeltaLog.Snapshot;
import com.libdbm.bigdata.format.delta.internal.Commits;
import com.libdbm.bigdata.format.delta.internal.Features;
import com.libdbm.bigdata.format.delta.internal.Invariants;
import com.libdbm.bigdata.format.delta.internal.Parts;
import com.libdbm.bigdata.format.delta.internal.Schemas;
import com.libdbm.bigdata.format.delta.internal.Statistics;
import com.libdbm.bigdata.format.delta.internal.Times;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.Invariant;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.util.JSON;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Stream;

/**
 * Writes Delta tables: creates a table (version 0 with its protocol and
 * metadata), and appends or overwrites data files, each commit one create-if-absent publish through the options'
 * coordinator. A row-level change (DELETE, UPDATE, MERGE) is {@link DeltaMutations}', the one entry for them.
 *
 * <p>A failure is an Err, never thrown: INVALID for options that fail {@link DeltaOptions#check}, before storage is
 * touched, for partitioning by every column, and for a violated invariant; LIMIT for more partitions than
 * {@link DeltaOptions#maxPartitions}; SCHEMA for an append whose schema or partitioning differs from the committed
 * one, or a {@code TIME} column onto a stored column without the marker; UNSUPPORTED for a table this library cannot
 * write (an unsupported protocol, column mapping, invariants without an evaluator); DENIED for an overwrite of a
 * table declaring {@code delta.appendOnly=true}; CONFLICT when the commit's retries run out, or when a concurrent
 * commit changed the invariants a streamed write checked its rows against; INDETERMINATE when the commit may have
 * landed (the staged files are kept); TIMEOUT, IO, and the log's own failures. Staged files are removed on every
 * other failure.
 */
public final class DeltaWriter {

    /**
     * The feature, and the table property, of a table of V2 checkpoints.
     */
    private static final String V2 = "v2Checkpoint";

    private static final String POLICY = "delta.checkpointPolicy";

    private final DeltaOptions options;

    /**
     * A writer with {@code options}: the mode, the partitioning, the {@code TIME} form, the coordinator, the
     * invariants evaluator and how the data files are written.
     *
     * @param options the options, which each entry point checks with {@link DeltaOptions#check}
     */
    public DeltaWriter(final DeltaOptions options) {
        this.options = Objects.requireNonNull(options, "options");
    }

    /**
     * Runs {@code write}, removing the {@code staged} files when it fails before the coordinator returns.
     */
    private static Result<Long, ErrorDetails> run(final Commits commits, final List<String> staged,
            final Supplier<Result<Long, ErrorDetails>> write) {
        try {
            final var outcome = Malformed.capture(write::get);
            if (!(outcome instanceof Ok<Result<Long, ErrorDetails>, ErrorDetails>(var committed))) {
                // Failed before the coordinator returned: nothing was committed, so the staged files go.
                commits.cleanup(staged);
                return outcome.cast();
            }
            return committed;
        } catch (final RuntimeException error) {
            commits.cleanup(staged);
            throw error;
        }
    }

    /**
     * The dotted paths of the non-nullable columns {@code snapshot}'s schema declares.
     */
    private static List<String> required(final Snapshot snapshot) {
        return Schemas.required(Schemas.fromJSON(snapshot.metadata().schema()).fields(), "");
    }

    /**
     * The invariants {@code snapshot}'s schema declares.
     */
    private static List<Invariant> invariants(final Snapshot snapshot) {
        return Invariants.parse(Schemas.fromJSON(snapshot.metadata().schema()));
    }

    /**
     * Makes the table of {@code snapshot} one of V2 checkpoints in the commit of {@code actions}, unless it is one:
     * its protocol raised to reader 3 and writer 7, the features its versions implied
     * listed, {@code v2Checkpoint} added to both lists; and {@code delta.checkpointPolicy=v2} in its metadata, the
     * metadata the commit already changes or else the table's.
     */
    private static void upgrade(final Snapshot snapshot, final List<Action> actions) {
        final var protocol = snapshot.protocol().orElse(new Protocol(1, 2, null, null));
        final var policy = "v2".equals(snapshot.metadata().configuration().get(POLICY));
        if (Features.has(protocol, V2) && policy) {
            return;
        }
        Metadata metadata = snapshot.metadata();
        for (final var iterator = actions.iterator(); iterator.hasNext();) {
            final var action = iterator.next();
            if (action instanceof Metadata changed) {
                metadata = changed;
                iterator.remove();
            } else if (action instanceof Protocol) {
                iterator.remove();
            }
        }
        final var configuration = new LinkedHashMap<>(metadata.configuration());
        configuration.put(POLICY, "v2");
        actions.addFirst(metadata.with(metadata.schema(), metadata.partitions(), configuration));
        actions.addFirst(Features.raised(protocol, V2));
    }

    /**
     * Lists {@code timestampNtz} in the protocol the commit of {@code actions} leaves {@code snapshot}'s table at,
     * when the schema it leaves declares a {@code timestamp_ntz} column and the protocol does not list it: the
     * protocol the commit already changes, or else the table's, raised as {@link Features#raised} raises it.
     */
    private static void ntz(final Snapshot snapshot, final List<Action> actions) {
        var schema = snapshot.metadata().schema();
        var protocol = snapshot.protocol().orElse(new Protocol(1, 2, null, null));
        for (final var action : actions) {
            if (action instanceof Metadata changed) {
                schema = changed.schema();
            } else if (action instanceof Protocol changed) {
                protocol = changed;
            }
        }
        if (Schemas.ntz(schema).isEmpty() || Features.has(protocol, Features.NTZ)) {
            return;
        }
        actions.removeIf(action -> action instanceof Protocol);
        actions.addFirst(Features.raised(protocol, Features.NTZ));
    }

    /**
     * Writes {@code table} as a new commit: on an empty location, creates the table at protocol (1, 2) with a new
     * metadata id; an append must match the committed schema (field metadata aside) and partitioning; an overwrite
     * tombstones every live file, with its deletion vector, and replaces the metadata when the schema or partitioning
     * changes, keeping the table's id, name, configuration, creation time and the metadata of unchanged columns. The
     * rows go to one data file, {@code part-NNNNN-<uuid>.parquet}, per partition (one when unpartitioned), written
     * before the commit, its {@code add} carrying its statistics. A partitioned write (the options' partitions) puts
     * each file under its Hive {@code col=value/} directories, without its partition columns, and logs its path
     * URL-encoded and its values in the protocol's form; partitioning by every column is INVALID, and more than the
     * options' {@code maxPartitions} partitions LIMIT, before any file is written. Every tenth version gets this
     * library's checkpoint.
     *
     * @param storage where the table is
     * @param root    the table's root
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
        final var commits = new Commits(storage, root, options);
        final var staged = new ArrayList<String>();
        return run(commits, staged, () -> write(commits, table, staged));
    }

    /**
     * Writes {@code batches} as a new commit, as {@link #write(Storage, Location, Table)} writes a table, streaming:
     * the batches go to one Parquet file per open partition, a row group buffered for each, with each file's
     * statistics accumulated as they pass, so a write holds one row group per open partition rather than the whole
     * table. On a table declaring {@code delta.invariants} each batch is checked with the options' evaluator as it
     * arrives, against the invariants of the version the write began at; the commit is CONFLICT when a concurrent
     * commit changed them. The partition cap counts partitions as they open, LIMIT when one past it opens. A stream
     * of no rows writes no data file. An Err in the stream, or an exception it throws, abandons every open file and
     * removes those written; the stream is closed.
     *
     * @param storage where the table is
     * @param root    the table's root
     * @param schema  the schema of every batch
     * @param batches the rows
     * @return the committed version, or the failure: SCHEMA also for a batch whose fields differ from
     * {@code schema} in name, order or exact type, and a failed batch's own Err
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
            final var commits = new Commits(storage, root, options);
            final var staged = new ArrayList<String>();
            return run(commits, staged, () -> write(commits, schema, batches, staged));
        }
    }

    /**
     * Stages the data files and commits them, recording each staged file in {@code staged} as it is written.
     */
    private Result<Long, ErrorDetails> write(final Commits commits, final Table input, final List<String> staged) {
        every(input.schema());
        marked(input.schema());
        final var storage = commits.storage();
        final var root = commits.root();
        final var start = start(commits);
        final var table = follow(Times.store(input, start.existing(), options.time()), start.existing());
        final var partitions = options.partitions();
        // Refused before any file is written: a column Delta has no type for, a table this
        // write cannot change, a nested invariant and a NULL in a NOT NULL column. The commit
        // checks the rows again against the version it claims.
        final var incoming = Schemas.toJSON(table.schema());
        if (start.snapshot() != null) {
            commits.writable(start.snapshot(), options.mode() == DeltaWriteMode.APPEND);
            commits.evaluable(start.snapshot());
            commits.nulls(start.snapshot(), table);
        }

        // Each data file, written before the commit: its logged path (URL-encoded, as the protocol defines it)
        // differs from its name on storage (staged, for cleanup), and its stats are taken now so its rows can go.
        final var adds = new ArrayList<Add>();
        if (partitions.isEmpty()) {
            final var name = Parts.name(start.guess());
            adds.add(new Add(name, Map.of(), stage(storage, root, name, table, staged), start.now(), true,
                    new Statistics().add(table).json(), null));
        } else {
            for (final var part : Malformed.unwrap(table.split(partitions, options.maxPartitions()))) {
                final var place = Parts.place(table.schema(), partitions, part.values());
                final var name = Parts.name(start.guess());
                final var data = Parts.drop(part.table(), partitions);
                final var size = stage(storage, root, place.relative(name), data, staged);
                adds.add(new Add(place.logged(name), place.values(), size, start.now(), true,
                        new Statistics().add(data).json(), null));
            }
        }
        // The invariants are checked inside the commit loop against the version being claimed, so an invariant
        // added concurrently still binds.
        return commit(commits, start, incoming, adds, staged, snapshot -> commits.check(snapshot, table));
    }

    /**
     * Streams {@code batches} to data files and commits them, recording the files in {@code staged} once written,
     * or once the write fails ({@link Parts} removes its own on a failure while writing).
     */
    private Result<Long, ErrorDetails> write(final Commits commits, final Schema schema,
            final Stream<Result<Table, ErrorDetails>> batches, final List<String> staged) {
        every(schema);
        marked(schema);
        final var start = start(commits);
        final var stored = follow(Times.store(Table.empty("delta", schema), start.existing(), options.time()),
                start.existing()).schema();
        // A column Delta has no type for is refused before any file is written.
        final var incoming = Schemas.toJSON(stored);
        final var snapshot = start.snapshot();
        // The rows are checked as they pass, so a table this write cannot change is refused before any is written;
        // the commit checks it again against the version it claims.
        final var invariants = snapshot == null ? List.<Invariant>of() : invariants(snapshot);
        final var required = snapshot == null ? List.<String>of() : required(snapshot);
        if (snapshot != null) {
            commits.writable(snapshot, options.mode() == DeltaWriteMode.APPEND);
        }
        final var parts = new Parts(commits.storage(), commits.root(), options.parquet(), options.partitions(),
                start.guess(), start.now(), options.maxPartitions());
        final var tables = batches.map(batch -> {
            final var table = Malformed.unwrap(batch);
            if (!schema.encodes(table.schema())) {
                throw new Malformed(new ErrorDetails(Kind.SCHEMA, "A Delta write batch's schema does not match the "
                        + "schema of the write; every batch must have the same columns in the same order and exact "
                        + "type:\n  write: " + schema + "\n  batch: " + table.schema()));
            }
            final var data = follow(Times.store(table, start.existing(), options.time()), start.existing());
            if (snapshot != null) {
                commits.check(snapshot, data);
            }
            return data;
        });
        final List<Add> adds;
        try {
            adds = parts.write(tables);
        } finally {
            // Recorded even when the write fails, so the cleanup reports a file Parts could not remove as an orphan.
            staged.addAll(parts.written());
        }
        final var root = commits.root();
        return commit(commits, start, incoming, adds, staged, latest -> {
            // The rows were checked against the invariants the write began with.
            if (!invariants(latest).equals(invariants)) {
                throw new Malformed(new ErrorDetails(Kind.CONFLICT, "Delta write aborted on " + root + ": a "
                        + "concurrent commit changed the table's invariants since this write checked its rows (retry "
                        + "the write)"));
            }
            // The rows were checked for nulls against the non-nullable columns the write began with.
            if (!required(latest).equals(required)) {
                throw new Malformed(new ErrorDetails(Kind.CONFLICT, "Delta write aborted on " + root + ": a "
                        + "concurrent commit changed the table's non-nullable columns since this write checked its "
                        + "rows (retry the write)"));
            }
        });
    }

    /**
     * Refuses partitioning by every column of {@code schema}: partition columns live in the path, not the data file,
     * so it would write files of no columns and commit a version holding none of the rows. Spark and delta-rs refuse
     * it too.
     */
    private void every(final Schema schema) {
        final var partitions = options.partitions();
        if (!partitions.isEmpty() && new HashSet<>(partitions).containsAll(schema.names())) {
            throw new Malformed(new ErrorDetails(Kind.INVALID, "Cannot partition by every column ("
                    + String.join(", ", partitions) + "): partition columns are stored in the directory path, so "
                    + "this would write empty data files and lose every row. Leave at least one non-partition "
                    + "column."));
        }
    }

    /**
     * Refuses partitioning by an INTERVAL or UUID column: its partition value would be its text, where the data files
     * and the {@code binary} type another reader sees hold its 16 bytes.
     */
    private void marked(final Schema schema) {
        for (final var column : options.partitions()) {
            final var type = schema.field(column).map(Field::type).orElse(null);
            if (type == DataType.INTERVAL || type == DataType.UUID) {
                throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "Delta cannot partition by the "
                        + type.label() + " column " + column));
            }
        }
    }

    private Start start(final Commits commits) {
        final var log = new DeltaLog(commits.storage(), commits.root());
        final var now = System.currentTimeMillis();
        final var prior = Malformed.unwrap(log.exists()) ? Malformed.unwrap(log.versions()) : List.<Long>of();
        final var snapshot = prior.isEmpty() ? null : Malformed.unwrap(log.snapshot(null, null));
        // A write to an existing table keeps each TIME column's recorded form; an overwrite may change the other
        // columns' types, so only the recorded TIME columns carry over.
        final var committed = snapshot == null ? null : Schemas.fromJSON(snapshot.metadata().schema());
        final var existing = committed == null || options.mode() == DeltaWriteMode.APPEND ? committed
                : new Schema(committed.fields().stream().filter(Times::stored).toList());
        return new Start(log, now, prior.isEmpty() ? 0L : prior.getLast() + 1, snapshot, existing);
    }

    /**
     * Commits {@code adds} through the coordinator, {@code verify} run against the latest snapshot of each attempt
     * after the protocol and table properties are checked.
     */
    private Result<Long, ErrorDetails> commit(final Commits commits, final Start start, final String incoming,
            final List<Add> adds, final List<String> staged, final Consumer<Snapshot> verify) {
        final var root = commits.root();
        final var log = start.log();
        final var now = start.now();
        final var append = options.mode() == DeltaWriteMode.APPEND;
        final var partitions = options.partitions();
        // The build re-derives the actions for the version claimed on every attempt, so a commit is tied to the
        // version, and the committed state, it reads.
        final DeltaCoordinator.Build build = version -> Malformed.capture(() -> {
            final var actions = new ArrayList<Action>();
            if (version == 0) {
                // A table of V2 checkpoints, or of a timestamp_ntz column, is at writer version 7, which lists its
                // features, those version 2 implied among them.
                var protocol = new Protocol(1, 2, null, null);
                if (options.v2()) {
                    protocol = Features.raised(protocol, V2);
                }
                if (!Schemas.ntz(incoming).isEmpty()) {
                    protocol = Features.raised(protocol, Features.NTZ);
                }
                actions.add(protocol);
                actions.add(new Metadata(Ids.uuid(), null, incoming, partitions,
                        options.v2() ? Map.of(POLICY, "v2") : Map.of(), now));
            } else {
                final var snapshot = Malformed.unwrap(log.snapshot(null, null));
                commits.writable(snapshot, append);
                verify.accept(snapshot);
                final var previous = snapshot.metadata();
                if (append) {
                    // The read path null-pads divergent files, so a mismatched append would silently produce a
                    // mixed-schema table.
                    if (!Schemas.sameStructure(previous.schema(), incoming)) {
                        throw new Malformed(new ErrorDetails(Kind.SCHEMA, "Delta append schema mismatch for " + root
                                + ":\n  committed: " + previous.schema() + "\n  incoming:  " + incoming));
                    }
                    // Partition values contradicting the declared partitionColumns are mis-pruned by other engines.
                    if (!previous.partitions().equals(partitions)) {
                        throw new Malformed(new ErrorDetails(Kind.SCHEMA, "Delta append partitioning mismatch for "
                                + root + ": committed partitionColumns " + previous.partitions() + " vs incoming "
                                + partitions + " (use overwrite to change partitioning)"));
                    }
                } else {
                    // An overwrite with a new schema or partitioning replaces the metadata, keeping the table's
                    // identity, and each unchanged column's metadata (an invariant above all).
                    final var schema = Schemas.carry(previous.schema(), incoming);
                    if (!Malformed.unwrap(JSON.parse(previous.schema(), true)).equals(
                            Malformed.unwrap(JSON.parse(schema, true))) || !previous.partitions().equals(partitions)) {
                        // Every other field is kept, those this library does not model included.
                        actions.add(previous.with(schema, partitions, previous.configuration()));
                    }
                    // A tombstone matches a live file by path and deletion vector, so it carries the file's vector.
                    for (final var add : snapshot.files()) {
                        actions.add(new Remove(add.path(), now, true, add.vector()));
                    }
                }
                if (options.v2()) {
                    upgrade(snapshot, actions);
                }
                ntz(snapshot, actions);
            }
            actions.addAll(adds);
            return actions;
        });
        return commits.settle(log, commits.coordinator().commit(log, build, "append"), staged);
    }

    /**
     * {@code table} with its timestamps marked local as the committed columns they land on are
     * ({@link Schemas#follow}).
     */
    private static Table follow(final Table table, final Schema existing) {
        final var schema = Schemas.follow(table.schema(), existing);
        return schema.equals(table.schema()) ? table
                : Malformed.unwrap(Table.of(table.name(), table.columns(), schema, table.metadata()));
    }

    /**
     * Writes {@code table} as the data file {@code name} under {@code root}, recording it in {@code staged} as soon
     * as it exists, and returns its size.
     */
    private long stage(final Storage storage, final Location root, final String name, final Table table,
            final List<String> staged) {
        Malformed.unwrap(new ParquetWriter(options.parquet()).write(storage, Malformed.unwrap(root.child(name)),
                table));
        staged.add(name);
        return Parts.size(storage, root, name);
    }

    /**
     * What a write reads before it writes: the log, the time, the version its files are named for, the latest
     * snapshot (null for a new table), and the committed schema a {@code TIME} column keeps its form from.
     */
    private record Start(DeltaLog log, long now, long guess, Snapshot snapshot, Schema existing) {
    }
}

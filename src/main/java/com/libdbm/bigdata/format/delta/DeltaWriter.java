package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Forms;
import com.libdbm.bigdata.core.internal.Ids;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.delta.DeltaLog.Action;
import com.libdbm.bigdata.format.delta.DeltaLog.Add;
import com.libdbm.bigdata.format.delta.DeltaLog.Metadata;
import com.libdbm.bigdata.format.delta.DeltaLog.Protocol;
import com.libdbm.bigdata.format.delta.DeltaLog.Remove;
import com.libdbm.bigdata.format.delta.DeltaLog.Snapshot;
import com.libdbm.bigdata.format.delta.internal.Actions;
import com.libdbm.bigdata.format.delta.internal.Checkpoints;
import com.libdbm.bigdata.format.delta.internal.Commits;
import com.libdbm.bigdata.format.delta.internal.Features;
import com.libdbm.bigdata.format.delta.internal.Files;
import com.libdbm.bigdata.format.delta.internal.Invariants;
import com.libdbm.bigdata.format.delta.internal.Parts;
import com.libdbm.bigdata.format.delta.internal.Replay;
import com.libdbm.bigdata.format.delta.internal.Schemas;
import com.libdbm.bigdata.format.delta.internal.Statistics;
import com.libdbm.bigdata.format.delta.internal.Times;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.Invariant;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.util.JSON;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Function;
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
 * write (an unsupported protocol, a column mapping mode its protocol cannot hold, an overwrite of a table that maps
 * its columns by name with another schema, invariants without an evaluator); DENIED for an overwrite of a
 * table declaring {@code delta.appendOnly=true}; CONFLICT when the commit's retries run out, or when a concurrent
 * commit changed the invariants a streamed write checked its rows against; INDETERMINATE when the commit may have
 * landed (the staged files are kept); TIMEOUT, IO, and the log's own failures. Staged files are removed on every
 * other failure.
 */
public final class DeltaWriter {

    // The table properties set takes as booleans and as intervals, by their lower-cased keys, mapped to their keys.
    private static final Map<String, String> FLAGS = Map.of("delta.appendonly", "delta.appendOnly",
            "delta.enabledeletionvectors", "delta.enableDeletionVectors", "delta.enableexpiredlogcleanup",
            "delta.enableExpiredLogCleanup");
    private static final Map<String, String> INTERVALS = Map.of("delta.deletedfileretentionduration",
            "delta.deletedFileRetentionDuration", "delta.logretentionduration", "delta.logRetentionDuration");
    // The keys of a field's invariants and of the columns a table keeps statistics for.
    private static final String INVARIANTS = "delta.invariants";
    private static final String STATS = "delta.dataSkippingStatsColumns";
    // The isolation levels delta.isolationLevel takes.
    private static final List<String> LEVELS = List.of("Serializable", "WriteSerializable");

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
     * Adds the nullable column {@code field} to the table's schema, in one commit of a {@code metaData} action that
     * writes no data file: every row the table holds reads it as NULL. On a table that maps its columns by name the
     * field, and each struct field within it, takes the next {@code delta.columnMapping.id} and a {@code col-<uuid>}
     * physical name, and {@code delta.columnMapping.maxColumnId} advances. A commit won since the read that changed
     * the protocol or the metadata is CONFLICT; any other leaves the change valid, and it commits after it.
     *
     * @param storage     where the table is
     * @param root        the table's root
     * @param field       the column to add
     * @param ifNotExists whether a name the table has commits nothing, rather than failing
     * @return the committed version, -1 when nothing was; or the failure: MISSING for no table at {@code root},
     * INVALID for a name the table has (compared regardless of case, as Delta compares them), CONFLICT as above
     */
    public Result<Long, ErrorDetails> addColumn(final Storage storage, final Location root, final Field field,
            final boolean ifNotExists) {
        Objects.requireNonNull(field, "field");
        return evolve(storage, root, "ADD COLUMNS", snapshot -> {
            final var metadata = snapshot.metadata();
            final var taken = Schemas.fromJSON(metadata.schema()).fields().stream().filter(given -> given.name()
                    .equalsIgnoreCase(field.name())).findFirst();
            if (taken.isPresent()) {
                if (ifNotExists) {
                    return null;
                }
                throw new Malformed(new ErrorDetails(Kind.INVALID, "Cannot add column " + field.name()
                        + " to Delta table " + root + ": it has a column " + taken.get().name()));
            }
            final var configuration = metadata.configuration();
            if (!"name".equals(configuration.get(Schemas.MODE))) {
                return new Change(metadata.with(Schemas.added(metadata.schema(), field), metadata.partitions(),
                        configuration), null);
            }
            final var last = configuration.get(Schemas.MAX);
            final var mapped = Schemas.mapped(field, last == null ? 0 : Integer.parseInt(last.trim()));
            final var properties = new LinkedHashMap<>(configuration);
            properties.put(Schemas.MAX, Integer.toString(mapped.last()));
            return new Change(metadata.with(Schemas.added(metadata.schema(), mapped.field()), metadata.partitions(),
                    properties), null);
        });
    }

    /**
     * Sets the table properties {@code properties} in one commit, each checked before anything is committed:
     * <ul>
     * <li>{@code delta.appendOnly}, {@code delta.enableDeletionVectors} and {@code delta.enableExpiredLogCleanup} take
     * {@code true} or {@code false}; {@code true} for the first two adds the feature when the protocol lacks it.</li>
     * <li>{@code delta.deletedFileRetentionDuration} and {@code delta.logRetentionDuration} take
     * {@code interval N unit}; {@code delta.isolationLevel} takes {@code Serializable} or
     * {@code WriteSerializable}.</li>
     * <li>{@code delta.minReaderVersion} and {@code delta.minWriterVersion} upgrade the protocol, to table features
     * (reader 3, writer 7) or writer 2. They are not kept in the configuration.</li>
     * <li>{@code delta.feature.<name> = 'supported'} adds a writer feature this library writes. It is not kept in the
     * configuration.</li>
     * <li>{@code delta.columnMapping.mode = 'name'} turns column mapping on: the protocol gains {@code columnMapping},
     * and each field, nested ones too, takes an id and its own name as its physical name, so the files already
     * written read as they are.</li>
     * <li>A key outside {@code delta.} is kept as given.</li>
     * </ul>
     * A {@code delta.} key compares regardless of case and is written in its own case. A commit won since the read
     * that changed the protocol or the metadata is CONFLICT.
     *
     * @param storage    where the table is
     * @param root       the table's root
     * @param properties the properties, by key
     * @return the committed version, -1 when nothing changed; or the failure: MISSING for no table at {@code root};
     * INVALID for a value outside its form, and any other {@code delta.} key; UNSUPPORTED for a lower version (a
     * protocol does not downgrade), a version or feature implying one this library does not write, and a column
     * mapping mode of {@code none} once on, or {@code id}; CONFLICT as above
     */
    public Result<Long, ErrorDetails> set(final Storage storage, final Location root,
            final Map<String, String> properties) {
        Objects.requireNonNull(properties, "properties");
        return evolve(storage, root, "SET TBLPROPERTIES", snapshot -> {
            final var metadata = snapshot.metadata();
            final var configuration = new LinkedHashMap<>(metadata.configuration());
            var schema = metadata.schema();
            final var start = snapshot.protocol().orElse(new Protocol(1, 2, null, null));
            var protocol = start;
            for (final var entry : properties.entrySet()) {
                final var key = entry.getKey();
                final var value = entry.getValue();
                final var lower = key.toLowerCase(Locale.ROOT);
                final var text = value.toLowerCase(Locale.ROOT);
                if (FLAGS.get(lower) instanceof String name) {
                    if (!text.equals("true") && !text.equals("false")) {
                        throw refused(root, name, "it takes true or false, not " + value);
                    }
                    configuration.put(name, text);
                    if (text.equals("true") && !name.equals("delta.enableExpiredLogCleanup")) {
                        protocol = added(protocol, name.equals("delta.appendOnly") ? "appendOnly" : "deletionVectors");
                    }
                } else if (INTERVALS.get(lower) instanceof String name) {
                    if (Checkpoints.interval(value) == null) {
                        throw refused(root, name, "it takes 'interval N unit' (week, day, hour, minute or second), "
                                + "not " + value);
                    }
                    configuration.put(name, value);
                } else if (lower.equals("delta.isolationlevel")) {
                    final var level = LEVELS.stream().filter(given -> given.equalsIgnoreCase(value)).findFirst()
                            .orElseThrow(() -> refused(root, key, "it takes Serializable or WriteSerializable"));
                    configuration.put("delta.isolationLevel", level);
                } else if (lower.equals("delta.minreaderversion") || lower.equals("delta.minwriterversion")) {
                    final var reader = lower.equals("delta.minreaderversion");
                    final int version;
                    try {
                        version = Integer.parseInt(value.trim());
                    } catch (final NumberFormatException error) {
                        throw refused(root, key, "it takes a version number, not " + value);
                    }
                    final var current = reader ? protocol.reader() : protocol.writer();
                    if (version < current) {
                        throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "Cannot set " + key + " = " + version
                                + " on Delta table " + root + ": it is " + current + ", and a protocol does not "
                                + "downgrade"));
                    }
                    if (version == current) {
                        continue;
                    }
                    if (reader ? version == 3 : version == 7) {
                        protocol = Features.raised(protocol, null);
                    } else if (!reader && version == 2) {
                        protocol = new Protocol(protocol.reader(), 2, null, null);
                    } else {
                        final var features = reader ? List.of("columnMapping") : Features.implied(version).stream()
                                .filter(feature -> !Features.implied(2).contains(feature)).toList();
                        throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "Cannot set " + key + " = " + version
                                + " on Delta table " + root + ": " + (features.isEmpty() ? "there is no such version"
                                        : "it implies " + String.join(", ", features) + ", which this library does "
                                                + "not write")));
                    }
                } else if (lower.startsWith("delta.feature.")) {
                    final var name = key.substring("delta.feature.".length());
                    final var feature = Features.WRITER.stream().filter(given -> given.equalsIgnoreCase(name))
                            .findFirst().orElseThrow(() -> new Malformed(new ErrorDetails(Kind.UNSUPPORTED,
                                    "Cannot add the feature " + name + " to Delta table " + root + ": this library "
                                            + "does not write it")));
                    if (!text.equals("supported")) {
                        throw refused(root, key, "it takes 'supported', not " + value);
                    }
                    protocol = added(protocol, feature);
                } else if (lower.equals("delta.columnmapping.mode")) {
                    final var current = configuration.getOrDefault(Schemas.MODE, "none");
                    if (text.equals(current)) {
                        continue;
                    }
                    if (text.equals("name") && current.equals("none")) {
                        protocol = added(protocol, "columnMapping");
                        final var identified = Schemas.identified(schema);
                        schema = identified.schema();
                        configuration.put(Schemas.MODE, "name");
                        configuration.put(Schemas.MAX, Integer.toString(identified.last()));
                    } else if (text.equals("none") || text.equals("id")) {
                        throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "Cannot set " + Schemas.MODE + " = "
                                + text + " on Delta table " + root + ": this library turns columnMapping on in name "
                                + "mode only, and not back to none"));
                    } else {
                        throw refused(root, Schemas.MODE, "it takes name, id or none, not " + value);
                    }
                } else if (lower.startsWith("delta.")) {
                    throw refused(root, key, "it is not a Delta table property this library sets");
                } else {
                    configuration.put(key, value);
                }
            }
            final var raised = !protocol.equals(start);
            if (!raised && schema.equals(metadata.schema()) && configuration.equals(metadata.configuration())) {
                return null;
            }
            return new Change(metadata.with(schema, metadata.partitions(), configuration), raised ? protocol : null);
        });
    }

    /**
     * Removes the table properties {@code keys} in one commit. A {@code delta.} key compares regardless of case. A
     * commit won since the read that changed the protocol or the metadata is CONFLICT.
     *
     * @param storage  where the table is
     * @param root     the table's root
     * @param keys     the keys
     * @param ifExists whether a key the table lacks is passed over, rather than failing
     * @return the committed version, -1 when nothing changed; or the failure: MISSING for no table at {@code root};
     * INVALID for a protocol key ({@code delta.minReaderVersion}, {@code delta.minWriterVersion},
     * {@code delta.feature.<name>}), as the protocol does not downgrade, and a key the table lacks; UNSUPPORTED for a
     * {@code delta.columnMapping.} key, as the table reads its columns by it; CONFLICT as above
     */
    public Result<Long, ErrorDetails> unset(final Storage storage, final Location root, final List<String> keys,
            final boolean ifExists) {
        Objects.requireNonNull(keys, "keys");
        return evolve(storage, root, "UNSET TBLPROPERTIES", snapshot -> {
            final var metadata = snapshot.metadata();
            final var configuration = new LinkedHashMap<>(metadata.configuration());
            for (final var key : keys) {
                final var lower = key.toLowerCase(Locale.ROOT);
                if (lower.equals("delta.minreaderversion") || lower.equals("delta.minwriterversion")
                        || lower.startsWith("delta.feature.")) {
                    throw new Malformed(new ErrorDetails(Kind.INVALID, "Cannot unset " + key + " on Delta table "
                            + root + ": it is part of the protocol, which does not downgrade"));
                }
                if (lower.startsWith("delta.columnmapping.")) {
                    throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "Cannot unset " + key + " on Delta table "
                            + root + ": the table reads its columns by it"));
                }
                final var found = configuration.keySet().stream().filter(given -> lower.startsWith("delta.")
                        ? given.equalsIgnoreCase(key) : given.equals(key)).findFirst();
                if (found.isEmpty()) {
                    if (ifExists) {
                        continue;
                    }
                    throw new Malformed(new ErrorDetails(Kind.INVALID, "Cannot unset " + key + " on Delta table "
                            + root + ": it has no such property"));
                }
                configuration.remove(found.get());
            }
            if (configuration.size() == metadata.configuration().size()) {
                return null;
            }
            return new Change(metadata.with(metadata.schema(), metadata.partitions(), configuration), null);
        });
    }

    /**
     * Drops the column {@code name} from the table's schema in one commit of a {@code metaData} action. Its data stays
     * in the files, unread: a column added later by the name takes a new physical name, so the values do not come
     * back. The table must map its columns by name. A commit won since the read that changed the protocol or the
     * metadata is CONFLICT.
     *
     * @param storage  where the table is
     * @param root     the table's root
     * @param name     the column, compared regardless of case
     * @param ifExists whether a column the table lacks commits nothing, rather than failing
     * @return the committed version, -1 when nothing was; or the failure: MISSING for no table at {@code root};
     * UNSUPPORTED for a table that does not map its columns by name; INVALID for a column the table lacks, a partition
     * column, the last column, a column with {@code delta.invariants} at any depth, and a column
     * {@code delta.dataSkippingStatsColumns} names; CONFLICT as above
     */
    public Result<Long, ErrorDetails> dropColumn(final Storage storage, final Location root, final String name,
            final boolean ifExists) {
        Objects.requireNonNull(name, "name");
        return evolve(storage, root, "DROP COLUMNS", snapshot -> {
            final var metadata = snapshot.metadata();
            final var fields = fields(metadata, root, "drop", name);
            final var found = field(fields, name);
            if (found == null) {
                if (ifExists) {
                    return null;
                }
                throw dropped(root, name, "it has no such column");
            }
            final var column = (String) found.get("name");
            if (metadata.partitions().contains(column)) {
                throw dropped(root, name, "it is a partition column");
            }
            if (fields.size() == 1) {
                throw dropped(root, name, "it is the last column");
            }
            if (JSON.write(found).contains(INVARIANTS)) {
                throw dropped(root, name, "it has " + INVARIANTS);
            }
            if (stats(metadata).stream().anyMatch(entry -> names(entry, column))) {
                throw dropped(root, name, STATS + " names it");
            }
            final var kept = fields.stream().filter(field -> field != found).toList();
            return new Change(metadata.with(schema(metadata, kept), metadata.partitions(), metadata.configuration()),
                    null);
        });
    }

    /**
     * Renames the column {@code old} to {@code name} in one commit of a {@code metaData} action. Its physical name
     * stays, so the files read as they are under the new name; a partition column is renamed in
     * {@code partitionColumns}, and a {@code delta.dataSkippingStatsColumns} entry for it too. The table must map its
     * columns by name. A commit won since the read that changed the protocol or the metadata is CONFLICT.
     *
     * @param storage where the table is
     * @param root    the table's root
     * @param old     the column, compared regardless of case
     * @param name    its new name
     * @return the committed version; or the failure: MISSING for no table at {@code root}; UNSUPPORTED for a table
     * that does not map its columns by name; INVALID for a column the table lacks, a name another column has
     * (regardless of case), and a column with {@code delta.invariants}, whose expressions name it; CONFLICT as above
     */
    public Result<Long, ErrorDetails> renameColumn(final Storage storage, final Location root, final String old,
            final String name) {
        Objects.requireNonNull(old, "old");
        Objects.requireNonNull(name, "name");
        return evolve(storage, root, "RENAME COLUMN", snapshot -> {
            final var metadata = snapshot.metadata();
            final var fields = fields(metadata, root, "rename", old);
            final var found = field(fields, old);
            if (found == null) {
                throw renamed(root, old, name, "it has no such column");
            }
            final var column = (String) found.get("name");
            final var other = field(fields, name);
            if (other != null && other != found) {
                throw renamed(root, old, name, "it has a column " + other.get("name"));
            }
            if (JSON.write(found).contains(INVARIANTS)) {
                throw renamed(root, old, name, "it has " + INVARIANTS + ", whose expressions name it");
            }
            final var configuration = new LinkedHashMap<>(metadata.configuration());
            final var text = configuration.get(STATS);
            if (text != null) {
                configuration.put(STATS, String.join(",", Arrays.stream(text.split(",")).map(entry -> names(entry,
                        column) ? "`" + name + "`" + bare(entry).substring(column.length()) : entry.trim())
                        .toList()));
            }
            final var given = fields.stream().map(field -> {
                if (field != found) {
                    return field;
                }
                final var copy = new LinkedHashMap<Object, Object>(field);
                copy.put("name", name);
                return copy;
            }).toList();
            final var partitions = metadata.partitions().stream().map(partition -> partition.equals(column) ? name
                    : partition).toList();
            return new Change(metadata.with(schema(metadata, given), partitions, configuration), null);
        });
    }

    /**
     * The top-level fields of {@code metadata}'s schema, when the table maps its columns by name; otherwise
     * UNSUPPORTED (a {@code verb} of {@code column}), as files written by logical name would no longer match a column
     * dropped or renamed.
     */
    private static List<Map<?, ?>> fields(final Metadata metadata, final Location root, final String verb,
            final String column) {
        if (!"name".equals(metadata.configuration().get(Schemas.MODE))) {
            throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "Cannot " + verb + " column " + column
                    + " of Delta table " + root + ": it does not map its columns by name; SET TBLPROPERTIES "
                    + "('delta.columnMapping.mode' = 'name') first, which keeps its files as they are"));
        }
        final var schema = (Map<?, ?>) Malformed.unwrap(JSON.parse(metadata.schema(), true));
        return ((List<?>) schema.get("fields")).stream().<Map<?, ?>>map(field -> (Map<?, ?>) field).toList();
    }

    /**
     * The field of {@code fields} named {@code name}, compared regardless of case, or null.
     */
    private static Map<?, ?> field(final List<Map<?, ?>> fields, final String name) {
        return fields.stream().filter(field -> name.equalsIgnoreCase((String) field.get("name"))).findFirst()
                .orElse(null);
    }

    /**
     * {@code metadata}'s {@code schemaString} with {@code fields} as its top-level fields.
     */
    private static String schema(final Metadata metadata, final List<? extends Map<?, ?>> fields) {
        final var schema = new LinkedHashMap<Object, Object>((Map<?, ?>) Malformed.unwrap(JSON.parse(
                metadata.schema(), true)));
        schema.put("fields", fields);
        return JSON.write(schema);
    }

    /**
     * The entries of the table's {@code delta.dataSkippingStatsColumns}.
     */
    private static List<String> stats(final Metadata metadata) {
        final var text = metadata.configuration().get(STATS);
        return text == null ? List.of() : List.of(text.split(","));
    }

    /**
     * {@code entry} of {@code delta.dataSkippingStatsColumns} without its backticks and surrounding space.
     */
    private static String bare(final String entry) {
        return entry.trim().replace("`", "");
    }

    /**
     * Whether the stats-columns {@code entry} names {@code column} or a field within it.
     */
    private static boolean names(final String entry, final String column) {
        final var bare = bare(entry).toLowerCase(Locale.ROOT);
        final var name = column.toLowerCase(Locale.ROOT);
        return bare.equals(name) || bare.startsWith(name + ".");
    }

    private static Malformed dropped(final Location root, final String name, final String why) {
        return new Malformed(new ErrorDetails(Kind.INVALID, "Cannot drop column " + name + " of Delta table " + root
                + ": " + why));
    }

    private static Malformed renamed(final Location root, final String old, final String name, final String why) {
        return new Malformed(new ErrorDetails(Kind.INVALID, "Cannot rename column " + old + " of Delta table " + root
                + " to " + name + ": " + why));
    }

    /**
     * {@code protocol} with the writer feature {@code feature}: as it is when it has it, else raised to table features
     * with it.
     */
    private static Protocol added(final Protocol protocol, final String feature) {
        return Features.holds(protocol, feature) ? protocol : Features.raised(protocol, feature);
    }

    /**
     * INVALID: {@code key} refused on the table at {@code root}, for {@code why}.
     */
    private static Malformed refused(final Location root, final String key, final String why) {
        return new Malformed(new ErrorDetails(Kind.INVALID, "Cannot set " + key + " on Delta table " + root + ": "
                + why));
    }

    /**
     * Commits {@code change}, made against the table's latest snapshot, as {@code operation}: one commit of a
     * {@code metaData} action, and a {@code protocol} one when it gives one, that adds and removes no file. A null
     * change commits nothing and answers -1. Each attempt checks the commits won since the snapshot: one that changed
     * the protocol or the metadata is CONFLICT, as Delta's conflict checker has it; any other (an append, a delete)
     * leaves the change valid.
     */
    private Result<Long, ErrorDetails> evolve(final Storage storage, final Location root, final String operation,
            final Function<Snapshot, Change> change) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(root, "root");
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        final var commits = new Commits(storage, root, options);
        return Malformed.capture(() -> {
            final var log = commits.log();
            // No table at the root is MISSING.
            final var base = Malformed.unwrap(log.snapshot(null, null));
            // A metadata change writes no row: the table's append-only setting and invariants allow it, as Spark's.
            commits.writable(base, true, true);
            final var made = change.apply(base);
            if (made == null) {
                return -1L;
            }
            final DeltaCoordinator.Build build = version -> Malformed.capture(() -> {
                changed(log, base.version(), version, operation);
                final var actions = new ArrayList<Action>();
                if (made.protocol() != null) {
                    actions.add(made.protocol());
                }
                actions.add(made.metadata());
                return actions;
            });
            return Malformed.unwrap(commits.settle(log, commits.coordinator().commit(log, build, operation),
                    List.of()));
        });
    }

    /**
     * Throws CONFLICT when a commit after {@code base} and before {@code version} changed the protocol or the
     * metadata.
     */
    private static void changed(final DeltaLog log, final long base, final long version, final String operation) {
        final var directory = Malformed.unwrap(log.root().child("_delta_log"));
        for (var at = base + 1; at < version; at++) {
            final var touched = new boolean[1];
            Replay.commit(log.storage(), Malformed.unwrap(directory.child(Replay.name(at))), line -> {
                if (!line.isBlank()) {
                    final var object = Actions.object(line);
                    touched[0] |= object.containsKey("protocol") || object.containsKey("metaData");
                }
            });
            if (touched[0]) {
                throw new Malformed(new ErrorDetails(Kind.CONFLICT, "Delta " + operation + " aborted: a concurrent "
                        + "commit changed the protocol or metadata since this change read the table (run it again)"));
            }
        }
    }

    /**
     * Stages the data files and commits them, recording each staged file in {@code staged} as it is written.
     */
    private Result<Long, ErrorDetails> write(final Commits commits, final Table input, final List<String> staged) {
        // Delta writes Parquet, which has no group of no fields.
        Malformed.unwrap(Forms.form(input.schema(), "Delta", false, false));
        Malformed.unwrap(Forms.fit(input, "Delta"));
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
            kept(commits, start.snapshot(), incoming);
        }

        // A table that maps its columns by name has its files, partition values and stats named by physical name.
        final var mapping = start.mapping();
        final var rows = mapping == null ? table : Files.written(table, mapping.logical(), mapping.written());
        final var keys = mapping == null ? partitions : Files.written(partitions, mapping.logical(), mapping.written());

        // Each data file, written before the commit: its logged path (URL-encoded, as the protocol defines it)
        // differs from its name on storage (staged, for cleanup), and its stats are taken now so its rows can go.
        final var adds = new ArrayList<Add>();
        if (keys.isEmpty()) {
            final var name = Parts.name(start.guess());
            adds.add(new Add(name, Map.of(), stage(storage, root, name, rows, staged), start.now(), true,
                    new Statistics().add(rows).json(), null));
        } else {
            for (final var part : Malformed.unwrap(rows.split(keys, options.maxPartitions()))) {
                final var place = Parts.place(rows.schema(), keys, part.values());
                final var name = Parts.name(start.guess());
                final var data = Parts.drop(part.table(), keys);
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
        Malformed.unwrap(Forms.form(schema, "Delta", false, false));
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
            kept(commits, snapshot, incoming);
        }
        final var mapping = start.mapping();
        final var parts = new Parts(commits.storage(), commits.root(), options.parquet(), mapping == null
                ? options.partitions() : Files.written(options.partitions(), mapping.logical(), mapping.written()),
                start.guess(), start.now(), options.maxPartitions());
        final var tables = batches.map(batch -> {
            final var table = Malformed.unwrap(batch);
            if (!schema.encodes(table.schema())) {
                throw new Malformed(new ErrorDetails(Kind.SCHEMA, "A Delta write batch's schema does not match the "
                        + "schema of the write; every batch must have the same columns in the same order and exact "
                        + "type:\n  write: " + schema + "\n  batch: " + table.schema()));
            }
            Malformed.unwrap(Forms.fit(table, "Delta"));
            final var data = follow(Times.store(table, start.existing(), options.time()), start.existing());
            if (snapshot != null) {
                commits.check(snapshot, data);
            }
            return mapping == null ? data : Files.written(data, mapping.logical(), mapping.written());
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
     * Refuses an overwrite of a table that maps its columns by name with another schema (UNSUPPORTED): a new column
     * would need a column id and a physical name, which this library does not give it.
     */
    private void kept(final Commits commits, final Snapshot snapshot, final String incoming) {
        if (options.mode() == DeltaWriteMode.OVERWRITE && Commits.written(snapshot) != null
                && !Schemas.sameStructure(snapshot.metadata().schema(), incoming)) {
            throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "Cannot overwrite Delta table " + commits.root()
                    + " with another schema: it maps its columns by name (" + Schemas.MODE + "=name), and this "
                    + "library does not give new columns physical names"));
        }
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
        final var log = commits.log();
        final var now = System.currentTimeMillis();
        final var prior = Malformed.unwrap(log.exists()) ? Malformed.unwrap(log.versions()) : List.<Long>of();
        final var snapshot = prior.isEmpty() ? null : Malformed.unwrap(log.snapshot(null, null));
        // A write to an existing table keeps each TIME column's recorded form; an overwrite may change the other
        // columns' types, so only the recorded TIME columns carry over.
        final var committed = snapshot == null ? null : Schemas.fromJSON(snapshot.metadata().schema());
        final var existing = committed == null || options.mode() == DeltaWriteMode.APPEND ? committed
                : new Schema(committed.fields().stream().filter(Times::stored).toList());
        final var written = snapshot == null ? null : Commits.written(snapshot);
        return new Start(log, now, prior.isEmpty() ? 0L : prior.getLast() + 1, snapshot, existing,
                written == null ? null : new Mapping(committed, written));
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
                    // identity, and each unchanged column's metadata (an invariant above all). A table that maps its
                    // columns by name keeps its schema whole, its fields' physical names at every depth (kept() refused
                    // another schema before any file was written).
                    final var schema = Commits.written(snapshot) != null ? previous.schema()
                            : Schemas.carry(previous.schema(), incoming);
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
     * snapshot (null for a new table), the committed schema a {@code TIME} column keeps its form from, and the
     * mapping of a table that maps its columns by name (null otherwise).
     */
    private record Start(DeltaLog log, long now, long guess, Snapshot snapshot, Schema existing, Mapping mapping) {
    }

    /**
     * A table that maps its columns by name: its log's schema, which the rows are named by, and the same schema as
     * its data files are written ({@link Schemas#written}).
     */
    private record Mapping(Schema logical, Schema written) {
    }

    /**
     * A change of a table's metadata, and of its protocol when not null.
     */
    private record Change(Metadata metadata, Protocol protocol) {
    }
}

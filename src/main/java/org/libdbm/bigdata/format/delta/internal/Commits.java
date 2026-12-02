package org.libdbm.bigdata.format.delta.internal;

import org.libdbm.bigdata.core.*;
import org.libdbm.bigdata.core.internal.Columns;
import org.libdbm.bigdata.core.internal.Malformed;
import org.libdbm.bigdata.core.internal.Roaring;
import org.libdbm.bigdata.format.delta.DeltaCoordinator;
import org.libdbm.bigdata.format.delta.DeltaLog;
import org.libdbm.bigdata.format.delta.DeltaLog.Action;
import org.libdbm.bigdata.format.delta.DeltaLog.Add;
import org.libdbm.bigdata.format.delta.DeltaLog.Remove;
import org.libdbm.bigdata.format.delta.DeltaLog.Snapshot;
import org.libdbm.bigdata.format.delta.DeltaOptions;
import org.libdbm.bigdata.format.parquet.internal.reader.Reader;
import org.libdbm.bigdata.scan.Invariant;
import org.libdbm.bigdata.scan.Mutations;
import org.libdbm.bigdata.scan.Reads;
import org.libdbm.bigdata.scan.ScanOptions;
import org.libdbm.bigdata.scan.internal.Rows;
import org.libdbm.bigdata.storage.LocalStorage;
import org.libdbm.bigdata.storage.Location;
import org.libdbm.bigdata.storage.Storage;
import org.libdbm.bigdata.storage.internal.Staging;
import org.libdbm.bigdata.util.JSON;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

/**
 * What every Delta write does around its commit, for the table at {@code root}: the protocol and invariant checks,
 * the commit, the settling, cleanup and checkpointing after it, the default coordinator, and the per-file reading the
 * mutations share.
 *
 * @param storage where the table is
 * @param root    the table's root
 * @param options the writer's options
 */
public record Commits(Storage storage, Location root, DeltaOptions options) {

    private static final Logger LOGGER = LoggerFactory.getLogger(Commits.class);

    /**
     * How many versions apart this library's checkpoints are written.
     */
    private static final int INTERVAL = 10;

    /**
     * The rows in a batch of a data file a mutation reads.
     */
    private static final int BATCH = 10_000;

    private static final ScanOptions WHOLE = new ScanOptions(null, null, null, null, null);

    private static final String CONFLICT = "Delta mutation aborted: a concurrent commit changed the table since this "
            + "transaction read it (retry the mutation)";

    /**
     * The {@code remove} of {@code add}, carrying its deletion vector, since a tombstone matches a live file by path
     * and vector.
     *
     * @param add the live file
     * @param now the deletion time, in milliseconds since the epoch
     * @return the action
     */
    public static Remove remove(final Add add, final long now) {
        return new Remove(add.path(), now, true, add.vector());
    }

    /**
     * {@code batch} (rows of one data file) as a table of {@code schema}: a partition column holds the file's value
     * from {@code values}, a column the file lacks is NULL, and a stored {@code TIME} is decoded.
     */
    private static Table chunk(final Table batch, final Map<String, String> values, final Schema schema) {
        final var unified = Files.unify("delta", List.of(Files.withPartitions(batch, values, schema)), schema);
        return Times.decode(unified, schema);
    }

    /**
     * {@code where} over {@code rows}, which must answer each row.
     *
     * @param where the predicate
     * @param rows  the rows
     * @return one answer per row
     * @throws Malformed the predicate's own failure, or what it throws as {@link Rows#guard} gives it
     * @throws Malformed INVALID for a different number of answers than rows
     */
    public static BoolColumn matches(final Mutations.Where where, final Table rows) {
        final var matched = Malformed.unwrap(Rows.guard(() -> where.apply(rows)));
        if (matched.size() != rows.size()) {
            throw new Malformed(new ErrorDetails(Kind.INVALID, "A Where gave " + matched.size() + " answers for "
                    + rows.size() + " rows"));
        }
        return matched;
    }

    /**
     * Whether {@code snapshot}'s protocol has the {@code deletionVectors} feature and its table has not turned them
     * off. An UPDATE or MERGE marks rows in vectors only then.
     *
     * @param snapshot the table's snapshot
     * @return whether mutations may write deletion vectors without upgrading the protocol
     */
    public static boolean vectors(final Snapshot snapshot) {
        final var protocol = snapshot.protocol();
        return !"false".equals(property(snapshot)) && protocol.isPresent()
                && protocol.get().readerFeatures() != null
                && protocol.get().readerFeatures().contains("deletionVectors");
    }

    /**
     * Whether a DELETE on {@code snapshot}'s table marks rows in deletion vectors: when its protocol has the feature
     * ({@link #vectors}) or {@code delta.enableDeletionVectors} is true, as Spark and delta-rs decide. Any
     * other table is changed by copy-on-write, its protocol left as it is.
     *
     * @param snapshot the table's snapshot
     * @return whether a DELETE writes deletion vectors
     */
    public static boolean marked(final Snapshot snapshot) {
        return vectors(snapshot) || "true".equals(property(snapshot));
    }

    /**
     * The table's {@code delta.enableDeletionVectors}, lower-cased, or null.
     */
    private static String property(final Snapshot snapshot) {
        final var value = snapshot.metadata().configuration().get("delta.enableDeletionVectors");
        return value == null ? null : value.toLowerCase(Locale.ROOT);
    }

    /**
     * The coordinator of the options, or the default: the file lock over the filesystem loop on local storage, where
     * a lock exists, and the filesystem loop alone elsewhere, where the create-if-absent publish is the exclusion.
     *
     * @return the coordinator
     */
    public DeltaCoordinator coordinator() {
        if (options.coordinator() != null) {
            return options.coordinator();
        }
        final var filesystem = DeltaCoordinator.filesystem(options.retries());
        return storage instanceof LocalStorage ? DeltaCoordinator.locked(filesystem, null) : filesystem;
    }

    /**
     * Fails closed before writing to a table whose protocol or declared properties this library cannot honour: an
     * unsupported reader or writer version or feature, and column mapping (read, never written), are UNSUPPORTED; any
     * change but an append to a table declaring {@code delta.appendOnly=true} is DENIED; a table declaring
     * {@code delta.invariants}, at any depth, is UNSUPPORTED unless the options carry an evaluator, which then checks
     * the rows ({@link #check}). An UPDATE and a MERGE are enforceable too, each checking the rows it writes.
     *
     * @param snapshot the latest snapshot
     * @param append   whether the write only appends
     * @throws Malformed UNSUPPORTED or DENIED, as above
     */
    public void writable(final Snapshot snapshot, final boolean append) {
        writable(snapshot, append, options.invariants() != null);
    }

    /**
     * As {@link #writable(Snapshot, boolean)}, the invariants left to the caller when {@code enforceable}: a DELETE
     * passes true, as it cannot violate a row constraint, so it is allowed with or without an evaluator.
     *
     * @param snapshot    the latest snapshot
     * @param append      whether the write only appends
     * @param enforceable whether the caller checks the rows against the invariants itself, or need not
     * @throws Malformed UNSUPPORTED or DENIED, as above
     */
    public void writable(final Snapshot snapshot, final boolean append, final boolean enforceable) {
        final var configuration = snapshot.metadata().configuration();
        final var reason = snapshot.protocol().flatMap(protocol -> Features.reader(protocol, configuration)
                .or(() -> Features.writer(protocol)));
        if (reason.isPresent()) {
            throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "Cannot mutate Delta table " + root + ": "
                    + reason.get()));
        }
        // A column-mapped table is read by physical name and never written; its protocol refuses the
        // write above, and a table declaring the mode without the protocol is refused here.
        final var mode = configuration.get(Schemas.MODE);
        if (mode != null && !mode.equals("none")) {
            throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "Cannot mutate Delta table " + root
                    + ": column mapping (" + Schemas.MODE + "=" + mode + ") is read, never written"));
        }
        if (!append && "true".equals(configuration.get("delta.appendOnly"))) {
            throw new Malformed(new ErrorDetails(Kind.DENIED, "Cannot mutate Delta table " + root + ": the table "
                    + "declares delta.appendOnly=true, which forbids removing or replacing data (append is still "
                    + "allowed)"));
        }
        if (enforceable) {
            return;
        }
        final var constrained = Invariants.parse(Schemas.fromJSON(snapshot.metadata().schema())).stream()
                .map(Invariant::column).toList();
        if (!constrained.isEmpty()) {
            throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "Cannot write to Delta table " + root
                    + ": column(s) " + String.join(", ", constrained) + " declare delta.invariants, which this "
                    + "write path does not evaluate: writing could violate them. Set DeltaOptions.invariants (an "
                    + "SQLInvariantEvaluator) to enforce them."));
        }
    }

    /**
     * Refuses {@code table} when it holds a null in a column the snapshot's schema declares non-nullable (at any
     * depth), or violates an invariant that schema declares, run inside the commit
     * loop against the version being claimed, so an invariant added concurrently still binds. No invariant is checked
     * without an evaluator ({@link #writable} refuses such a table); one a nested column declares is UNSUPPORTED
     * ({@link #evaluable}).
     *
     * @param snapshot the latest snapshot
     * @param table    the rows being written
     * @throws Malformed INVALID "Delta NOT NULL constraint violated on &lt;root&gt;: N row(s) hold a null in
     *                   non-nullable column "&lt;path&gt;": no data was committed"; INVALID "Delta invariant violated on
     *                   &lt;root&gt;: N row(s) fail "&lt;predicate&gt;" (declared by column "&lt;c&gt;"): no data was
     *                   committed"; UNSUPPORTED for a nested invariant; the evaluator's own failure; CORRUPT for an unreadable
     *                   invariant
     */
    public void check(final Snapshot snapshot, final Table table) {
        nulls(snapshot, table);
        final var evaluator = options.invariants();
        if (evaluator == null) {
            return;
        }
        evaluable(snapshot);
        for (final var invariant : Invariants.parse(Schemas.fromJSON(snapshot.metadata().schema()))) {
            final long violations = Malformed.unwrap(evaluator.violations(table, invariant.predicate()));
            if (violations > 0) {
                throw new Malformed(new ErrorDetails(Kind.INVALID, "Delta invariant violated on " + root + ": "
                        + violations + " row(s) fail \"" + invariant.predicate() + "\" (declared by column \""
                        + invariant.column() + "\"): no data was committed"));
            }
        }
    }

    /**
     * Refuses a write that would check its rows against an invariant a nested column (a STRUCT member) declares: SQL
     * reads no STRUCT member yet, so it cannot be checked, and a write that might violate it is refused. Nothing when
     * the options carry no evaluator ({@link #writable} refuses the table then).
     *
     * @param snapshot the snapshot the write is checked against
     * @throws Malformed UNSUPPORTED "Cannot write to Delta table &lt;root&gt;: the nested column "&lt;c&gt;"
     *                   declares delta.invariants, which cannot be evaluated yet"
     */
    public void evaluable(final Snapshot snapshot) {
        if (options.invariants() == null) {
            return;
        }
        for (final var invariant : Invariants.parse(Schemas.fromJSON(snapshot.metadata().schema()))) {
            if (Invariants.nested(invariant)) {
                throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "Cannot write to Delta table " + root
                        + ": the nested column \"" + invariant.column() + "\" declares delta.invariants, which "
                        + "cannot be evaluated yet"));
            }
        }
    }

    /**
     * Refuses {@code table} when it holds a null in a column {@code snapshot}'s schema declares non-nullable, at any
     * depth: the NOT NULL half of {@link #check}, which a write also runs before it writes a file.
     *
     * @param snapshot the snapshot the write is checked against
     * @param table    the rows being written
     * @throws Malformed INVALID "Delta NOT NULL constraint violated on &lt;root&gt;: ...", as {@link #check}
     */
    public void nulls(final Snapshot snapshot, final Table table) {
        // A non-nullable column takes rows declared nullable (Schemas.sameStructure), so its nulls are refused here,
        // as Delta Spark and delta-rs refuse them.
        for (final var field : Schemas.fromJSON(snapshot.metadata().schema()).fields()) {
            final var column = Malformed.unwrap(table.column(field.name()));
            if (column.isEmpty() || field.nullable() && field.children().isEmpty()
                    || field.children().isEmpty() && !column.get().nulls()) {
                continue;
            }
            final var holes = new LinkedHashMap<String, Long>();
            for (final var value : column.get().values()) {
                final var hole = Schemas.hole(field, value, field.name());
                if (hole != null) {
                    holes.merge(hole, 1L, Long::sum);
                }
            }
            if (!holes.isEmpty()) {
                final var first = holes.entrySet().iterator().next();
                throw new Malformed(new ErrorDetails(Kind.INVALID, "Delta NOT NULL constraint violated on " + root
                        + ": " + first.getValue() + " row(s) hold a null in non-nullable column \"" + first.getKey()
                        + "\": no data was committed"));
            }
        }
    }

    /**
     * {@code table}, rows a mutation writes, once checked against the invariants {@code snapshot} declares, as
     * {@link #check} checks them. An empty table is not checked. The mutation's basis check
     * ({@link #mutate}) aborts it when a concurrent commit changes the invariants.
     *
     * @param snapshot the snapshot the mutation reads
     * @param table    the rows
     * @return {@code table}
     * @throws Malformed as {@link #check} does
     */
    public Table checked(final Snapshot snapshot, final Table table) {
        if (table.size() > 0) {
            check(snapshot, table);
        }
        return table;
    }

    /**
     * Checkpoints after a committed {@code outcome}, or removes the staged {@code files} when it failed; an
     * INDETERMINATE outcome keeps them, since the commit may have landed and reference them.
     *
     * @param log     the table's log
     * @param outcome the coordinator's outcome
     * @param files   the staged files, relative to the root
     * @return {@code outcome}
     */
    public Result<Long, ErrorDetails> settle(final DeltaLog log, final Result<Long, ErrorDetails> outcome,
                                             final List<String> files) {
        switch (outcome) {
            case Ok<Long, ErrorDetails>(var version) -> checkpoint(log, version);
            case Err<Long, ErrorDetails>(var error) when error.kind() != Kind.INDETERMINATE -> cleanup(files);
            case Err<Long, ErrorDetails> ignored -> {
            }
        }
        return outcome;
    }

    /**
     * Removes the staged {@code files} of a write that did not commit, best effort. A file
     * that cannot be removed is left as an orphan rather than masking the write's own failure, and is logged at WARN
     * and passed to {@link DeltaOptions#orphans}.
     *
     * @param files the staged files, relative to the root
     */
    public void cleanup(final List<String> files) {
        final var failed = new ArrayList<String>();
        final var orphans = new ArrayList<Location>();
        for (final var name : files) {
            final var location = root.child(name).value();
            final var left = Staging.discard(storage, List.of(location));
            if (!left.isEmpty()) {
                failed.addAll(left);
                orphans.add(location);
            }
        }
        if (!failed.isEmpty()) {
            LOGGER.warn("Delta cleanup could not remove {} staged file(s) in {}; they are orphaned and need a vacuum: "
                    + "{}", failed.size(), root, String.join("; ", failed));
            if (options.orphans() != null) {
                options.orphans().accept(List.copyOf(orphans));
            }
        }
    }

    /**
     * Writes this library's checkpoint at every tenth version. It only saves
     * readers a longer replay, so its failure never fails the durable commit; it is logged at WARN.
     *
     * @param log     the table's log
     * @param version the committed version
     */
    public void checkpoint(final DeltaLog log, final long version) {
        if (version > 0 && version % INTERVAL == 0) {
            final var written = log.checkpoint(version);
            if (written instanceof Err<Void, ErrorDetails>(var error)) {
                LOGGER.warn("Delta checkpoint at version {} failed for {}; the commit stands, but readers will "
                        + "replay a longer log until a later checkpoint succeeds: {}", version, root, error);
            }
        }
    }

    /**
     * The rows {@code add}'s deletion vector removes, empty when it has none.
     *
     * @param add the file
     * @return the deleted row positions, a bitmap the caller may add to
     * @throws Malformed for a vector that cannot be read
     */
    public Roaring deleted(final Add add) {
        return add.vector() == null ? new Roaring() : Vectors.load(storage, root, add.vector(), options.external(),
                Files.records(storage, root, add, options.external()));
    }

    /**
     * The live rows of {@code add} a batch at a time, as tables of {@code schema} (the log's): a partition column
     * holds the file's value, a column the file lacks is NULL, and a stored {@code TIME} is decoded. A
     * row of {@code deleted} is skipped; positions added to it behind the read are safe, so the
     * caller may grow it as the rows pass. Close the stream.
     *
     * @param add     the file
     * @param schema  the log's schema
     * @param deleted the file's deleted rows ({@link #deleted})
     * @return the batches, none empty, each with the file position of each row ({@link Live}); a failure throws a
     * {@link Malformed} from the stream
     */
    public Stream<Live> live(final Add add, final Schema schema, final Roaring deleted) {
        final var location = Files.resolve(storage, root, add.path(), options.external());
        final var input = Malformed.unwrap(storage.open(location));
        // Each batch comes with its first row's place in the file, the row the deletion vector addresses.
        return Reader.spans(input, null, options.parquet(), BATCH, WHOLE, null).map(batch -> {
            final var span = Malformed.unwrap(batch);
            final var live = Live.of(span.rows(), deleted, span.first());
            return live.rows().size() == 0 ? null : live.with(chunk(live.rows(), add.partitions(), schema));
        }).filter(Objects::nonNull);
    }

    /**
     * Whether a mutation can pass {@code add} over, has every row of it matching, or must read it, as {@code reads}
     * decides it. {@code filter} (the prunable filter of {@code reads}) and the file's
     * partition values and stats can prove no row matches; when the predicate reads only partition columns of
     * {@code snapshot}, it is evaluated once, on a row of the file's partition values with every other column NULL:
     * TRUE matches every row, and FALSE or NULL passes the file over.
     *
     * @param add      the file
     * @param where    the predicate
     * @param reads    what {@code where} reads, or null when unknown
     * @param filter   the filter {@code reads} implies, prunable ({@link Files#prunable}), or null
     * @param snapshot the snapshot the mutation reads
     * @param schema   the log's schema
     * @return the decision
     * @throws Malformed CORRUPT for a partition value that does not decode, and the predicate's own failure
     */
    public Skip skip(final Add add, final Mutations.Where where, final Reads reads, final RowFilter filter,
                     final Snapshot snapshot, final Schema schema) {
        if (filter != null && !Files.mayMatch(add, filter, schema)) {
            return Skip.PASS;
        }
        final var partitions = new HashSet<>(snapshot.metadata().partitions());
        if (reads == null || !partitions.containsAll(reads.columns())) {
            return Skip.READ;
        }
        // Every other column is NULL in this row; the predicate does not read it.
        final var open = new Schema(schema.fields().stream().map(field -> field.withNullable(true)).toList());
        final var columns = new ArrayList<Column>();
        final var fields = new ArrayList<Field>();
        for (final var field : open.fields()) {
            if (!partitions.contains(field.name())) {
                columns.add(Malformed.unwrap(Columns.of(field, Collections.singletonList(null))));
                fields.add(field);
            }
        }
        final var row = Malformed.unwrap(Table.of("delta", columns, new Schema(fields)));
        final var answer = matches(where, chunk(row, add.partitions(), open)).value(0);
        return Boolean.TRUE.equals(answer) ? Skip.ALL : Skip.PASS;
    }

    /**
     * The pack of one run of a statement's deletion vectors, its files recorded in {@code written},
     * which {@link #vector} adds to and {@link #mutate} writes before the commit names it.
     *
     * @param written the files the run has written, relative to the root
     * @return the pack, empty
     */
    public Vectors.Pack pack(final List<String> written) {
        return new Vectors.Pack(storage, root, written);
    }

    /**
     * Adds {@code deleted} to the statement's {@code pack} as the new deletion vector of {@code add}, and returns
     * {@code add} carrying it. An {@code add} whose stats lack {@code numRecords} gains it from its Parquet footer,
     * since a reader counts a file's live rows from it and its vector.
     *
     * @param add     the live file
     * @param deleted every row of it now deleted
     * @param pack    the statement's pack ({@link #pack})
     * @return the {@code add} with the new vector
     * @throws Malformed for a failure to write a full pack or read the footer
     */
    public Add vector(final Add add, final Roaring deleted, final Vectors.Pack pack) {
        return add.with(pack.add(deleted), counted(add));
    }

    /**
     * {@code add}'s stats with {@code numRecords}, from its footer when they lack it, and {@code tightBounds} false:
     * the file's bounds may cover rows its vector deleted.
     */
    private String counted(final Add add) {
        final var parsed = add.stats() == null ? null : JSON.parse(add.stats(), true);
        final var stats = parsed instanceof Ok<Object, ErrorDetails>(var value) && value instanceof Map<?, ?> map
                ? map : null;
        final var counted = new LinkedHashMap<Object, Object>();
        if (stats != null) {
            counted.putAll(stats);
        }
        if (!(counted.get("numRecords") instanceof Long)) {
            final var location = Files.resolve(storage, root, add.path(), options.external());
            counted.put("numRecords", Malformed.unwrap(Reader.footer(storage, location)).rows());
        }
        counted.put("tightBounds", false);
        return JSON.write(counted);
    }

    /**
     * Commits a mutation's {@code actions}, derived from {@code base}, through the coordinator. When the log moved past
     * {@code base}, the basis is checked again: every file the actions remove must still be live, every file added
     * since must be one whose partition values or statistics prove it holds no row {@code read} could match (the
     * predicate the mutation pruned its reads by; null, the whole table, which any added file invalidates), and the
     * protocol and metadata must be unchanged; otherwise the mutation's matched and unmatched decisions may be stale,
     * and it is CONFLICT. The build is CONFLICT too when the coordinator calls it a second time, after a lost publish,
     * so a run publishes once and the statement is run again instead ({@code Backoff.again}). The outcome is settled
     * ({@link #settle}).
     *
     * @param log     the table's log
     * @param actions the actions
     * @param written the files the mutation wrote, relative to the root
     * @param pack    the mutation's deletion vectors ({@link #pack}), written first, staged in {@code written}
     * @param base    the snapshot the mutation read
     * @param read    the filter the mutation pruned the files it read by, or null when it read every file
     * @param schema  the schema {@code read} is judged under, as the mutation judged it
     * @return the committed version, or the failure: CONFLICT "Delta mutation aborted: a concurrent commit changed
     * the table since this transaction read it (retry the mutation)"
     * @throws Malformed for a failure to write the pack
     */
    public Result<Long, ErrorDetails> mutate(final DeltaLog log, final List<Action> actions,
                                             final List<String> written, final Vectors.Pack pack, final Snapshot base, final RowFilter read,
                                             final Schema schema) {
        // Staged before the commit names it, and removed with the others if the commit fails.
        pack.write();
        final var keys = new HashSet<String>();
        base.files().forEach(file -> keys.add(file.key()));
        final var called = new AtomicBoolean();
        final DeltaCoordinator.Build build = version -> Malformed.capture(() -> {
            if (called.get()) {
                throw new Malformed(new ErrorDetails(Kind.CONFLICT, CONFLICT));
            }
            if (version - 1 > base.version()) {
                final var fresh = Malformed.unwrap(log.snapshot(null, null));
                final var live = new HashSet<String>();
                fresh.files().forEach(file -> live.add(file.key()));
                // A file added since the read conflicts only when it may hold a row the mutation's predicate reads.
                final var added = fresh.files().stream().filter(file -> !keys.contains(file.key()))
                        .anyMatch(file -> read == null || Files.mayMatch(file, read, schema));
                final var removed = actions.stream().filter(action -> action instanceof Remove)
                        .allMatch(action -> live.contains(((Remove) action).key()));
                // A concurrent protocol or metadata change (appendOnly turned on, a schema change) invalidates the
                // checks this mutation ran against base, as in Delta's own conflict rules.
                // The metadata's fields as read count too, compared as JSON: a rewrite writes them back.
                if (!removed || added || !fresh.metadata().equals(base.metadata())
                        || !fresh.metadata().raw().equals(base.metadata().raw())
                        || !fresh.protocol().equals(base.protocol())) {
                    throw new Malformed(new ErrorDetails(Kind.CONFLICT, CONFLICT));
                }
            }
            called.set(true);
            return actions;
        });
        return settle(log, coordinator().commit(log, build, "mutation"), written);
    }

    /**
     * What {@link #skip} decides of a file.
     */
    public enum Skip {
        /**
         * No row of the file can match: it is passed over, unread.
         */
        PASS,
        /**
         * Every row of the file matches: it is decided whole, unread.
         */
        ALL,
        /**
         * The file must be read.
         */
        READ
    }
}

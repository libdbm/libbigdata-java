package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Backoff;
import com.libdbm.bigdata.core.internal.Binding;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.delta.DeltaLog.Protocol;
import com.libdbm.bigdata.format.delta.internal.Commits;
import com.libdbm.bigdata.format.delta.internal.Features;
import com.libdbm.bigdata.format.delta.internal.Files;
import com.libdbm.bigdata.format.delta.internal.Footprint;
import com.libdbm.bigdata.format.delta.internal.Run;
import com.libdbm.bigdata.format.delta.internal.Schemas;
import com.libdbm.bigdata.format.delta.internal.Stager;
import com.libdbm.bigdata.format.delta.internal.Times;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.External;
import com.libdbm.bigdata.scan.InvariantEvaluator;
import com.libdbm.bigdata.scan.Mutations;
import com.libdbm.bigdata.scan.Reads;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.scan.internal.Changes;
import com.libdbm.bigdata.scan.internal.Rows;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;

/**
 * The row-level writes of the Delta table at one location: INSERT as an append
 * with the table's partitioning, DELETE by deletion vectors when the table asks for them (its protocol has the
 * feature, or {@code delta.enableDeletionVectors} is true), and UPDATE and MERGE by deletion vectors when the table
 * has the feature; any other change is by copy-on-write, and a table that turns the property off is changed by
 * copy-on-write only. One instance serves one statement: its
 * {@link DeltaLog} memoizes the version list, so {@link #exists}, {@link #schema} and {@link #insert} see the same
 * version. Every operation reads the latest version, whatever version or time the options name, and commits through
 * the options' coordinator. A DELETE, UPDATE or MERGE whose commit loses to a concurrent one is run again on the new
 * version, up to {@link Backoff#ATTEMPTS} runs in all, each run publishing once; it is CONFLICT when every run lost.
 * Its predicates and setters are bound against the schema {@link #schema} returned, or else the one its first run
 * read, and a run that reads another is CONFLICT ({@link Binding}).
 *
 * <p>A failure is an Err, as {@link DeltaWriter}'s are: INVALID for options that fail {@link DeltaOptions#check};
 * MISSING for a location with no table; UNSUPPORTED for a table this library cannot write, or one declaring
 * {@code delta.invariants} when the options carry no evaluator; INVALID, with nothing committed, for a row an UPDATE
 * or MERGE writes that violates an invariant; DENIED for a
 * table declaring {@code delta.appendOnly=true}; LIMIT for rows written to more partitions than the options allow;
 * INVALID for a {@link Mutations.Where} or {@link Mutations.Setter} giving a different number of answers than rows.
 * The files written are removed on a failure.
 */
public final class DeltaMutations implements Mutations {

    private final Storage storage;
    private final Location root;
    private final DeltaOptions options;
    private final DeltaLog log;
    private final Commits commits;
    private final Binding binding = new Binding();

    /**
     * The mutations of the Delta table at {@code root}, written with {@code options}: the coordinator, the invariants
     * evaluator, whether paths may leave the root, the orphans callback and how data files are written.
     *
     * @param storage where the table is
     * @param root    the table's root
     * @param options the options, which each operation checks with {@link DeltaOptions#check}
     */
    public DeltaMutations(final Storage storage, final Location root, final DeltaOptions options) {
        this.storage = Objects.requireNonNull(storage, "storage");
        this.root = Objects.requireNonNull(root, "root");
        this.options = Objects.requireNonNull(options, "options");
        this.commits = new Commits(storage, root, options);
        this.log = commits.log();
    }

    /**
     * The mutations of the Delta table at {@code root}, written with what {@code context} holds, as a format's
     * mutations are made: its {@link DeltaOptions} (the defaults otherwise), with its {@link InvariantEvaluator} and
     * {@link DeltaCoordinator} in place of the options' when it holds them (the SQL engine passes its
     * evaluator this way), and external paths allowed when it holds {@link External}.
     *
     * @param storage where the table is
     * @param root    the table's root
     * @param context what the caller passes the format
     */
    public DeltaMutations(final Storage storage, final Location root, final Context context) {
        this(storage, root, options(Objects.requireNonNull(context, "context")));
    }

    /**
     * The options {@code context} holds, with its evaluator, coordinator and external paths.
     *
     * @param context what the caller passes the format
     * @return the options
     */
    public static DeltaOptions options(final Context context) {
        final var options = context.find(DeltaOptions.class).orElse(DeltaOptions.defaults()).toBuilder();
        context.find(InvariantEvaluator.class).ifPresent(options::invariants);
        context.find(DeltaCoordinator.class).ifPresent(options::coordinator);
        context.find(External.class).ifPresent(_ -> options.external(true));
        return options.build();
    }

    @Override
    public String format() {
        return "Delta";
    }

    /**
     * Whether the log holds a commit.
     *
     * @return whether it does, or MISSING "Not a Delta table (no _delta_log): &lt;root&gt;" without a log
     */
    @Override
    public Result<Boolean, ErrorDetails> exists() {
        return log.versions().map(versions -> !versions.isEmpty());
    }

    /**
     * The schema of the latest version, stored {@code TIME} columns as {@code TIME}, which the statement is then bound
     * against.
     *
     * @return the schema, or the log's failure
     */
    @Override
    public Result<Schema, ErrorDetails> schema() {
        return Malformed.capture(() -> binding.bind(Times.logical(Schemas.fromJSON(Malformed.unwrap(log.snapshot(
                null, null)).metadata().schema()))));
    }

    /**
     * Appends {@code rows} with the table's partitioning, so a partitioned table takes them in its layout. Where there
     * is no table (no {@code _delta_log}, or one with no commit), creates an unpartitioned one of the rows' schema as
     * version 0, as {@link DeltaFormat} documents for the fallback writer; a caller that must not create a table checks
     * {@link #exists} first.
     *
     * @param rows the rows, in the table's schema
     * @return the committed version, or the writer's failure
     */
    /**
     * As {@link #insert(Table)}; an append staged in a transaction that is not {@code blind} records that it read the
     * whole table, so the transaction's commit is no blind append and conflicts with any commit since its pin.
     *
     * @param rows  the rows, in the table's schema
     * @param blind whether the rows were made without reading this table
     * @return the committed version, or the writer's failure
     */
    @Override
    public Result<OptionalLong, ErrorDetails> insert(final Table rows, final boolean blind) {
        if (!blind && options.coordinator() instanceof Stager stager) {
            final var snapshot = stager.pin().snapshot();
            final var files = new HashSet<String>();
            snapshot.files().forEach(add -> files.add(add.path()));
            stager.pin().read(new Footprint(files, null, Schemas.fromJSON(snapshot.metadata().schema()),
                    Commits.written(snapshot), _ -> true));
        }
        return insert(rows);
    }

    @Override
    public Result<OptionalLong, ErrorDetails> insert(final Table rows) {
        Objects.requireNonNull(rows, "rows");
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        final var exists = exists();
        if (!exists.ok() && exists.error().kind() != Kind.MISSING) {
            return exists.cast();
        }
        if (!exists.ok() || !exists.value()) {
            return new DeltaWriter(options.toBuilder().mode(DeltaWriteMode.APPEND).build()).write(storage, root, rows)
                    .map(OptionalLong::of);
        }
        final var snapshot = log.snapshot(null, null);
        if (!(snapshot instanceof Ok<DeltaLog.Snapshot, ErrorDetails>(var latest))) {
            return snapshot.cast();
        }
        final var writer = new DeltaWriter(options.toBuilder().mode(DeltaWriteMode.APPEND)
                .partitions(latest.metadata().partitions()).build());
        return writer.write(storage, root, rows).map(OptionalLong::of);
    }

    /**
     * Removes each live row {@code where} matches. When the table asks for deletion vectors
     * (its protocol has the feature, or {@code delta.enableDeletionVectors} is true, as Spark and delta-rs decide),
     * each match goes into its file's deletion vector (merge-on-read): each live file is read once, its existing
     * vector loaded and merged, and a {@code remove} of the old {@code add} and an {@code add} with the new vector
     * (its stats with {@code numRecords}, from the footer when they lack it, and {@code tightBounds} false) are
     * committed for each file that changed. The first such deletion upgrades the protocol to (3, 7) with the
     * {@code deletionVectors} feature, and the same commit sets {@code delta.enableDeletionVectors=true}. Any other
     * table is changed by copy-on-write, each file with a match rewritten without it, and its protocol is left as it
     * is, so a table created here at writer version 2 stays readable by engines lacking the feature.
     *
     * @param where the rows to remove
     * @param reads what {@code where} reads, so files can be skipped by their partition values and stats, and a
     *              file whose partition values make {@code where} TRUE removed whole, unread, with no deletion vector; null
     *              to read every file
     * @return the committed version, empty when no row matched, or the failure
     */
    @Override
    public Result<OptionalLong, ErrorDetails> delete(final Where where, final Reads reads) {
        Objects.requireNonNull(where, "where");
        return run(written -> delete(where, reads, written));
    }

    /**
     * Gives each live row {@code where} matches the values {@code set} gives it, by the strategy the table allows;
     * the protocol is never upgraded. {@code where} is asked once for each live row and each setter only of the
     * matched rows, as they were. A row keeps its partition unless a setter assigns a partition column, which moves
     * it; the rows rewritten count against the options' {@code maxPartitions}, as a write's do (LIMIT).
     *
     * <ul>
     *   <li>With the {@code deletionVectors} feature, in one pass per file: the matched rows go into the file's
     *       deletion vector, and only their updated rows are written, to new files.</li>
     *   <li>Without it, by copy-on-write: a predicate pass records the matches in a bitmap, and a rewrite pass writes
     *       each affected file's live rows, the matched ones replaced, as new files.</li>
     * </ul>
     *
     * @param where the rows to change
     * @param set   the new values of each changed column
     * @param reads what {@code where} reads, so files can be skipped by their partition values and stats, and a
     *              file whose partition values make {@code where} TRUE rewritten whole with no predicate pass; null to read
     *              every file
     * @return the committed version, empty when no row matched (no file written), or the failure: INVALID for an
     * assigned column the table lacks or a setter giving a different number of values than rows
     */
    @Override
    public Result<OptionalLong, ErrorDetails> update(final Where where, final Map<String, Setter> set,
            final Reads reads) {
        Objects.requireNonNull(where, "where");
        Objects.requireNonNull(set, "set");
        return run(written -> update(where, set, reads, written));
    }

    /**
     * Merges {@code source} on the equi-key columns {@code on}, the source held in memory under the default caps
     * ({@link ScanOptions#defaults}), as SQL {@code MERGE} holds it: an upsert in one commit, a matched target
     * row for which {@code condition} holds taking {@code update}'s values or, when {@code delete}, removed, and an
     * unmatched source row inserted, as {@code inserting} makes it, with the table's partitioning when {@code insert}.
     *
     * @param source    the rows to merge
     * @param on        the key columns
     * @param update    the new values of each changed column for a matched row; null for none
     * @param delete    whether a matched row is removed
     * @param insert    whether an unmatched source row is inserted
     * @param condition which matched rows take the matched action; null for every one
     * @param inserting the rows unmatched source rows are inserted as; null for their columns by name
     * @return the committed version, empty when nothing changed, or the failure
     */
    @Override
    public Result<OptionalLong, ErrorDetails> merge(final Table source, final List<String> on,
            final Map<String, Pair> update, final boolean delete, final boolean insert, final Pair condition,
            final Inserting inserting) {
        return merge(source, on, update, delete, insert, condition, inserting, ScanOptions.defaults());
    }

    /**
     * {@link #merge(Table, List, Map, boolean, boolean)} with the source capped by {@code caps}.
     */
    Result<OptionalLong, ErrorDetails> merge(final Table source, final List<String> on, final Map<String, Pair> update,
            final boolean delete, final boolean insert, final ScanOptions caps) {
        return merge(source, on, update, delete, insert, null, null, caps);
    }

    /**
     * {@link #merge(Table, List, Map, boolean, boolean, Pair, Inserting)} with the source capped by {@code caps}.
     */
    private Result<OptionalLong, ErrorDetails> merge(final Table source, final List<String> on,
            final Map<String, Pair> update, final boolean delete, final boolean insert, final Pair condition,
            final Inserting inserting, final ScanOptions caps) {
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(on, "on");
        Objects.requireNonNull(caps, "caps");
        return run(written -> merge(source, on, update, delete, insert, condition, inserting, caps, written));
    }

    /**
     * Runs one statement whose every run is {@code body}, after checking the options: run again on a fresh listing
     * of the log each time its commit loses, up to {@link Backoff#ATTEMPTS} runs in all ({@link Backoff#again}).
     */
    private Result<OptionalLong, ErrorDetails> run(final Body body) {
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        return Backoff.again(attempt -> {
            if (attempt > 0) {
                log.refresh();
            }
            return once(body);
        });
    }

    /**
     * One run of {@code body}, removing the files it wrote when it fails before the coordinator returns.
     */
    private Result<OptionalLong, ErrorDetails> once(final Body body) {
        final var written = new ArrayList<String>();
        try {
            final var outcome = Malformed.capture(() -> body.apply(written));
            if (!(outcome instanceof Ok<Result<OptionalLong, ErrorDetails>, ErrorDetails>(var committed))) {
                commits.cleanup(written);
                return outcome.cast();
            }
            return committed;
        } catch (final RuntimeException error) {
            commits.cleanup(written);
            throw error;
        }
    }

    /**
     * Checks {@code physical} (the log's schema, as a run read it) against the statement's {@link Binding}.
     */
    private void check(final Schema physical) {
        Malformed.unwrap(binding.check(Times.logical(physical), format(), root.toString()));
    }

    private Result<OptionalLong, ErrorDetails> update(final Where where, final Map<String, Setter> set,
            final Reads reads, final List<String> written) {
        final var snapshot = Malformed.unwrap(log.snapshot(null, null));
        commits.writable(snapshot, false);
        final var physical = Schemas.fromJSON(snapshot.metadata().schema());
        final var mapped = Commits.written(snapshot);
        check(physical);
        Rows.assignable(set.keySet(), physical, root.toString());
        final var filter = Files.prunable(reads == null ? null : reads.filter(), physical);
        final var run = new Run(commits, log, snapshot, physical, mapped, written, Commits.vectors(snapshot), true,
                add -> commits.skip(add, where, reads, filter, snapshot, physical, mapped));
        return drive(run, new Changes.Update(where, set), written, snapshot, filter, physical, mapped);
    }

    private Result<OptionalLong, ErrorDetails> delete(final Where where, final Reads reads,
            final List<String> written) {
        final var snapshot = Malformed.unwrap(log.snapshot(null, null));
        // A DELETE writes no new row, so it cannot violate an invariant: allowed with or without an evaluator.
        commits.writable(snapshot, false, true);
        final var physical = Schemas.fromJSON(snapshot.metadata().schema());
        final var mapped = Commits.written(snapshot);
        check(physical);
        final var filter = Files.prunable(reads == null ? null : reads.filter(), physical);
        final var run = new Run(commits, log, snapshot, physical, mapped, written, Commits.marked(snapshot), false,
                add -> commits.skip(add, where, reads, filter, snapshot, physical, mapped));
        return drive(run, new Changes.Deletion(where), written, snapshot, filter, physical, mapped);
    }

    private Result<OptionalLong, ErrorDetails> merge(final Table source, final List<String> on,
            final Map<String, Pair> update, final boolean delete,
            final boolean insert, final Pair condition,
            final Inserting inserting, final ScanOptions caps,
            final List<String> written) {
        final var snapshot = Malformed.unwrap(log.snapshot(null, null));
        commits.writable(snapshot, false);
        final var physical = Schemas.fromJSON(snapshot.metadata().schema());
        final var mapped = Commits.written(snapshot);
        final var schema = Times.logical(physical);
        Malformed.unwrap(binding.check(schema, format(), root.toString()));
        final var lookup = new Changes.Lookup(format(), source, on, schema, root.toString(), update, delete, insert,
                caps.maxRows(), caps.maxBytes(), condition, inserting);
        // A target file whose stats lie outside the source's key range holds no match, so it is passed over unread.
        final var window = Files.prunable(Rows.range(lookup.rows(), on, schema).orElse(null), physical);
        final var run = new Run(commits, log, snapshot, physical, mapped, written, Commits.vectors(snapshot), true,
                add -> window != null && !Files.mayMatch(add, window, physical, mapped == null ? physical
                        : mapped, Map.of()) ? Changes.Decision.PASS
                                : Changes.Decision.READ);
        return drive(run, lookup, written, snapshot, window, physical, mapped);
    }

    /**
     * Drives {@code change} over {@code run}'s files and commits what changed, recording every file written in
     * {@code written}. The first deletion vector of a table without the feature upgrades its protocol in the same
     * commit.
     */
    private Result<OptionalLong, ErrorDetails> drive(final Run run, final Changes.Change change,
            final List<String> written, final DeltaLog.Snapshot snapshot,
            final RowFilter filter, final Schema physical, final Schema mapped) {
        final boolean changed;
        try {
            changed = Changes.drive(run, change);
        } finally {
            // Recorded even when the run fails, so the cleanup removes the files already written.
            written.addAll(run.written());
        }
        if (commits.coordinator() instanceof Stager stager) {
            // A staged statement's read is checked at the transaction's commit, even one that changed nothing.
            stager.pin().read(new Footprint(run.read(), filter, physical, mapped, add -> reads(change, add, physical,
                    mapped)));
        }
        if (!changed) {
            return Result.ok(OptionalLong.empty());
        }
        final var actions = run.actions();
        if (run.marked() && !Commits.vectors(snapshot)) {
            // Writer version 7 lists its features, so it names those the table's versions implied and keeps those it
            // lists, as Spark requires.
            actions.addFirst(Features.raised(snapshot.protocol().orElse(new Protocol(1, 2, null, null)),
                    "deletionVectors"));
            // The property engines check before writing a vector, which the protocol asks for.
            final var metadata = snapshot.metadata();
            final var configuration = new LinkedHashMap<>(metadata.configuration());
            configuration.put("delta.enableDeletionVectors", "true");
            actions.add(1, metadata.with(metadata.schema(), metadata.partitions(), configuration));
        }
        return commits.mutate(log, actions, written, run.pack(), snapshot, filter, physical, mapped)
                .map(OptionalLong::of);
    }

    /**
     * Whether a live row of {@code add} is one {@code change} reads.
     */
    private boolean reads(final Changes.Change change, final DeltaLog.Add add, final Schema physical,
            final Schema mapped) {
        try (var batches = commits.live(add, physical, mapped, commits.deleted(add))) {
            return batches.anyMatch(batch -> change.reads(batch.rows()));
        }
    }

    /**
     * A mutation's body, recording every file it writes, relative to the root.
     */
    @FunctionalInterface
    private interface Body {
        Result<OptionalLong, ErrorDetails> apply(List<String> written);
    }
}

package org.libdbm.bigdata.format.delta;

import org.libdbm.bigdata.core.*;
import org.libdbm.bigdata.core.internal.Backoff;
import org.libdbm.bigdata.core.internal.Binding;
import org.libdbm.bigdata.core.internal.Malformed;
import org.libdbm.bigdata.core.internal.Roaring;
import org.libdbm.bigdata.format.delta.DeltaLog.Action;
import org.libdbm.bigdata.format.delta.DeltaLog.Add;
import org.libdbm.bigdata.format.delta.DeltaLog.Protocol;
import org.libdbm.bigdata.format.delta.internal.*;
import org.libdbm.bigdata.scan.*;
import org.libdbm.bigdata.scan.internal.Rows;
import org.libdbm.bigdata.storage.Location;
import org.libdbm.bigdata.storage.Storage;

import java.util.*;
import java.util.stream.IntStream;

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
        this.log = new DeltaLog(storage, root);
        this.commits = new Commits(storage, root, options);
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
     */
    private static DeltaOptions options(final Context context) {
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
     * Appends {@code rows} with the table's partitioning, so a partitioned table takes them in its layout.
     *
     * @param rows the rows, in the table's schema
     * @return the committed version, or the writer's failure
     */
    @Override
    public Result<OptionalLong, ErrorDetails> insert(final Table rows) {
        Objects.requireNonNull(rows, "rows");
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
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
        return run(written -> Merges.merge(commits, log, source, on, update, delete, insert, condition, inserting,
                caps.maxRows(), caps.maxBytes(), written, binding));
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
        check(physical);
        // An assignment to a column the table lacks (a typo) would be dropped when the rows are rebuilt against the
        // schema, committing a version that changed nothing.
        final var names = physical.names();
        for (final var column : set.keySet()) {
            if (!names.contains(column)) {
                throw new Malformed(new ErrorDetails(Kind.INVALID, "Update assigns to \"" + column + "\", which is "
                        + "not a column of " + root + " (" + String.join(", ", names) + ")"));
            }
        }
        final var now = System.currentTimeMillis();
        final var version = Malformed.unwrap(log.versions()).getLast() + 1;
        final var parts = new Parts(storage, root, options.parquet(), snapshot.metadata().partitions(), version, now,
                options.maxPartitions());
        final var vectors = Commits.vectors(snapshot);
        final var filter = Files.prunable(reads == null ? null : reads.filter(), physical);
        final var pack = commits.pack(written);
        final var actions = new ArrayList<Action>();
        try {
            for (final var add : snapshot.files()) {
                final var skip = commits.skip(add, where, reads, filter, snapshot, physical);
                if (skip == Commits.Skip.PASS) {
                    continue;
                }
                if (skip == Commits.Skip.ALL) {
                    // Every live row matches: the file is rewritten whole, with no predicate pass.
                    try (var live = commits.live(add, physical, commits.deleted(add))) {
                        final var rewritten = parts.write(live.map(part -> commits.checked(snapshot,
                                Parts.stored(Malformed.unwrap(Rows.assign(part.rows(), IntStream.range(0,
                                        part.rows().size()).toArray(), set)), physical))));
                        actions.add(Commits.remove(add, now));
                        actions.addAll(rewritten);
                    }
                    continue;
                }
                if (vectors) {
                    actions.addAll(vectored(snapshot, add, where, set, physical, parts, now, pack));
                    continue;
                }
                // Keyed by live-row ordinal, so the rewrite pass reuses each answer and where decides every row
                // once.
                final var matched = new Roaring();
                final var ordinal = new long[1];
                try (var live = commits.live(add, physical, commits.deleted(add))) {
                    live.forEach(part -> {
                        final var answers = Commits.matches(where, part.rows());
                        for (var j = 0; j < part.rows().size(); j++) {
                            if (Boolean.TRUE.equals(answers.value(j))) {
                                matched.add(ordinal[0] + j);
                            }
                        }
                        ordinal[0] += part.rows().size();
                    });
                }
                if (matched.isEmpty()) {
                    continue;
                }
                final var cursor = new long[1];
                try (var live = commits.live(add, physical, commits.deleted(add))) {
                    final var replacements = parts.write(live.map(part -> {
                        final var rows = part.rows();
                        final var start = cursor[0];
                        cursor[0] += rows.size();
                        final var picks = IntStream.range(0, rows.size()).filter(j -> matched.contains(start + j))
                                .toArray();
                        return commits.checked(snapshot, Parts.stored(Malformed.unwrap(Rows.assign(rows, picks,
                                set)), physical));
                    }));
                    actions.add(Commits.remove(add, now));
                    actions.addAll(replacements);
                }
            }
        } finally {
            // Recorded even when the update fails, so the cleanup removes the files already written.
            written.addAll(parts.written());
        }
        if (actions.isEmpty()) {
            return Result.ok(OptionalLong.empty());
        }
        return commits.mutate(log, actions, written, pack, snapshot, filter, physical).map(OptionalLong::of);
    }

    /**
     * The actions that update {@code add} by its deletion vector, in one pass: each matched row goes into the
     * vector, and its updated row to a new file (one per partition it now falls in). Empty when no row matches.
     */
    private List<Action> vectored(final DeltaLog.Snapshot snapshot, final Add add, final Where where,
                                  final Map<String, Setter> set, final Schema physical, final Parts parts, final long now,
                                  final Vectors.Pack pack) {
        final var deleted = commits.deleted(add);
        final List<Add> updated;
        try (var live = commits.live(add, physical, deleted)) {
            updated = parts.write(live.map(part -> {
                final var rows = part.rows();
                final var answers = Commits.matches(where, rows);
                final var picks = IntStream.range(0, rows.size()).filter(j -> Boolean.TRUE.equals(answers.value(j)))
                        .toArray();
                for (final var j : picks) {
                    deleted.add(part.position(j));
                }
                if (picks.length == 0) {
                    return Table.empty("delta", physical);
                }
                final var chosen = picks.length == rows.size() ? rows : Rows.pick(rows, picks);
                return commits.checked(snapshot, Parts.stored(Malformed.unwrap(Rows.assign(chosen,
                        IntStream.range(0, picks.length).toArray(), set)), physical));
            }));
        }
        // A file is written only when a row matched, which the vector then holds.
        if (updated.isEmpty()) {
            return List.of();
        }
        final var actions = new ArrayList<Action>();
        actions.add(Commits.remove(add, now));
        actions.add(commits.vector(add, deleted, pack));
        actions.addAll(updated);
        return actions;
    }

    /**
     * The actions that delete {@code where}'s matches from {@code add} by copy-on-write: a predicate pass records the
     * matches in a bitmap, keyed by live-row ordinal so {@code where} decides each row once, and a rewrite pass writes
     * the file's other live rows as new files. Empty when no row matches.
     */
    private List<Action> rewritten(final Add add, final Where where, final Schema schema, final Parts parts,
                                   final long now) {
        final var matched = new Roaring();
        final var ordinal = new long[1];
        try (var live = commits.live(add, schema, commits.deleted(add))) {
            live.forEach(part -> {
                final var answers = Commits.matches(where, part.rows());
                for (var j = 0; j < part.rows().size(); j++) {
                    if (Boolean.TRUE.equals(answers.value(j))) {
                        matched.add(ordinal[0] + j);
                    }
                }
                ordinal[0] += part.rows().size();
            });
        }
        if (matched.isEmpty()) {
            return List.of();
        }
        final var cursor = new long[1];
        final var actions = new ArrayList<Action>();
        try (var live = commits.live(add, schema, commits.deleted(add))) {
            final var kept = parts.write(live.map(part -> {
                final var rows = part.rows();
                final var start = cursor[0];
                cursor[0] += rows.size();
                final var picks = IntStream.range(0, rows.size()).filter(j -> !matched.contains(start + j))
                        .toArray();
                return Parts.stored(Rows.pick(rows, picks), schema);
            }));
            actions.add(Commits.remove(add, now));
            actions.addAll(kept);
        }
        return actions;
    }

    private Result<OptionalLong, ErrorDetails> delete(final Where where, final Reads reads,
                                                      final List<String> written) {
        final var snapshot = Malformed.unwrap(log.snapshot(null, null));
        // A DELETE writes no new row, so it cannot violate an invariant: allowed with or without an evaluator.
        commits.writable(snapshot, false, true);
        final var now = System.currentTimeMillis();
        final var schema = Schemas.fromJSON(snapshot.metadata().schema());
        check(schema);
        final var filter = Files.prunable(reads == null ? null : reads.filter(), schema);
        final var marks = Commits.marked(snapshot);
        final var version = Malformed.unwrap(log.versions()).getLast() + 1;
        final var parts = new Parts(storage, root, options.parquet(), snapshot.metadata().partitions(), version, now,
                options.maxPartitions());
        final var pack = commits.pack(written);
        final var actions = new ArrayList<Action>();
        var vectored = false;
        try {
            for (final var add : snapshot.files()) {
                final var skip = commits.skip(add, where, reads, filter, snapshot, schema);
                if (skip == Commits.Skip.PASS) {
                    continue;
                }
                if (skip == Commits.Skip.ALL) {
                    // Every live row matches: the file goes whole, with no deletion vector.
                    actions.add(Commits.remove(add, now));
                    continue;
                }
                if (!marks) {
                    actions.addAll(rewritten(add, where, schema, parts, now));
                    continue;
                }
                final var deleted = commits.deleted(add);
                final var original = deleted.cardinality();
                // Every position added here is one the read has passed, so the bitmap can grow while the file is
                // read.
                try (var live = commits.live(add, schema, deleted)) {
                    live.forEach(part -> {
                        final var answers = Commits.matches(where, part.rows());
                        for (var i = 0; i < part.rows().size(); i++) {
                            if (Boolean.TRUE.equals(answers.value(i))) {
                                deleted.add(part.position(i));
                            }
                        }
                    });
                }
                if (deleted.cardinality() == original) {
                    continue;
                }
                actions.add(Commits.remove(add, now));
                actions.add(commits.vector(add, deleted, pack));
                vectored = true;
            }
        } finally {
            // Recorded even when the delete fails, so the cleanup removes the files already written.
            written.addAll(parts.written());
        }
        if (actions.isEmpty()) {
            return Result.ok(OptionalLong.empty());
        }
        if (vectored && !Commits.vectors(snapshot)) {
            // Writer version 7 lists its features, so it names those writer version 2 implied, as Spark requires.
            actions.addFirst(new Protocol(3, 7, List.of("deletionVectors"), List.of("appendOnly", "invariants",
                    "deletionVectors")));
            // The property engines check before writing a vector, which the protocol asks for.
            final var metadata = snapshot.metadata();
            final var configuration = new LinkedHashMap<>(metadata.configuration());
            configuration.put("delta.enableDeletionVectors", "true");
            actions.add(1, metadata.with(metadata.schema(), metadata.partitions(), configuration));
        }
        return commits.mutate(log, actions, written, pack, snapshot, filter, schema).map(OptionalLong::of);
    }

    /**
     * A mutation's body, recording every file it writes, relative to the root.
     */
    @FunctionalInterface
    private interface Body {
        Result<OptionalLong, ErrorDetails> apply(List<String> written);
    }
}

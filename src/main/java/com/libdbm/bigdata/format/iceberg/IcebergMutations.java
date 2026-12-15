package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Backoff;
import com.libdbm.bigdata.core.internal.Binding;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.core.internal.Roaring;
import com.libdbm.bigdata.format.iceberg.internal.Commits;
import com.libdbm.bigdata.format.iceberg.internal.Deletes;
import com.libdbm.bigdata.format.iceberg.internal.Files;
import com.libdbm.bigdata.format.iceberg.internal.Metadata;
import com.libdbm.bigdata.format.iceberg.internal.Output;
import com.libdbm.bigdata.format.iceberg.internal.Paths;
import com.libdbm.bigdata.format.iceberg.internal.Planner;
import com.libdbm.bigdata.format.iceberg.internal.Rewrites;
import com.libdbm.bigdata.format.iceberg.internal.Schemas;
import com.libdbm.bigdata.format.iceberg.internal.Specs;
import com.libdbm.bigdata.format.iceberg.internal.Stager;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.External;
import com.libdbm.bigdata.scan.Mutations;
import com.libdbm.bigdata.scan.Reads;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.scan.internal.Changes;
import com.libdbm.bigdata.scan.internal.Rows;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.internal.Staging;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.function.Function;
import java.util.stream.Stream;

/**
 * The row-level writes of the Iceberg table at one location (format version 2):
 * INSERT as an append under the table's current spec, and DELETE, UPDATE and MERGE by the strategy the table property
 * {@code write.delete.mode}, {@code write.update.mode} or {@code write.merge.mode} chooses: {@code copy-on-write} (the
 * default, as Iceberg's) rewrites each data file holding a matched row, and {@code merge-on-read} writes position
 * delete files for the matched rows. New rows go under the default spec, one data file per partition. Every operation
 * reads the current snapshot, whatever snapshot or time the options name, and commits through the options' backend;
 * a DELETE or UPDATE whose head another writer moved commits on the new head when every commit since only appended
 * rows its predicate does not match (Iceberg's serializable isolation), and a statement whose commit
 * loses to a concurrent one otherwise is run again from the new head, up to {@link Backoff#ATTEMPTS} runs in all.
 * One instance serves one statement: its {@link Mutations.Where}s and setters are bound against the schema
 * {@link #schema} returned, or else the one its first run read, and a run that reads another is CONFLICT.
 *
 * <p>A failure is an Err, as {@link IcebergWriter}'s are: INVALID for options that fail {@link IcebergOptions#check};
 * MISSING for a location with no table; UNSUPPORTED for a strategy property of another value, or a table of format
 * version 1 or 3; INVALID for a NULL written to a required column; LIMIT for rows written to more
 * partitions than the options allow; CONFLICT when every run lost; INVALID for a {@link Mutations.Where} or setter
 * giving a different number of answers than rows. Files written are removed on a definite failure.
 */
public final class IcebergMutations implements Mutations {

    /**
     * The rows in a batch of a data file a mutation reads.
     */
    private static final int BATCH = 10_000;

    private final Storage storage;
    private final Location root;
    private final IcebergOptions options;
    private final Commits commits;
    private final Binding binding = new Binding();

    /**
     * The mutations of the Iceberg table at {@code root}, written with {@code options}: the backend, the partition
     * cap, whether paths may leave the root, and how data files and manifests are written. The snapshot and time the
     * options name are ignored: a mutation reads the current snapshot.
     *
     * @param storage where the table is
     * @param root    the table's root, made absolute when local
     * @param options the options, which each operation checks with {@link IcebergOptions#check}
     */
    public IcebergMutations(final Storage storage, final Location root, final IcebergOptions options) {
        this.storage = Objects.requireNonNull(storage, "storage");
        this.root = Paths.absolute(Objects.requireNonNull(root, "root"));
        this.options = Objects.requireNonNull(options, "options").toBuilder().snapshot(null).asOf(null)
                .mode(IcebergWriteMode.APPEND).partitions(List.of()).build();
        this.commits = new Commits(this.storage, this.root, this.options);
    }

    /**
     * The mutations of the Iceberg table at {@code root}, written with what {@code context} holds, as a format's
     * mutations are made: its {@link IcebergOptions} (the defaults otherwise), with its {@link IcebergBackend} in place
     * of the options' when it holds one (a catalog-backed table), and external paths allowed
     * when it holds {@link External}.
     *
     * @param storage where the table is
     * @param root    the table's root
     * @param context what the caller passes the format
     */
    public IcebergMutations(final Storage storage, final Location root, final Context context) {
        this(storage, root, options(Objects.requireNonNull(context, "context")));
    }

    /**
     * The options {@code context} holds, with its backend and external paths.
     *
     * @param context what the caller passes the format
     * @return the options
     */
    public static IcebergOptions options(final Context context) {
        final var options = context.find(IcebergOptions.class).orElse(IcebergOptions.defaults()).toBuilder();
        context.find(IcebergBackend.class).ifPresent(options::backend);
        context.find(External.class).ifPresent(_ -> options.external(true));
        return options.build();
    }

    /**
     * Drives {@code change} over {@code run}'s files and commits what changed, recording every file written in
     * {@code staged}.
     */
    private static Result<OptionalLong, ErrorDetails> drive(final List<Location> staged, final Run run,
            final Changes.Change change) {
        final boolean changed;
        try {
            changed = Changes.drive(run, change);
        } finally {
            staged.addAll(run.written());
        }
        if (!changed) {
            return Result.ok(OptionalLong.empty());
        }
        return run.commit(staged).map(OptionalLong::of);
    }

    @Override
    public String format() {
        return "Iceberg";
    }

    /**
     * Whether the location holds Iceberg metadata.
     *
     * @return whether it does, or the catalog's failure
     */
    @Override
    public Result<Boolean, ErrorDetails> exists() {
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        return Malformed.capture(() -> commits.head().isPresent());
    }

    /**
     * The current schema, each field carrying its field id, which the statement is then bound against.
     *
     * @return the schema, or MISSING "Not an Iceberg table (no current metadata): &lt;root&gt;" with no table
     */
    @Override
    public Result<Schema, ErrorDetails> schema() {
        return new IcebergReader(options).schema(storage, root).map(binding::bind);
    }

    /**
     * Appends {@code rows} under the table's current spec, as {@link IcebergWriter#write} appends.
     *
     * @param rows the rows, in the table's schema
     * @return the committed version, or the writer's failure
     */
    @Override
    public Result<OptionalLong, ErrorDetails> insert(final Table rows) {
        Objects.requireNonNull(rows, "rows");
        return new IcebergWriter(options).write(storage, root, rows).map(OptionalLong::of);
    }

    /**
     * Removes every live row {@code where} matches. A file whose identity partition values make {@code where} TRUE
     * is removed whole, unread, and one they make FALSE or NULL is passed over, when {@code reads} shows it reads
     * only identity partition source columns. Otherwise a first pass asks {@code where} of each live row, a batch at
     * a time; merge-on-read then records the matched positions in a position delete file, and copy-on-write removes
     * the file and writes its other live rows to new files in a second pass, dropping the position delete files of
     * the removed file.
     *
     * @param where the rows to remove
     * @param reads what {@code where} reads, so files can be skipped and decided; null to read every file
     * @return the committed version, empty when no row matched, or the failure
     */
    @Override
    public Result<OptionalLong, ErrorDetails> delete(final Where where, final Reads reads) {
        Objects.requireNonNull(where, "where");
        return read(where, statement(staged -> {
            final var scan = scan(reads == null ? null : reads.filter());
            if (scan.snapshot() == null) {
                return Result.ok(OptionalLong.empty());
            }
            return drive(staged, new Run(scan, "write.delete.mode", file -> decide(scan, file, where, reads), where),
                    new Changes.Deletion(where));
        }));
    }

    /**
     * Gives each live row {@code where} matches the values {@code set} gives it, by the strategy
     * {@code write.update.mode} chooses: merge-on-read deletes the matched positions in a position delete file and
     * writes their new values as new rows, in one pass per file; copy-on-write finds the matched rows in a first pass
     * and rewrites each affected file whole in a second, the matched rows changed. {@code where} is asked once of each
     * live row, and each setter only of the matched rows, as they were. New rows go under the default spec, so a row
     * whose partition source column changes moves; each is checked for a NULL in a required column. A file whose
     * identity partition values make {@code where} TRUE has every row changed with no predicate pass, and one they
     * make FALSE or NULL is passed over, when {@code reads} shows it reads only identity partition source columns.
     *
     * @param where the rows to change
     * @param set   the new values of each changed column
     * @param reads what {@code where} reads, so files can be skipped and decided; null to read every file
     * @return the committed version, empty when no row matched, or the failure: INVALID "Update assigns to
     * "&lt;column&gt;", which is not a column of &lt;root&gt; (&lt;columns&gt;)" for an assigned column the table
     * lacks, or INVALID for a setter giving a different number of values than rows
     */
    @Override
    public Result<OptionalLong, ErrorDetails> update(final Where where, final Map<String, Setter> set,
            final Reads reads) {
        Objects.requireNonNull(where, "where");
        Objects.requireNonNull(set, "set");
        return read(where, statement(staged -> {
            final var scan = scan(reads == null ? null : reads.filter());
            Rows.assignable(set.keySet(), scan.schema(), root.toString());
            if (scan.snapshot() == null) {
                return Result.ok(OptionalLong.empty());
            }
            return drive(staged, new Run(scan, "write.update.mode", file -> decide(scan, file, where, reads), where),
                    new Changes.Update(where, set));
        }));
    }

    /**
     * Merges {@code source} on the equi-key columns {@code on}, the source held in memory under the default caps
     * ({@link ScanOptions#defaults}), as {@link #merge(Table, List, Map, boolean, boolean, ScanOptions)} does, a
     * matched row taking the matched action only where {@code condition} holds, and an unmatched source row
     * inserted as {@code inserting} makes it.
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
     * Merges {@code source} on the equi-key columns {@code on}, by the strategy {@code write.merge.mode} chooses, as
     * {@link #update} follows its mode. The source is held whole, under the caps of
     * {@code caps}, keyed by its join key; a target data file whose bounds lie outside the source's key range is
     * passed over unread; each target batch is probed against the keys as a whole, and a matched target row is
     * deleted or takes each {@link Mutations.Pair}'s value from its source row, the pair called on the matched target
     * rows and their source rows as two aligned chunks; the unmatched source rows are inserted when {@code insert}.
     * A key with a NULL part never matches. On a table with no snapshot every source row is an insert, committed
     * against the empty head, so a concurrent first write makes this statement run again rather than write a second
     * copy of its rows. A target row matching two source rows is INVALID when a matched action is given,
     * and source rows sharing a key that no target row has are each inserted.
     *
     * @param source the rows to merge
     * @param on     the key columns
     * @param update the new values of each changed column for a matched row; null for none
     * @param delete whether a matched row is removed
     * @param insert whether an unmatched source row is inserted
     * @param caps   the most source rows and bytes ({@link ScanOptions#maxRows}, {@link ScanOptions#maxBytes})
     * @return the committed version, empty when nothing changed, or the failure: INVALID for no keys, a key missing
     * from either side, an updated column the target lacks, a source column the target lacks, or "Iceberg MERGE
     * cardinality violation: multiple source rows match the target row with join key &lt;key&gt;; dedupe the
     * source before merging"; LIMIT for a source over a cap
     */
    public Result<OptionalLong, ErrorDetails> merge(final Table source, final List<String> on,
            final Map<String, Pair> update, final boolean delete, final boolean insert, final ScanOptions caps) {
        return merge(source, on, update, delete, insert, null, null, caps);
    }

    /**
     * The merge of {@link #merge(Table, List, Map, boolean, boolean, ScanOptions)} with its condition and inserts.
     */
    private Result<OptionalLong, ErrorDetails> merge(final Table source, final List<String> on,
            final Map<String, Pair> update, final boolean delete, final boolean insert, final Pair condition,
            final Inserting inserting, final ScanOptions caps) {
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(on, "on");
        Objects.requireNonNull(caps, "caps");
        return read(null, statement(staged -> {
            final var name = root.toString();
            final var metadata = head();
            final var schema = Planner.bind(metadata.json(), null, null, name).schema();
            Malformed.unwrap(binding.check(schema, "Iceberg", name));
            final var lookup = new Changes.Lookup("Iceberg", source, on, schema, name, update, delete, insert,
                    caps.maxRows(),
                    caps.maxBytes(), condition, inserting);
            // A target file whose bounds lie outside the source's key range holds no match, so it is passed over.
            final var scan = scan(metadata, Rows.range(lookup.rows(), on, schema).orElse(null));
            // An empty table's every source row is an insert, whatever the strategy.
            return drive(staged, new Run(scan, scan.snapshot() == null ? null : "write.merge.mode", null, null),
                    lookup);
        }));
    }

    /**
     * {@code outcome}, a statement's, recording what it read in the pin of a transaction's staged statement
     * ({@link Stager}): {@code where}, or null for a MERGE, which read the whole table. One that changed nothing still
     * read the table.
     */
    private Result<OptionalLong, ErrorDetails> read(final Where where,
            final Result<OptionalLong, ErrorDetails> outcome) {
        if (outcome.ok() && options.backend() instanceof Stager stager) {
            stager.pin().read(where);
        }
        return outcome;
    }

    /**
     * Runs one statement whose every run is {@code body} ({@link Backoff#again}), after checking the options; each
     * run's staged files are removed when it fails definitely: before the commit returned, or with an outcome other
     * than INDETERMINATE (a commit that may have landed may reference them, so they are kept).
     */
    private Result<OptionalLong, ErrorDetails> statement(
            final Function<List<Location>, Result<OptionalLong, ErrorDetails>> body) {
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        return Backoff.again(attempt -> {
            final var staged = new ArrayList<Location>();
            final Result<Result<OptionalLong, ErrorDetails>, ErrorDetails> outcome;
            try {
                outcome = Malformed.capture(() -> body.apply(staged));
            } catch (final RuntimeException error) {
                Staging.discard(storage, staged);
                throw error;
            }
            final var result = outcome instanceof Ok<Result<OptionalLong, ErrorDetails>, ErrorDetails>(var done)
                    ? done : outcome.<OptionalLong>cast();
            if (result instanceof Err<OptionalLong, ErrorDetails>(var error) && error.kind() != Kind.INDETERMINATE) {
                return commits.cleanup(error, staged).cast();
            }
            if (result.ok() && options.backend() instanceof Stager stager) {
                stager.settled(staged);
            }
            return result;
        });
    }

    /**
     * The current metadata: MISSING for a location with none; UNSUPPORTED for a version other than 2.
     */
    private IcebergMetadata head() {
        final var metadata = commits.head().orElseThrow(() -> new Malformed(new ErrorDetails(Kind.MISSING,
                "Not an Iceberg table (no current metadata): " + root)));
        Commits.writable(metadata.json(), root.toString());
        return metadata;
    }

    /**
     * The scan of the current snapshot ({@link #head}), {@code filter} kept only when the table has its columns.
     */
    private Planner.Scan scan(final RowFilter filter) {
        return scan(head(), filter);
    }

    /**
     * The scan of {@code metadata}'s current snapshot, {@code filter} kept only when the table has its every column,
     * its schema checked against the bound one.
     */
    private Planner.Scan scan(final IcebergMetadata metadata, final RowFilter filter) {
        final var name = root.toString();
        final var schema = Planner.bind(metadata.json(), null, null, name).schema();
        final var kept = filter != null && filter.columns().stream().allMatch(column -> schema.field(column)
                .isPresent()) ? filter : null;
        final var scan = Planner.plan(storage, root, metadata, options, kept);
        Malformed.unwrap(binding.check(scan.schema(), "Iceberg", name));
        return scan;
    }

    /**
     * Whether {@code file} can be passed over, has every row matching, or must be read, from its partition values:
     * only the identity fields of the file's own spec count.
     */
    private Changes.Decision decide(final Planner.Scan scan, final Planner.File file, final Where where,
            final Reads reads) {
        if (reads == null) {
            return Changes.Decision.READ;
        }
        final var name = root.toString();
        final var names = new HashMap<Integer, String>();
        scan.schema().fields().forEach(field -> names.put(field.id(), field.name()));
        // Each identity field's source column, and the field holding its value.
        final var sources = new LinkedHashMap<String, String>();
        Specs.specs(scan.metadata().json(), name).stream().filter(spec -> spec.id() == file.spec()).findFirst()
                .ifPresent(spec -> spec.fields().forEach(field -> {
                    if ("identity".equals(field.transform()) && names.get(field.source()) != null) {
                        sources.put(names.get(field.source()), field.name());
                    }
                }));
        final var partition = file.entry().file().partition();
        return Changes.decide(where, reads, sources.keySet(), scan.schema(), open -> {
            final var values = new HashMap<String, Object>();
            sources.forEach((column, field) -> values.put(column, partition.get(field)));
            return row(open, values);
        });
    }

    /**
     * Whether the table property {@code property} of {@code json} chooses merge-on-read, rather than copy-on-write
     * (the default, as Iceberg's).
     *
     * @throws Malformed UNSUPPORTED "Iceberg &lt;property&gt; is &lt;value&gt;; copy-on-write and merge-on-read are
     *                   supported" for any other value
     */
    private static boolean reads(final Map<String, Object> json, final String property) {
        final var value = json.get("properties") instanceof Map<?, ?> properties ? properties.get(property) : null;
        if (value == null || "copy-on-write".equals(value)) {
            return false;
        }
        if ("merge-on-read".equals(value)) {
            return true;
        }
        throw Malformed.unsupported("Iceberg " + property + " is " + value + "; copy-on-write and merge-on-read are "
                + "supported");
    }

    /**
     * A one-row table of {@code values} over {@code schema}, a value it lacks NULL.
     *
     * @throws Malformed INVALID for a value its column cannot hold
     */
    private static Table row(final Schema schema, final Map<String, Object> values) {
        final var columns = new ArrayList<Column>(schema.size());
        for (final var field : schema.fields()) {
            columns.add(Malformed.unwrap(Columns.of(field, Collections.singletonList(values.get(field.name())))));
        }
        return Malformed.unwrap(Table.of(Files.NAME, columns, schema));
    }

    /**
     * One run of a statement over {@code scan}'s data files, by the strategy the table property {@code property}
     * chooses (copy-on-write when null). Merge-on-read marks rows in position delete files, and
     * copy-on-write rewrites files; new rows go to an {@link Output} under the default spec, each checked for a NULL
     * in a required column. A DELETE's or UPDATE's {@code where} is what its commit checks appended rows against
     * ({@link Rewrites#commit}); a MERGE has none.
     */
    private final class Run implements Changes.Adapter<Planner.File> {

        private final Planner.Scan scan;
        private final boolean marks;
        private final Function<Planner.File, Changes.Decision> decider;
        private final Where where;
        private final Map<String, Object> committed;
        private final List<Specs.Source> sources;
        private final Output output;
        private final Deletes deletes;
        private final List<Rewrites.Marked> deleted = new ArrayList<>();
        private final List<Planner.File> removed = new ArrayList<>();

        Run(final Planner.Scan scan, final String property, final Function<Planner.File, Changes.Decision> decider,
                final Where where) {
            final var name = root.toString();
            final var json = scan.metadata().json();
            this.scan = scan;
            this.marks = property != null && reads(json, property);
            this.decider = decider;
            this.where = where;
            this.committed = Metadata.schema(json, name);
            // A column the table declares timestamp or uuid is written as declared.
            final var schema = Schemas.declare(scan.schema(), committed);
            this.sources = Specs.current(json, schema, name, null);
            this.output = new Output(storage, root, options, json, schema, sources);
            this.deletes = scan.data().isEmpty() ? Deletes.NONE : Deletes.index(storage, scan, options);
        }

        @Override
        public List<Planner.File> files() {
            return scan.data();
        }

        // A file every row of which matches is replaced in either mode, its position deletes removed with it.
        @Override
        public boolean marks(final boolean every) {
            return marks && !every;
        }

        @Override
        public Changes.Decision decide(final Planner.File file) {
            return decider == null ? Changes.Decision.READ : decider.apply(file);
        }

        @Override
        public Stream<Files.Live> live(final Planner.File file) {
            return Files.live(storage, scan, deletes, file, null, null, options.parquet(), BATCH);
        }

        @Override
        public void remove(final Planner.File file) {
            removed.add(file);
        }

        @Override
        public void mark(final Planner.File file, final Roaring positions) {
            deleted.add(new Rewrites.Marked(file, positions.values().toArray()));
        }

        @Override
        public void write(final Stream<Table> rows) {
            rows.forEach(table -> {
                commits.required(committed, table);
                output.add(table);
            });
        }

        @Override
        public void abort() {
            output.abort();
        }

        /**
         * Commits the run's changes, recording every file written in {@code staged}.
         */
        Result<Long, ErrorDetails> commit(final List<Location> staged) {
            return Rewrites.commit(commits, scan, output, sources, deleted, removed, staged, where);
        }

        List<Location> written() {
            return output.written();
        }
    }
}

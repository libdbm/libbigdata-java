package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.ColumnBounds;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.core.internal.Roaring;
import com.libdbm.bigdata.format.delta.DeltaLog.Add;
import com.libdbm.bigdata.format.delta.DeltaLog.Snapshot;
import com.libdbm.bigdata.format.delta.internal.Features;
import com.libdbm.bigdata.format.delta.internal.Files;
import com.libdbm.bigdata.format.delta.internal.Live;
import com.libdbm.bigdata.format.delta.internal.Logs;
import com.libdbm.bigdata.format.delta.internal.Schemas;
import com.libdbm.bigdata.format.delta.internal.Stager;
import com.libdbm.bigdata.format.delta.internal.Times;
import com.libdbm.bigdata.format.delta.internal.Vectors;
import com.libdbm.bigdata.format.parquet.internal.reader.Reader;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.util.Parallel;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * Reads a Delta table: folds the snapshot the options select (the latest, or a
 * version, or the latest commit at or before a time), checks its protocol, reads each live data file through the
 * Parquet reader, drops the rows its deletion vector marks, adds the partition columns from its partition values, and
 * unifies the files to the table schema (a column a file lacks is NULL), stored {@code TIME} columns decoded.
 *
 * <p>A failure is an Err, never thrown: INVALID for options that fail {@link DeltaOptions#check}, before storage is
 * touched, and for an unknown projected column or a filter on a column the table lacks; MISSING for a location with no
 * Delta log, an unknown version or an absent data file; CORRUPT for a gapped, truncated or malformed log, a partition
 * value that does not decode or an unreadable data file; UNSUPPORTED for a reader version or feature this library does
 * not read, before any data file is read; DENIED for a data or deletion vector path outside the table without {@link
 * DeltaOptions#external}; LIMIT past a cap.
 */
public final class DeltaReader {

    /**
     * The label of the caps.
     */
    private static final String LABEL = "Delta result";

    /**
     * The name of the tables read.
     */
    private static final String NAME = "delta";

    private static final ScanOptions WHOLE = new ScanOptions(null, null, null, null, null);

    private final DeltaOptions options;

    /**
     * A reader with {@code options}: the version or time read, the concurrency of {@link #read}, whether paths may
     * leave the root, and how the data files are read.
     *
     * @param options the options, which each entry point checks with {@link DeltaOptions#check}
     */
    public DeltaReader(final DeltaOptions options) {
        this.options = Objects.requireNonNull(options, "options");
    }

    /**
     * The table's schema from its log alone (no data file is read), stored {@code TIME} columns as {@code TIME}.
     *
     * @param storage where the table is
     * @param root    the table's root
     * @return the schema, or the failure, as {@link #read} reports it
     */
    public Result<Schema, ErrorDetails> schema(final Storage storage, final Location root) {
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        return Malformed.capture(() -> Times.logical(head(storage, root).schema()));
    }

    /**
     * The version the options select, from the log alone, so a lazy reader reads that version
     * at every terminal.
     *
     * @param storage where the table is
     * @param root    the table's root
     * @return the version, or the failure, as {@link #read} reports it
     */
    public Result<Long, ErrorDetails> version(final Storage storage, final Location root) {
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        return Malformed.capture(() -> head(storage, root).snapshot().version());
    }

    /**
     * The table's live rows at the version or time the options select, from its log alone (no data file is read):
     * each file's {@code numRecords} less the rows its deletion vector removes.
     *
     * @param storage where the table is
     * @param root    the table's root
     * @return the count, empty when a file's stats leave {@code numRecords} out or a vector's cardinality is not
     * within it, so the files are read; or the failure, as {@link #read} reports it, UNSUPPORTED for a table
     * this library does not read
     */
    public Result<OptionalLong, ErrorDetails> count(final Storage storage, final Location root) {
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        return Malformed.capture(() -> {
            var rows = 0L;
            for (final var add : head(storage, root).snapshot().files()) {
                final var records = Files.recorded(add);
                if (records == null || records < 0) {
                    return OptionalLong.empty();
                }
                final var deleted = add.vector() == null ? 0 : add.vector().cardinality();
                if (deleted < 0 || deleted > records) {
                    return OptionalLong.empty();
                }
                rows += records - deleted;
            }
            return OptionalLong.of(rows);
        });
    }

    /**
     * The whole table, or its projected columns, in table order. Each data file is read under the caps of
     * {@code scan}, and the total is checked against them after each file ("Delta result"); with
     * {@link DeltaOptions#concurrency} above 1 that many files are read at once, the rows still in file order. A
     * table with no live files is an empty table of its schema. A filter skips files and prunes row groups as
     * {@link #batches} does; it is a pruning hint.
     *
     * @param storage where the table is
     * @param root    the table's root
     * @param scan    the projection, filter and caps
     * @return the table, named {@code delta}, or the failure
     */
    public Result<Table, ErrorDetails> read(final Storage storage, final Location root, final ScanOptions scan) {
        Objects.requireNonNull(scan, "scan");
        if (scan.limit() != null) {
            return DeltaScan.builder(storage, root).options(options).build().read(scan);
        }
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        return Malformed.capture(() -> table(storage, root, scan));
    }

    private Table table(final Storage storage, final Location root, final ScanOptions scan) {
        final var table = head(storage, root);
        final var filter = table.filter(scan.filter(), root);
        final var head = table.shape(scan.projection(), root);
        final var schema = head.schema();
        final var files = head.snapshot().files();
        if (files.isEmpty()) {
            return Table.empty(NAME, Times.logical(schema));
        }
        final var caps = new Caps(scan);
        final List<Table> tables;
        if (options.concurrency() > 1) {
            tables = Malformed.unwrap(Parallel.map(files,
                    add -> Malformed.capture(() -> file(storage, root, add, table, head, filter, scan)),
                    options.concurrency(), caps::charge));
        } else {
            tables = new ArrayList<>();
            for (final var add : files) {
                final var read = file(storage, root, add, table, head, filter, scan);
                Malformed.unwrap(caps.charge(read));
                tables.add(read);
            }
        }
        return Times.decode(Files.unify(NAME, tables, schema), schema);
    }

    /**
     * One data file's live rows, with its partition columns; no rows when the filter
     * proves the file holds no match.
     */
    private Table file(final Storage storage, final Location root, final Add add, final Head table, final Head head,
            final RowFilter filter, final ScanOptions scan) {
        final var plan = plan(storage, root, add, table, head, filter, scan.projection());
        if (plan == null) {
            return Table.empty(NAME, head.schema());
        }
        final var spans = Malformed.unwrap(Reader.spans(plan.input(), plan.footer(), options.parquet(),
                new ScanOptions(scan.maxRows(), scan.maxBytes(), plan.names(), plan.filter(), null), null));
        // Each kept row group's rows at their places in the file, so the filter may prune groups.
        final var tables = new ArrayList<Table>(spans.size());
        for (final var span : spans) {
            tables.add(Live.of(span.rows(), plan.deleted(), span.first()).rows());
        }
        final var live = head.logical(Malformed.unwrap(Reader.join(tables)));
        return Files.withPartitions(live, head.partitions(add), head.schema(), head.ntz());
    }

    /**
     * The table as a stream of tables of at most {@code size} rows, one data file at a time, each conformed to the
     * table schema (or the projection), so peak memory is about one batch and the file's deletion vector: the
     * bounded-memory alternative to {@link #read}. A file's deletion vector is loaded
     * before its rows and applied at each batch's first row's place in the file; the projection is pushed into the
     * Parquet read as the projected columns the file has (a partition column comes from the partition values). A
     * filter skips each file whose partition values or {@code add.stats} prove it holds no match, and prunes row
     * groups within a file, with a deletion vector or not; it is a pruning hint, and a kept batch may
     * hold rows that do not match. The caps of {@code scan} are not applied. Close the stream, as {@code Files.lines}
     * is closed, when it is not read to its end.
     *
     * @param storage where the table is
     * @param root    the table's root
     * @param size    the most rows in a batch
     * @param scan    the projection and filter
     * @return the batches; a failure ends the stream with an Err, and a size below 1 (INVALID) or a failure before
     * the first file is read is its only element
     */
    public Stream<Result<Table, ErrorDetails>> batches(final Storage storage, final Location root, final int size,
            final ScanOptions scan) {
        Objects.requireNonNull(scan, "scan");
        final var checked = options.check();
        if (!checked.ok()) {
            return Stream.of(checked.cast());
        }
        final var sized = Limits.batch(size);
        if (!sized.ok()) {
            return Stream.of(sized.cast());
        }
        final var opened = Malformed.capture(() -> {
            final var table = head(storage, root);
            return new Batches(storage, root, size, scan, table, table.filter(scan.filter(), root),
                    table.shape(scan.projection(), root));
        });
        if (!(opened instanceof Ok<Batches, ErrorDetails>(var batches))) {
            return Stream.of(opened.cast());
        }
        return StreamSupport.stream(Spliterators.spliteratorUnknownSize(batches, Spliterator.ORDERED), false)
                .onClose(batches::close);
    }

    /**
     * How {@code add} is read, or null when {@code filter} proves it holds no match: by its partition values and stats,
     * and with each filtered column its footer lacks taken as all NULL. Row groups are pruned in a file with a deletion
     * vector too, each batch read with its first row's place in the file, and only when the file has every filtered
     * column (a partition column is in no file): Parquet refuses a filter on a column a file lacks, so a file read for
     * a filter it cannot take is read whole, and the caller filters exactly.
     */
    private Plan plan(final Storage storage, final Location root, final Add add, final Head table, final Head head,
            final RowFilter filter, final List<String> projection) {
        if (filter != null && !Files.mayMatch(add, filter, table.schema(), table.physical(), Map.of())) {
            return null;
        }
        // The deletion vector is loaded first.
        final var deleted = add.vector() == null ? new Roaring()
                : Vectors.load(storage, root, add.vector(), options.external(), Files.records(storage, root, add,
                        options.external()));
        final var location = Files.resolve(storage, root, add.path(), options.external());
        return Malformed.unwrap(Reader.opened(storage, location, (input, footer) -> plan(storage, location, input,
                footer, add, table, head, filter, projection, deleted)));
    }

    /**
     * How {@code add}, open as {@code input} with its {@code footer}, is read, as {@link #plan} describes; null when
     * it holds no match.
     */
    private Plan plan(final Storage storage, final Location location, final Input input, final Reader.Parsed footer,
            final Add add, final Head table, final Head head, final RowFilter filter, final List<String> projection,
            final Roaring deleted) {
        if (projection == null && filter == null) {
            return new Plan(input, footer, deleted, null, null);
        }
        final var fields = Malformed.unwrap(Reader.schema(storage, location, footer, options.parquet(), WHOLE))
                .fields();
        final var present = fields.stream().map(Field::name).collect(Collectors.toSet());
        RowFilter pushed = null;
        if (filter != null) {
            // A filtered column the file lacks is NULL in every row of it.
            final var absent = new HashMap<String, ColumnBounds>();
            final var names = new HashMap<String, String>();
            for (final var name : filter.columns()) {
                final var index = table.schema().names().indexOf(name);
                final var physical = table.physical().get(index).name();
                names.put(name, physical);
                if (!present.contains(physical) && !add.partitions().containsKey(physical)) {
                    absent.put(name, ColumnBounds.exact(null, footer.footer().rows()));
                }
            }
            if (!absent.isEmpty() && !Files.mayMatch(add, filter, table.schema(), table.physical(), absent)) {
                return null;
            }
            if (absent.isEmpty() && present.containsAll(names.values())) {
                pushed = Files.rename(filter, names);
            }
        }
        if (projection == null) {
            return new Plan(input, footer, deleted, null, pushed);
        }
        // The projected top-level fields the file has (Parquet reads only the leaves under them), or its first when it
        // has none of them, since the rows must still be counted.
        final var chosen = fields.stream().map(Field::name).filter(name -> head.physical().field(name).isPresent())
                .toList();
        return new Plan(input, footer, deleted, chosen.isEmpty() && !fields.isEmpty()
                ? List.of(fields.getFirst().name()) : chosen, pushed);
    }

    /**
     * The snapshot the options select, its protocol checked: UNSUPPORTED "Cannot read Delta table &lt;root&gt;:
     * &lt;reason&gt;" for one this library cannot read, before any data file is. A {@code timestamp_ntz} column needs
     * the {@code timestampNtz} reader feature.
     */
    private Head head(final Storage storage, final Location root) {
        // A transaction's staged statement reads the table as the transaction has it.
        final var log = options.coordinator() instanceof Stager stager
                ? Logs.pinned(storage, root, stager.pin()::snapshot) : new DeltaLog(storage, root);
        final var snapshot = Malformed.unwrap(log.snapshot(options.version(), options.asOf()));
        final var configuration = snapshot.metadata().configuration();
        // A log with no protocol is the pre-table-features baseline.
        final var protocol = snapshot.protocol().orElse(new DeltaLog.Protocol(1, 2, null, null));
        Features.reader(protocol, configuration).ifPresent(reason -> {
            throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "Cannot read Delta table " + root + ": "
                    + reason));
        });
        final var text = snapshot.metadata().schema();
        final var ntz = Schemas.ntz(text);
        final var features = protocol.readerFeatures() == null ? List.<String>of() : protocol.readerFeatures();
        if (!ntz.isEmpty() && !features.contains("timestampNtz")) {
            throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "Cannot read Delta table " + root + ": column \""
                    + ntz.iterator().next() + "\" is timestamp_ntz, which needs the timestampNtz reader feature"));
        }
        final var schema = Schemas.fromJSON(text);
        final var mapped = "name".equals(configuration.get(Schemas.MODE));
        return new Head(snapshot, schema, mapped ? Schemas.physical(schema) : schema, mapped, ntz);
    }

    /**
     * The running totals of an eager read, checked against the caps as each file arrives.
     */
    private static final class Caps {

        private final ScanOptions scan;
        private long rows;
        private long bytes;

        Caps(final ScanOptions scan) {
            this.scan = scan;
        }

        Result<Void, ErrorDetails> charge(final Table table) {
            rows += table.size();
            bytes += table.memory();
            return Limits.enforce(rows, bytes, scan.maxRows(), scan.maxBytes(), LABEL);
        }
    }

    /**
     * How one data file is read: the file, open, which the read of it closes, its footer, deletion vector, the columns
     * to read and the filter handed to the Parquet reader. The file is opened once, its footer parsed from it and its
     * read made through it.
     */
    private record Plan(Input input, Reader.Parsed footer, Roaring deleted, List<String> names, RowFilter filter) {
    }

    /**
     * A snapshot and its schema: as the log names its columns ({@code schema}) and as the data files do
     * ({@code physical}, the same unless the table maps its columns by name).
     */
    private record Head(Snapshot snapshot, Schema schema, Schema physical, boolean mapped, Set<String> ntz) {

        /**
         * This head limited to {@code projection}, in table order: INVALID "Unknown column(s) &lt;names&gt; in
         * &lt;root&gt;" for a name the table lacks.
         */
        Head shape(final List<String> projection, final Location root) {
            if (projection == null) {
                return this;
            }
            final var unknown = projection.stream().filter(name -> schema.field(name).isEmpty()).toList();
            if (!unknown.isEmpty()) {
                throw new Malformed(new ErrorDetails(Kind.INVALID, "Unknown column(s) " + String.join(", ", unknown)
                        + " in " + root));
            }
            final var fields = new ArrayList<Field>();
            final var names = new ArrayList<Field>();
            for (var i = 0; i < schema.size(); i++) {
                if (projection.contains(schema.get(i).name())) {
                    fields.add(schema.get(i));
                    names.add(physical.get(i));
                }
            }
            return new Head(snapshot, new Schema(fields, schema.metadata()), new Schema(names, physical.metadata()),
                    mapped, ntz);
        }

        /**
         * {@code filter} as this table prunes by it: INVALID "Unknown filter column(s) &lt;names&gt; in
         * &lt;root&gt;" for a column the table lacks, as the Parquet reader refuses it, and
         * null when it names a stored {@code TIME} column ({@link Files#prunable}).
         */
        RowFilter filter(final RowFilter filter, final Location root) {
            if (filter == null) {
                return null;
            }
            final var unknown = filter.columns().stream().filter(name -> schema.field(name).isEmpty()).sorted()
                    .toList();
            if (!unknown.isEmpty()) {
                throw new Malformed(new ErrorDetails(Kind.INVALID, "Unknown filter column(s) "
                        + String.join(", ", unknown) + " in " + root));
            }
            return Files.prunable(filter, schema);
        }

        /**
         * {@code table}, read from a data file, with its columns named as the log names them.
         */
        Table logical(final Table table) {
            return mapped ? Files.logical(table, schema, physical) : table;
        }

        /**
         * {@code add}'s partition values keyed by the columns' logical names.
         */
        Map<String, String> partitions(final Add add) {
            return Files.partitions(add.partitions(), schema, mapped ? physical : null);
        }
    }

    /**
     * The batches of {@link #batches}: one data file's Parquet batches at a time.
     */
    private final class Batches implements Iterator<Result<Table, ErrorDetails>> {

        private final Storage storage;
        private final Location root;
        private final int size;
        private final ScanOptions scan;
        private final Head table;
        private final RowFilter filter;
        private final Head head;
        private final Iterator<Add> files;

        private Add add;
        private Roaring deleted;
        private Stream<Result<Reader.Span, ErrorDetails>> stream;
        private Iterator<Result<Reader.Span, ErrorDetails>> current;
        private Result<Table, ErrorDetails> next;
        private boolean done;

        Batches(final Storage storage, final Location root, final int size, final ScanOptions scan, final Head table,
                final RowFilter filter, final Head head) {
            this.storage = storage;
            this.root = root;
            this.size = size;
            this.scan = scan;
            this.table = table;
            this.filter = filter;
            this.head = head;
            this.files = head.snapshot().files().iterator();
        }

        @Override
        public boolean hasNext() {
            while (next == null && !done) {
                final var step = Malformed.capture(this::step);
                if (!step.ok()) {
                    next = step.cast();
                    close();
                } else if (step.value() != null) {
                    next = Result.ok(step.value());
                }
            }
            return next != null;
        }

        @Override
        public Result<Table, ErrorDetails> next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            final var result = next;
            next = null;
            return result;
        }

        /**
         * The next batch, or null when this step only moved to another file or found only deleted rows.
         */
        private Table step() {
            if (current == null || !current.hasNext()) {
                release();
                if (!files.hasNext()) {
                    done = true;
                    return null;
                }
                open(files.next());
                return null;
            }
            final var span = Malformed.unwrap(current.next());
            final var live = Live.of(head.logical(span.rows()), deleted, span.first()).rows();
            if (live.size() == 0) {
                return null;
            }
            final var shaped = Files.withPartitions(live, head.partitions(add), head.schema(), head.ntz());
            return Times.decode(Files.unify(NAME, List.of(shaped), head.schema()), head.schema());
        }

        /**
         * Starts the batches of {@code file}, unless the filter proves it holds no match.
         */
        private void open(final Add file) {
            final var plan = plan(storage, root, file, table, head, filter, scan.projection());
            if (plan == null) {
                return;
            }
            add = file;
            deleted = plan.deleted();
            stream = Reader.spans(plan.input(), plan.footer(), options.parquet(), size,
                    new ScanOptions(null, null, plan.names(), plan.filter(), null), null);
            current = stream.iterator();
        }

        private void release() {
            if (stream != null) {
                stream.close();
            }
            stream = null;
            current = null;
        }

        void close() {
            release();
            done = true;
        }
    }
}

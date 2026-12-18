package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.iceberg.internal.Backends;
import com.libdbm.bigdata.format.iceberg.internal.Cache;
import com.libdbm.bigdata.format.iceberg.internal.Deletes;
import com.libdbm.bigdata.format.iceberg.internal.Files;
import com.libdbm.bigdata.format.iceberg.internal.Metadata;
import com.libdbm.bigdata.format.iceberg.internal.Planner;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * Reads an Apache Iceberg table: resolves the current (or requested) snapshot
 * from the current metadata, walks the manifest list and its manifests to the live data files, reads each through
 * the Parquet reader, its columns matched to the table schema by field id, and unifies them to the table schema.
 * Time travel is by snapshot id or by time ({@link IcebergOptions#snapshot}, {@link IcebergOptions#asOf}).
 *
 * <p>A failure is an Err, never thrown: INVALID for options that fail {@link IcebergOptions#check}, before storage
 * is touched; MISSING for a location with no Iceberg metadata ("Not an Iceberg table (no current metadata):
 * &lt;root&gt;"), an unknown or expired snapshot, or an absent file; CORRUPT for metadata, manifests or data files
 * that do not decode, or metadata naming a schema or snapshot it lacks; UNSUPPORTED for a format version or file
 * format this library does not read; DENIED for a path outside the table without {@link IcebergOptions#external};
 * LIMIT past a cap.
 */
public final class IcebergReader {

    /**
     * The label of the caps.
     */
    private static final String LABEL = "Iceberg result";

    private final IcebergOptions options;
    private final IcebergCatalog catalog;
    private final Cache cache;

    /**
     * A reader with {@code options}: the snapshot read, the plan cap, whether paths may leave the root, and how the
     * manifests and data files are read.
     *
     * @param options the options, which each entry point checks with {@link IcebergOptions#check}
     */
    public IcebergReader(final IcebergOptions options) {
        this(options, null);
    }

    /**
     * A reader with {@code options} whose current metadata comes from {@code catalog}:
     * an {@link IcebergScan}'s pinned metadata or the {@code Context}'s catalog.
     *
     * @param options the options
     * @param catalog the catalog, or null for the options' backend
     */
    IcebergReader(final IcebergOptions options, final IcebergCatalog catalog) {
        this(options, catalog, null);
    }

    /**
     * A reader as {@link #IcebergReader(IcebergOptions, IcebergCatalog)} makes, reading the metadata and manifests
     * from an engine's {@code cache} when it holds them, when the current metadata is found
     * by listing: with no {@code catalog}, the options' backend listing ({@link Backends#lists}), and not
     * {@link IcebergOptions#oversized}.
     *
     * @param options the options
     * @param catalog the catalog, or null for the options' backend
     * @param cache   the engine's cache, or null for none
     */
    IcebergReader(final IcebergOptions options, final IcebergCatalog catalog, final Cache cache) {
        this.options = Objects.requireNonNull(options, "options");
        this.catalog = catalog;
        this.cache = catalog == null && Backends.lists(options) && !options.oversized() ? cache : null;
    }

    /**
     * The schema of the table, or of the snapshot the options select, from its metadata alone (no manifest or data
     * file is read), each field carrying its field id.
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
        return Malformed.capture(() -> bind(root, head(storage, root)).schema());
    }

    /**
     * The current metadata, its format version checked and the snapshot the options select resolved against it.
     * A lazy reader reads that metadata at every terminal.
     *
     * @param storage where the table is
     * @param root    the table's root
     * @return the metadata, or the failure, as {@link #read} reports it
     */
    public Result<IcebergMetadata, ErrorDetails> metadata(final Storage storage, final Location root) {
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        return Malformed.capture(() -> {
            final var metadata = head(storage, root);
            bind(root, metadata);
            return metadata;
        });
    }

    /**
     * The live rows of the snapshot the options select (the current one by default), from its manifests alone (no
     * data file is read): the data files' {@code record_count}.
     *
     * @param storage where the table is
     * @param root    the table's root
     * @return the count, empty when a position or equality delete file applies or a count is negative, so the files
     * are read; or the failure, as {@link #read} reports it
     */
    public Result<OptionalLong, ErrorDetails> count(final Storage storage, final Location root) {
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        return Malformed.capture(() -> {
            final var plan = Planner.plan(storage, root, head(storage, root), options, null, cache);
            if (!plan.positions().isEmpty() || !plan.equalities().isEmpty()) {
                return OptionalLong.empty();
            }
            var rows = 0L;
            for (final var file : plan.data()) {
                final var records = file.entry().file().records();
                if (records < 0) {
                    return OptionalLong.empty();
                }
                rows += records;
            }
            return OptionalLong.of(rows);
        });
    }

    /**
     * The whole table at the snapshot the options select, or its projected columns in table order, read a row group
     * at a time, the total checked against the caps of {@code scan} after each ("Iceberg result"). A filter skips
     * manifests and files, and prunes row groups, as {@link #batches} does; it is a pruning hint. A table with no
     * snapshot, or no live rows, is an empty table of its schema.
     *
     * @param storage where the table is
     * @param root    the table's root
     * @param scan    the projection, filter and caps
     * @return the table, named {@code iceberg}, or the failure: INVALID also for an unknown projected column or a
     * filter on a column the table lacks
     */
    public Result<Table, ErrorDetails> read(final Storage storage, final Location root, final ScanOptions scan) {
        Objects.requireNonNull(scan, "scan");
        if (scan.limit() != null) {
            return IcebergScan.builder(storage, root).options(options).catalog(catalog).cache(cache).build().read(scan);
        }
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        return Malformed.capture(() -> table(storage, root, scan));
    }

    private Table table(final Storage storage, final Location root, final ScanOptions scan) {
        final var opened = open(storage, root, scan);
        final var tables = new ArrayList<Table>();
        var rows = 0L;
        var bytes = 0L;
        final var deletes = deletes(storage, opened.plan());
        for (final var file : opened.plan().data()) {
            // A whole row group per batch.
            try (var live = Files.live(storage, opened.plan(), deletes, file, scan.projection(), opened.filter(),
                    options.parquet(), Integer.MAX_VALUE)) {
                for (final var iterator = live.iterator(); iterator.hasNext();) {
                    final var batch = iterator.next().rows();
                    rows += batch.size();
                    // Sizing a nested batch walks every value, so it is skipped with no cap.
                    if (scan.maxBytes() != null) {
                        bytes += batch.memory();
                    }
                    Malformed.unwrap(Limits.enforce(rows, bytes, scan.maxRows(), scan.maxBytes(), LABEL));
                    tables.add(batch);
                }
            }
        }
        if (tables.isEmpty()) {
            return Table.empty(Files.NAME, opened.schema());
        }
        return Malformed.unwrap(Columns.unify(Files.NAME, tables, opened.schema()));
    }

    /**
     * The table as a stream of tables of at most {@code size} rows, each data file read a row group at a time and
     * sliced, each batch in the table schema (or the projection), so peak memory is about one batch: the
     * bounded-memory alternative to {@link #read}. The projection reads from each
     * file only the projected columns, matched by field id. A filter skips each data manifest whose partition
     * summaries, and each data file whose partition values or bounds, prove it holds no match; a
     * filtered column a file lacks is NULL in every row of it, and row groups are pruned only in a file holding every
     * filtered column with no delete applying. It is a pruning hint: a kept batch may hold rows that do not match,
     * and the caller filters exactly. The caps of {@code scan} are not applied. Close the stream, as
     * {@code Files.lines} is closed, when it is not read to its end.
     *
     * @param storage where the table is
     * @param root    the table's root
     * @param size    the most rows in a batch
     * @param scan    the projection and filter
     * @return the batches; a failure ends the stream with an Err, and a size below 1 (INVALID), options out of range,
     * an unknown projected column or filter column (INVALID), or a failure of the plan is its only element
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
        final var opened = Malformed.capture(() -> open(storage, root, scan));
        if (!(opened instanceof Ok<Opened, ErrorDetails>(var found))) {
            return Stream.of(opened.cast());
        }
        final var batches = new Batches(storage, size, scan.projection(), found);
        return StreamSupport.stream(Spliterators.spliteratorUnknownSize(batches, Spliterator.ORDERED), false)
                .onClose(batches::close);
    }

    /**
     * The scan of {@code scan}'s filter, its projection and filter checked against the bound schema: INVALID
     * "Unknown column(s) &lt;names&gt; in &lt;root&gt;" for a projected column the table lacks, and
     * "Unknown filter column(s) &lt;names&gt; in &lt;root&gt;" for a filter on one, as Delta's.
     */
    private Opened open(final Storage storage, final Location root, final ScanOptions scan) {
        final var filter = scan.filter();
        final var plan = Planner.plan(storage, root, head(storage, root), options, filter, cache);
        final var schema = plan.schema();
        final var projection = scan.projection();
        if (projection != null) {
            final var unknown = projection.stream().filter(name -> schema.field(name).isEmpty()).toList();
            if (!unknown.isEmpty()) {
                throw new Malformed(new ErrorDetails(Kind.INVALID, "Unknown column(s) " + String.join(", ", unknown)
                        + " in " + root));
            }
        }
        if (filter != null) {
            final var unknown = filter.columns().stream().filter(name -> schema.field(name).isEmpty()).sorted()
                    .toList();
            if (!unknown.isEmpty()) {
                throw new Malformed(new ErrorDetails(Kind.INVALID, "Unknown filter column(s) "
                        + String.join(", ", unknown) + " in " + root));
            }
        }
        return new Opened(plan, filter, projection == null ? schema : new Schema(schema.fields().stream()
                .filter(field -> projection.contains(field.name())).toList(), schema.metadata()));
    }

    /**
     * The delete indexes of {@code plan}, built once per read; none for a plan with no data file.
     */
    private Deletes deletes(final Storage storage, final Planner.Scan plan) {
        return plan.data().isEmpty() ? Deletes.NONE : Deletes.index(storage, plan, options);
    }

    /**
     * The current metadata, through the engine's cache, the catalog or the backend's, a file read counted
     * ({@link Counters#metadata()}): MISSING for a table with none.
     */
    private IcebergMetadata head(final Storage storage, final Location root) {
        final Optional<IcebergMetadata> found;
        if (cache != null) {
            found = Metadata.current(storage, root, cache);
        } else {
            Counters.metadata();
            final var source = catalog != null ? catalog : Backends.of(options, storage);
            found = Malformed.unwrap(source.current(storage, root, options.oversized()));
        }
        return found.orElseThrow(() -> new Malformed(new ErrorDetails(Kind.MISSING,
                "Not an Iceberg table (no current metadata): " + root)));
    }

    /**
     * The snapshot the options select in {@code metadata}, and the schema it binds, the format version checked.
     */
    private Planner.Selection bind(final Location root, final IcebergMetadata metadata) {
        final var table = root.toString();
        Metadata.format(metadata.json(), table);
        return Planner.bind(metadata.json(), options.snapshot(), options.asOf(), table);
    }

    /**
     * A planned read: the scan, the filter it prunes by, and the schema of its batches.
     */
    private record Opened(Planner.Scan plan, RowFilter filter, Schema schema) {
    }

    /**
     * The batches of {@link #batches}: one data file's live batches at a time.
     */
    private final class Batches implements Iterator<Result<Table, ErrorDetails>> {

        private final Storage storage;
        private final int size;
        private final List<String> projection;
        private final Opened opened;
        private final Iterator<Planner.File> files;

        private Deletes deletes;
        private Stream<Files.Live> stream;
        private Iterator<Files.Live> current;
        private Result<Table, ErrorDetails> next;
        private boolean done;

        Batches(final Storage storage, final int size, final List<String> projection, final Opened opened) {
            this.storage = storage;
            this.size = size;
            this.projection = projection;
            this.opened = opened;
            this.files = opened.plan().data().iterator();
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
         * The next batch, or null when this step only moved to another file.
         */
        private Table step() {
            if (current != null && current.hasNext()) {
                return current.next().rows();
            }
            release();
            if (!files.hasNext()) {
                done = true;
                return null;
            }
            if (deletes == null) {
                deletes = deletes(storage, opened.plan());
            }
            stream = Files.live(storage, opened.plan(), deletes, files.next(), projection, opened.filter(),
                    options.parquet(), size);
            current = stream.iterator();
            return null;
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

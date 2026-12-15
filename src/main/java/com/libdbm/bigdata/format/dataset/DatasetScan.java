package com.libdbm.bigdata.format.dataset;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.format.dataset.internal.Hive;
import com.libdbm.bigdata.format.dataset.internal.Listing;
import com.libdbm.bigdata.scan.Scan;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

/**
 * A {@link Scan} of the dataset at one location: files pruned by the scan's
 * filter and by the filter a plan pushes (both must hold), and only the scan's columns read, which a caller's
 * projection replaces. The filter is a pruning hint: a kept file's row group comes back whole, and the plan applies the
 * exact filter. The scan lists the dataset and finds its unified schema on its first call and keeps both for its later
 * calls, as a Delta frame keeps its version: a file added after that call is not seen,
 * and a later call costs the kept files' opens, with no listing and no stat. The scan has no refresh: a scan,
 * or a frame or registered table over one, sees files added, removed or rewritten later only when it is built again,
 * which lists the dataset anew. Its batches and reads are those of {@link DatasetReader}, whose footer cache it keeps
 * with its reader.
 */
public final class DatasetScan implements Scan {

    private final Storage storage;
    private final Location location;
    private final DatasetOptions options;
    private final RowFilter filter;
    private final List<String> columns;
    private final Location root;
    private final List<Location> files;
    private final boolean hive;
    private final String filename;
    private final DatasetReader reader;

    /**
     * The listing and the unified schema the first call found, or null before it.
     */
    private final AtomicReference<Pinned> pinned = new AtomicReference<>();

    private DatasetScan(final Builder builder) {
        this.storage = builder.storage;
        this.location = builder.location;
        this.options = builder.options;
        this.filter = builder.filter;
        this.columns = builder.columns == null ? null : List.copyOf(builder.columns);
        this.root = builder.root;
        this.files = builder.files == null ? null : List.copyOf(builder.files);
        this.hive = builder.hive;
        this.filename = builder.filename;
        this.reader = new DatasetReader(builder.options);
    }

    /**
     * A builder of a scan of the dataset at {@code location} in {@code storage}, with the default options and no
     * filter or columns.
     *
     * @param storage  where the dataset is
     * @param location a file, a directory or prefix, or a glob
     * @return the builder
     */
    public static Builder builder(final Storage storage, final Location location) {
        return new Builder(Objects.requireNonNull(storage, "storage"), Objects.requireNonNull(location, "location"));
    }

    @Override
    public String label() {
        return "dataset " + location;
    }

    /**
     * The unified schema of the scan's columns (every column, when it has none) from the files' metadata, reading no
     * batch: the pinned schema of the options, or the schema pass over every listed file, each opened once, whatever
     * the scan's filter keeps, so a column only a pruned file holds reads as NULLs.
     *
     * @return the schema, empty when there is no file or the files have no columns, or an Err: INVALID for options
     * that fail {@link DatasetOptions#check} or ({@code Unknown column(s) in projection: ...}) for a column no
     * file has, and the failures of {@link DatasetReader#read(Storage, Location, ScanOptions)} otherwise
     */
    @Override
    public Result<Optional<Schema>, ErrorDetails> schema() {
        final var found = pin();
        if (!(found instanceof Ok<Pinned, ErrorDetails>(var value))) {
            return found.cast();
        }
        final var schema = value.schema();
        if (schema.fields().isEmpty()) {
            return Result.ok(Optional.empty());
        }
        if (columns == null) {
            return Result.ok(Optional.of(schema));
        }
        return DatasetReader.known(columns, schema).then(ignored -> schema.select(columns)).map(Optional::of);
    }

    /**
     * The rows of the files the scan's filter keeps, from their metadata ({@link Scan#count}, a Parquet footer),
     * reading no column data: when the scan has no filter or one on partition columns alone, which a file holds one
     * value of each.
     *
     * @return the count, empty when the filter names another column or a file's metadata cannot say, or the failure
     * to list the dataset, open a file or read its metadata
     */
    @Override
    public Result<OptionalLong, ErrorDetails> count() {
        return pin().then(value -> reader.count(storage, value.listing(), value.hive(), filter));
    }

    /**
     * The dataset in batches, as {@link DatasetReader#batches(Storage, Location, int, ScanOptions)} reads it, from
     * the listing this scan keeps and conformed to its schema, so no schema pass runs again. The stream holds open the
     * files it is reading until it ends, fails or is closed: close it, as {@code Files.lines} is closed (an
     * unreachable stream's are closed once the collector finds it).
     *
     * @param size       the most rows in a batch
     * @param projection the columns to read; null for the scan's
     * @param filter     files and row groups to skip, best-effort; null for none
     * @return the batches; a failure ends the stream with an Err, and INVALID for options that fail
     * {@link DatasetOptions#check} or a size below 1 is its only element
     */
    @Override
    public Stream<Result<Table, ErrorDetails>> batches(final int size, final List<String> projection,
            final RowFilter filter) {
        final var found = Limits.batch(size).then(ignored -> pin());
        if (!(found instanceof Ok<Pinned, ErrorDetails>(var value))) {
            return Stream.of(found.cast());
        }
        return reader.batches(storage, value.listing(), value.hive(), value.schema(), size, new ScanOptions(null, null,
                projection != null ? projection : columns, both(filter), null));
    }

    /**
     * The dataset in one table, as {@link DatasetReader#read(Storage, Location, ScanOptions)} reads it, from the
     * listing this scan keeps.
     *
     * @param options the caps, projection, filter and limit
     * @return the table, or an Err as {@link DatasetReader#read(Storage, Location, ScanOptions)} gives
     */
    @Override
    public Result<Table, ErrorDetails> read(final ScanOptions options) {
        // The schema the scan keeps: the pinned one when given, as batches read to it, else the files' unified one.
        return pin().then(value -> reader.read(storage, value.listing(), value.hive(), value.schema(),
                new ScanOptions(options.maxRows(),
                        options.maxBytes(), options.projection() != null ? options.projection() : columns,
                        both(options.filter()), options.limit())));
    }

    /**
     * The scan's filter and {@code pushed}, both of which must hold.
     */
    private RowFilter both(final RowFilter pushed) {
        if (filter == null) {
            return pushed;
        }
        return pushed == null ? filter : RowFilter.and(List.of(filter, pushed));
    }

    /**
     * The listing and schema this scan keeps, found now on the first call; concurrent first calls wait for one
     * another, so the dataset is listed and its schema pass run once.
     */
    private synchronized Result<Pinned, ErrorDetails> pin() {
        final var kept = pinned.get();
        if (kept != null) {
            return Result.ok(kept);
        }
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        final var listed = files == null ? Listing.of(storage, location, options.formats(), root)
                .map(listing -> new Listed(listing, Collections.nCopies(listing.files().size(), listing.root())))
                : listed();
        if (!(listed instanceof Ok<Listed, ErrorDetails>(var both))) {
            return listed.cast();
        }
        final var listing = both.listing();
        final var partitions = this.hive ? Hive.of(both.roots(), listing.files()) : Hive.none(listing.files().size());
        final var named = filename == null ? Result.<Hive, ErrorDetails>ok(partitions)
                : partitions.named(filename, listing.files().stream().map(this::path).toList());
        if (!(named instanceof Ok<Hive, ErrorDetails>(var hive))) {
            return named.cast();
        }
        final var schema = options.schema() != null ? Result.<Schema, ErrorDetails>ok(options.schema())
                : reader.schema(storage, listing, hive);
        if (!(schema instanceof Ok<Schema, ErrorDetails>(var found))) {
            return schema.cast();
        }
        final var value = new Pinned(listing, hive, found);
        pinned.set(value);
        return Result.ok(value);
    }

    /**
     * The listing of {@link #files}: each location's files in order, the root each file's partitions are read below
     * beside it.
     */
    private Result<Listed, ErrorDetails> listed() {
        final var found = new ArrayList<Location>();
        final var lengths = new ArrayList<Long>();
        final var roots = new ArrayList<Location>();
        for (final var file : files) {
            final var listed = Listing.of(storage, file, options.formats(), root);
            if (!(listed instanceof Ok<Listing, ErrorDetails>(var listing))) {
                return listed.cast();
            }
            if (listing.table()) {
                return Result.fail(Kind.UNSUPPORTED, "Dataset " + file + " is the table " + file
                        + "; read the table directly or list it as its own source");
            }
            found.addAll(listing.files());
            lengths.addAll(listing.lengths());
            // Partitions are read below the root, so a file named on its own keeps the keys of its directories.
            final var base = root != null && root.within(listing.root()).isPresent() ? root : listing.root();
            roots.addAll(Collections.nCopies(listing.files().size(), base));
        }
        return Result.ok(new Listed(new Listing(location, found, lengths, false), roots));
    }

    /**
     * {@code file}'s path for the {@link Builder#filename} column: below the root, relative to it, else whole.
     */
    private String path(final Location file) {
        return root == null ? file.toString() : root.within(file).filter(path -> !path.isEmpty())
                .orElse(file.toString());
    }

    /**
     * A listing and the root each of its files' partitions are read below.
     */
    private record Listed(Listing listing, List<Location> roots) {
    }

    /**
     * The listing of the dataset, its partitions (built once) and its unified schema, as the first call found
     * them.
     */
    private record Pinned(Listing listing, Hive hive, Schema schema) {
    }

    /**
     * Builds a {@link DatasetScan}.
     */
    public static final class Builder {

        private final Storage storage;
        private final Location location;
        private DatasetOptions options = DatasetOptions.defaults();
        private RowFilter filter;
        private List<String> columns;
        private Location root;
        private List<Location> files;
        private boolean hive = true;
        private String filename;

        private Builder(final Storage storage, final Location location) {
            this.storage = storage;
            this.location = location;
        }

        /**
         * Sets how the dataset is read: the concurrency of the schema pass and the read-ahead, and a pinned schema.
         * Each call of a scan whose options fail {@link DatasetOptions#check} returns that Err before storage is
         * touched.
         *
         * @param value the options
         * @return this builder
         */
        public Builder options(final DatasetOptions value) {
            options = Objects.requireNonNull(value, "options");
            return this;
        }

        /**
         * Sets the filter by which files and row groups are pruned.
         *
         * @param value the filter; null for none
         * @return this builder
         */
        public Builder filter(final RowFilter value) {
            filter = value;
            return this;
        }

        /**
         * Sets the columns to read.
         *
         * @param value the columns; null for all
         * @return this builder
         */
        public Builder columns(final List<String> value) {
            columns = value;
            return this;
        }

        /**
         * Sets the location above which no table is looked for. A dataset whose glob root or directory is a Delta or
         * Iceberg table, or lies inside one, is refused, since it would read the table's data files directly; each
         * ancestor up to this location (itself included) is asked whether it is a table. SQL sets it to the mount
         * root, so a query learns nothing of a table outside its mount.
         *
         * @param value the location; null to look up to the top of the storage
         * @return this builder
         */
        public Builder root(final Location value) {
            root = value;
            return this;
        }

        /**
         * Sets the locations read in place of the builder's: each a file, a directory or prefix, or a glob, listed as
         * the builder's location is and read in this order. Each file's partitions are read below the {@link #root}
         * location when its listing lies within it, else below its listing's directory. A location that is a table
         * is UNSUPPORTED.
         *
         * @param value the locations; null for the builder's location alone
         * @return this builder
         */
        public Builder files(final List<Location> value) {
            files = value;
            return this;
        }

        /**
         * Sets whether the {@code key=value} directories below the dataset's directory are columns. They are by
         * default.
         *
         * @param value whether partitions are read
         * @return this builder
         */
        public Builder hive(final boolean value) {
            hive = value;
            return this;
        }

        /**
         * Sets the name of a STRING column holding each row's file, before the partition keys: the file's path below
         * the {@link #root} location, or its whole location outside it or with no root. A file holding a column of
         * that name, or a partition key of it, is INVALID.
         *
         * @param value the column's name; null for none
         * @return this builder
         */
        public Builder filename(final String value) {
            filename = value;
            return this;
        }

        /**
         * The scan.
         *
         * @return the scan
         */
        public DatasetScan build() {
            return new DatasetScan(this);
        }
    }
}

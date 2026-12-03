package com.libdbm.bigdata.format.dataset;

import com.libdbm.bigdata.core.ErrorDetails;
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
        final var listed = Listing.of(storage, location, options.formats());
        if (!(listed instanceof Ok<Listing, ErrorDetails>(var listing))) {
            return listed.cast();
        }
        final var hive = Hive.of(listing.root(), listing.files());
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
         * The scan.
         *
         * @return the scan
         */
        public DatasetScan build() {
            return new DatasetScan(this);
        }
    }
}

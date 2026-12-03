package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.iceberg.internal.Backends;
import com.libdbm.bigdata.format.iceberg.internal.Cache;
import com.libdbm.bigdata.scan.Scan;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.stream.Stream;

/**
 * A {@link Scan} of the Iceberg table at one root: the snapshot or time its options name,
 * or the current snapshot, resolved when each scan starts, unless the scan was built from pinned metadata
 * ({@link Builder#metadata}), which every scan then reads. Its batches are
 * {@link IcebergReader#batches}, so a filter skips manifests by their partition summaries and files by their partition
 * values and bounds, and a filter on a column older files lack is judged per file; a filter on a column
 * the table lacks is INVALID. Its {@code read} is the default drain of {@link Scan}, labelled "Iceberg table
 * &lt;root&gt;".
 */
public final class IcebergScan implements Scan {

    private final Storage storage;
    private final Location root;
    private final IcebergOptions options;
    private final IcebergCatalog catalog;
    private final Cache cache;
    private final RowFilter filter;
    private final List<String> columns;

    private IcebergScan(final Builder builder) {
        this.storage = builder.storage;
        this.root = builder.root;
        this.options = builder.options;
        this.catalog = builder.catalog;
        this.cache = builder.cache;
        this.filter = builder.filter;
        this.columns = builder.columns == null ? null : List.copyOf(builder.columns);
    }

    /**
     * A builder of a scan of the table at {@code root} in {@code storage}, with the default options, the options'
     * backend as its catalog, and no filter or columns.
     *
     * @param storage where the table is
     * @param root    the table's root
     * @return the builder
     */
    public static Builder builder(final Storage storage, final Location root) {
        return new Builder(Objects.requireNonNull(storage, "storage"), Objects.requireNonNull(root, "root"));
    }

    /**
     * The live rows a snapshot summary gives, as {@link #rows} describes them.
     */
    private static OptionalLong live(final Map<?, ?> summary) {
        final var records = total(summary.get("total-records"));
        final var positions = deletes(summary.get("total-position-deletes"));
        final var equalities = deletes(summary.get("total-equality-deletes"));
        if (records.isEmpty() || positions.isEmpty() || equalities.isEmpty() || equalities.getAsLong() > 0) {
            return OptionalLong.empty();
        }
        return OptionalLong.of(Math.max(0, records.getAsLong() - positions.getAsLong()));
    }

    /**
     * A delete count of a summary: 0 when absent, empty when unreadable.
     */
    private static OptionalLong deletes(final Object value) {
        return value == null ? OptionalLong.of(0) : total(value);
    }

    /**
     * A summary count such as {@code total-records}, a string of digits or a number.
     */
    private static OptionalLong total(final Object value) {
        if (value instanceof Long count) {
            return OptionalLong.of(count);
        }
        if (value instanceof String text) {
            try {
                return OptionalLong.of(Long.parseLong(text));
            } catch (final NumberFormatException ignored) {
                return OptionalLong.empty();
            }
        }
        return OptionalLong.empty();
    }

    @Override
    public String label() {
        return "Iceberg table " + root;
    }

    /**
     * The table's schema from its metadata alone, as {@link IcebergReader#schema}: the whole schema, whatever the
     * scan's columns, and the snapshot's own schema for time travel.
     *
     * @return the schema, or the failure, as {@link IcebergReader#schema} gives it
     */
    @Override
    public Result<Optional<Schema>, ErrorDetails> schema() {
        return reader().schema(storage, root).map(Optional::of);
    }

    /**
     * The current snapshot's {@code total-records} less its {@code total-position-deletes}, when no snapshot or time
     * is pinned. Position deletes may name one row twice,
     * so it stays an estimate. A summary without delete counts (this library's appends write none) subtracts none.
     *
     * @return the count, or empty when a snapshot or time is pinned, the table has no current snapshot, its summary
     * no record count or an unreadable delete count, or equality deletes apply ({@code total-equality-deletes}
     * above 0), whose rows only reading tells; or the failure to read the metadata, as
     * {@link IcebergReader#metadata} gives it
     */
    @Override
    public Result<OptionalLong, ErrorDetails> rows() {
        if (options.snapshot() != null || options.asOf() != null) {
            return Result.ok(OptionalLong.empty());
        }
        return reader().metadata(storage, root).map(metadata -> {
            final var current = metadata.json().get("current-snapshot-id");
            if (metadata.json().get("snapshots") instanceof List<?> snapshots) {
                for (final var item : snapshots) {
                    if (item instanceof Map<?, ?> snapshot && Objects.equals(snapshot.get("snapshot-id"), current)) {
                        return snapshot.get("summary") instanceof Map<?, ?> summary ? live(summary)
                                : OptionalLong.empty();
                    }
                }
            }
            return OptionalLong.empty();
        });
    }

    /**
     * The live rows of the snapshot the options select, from its manifests alone, as
     * {@link IcebergReader#count} gives them.
     *
     * @return the count, empty when a delete file applies or the scan has a filter, whose reads skip the files it
     * prunes, or the failure
     */
    @Override
    public Result<OptionalLong, ErrorDetails> count() {
        return filter == null ? reader().count(storage, root)
                : Result.ok(OptionalLong.empty());
    }

    /**
     * The reader of each read: the scan's options, catalog and engine's cache.
     */
    private IcebergReader reader() {
        return new IcebergReader(options, catalog, cache);
    }

    /**
     * The table a row group at a time, as {@link IcebergReader#batches} reads it.
     *
     * @param size       the most rows in a batch
     * @param projection the columns to read, in table order; null for the scan's
     * @param filter     rows to skip by partition summaries, partition values and bounds, best-effort; null for none
     * @return the batches; a failure ends the stream with an Err
     */
    @Override
    public Stream<Result<Table, ErrorDetails>> batches(final int size, final List<String> projection,
            final RowFilter filter) {
        final RowFilter both;
        if (this.filter == null) {
            both = filter;
        } else {
            both = filter == null ? this.filter : RowFilter.and(List.of(this.filter, filter));
        }
        return reader().batches(storage, root, size, new ScanOptions(null, null,
                projection != null ? projection : columns, both, null));
    }

    /**
     * Builds an {@link IcebergScan}.
     */
    public static final class Builder {

        private final Storage storage;
        private final Location root;
        private IcebergOptions options = IcebergOptions.defaults();
        private IcebergCatalog catalog;
        private Cache cache;
        private RowFilter filter;
        private List<String> columns;

        private Builder(final Storage storage, final Location root) {
            this.storage = storage;
            this.root = root;
        }

        /**
         * Sets the options: the snapshot or time read, the plan cap, whether paths may leave the root, and how the
         * manifests and data files are read. Each read of a scan whose options fail {@link IcebergOptions#check}
         * returns that Err before the metadata is read.
         *
         * @param value the options
         * @return this builder
         */
        public Builder options(final IcebergOptions value) {
            options = Objects.requireNonNull(value, "options");
            return this;
        }

        /**
         * Sets the catalog the current metadata is read from when each scan starts, in place of the options'
         * backend.
         *
         * @param value the catalog; null for the options' backend
         * @return this builder
         */
        public Builder catalog(final IcebergCatalog value) {
            catalog = value;
            return this;
        }

        /**
         * Sets the engine's cache the metadata and manifests are read from when it holds them, as
         * {@link IcebergFormat#open} finds it in the {@code Context}.
         *
         * @param value the cache; null for none
         * @return this builder
         */
        Builder cache(final Cache value) {
            cache = value;
            return this;
        }

        /**
         * Pins the scan to {@code value}, metadata read earlier (as {@link IcebergReader#metadata} gives it), so
         * every scan reads its snapshot whatever commits meanwhile. It
         * replaces any {@link #catalog}.
         *
         * @param value the metadata
         * @return this builder
         */
        public Builder metadata(final IcebergMetadata value) {
            catalog = Backends.fixed(Objects.requireNonNull(value, "metadata"));
            return this;
        }

        /**
         * Sets the filter, which skips manifests and files and prunes row groups, and whose columns must be the
         * table's.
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
        public IcebergScan build() {
            return new IcebergScan(this);
        }
    }
}

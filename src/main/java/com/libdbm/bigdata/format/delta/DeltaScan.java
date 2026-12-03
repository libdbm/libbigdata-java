package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.Scan;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.stream.Stream;

/**
 * A {@link Scan} of the Delta table at one root: the version or time its options name, or
 * the latest, resolved when each scan starts. Its batches are {@link DeltaReader#batches}, so a filter skips files by
 * their partition values and stats and prunes row groups, and a filter on a column older files lack is judged per
 * file; a filter on a column the table lacks is INVALID. Its {@code read} is the default drain of
 * {@link Scan}, labelled "Delta table &lt;root&gt;".
 */
public final class DeltaScan implements Scan {

    private final Storage storage;
    private final Location root;
    private final DeltaOptions options;
    private final RowFilter filter;
    private final List<String> columns;

    private DeltaScan(final Builder builder) {
        this.storage = builder.storage;
        this.root = builder.root;
        this.options = builder.options;
        this.filter = builder.filter;
        this.columns = builder.columns == null ? null : List.copyOf(builder.columns);
    }

    /**
     * A builder of a scan of the table at {@code root} in {@code storage}, with the default options, and no filter or
     * columns.
     *
     * @param storage where the table is
     * @param root    the table's root
     * @return the builder
     */
    public static Builder builder(final Storage storage, final Location root) {
        return new Builder(Objects.requireNonNull(storage, "storage"), Objects.requireNonNull(root, "root"));
    }

    @Override
    public String label() {
        return "Delta table " + root;
    }

    /**
     * The table's schema from its log alone: the whole schema, whatever the scan's
     * columns, stored {@code TIME} columns as {@code TIME}.
     *
     * @return the schema, or the failure, as {@link DeltaReader#schema} gives it
     */
    @Override
    public Result<Optional<Schema>, ErrorDetails> schema() {
        return new DeltaReader(options).schema(storage, root).map(Optional::of);
    }

    /**
     * The table's live rows at the scan's version or time, from its log's statistics, as an estimate for a planner:
     * what {@link #count} gives without the scan's filter, whose reads may skip files.
     *
     * @return the rows, empty when the log's statistics cannot say, or the failure
     */
    @Override
    public Result<OptionalLong, ErrorDetails> rows() {
        return new DeltaReader(options).count(storage, root);
    }

    /**
     * The table's live rows at the scan's version or time, from its log alone, as {@link DeltaReader#count} gives
     * them. A table the reader refuses is refused here too.
     *
     * @return the count, empty when the log's statistics cannot say or the scan has a filter, whose reads skip the
     * files it prunes, or the failure
     */
    @Override
    public Result<OptionalLong, ErrorDetails> count() {
        return filter == null ? new DeltaReader(options).count(storage, root) : Result.ok(OptionalLong.empty());
    }

    /**
     * The table one data file at a time, as {@link DeltaReader#batches} reads it.
     *
     * @param size       the most rows in a batch
     * @param projection the columns to read, in table order; null for the scan's
     * @param filter     rows to skip by partition values and stats, best-effort; null for none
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
        return new DeltaReader(options).batches(storage, root, size, new ScanOptions(null, null,
                projection != null ? projection : columns, both, null));
    }

    /**
     * Builds a {@link DeltaScan}.
     */
    public static final class Builder {

        private final Storage storage;
        private final Location root;
        private DeltaOptions options = DeltaOptions.defaults();
        private RowFilter filter;
        private List<String> columns;

        private Builder(final Storage storage, final Location root) {
            this.storage = storage;
            this.root = root;
        }

        /**
         * Sets the options: the version or time read, whether paths may leave the root, and how the data files are
         * read. Each read of a scan whose options fail {@link DeltaOptions#check} returns that Err before the log is
         * read.
         *
         * @param value the options
         * @return this builder
         */
        public Builder options(final DeltaOptions value) {
            options = Objects.requireNonNull(value, "options");
            return this;
        }

        /**
         * Sets the filter, which skips files and prunes row groups, and whose columns must be the table's.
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
        public DeltaScan build() {
            return new DeltaScan(this);
        }
    }
}

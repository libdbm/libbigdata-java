package com.libdbm.bigdata.format.csv;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.Scan;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

/**
 * A {@link Scan} of one CSV file: read with the scan's options, keeping exactly
 * the rows its filter matches, only its columns (in that order) and at most its limit, in batches of its size when
 * it has one. A caller's projection replaces the scan's columns. CSV cannot prune by statistics, so a filter the plan
 * pushes is left for the plan to apply.
 */
public final class CSVScan implements Scan {

    private static final int PEEK = 512;

    private final Storage storage;
    private final Location location;
    private final CSVReader reader;
    private final RowFilter filter;
    private final List<String> columns;
    private final Integer limit;
    private final Integer size;

    private CSVScan(final Builder builder) {
        this.storage = builder.storage;
        this.location = builder.location;
        this.reader = new CSVReader(builder.options);
        this.filter = builder.filter;
        this.columns = builder.columns == null ? null : List.copyOf(builder.columns);
        this.limit = builder.limit;
        this.size = builder.size;
    }

    /**
     * A builder of a scan of the file at {@code location} in {@code storage}, with the default options and no
     * filter, columns, limit or size.
     *
     * @param storage  where the file is
     * @param location the file
     * @return the builder
     */
    public static Builder builder(final Storage storage, final Location location) {
        return new Builder(storage, location);
    }

    @Override
    public String label() {
        return "CSV";
    }

    /**
     * The schema of the scan's columns, from the header and the inference sample. The filter and limit do not change
     * it, and with them the first batch could wait on a scan of the whole file, so they are left out; the filter's
     * columns are checked against the header instead, which may hold more than the scan's columns.
     *
     * @return the schema, empty for a file with no header and no rows, or the failure to read it: INVALID for a
     * filtered column the file lacks
     */
    @Override
    public Result<Optional<Schema>, ErrorDetails> schema() {
        if (filter != null) {
            final var all = peek(null);
            if (!(all instanceof Ok<Optional<Schema>, ErrorDetails>(var found))) {
                return all;
            }
            final var headers = found.map(Schema::names).orElse(List.of());
            for (final var column : filter.columns()) {
                if (!headers.contains(column)) {
                    return Result.fail(Kind.INVALID, "CSV filter references unknown column \"" + column
                            + "\" (the file has: " + String.join(", ", headers) + ")");
                }
            }
        }
        return peek(columns);
    }

    /**
     * The schema of {@code names} (every column when null) from a leading batch, with no filter or limit.
     */
    private Result<Optional<Schema>, ErrorDetails> peek(final List<String> names) {
        try (var batches = reader.batches(storage, location, PEEK, new ScanOptions(null, null, names, null, null))) {
            final var first = batches.findFirst();
            if (first.isEmpty()) {
                return Result.ok(Optional.empty());
            }
            if (!(first.get() instanceof Ok<Table, ErrorDetails>(var table))) {
                return first.get().cast();
            }
            return Result.ok(Optional.of(table.schema()));
        }
    }

    @Override
    public Stream<Result<Table, ErrorDetails>> batches(final int size, final List<String> projection,
            final RowFilter filter) {
        return reader.batches(storage, location, this.size != null ? this.size : size,
                new ScanOptions(null, null, projection != null ? projection : columns, this.filter, limit));
    }

    /**
     * The rows the scan's and {@code options}' filters both keep, at most the smaller of the two limits, under the
     * caps of {@code options}.
     */
    @Override
    public Result<Table, ErrorDetails> read(final ScanOptions options) {
        final var filters = filter == null ? options.filter() : options.filter() == null ? filter
                : RowFilter.and(List.of(filter, options.filter()));
        final var limits = limit == null ? options.limit() : options.limit() == null ? limit
                : Integer.valueOf(Math.min(limit, options.limit()));
        return reader.read(storage, location, new ScanOptions(options.maxRows(), options.maxBytes(),
                options.projection() != null ? options.projection() : columns, filters, limits));
    }

    /**
     * Builds a {@link CSVScan}.
     */
    public static final class Builder {

        private final Storage storage;
        private final Location location;
        private CSVOptions options = CSVOptions.defaults();
        private RowFilter filter;
        private List<String> columns;
        private Integer limit;
        private Integer size;

        private Builder(final Storage storage, final Location location) {
            this.storage = storage;
            this.location = location;
        }

        /**
         * Sets how the file is read.
         *
         * @param value the reader's options
         * @return this builder
         */
        public Builder options(final CSVOptions value) {
            options = value;
            return this;
        }

        /**
         * Sets the rows to keep, exactly.
         *
         * @param value the filter; null for every row
         * @return this builder
         */
        public Builder filter(final RowFilter value) {
            filter = value;
            return this;
        }

        /**
         * Sets the columns to read.
         *
         * @param value the columns, in order; null for all
         * @return this builder
         */
        public Builder columns(final List<String> value) {
            columns = value;
            return this;
        }

        /**
         * Sets the most rows to read.
         *
         * @param value the limit; null for none
         * @return this builder
         */
        public Builder limit(final Integer value) {
            limit = value;
            return this;
        }

        /**
         * Sets the batch size, which takes the place of the caller's.
         *
         * @param value the most rows in a batch; null to take the caller's
         * @return this builder
         */
        public Builder size(final Integer value) {
            size = value;
            return this;
        }

        /**
         * The scan. Options that fail {@link CSVOptions#check} are built, and each read of the scan returns that Err.
         *
         * @return the scan
         */
        public CSVScan build() {
            return new CSVScan(this);
        }
    }
}

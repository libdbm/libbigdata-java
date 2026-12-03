package com.libdbm.bigdata.format.avro;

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
import java.util.Optional;
import java.util.stream.Stream;

/**
 * A {@link Scan} of one Avro object container file, as {@code ParquetScan} scans a Parquet file: read
 * with the scan's options, reading only the scan's columns, which a caller's projection replaces. Avro has no
 * statistics, so the scan's filter and the one a plan pushes prune nothing: every record comes back and the plan
 * applies the exact filter; a filtered column the file lacks is INVALID, as for Parquet.
 */
public final class AvroScan implements Scan {

    private final Storage storage;
    private final Location location;
    private final AvroOptions options;
    private final RowFilter filter;
    private final List<String> columns;

    private AvroScan(final Builder builder) {
        this.storage = builder.storage;
        this.location = builder.location;
        this.options = builder.options;
        this.filter = builder.filter;
        this.columns = builder.columns == null ? null : List.copyOf(builder.columns);
    }

    /**
     * A builder of a scan of the file at {@code location} in {@code storage}, with the default options and no filter
     * or columns.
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
        return "Avro result";
    }

    /**
     * The schema of the scan's columns (the file's, when it has none), from the file's header alone.
     *
     * @return the schema, or the failure to read it, as {@link AvroReader#schema} gives
     */
    @Override
    public Result<Optional<Schema>, ErrorDetails> schema() {
        return new AvroReader(options).schema(storage, location, selection(null, null, null, null))
                .map(Optional::of);
    }

    @Override
    public Stream<Result<Table, ErrorDetails>> batches(final int size, final List<String> projection,
            final RowFilter filter) {
        return new AvroReader(options).batches(storage, location, size, selection(projection, filter, null, null));
    }

    /**
     * The file in one table, under the caps of {@code options}. With a limit, the batches are read until it is
     * reached, as {@link Scan#read} reads them.
     *
     * @param options the caps, projection, filter and limit
     * @return the table, or an Err as {@link AvroReader#read(Storage, Location, ScanOptions)} gives
     */
    @Override
    public Result<Table, ErrorDetails> read(final ScanOptions options) {
        if (options.limit() != null) {
            return Scan.super.read(options);
        }
        return new AvroReader(this.options).read(storage, location, selection(options.projection(), options.filter(),
                options.maxRows(), options.maxBytes()));
    }

    /**
     * The reader's request: the caller's projection or else the scan's columns, and the scan's filter and the
     * caller's, both of which must hold.
     */
    private ScanOptions selection(final List<String> projection, final RowFilter pushed, final Long rows,
            final Long bytes) {
        final RowFilter both;
        if (filter == null) {
            both = pushed;
        } else {
            both = pushed == null ? filter : RowFilter.and(List.of(filter, pushed));
        }
        return new ScanOptions(rows, bytes, projection != null ? projection : columns, both, null);
    }

    /**
     * Builds an {@link AvroScan}.
     */
    public static final class Builder {

        private final Storage storage;
        private final Location location;
        private AvroOptions options = AvroOptions.defaults();
        private RowFilter filter;
        private List<String> columns;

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
        public Builder options(final AvroOptions value) {
            options = value;
            return this;
        }

        /**
         * Sets the filter, which prunes nothing but whose columns must be the file's.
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
         * The scan. Options that fail {@link AvroOptions#check} are built, and each read of the scan returns that
         * Err.
         *
         * @return the scan
         */
        public AvroScan build() {
            return new AvroScan(this);
        }
    }
}

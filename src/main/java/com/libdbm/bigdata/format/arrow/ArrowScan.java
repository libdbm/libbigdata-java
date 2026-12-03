package com.libdbm.bigdata.format.arrow;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.scan.Scan;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

/**
 * A {@link Scan} of one Arrow IPC file or stream, the format found by its magic: its {@code batches} refuse a record
 * batch larger than the scan's block before reading it, and read only the scan's columns, which a caller's projection
 * replaces; its {@code read} is {@link Scan#read} over them, so the caller's byte cap counts the columns read. Arrow
 * has no statistics, so the scan's filter and the one a plan pushes prune nothing: every row comes back and the plan
 * applies the exact filter; a filtered column the file lacks is INVALID, as for Parquet and Avro.
 */
public final class ArrowScan implements Scan {

    private final Storage storage;
    private final Location location;
    private final ArrowOptions options;
    private final Long block;
    private final RowFilter filter;
    private final List<String> columns;

    private ArrowScan(final Builder builder) {
        this.storage = builder.storage;
        this.location = builder.location;
        this.options = builder.options;
        this.block = builder.block;
        this.filter = builder.filter;
        this.columns = builder.columns == null ? null : List.copyOf(builder.columns);
    }

    /**
     * A builder of a scan of the file at {@code location} in {@code storage}, with the default options, a block of
     * {@link Limits#BYTES}, and no filter or columns.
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
        return "Arrow file";
    }

    /**
     * The schema of the scan's columns (the file's, when it has none), from the footer of a file or the first
     * message of a stream alone, decoding no batch.
     *
     * @return the schema, or the failure to read it, as {@link ArrowReader#schema} gives
     */
    @Override
    public Result<Optional<Schema>, ErrorDetails> schema() {
        return new ArrowReader(options).schema(storage, location, selection(null, null, null))
                .map(Optional::of);
    }

    /**
     * The record batches, each refused before it is read when larger than the scan's block, as
     * {@link ArrowReader#batches} reads them.
     *
     * @param size       the most rows in a batch
     * @param projection the columns to read, in file order; null for the scan's
     * @param filter     a filter whose columns must be the file's; it prunes nothing
     * @return the batches; a failure ends the stream with an Err
     */
    @Override
    public Stream<Result<Table, ErrorDetails>> batches(final int size, final List<String> projection,
            final RowFilter filter) {
        return new ArrowReader(options).batches(storage, location, size, selection(projection, filter, block));
    }

    /**
     * The reader's request: the caller's projection or else the scan's columns, and the scan's filter and the
     * caller's, both of which must hold.
     */
    private ScanOptions selection(final List<String> projection, final RowFilter pushed, final Long bytes) {
        final RowFilter both;
        if (filter == null) {
            both = pushed;
        } else {
            both = pushed == null ? filter : RowFilter.and(List.of(filter, pushed));
        }
        return new ScanOptions(null, bytes, projection != null ? projection : columns, both, null);
    }

    /**
     * Builds an {@link ArrowScan}.
     */
    public static final class Builder {

        private final Storage storage;
        private final Location location;
        private ArrowOptions options = ArrowOptions.defaults();
        private Long block = Limits.BYTES;
        private RowFilter filter;
        private List<String> columns;

        private Builder(final Storage storage, final Location location) {
            this.storage = storage;
            this.location = location;
        }

        /**
         * Sets the options of the writer the file came from, which reading checks but does not otherwise use, as
         * for {@link ArrowReader}: each read of a scan whose options fail {@link ArrowOptions#check} returns that
         * Err before the file is opened.
         *
         * @param value the options
         * @return this builder
         */
        public Builder options(final ArrowOptions value) {
            options = value;
            return this;
        }

        /**
         * Sets the largest record batch the scan's batches read, in bytes. A larger
         * one is LIMIT before it is read.
         *
         * @param value the most bytes in a record batch; null for no ceiling
         * @return this builder
         */
        public Builder block(final Long value) {
            block = value;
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
         * The scan.
         *
         * @return the scan
         */
        public ArrowScan build() {
            return new ArrowScan(this);
        }
    }
}

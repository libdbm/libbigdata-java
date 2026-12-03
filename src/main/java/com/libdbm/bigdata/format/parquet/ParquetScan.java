package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Profile;
import com.libdbm.bigdata.core.internal.Profiled;
import com.libdbm.bigdata.format.parquet.internal.reader.Reader;
import com.libdbm.bigdata.scan.Scan;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.scan.internal.Held;
import com.libdbm.bigdata.scan.internal.Sized;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

/**
 * A {@link Scan} of one Parquet file: read with the scan's options, pruning
 * row groups by the scan's filter and by the filter a plan pushes (both must hold), and reading only the scan's
 * columns, which a caller's projection replaces. The filter is a pruning hint, as for {@link ParquetReader}: a row
 * group kept comes back whole, and the plan applies the exact filter. The footer {@link #schema} parses is kept for
 * the scan's later reads, so a caller that asks for the schema and then reads parses it once, with the file's tail it
 * was read from, so the chunks inside the tail are not read again; Parquet files are not
 * changed once published, and the scan lives no longer than one caller's use of the file (a read that opens the file
 * again finds it changed when its length is not the one the kept footer was read at, a CONFLICT). A scan built with a
 * {@code Held} keeps the file {@link #schema} opened for its first read, which reads through it, so the file is opened
 * once; the holder closes it if no read takes it.
 */
public final class ParquetScan implements Scan, Sized, Profiled {

    private final Storage storage;
    private final Location location;
    private final ParquetOptions options;
    private final RowFilter filter;
    private final List<String> columns;
    private final Held held;

    /**
     * The file {@link #schema} opened and kept for the first read, under {@link #held}; null when none is kept.
     */
    private final AtomicReference<Input> input = new AtomicReference<>();

    /**
     * The footer parsed by {@link #schema} and its tail, or null before it.
     */
    private volatile Reader.Parsed footer;

    private ParquetScan(final Builder builder) {
        this.storage = builder.storage;
        this.location = builder.location;
        this.options = builder.options;
        this.filter = builder.filter;
        this.columns = builder.columns == null ? null : List.copyOf(builder.columns);
        this.held = builder.held;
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
        return "Parquet result";
    }

    /**
     * The schema of the scan's columns (the file's, when it has none), from the footer alone, which the scan keeps
     * for its later reads.
     *
     * @return the schema, or the failure to read it: INVALID for options that fail {@link ParquetOptions#check},
     * before the file is opened, or for an unknown column, MISSING or IO when the file cannot be read, CORRUPT
     * when it is malformed
     */
    @Override
    public Result<Optional<Schema>, ErrorDetails> schema() {
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        var found = footer;
        if (found == null) {
            final var parsed = held == null ? Reader.parsed(storage, location) : kept();
            if (!(parsed instanceof Ok<Reader.Parsed, ErrorDetails>(var value))) {
                return parsed.cast();
            }
            found = value;
            footer = value;
        }
        return Reader.schema(storage, location, found, options, selection(null, null, null, null))
                .map(Optional::of);
    }

    /**
     * The footer's row count, from the footer {@link #schema} keeps, read first when it has not been.
     *
     * @return the count, or the failure to read the footer, as {@link #schema} gives it
     */
    @Override
    public Result<OptionalLong, ErrorDetails> rows() {
        if (footer == null) {
            final var read = schema();
            if (!read.ok()) {
                return read.cast();
            }
        }
        return Result.ok(OptionalLong.of(footer.footer().rows()));
    }

    /**
     * What the footer's statistics say of {@code column}, from the footer {@link #schema} keeps, read first when it
     * has not been, without keeping the file open.
     *
     * @param column the column's name
     * @return the profile, {@link Profile#NONE} when the footer cannot be read or says nothing
     */
    @Override
    public Profile profile(final String column) {
        final var read = footer == null;
        if (read && !schema().ok()) {
            return Profile.NONE;
        }
        // A footer read to profile holds the file open for a read that may never come: it is closed now.
        if (read) {
            final var open = take();
            if (open != null) {
                open.close();
            }
        }
        final var parsed = footer;
        return parsed == null ? Profile.NONE : Reader.profile(parsed, column);
    }

    /**
     * The footer's row count, which is exact: the read {@link #rows} makes; empty for a scan with a filter, whose
     * reads skip the row groups it prunes.
     *
     * @return the count, or the failure to read the footer, as {@link #schema} gives it
     */
    @Override
    public Result<OptionalLong, ErrorDetails> count() {
        return filter == null ? rows() : Result.ok(OptionalLong.empty());
    }

    /**
     * An estimate of the heap the footer {@link #schema} parsed and its tail hold ({@code Reader.Parsed.memory}).
     *
     * @return the bytes, 0 before the footer is read
     */
    @Override
    public long memory() {
        final var found = footer;
        return found == null ? 0 : found.memory();
    }

    /**
     * The footer parsed from the file opened here and kept, open, under {@link #held} for the first read.
     */
    private Result<Reader.Parsed, ErrorDetails> kept() {
        final var opened = storage.open(location);
        if (!(opened instanceof Ok<Input, ErrorDetails>(var open))) {
            return opened.cast();
        }
        final var parsed = Reader.parsed(open);
        if (!parsed.ok()) {
            open.close();
            return parsed;
        }
        held.hold(open);
        final var other = input.getAndSet(open);
        if (other != null) {
            held.release(other);
            other.close();
        }
        return parsed;
    }

    /**
     * The file kept open for the first read, taken back from {@link #held}; null when none is kept.
     */
    private Input take() {
        final var open = input.getAndSet(null);
        if (open != null) {
            held.release(open);
        }
        return open;
    }

    @Override
    public Stream<Result<Table, ErrorDetails>> batches(final int size, final List<String> projection,
            final RowFilter filter) {
        final var open = take();
        final var selected = selection(projection, filter, null, null);
        if (open != null || footer == null) {
            return open == null ? Reader.batches(storage, location, footer, options, size, selected)
                    : Reader.batches(open, footer, options, size, selected, null);
        }
        final var reopened = reopen();
        if (!(reopened instanceof Ok<Input, ErrorDetails>(var input))) {
            return Stream.of(reopened.cast());
        }
        return Reader.batches(input, footer, options, size, selected, null);
    }

    /**
     * The file in one table, under the caps of {@code options}. With a limit, the batches are read until it is
     * reached, as {@link Scan#read} reads them.
     *
     * @param options the caps, projection, filter and limit
     * @return the table, or an Err as {@link ParquetReader#read} gives, or CONFLICT for a file whose length changed
     * since {@link #schema} read its footer
     */
    @Override
    public Result<Table, ErrorDetails> read(final ScanOptions options) {
        if (options.limit() != null) {
            return Scan.super.read(options);
        }
        final var open = take();
        final var selected = selection(options.projection(), options.filter(), options.maxRows(), options.maxBytes());
        if (open != null || footer == null) {
            return open == null ? Reader.read(storage, location, footer, this.options, selected)
                    : Reader.read(open, footer, this.options, selected, null);
        }
        return reopen().then(input -> Reader.read(input, footer, this.options, selected, null));
    }

    /**
     * The file opened again for a read through the footer {@link #schema} kept: CONFLICT when its length is not the
     * length that footer was read at, since the file was rewritten after it; a rewrite to the same length is
     * not seen, as no tag is kept.
     */
    private Result<Input, ErrorDetails> reopen() {
        final var opened = storage.open(location);
        if (!(opened instanceof Ok<Input, ErrorDetails>(var input))) {
            return opened;
        }
        final var was = footer.tail().length();
        if (input.length() != was) {
            final var length = input.length();
            input.close();
            return Result.fail(Kind.CONFLICT, "Parquet file " + location + " changed since it was listed: " + length
                    + " bytes, " + was + " when its footer was read");
        }
        return opened;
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
     * Builds a {@link ParquetScan}.
     */
    public static final class Builder {

        private final Storage storage;
        private final Location location;
        private ParquetOptions options = ParquetOptions.defaults();
        private RowFilter filter;
        private List<String> columns;
        private Held held;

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
        public Builder options(final ParquetOptions value) {
            options = value;
            return this;
        }

        /**
         * Sets the filter by which row groups are pruned.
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
         * Sets the holder of the file {@link ParquetScan#schema} opens, kept for the first read.
         *
         * @param value the holder, which closes what no read takes; null to open the file for each read
         * @return this builder
         */
        Builder held(final Held value) {
            held = value;
            return this;
        }

        /**
         * The scan. Options that fail {@link ParquetOptions#check} are built, and each read of the scan returns that
         * Err.
         *
         * @return the scan
         */
        public ParquetScan build() {
            return new ParquetScan(this);
        }
    }
}

package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.parquet.internal.reader.Budget;
import com.libdbm.bigdata.format.parquet.internal.reader.Reader;
import com.libdbm.bigdata.scan.Scan;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.scan.internal.Prefix;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.Objects;
import java.util.stream.Stream;

/**
 * Reads Parquet files into tables: the schema from the footer alone, the
 * whole file under the materialization caps, or bounded batches. The file is read by range through
 * {@link Storage#open} and closed on every path. The columns come from the projection of the scan options, in file
 * order; the filter prunes row groups whose statistics prove no row matches, and a kept group comes back whole. A
 * projection names top-level fields; a nested (LIST, MAP or STRUCT) field comes back with its children, reassembled
 * to any depth from only the column chunks under it, and a dotted leaf name is not a column.
 *
 * <p>A failure is an Err, never thrown: INVALID, before the file is opened, for options that fail
 * {@link ParquetOptions#check}, and for a projected name that is not a top-level field, an unknown filtered column or a
 * batch size below 1; MISSING or IO when the file cannot be opened or read; CORRUPT for a malformed file, page,
 * checksum or Thrift structure; LIMIT past a cap (the footer, a page, the materialization caps); UNSUPPORTED for an
 * encoding or type the reader does not read.
 *
 * <p>A column chunk is read in one storage read when it fits under {@link ParquetOptions#page} and the reader's read
 * budget, the bytes all its reads' whole-chunk buffers may hold at once (the page cap, shared by every read through
 * this reader), and a page at a time otherwise.
 */
public final class ParquetReader {

    private final ParquetOptions options;

    /**
     * The reader's read budget.
     */
    private final Budget budget;

    /**
     * A reader with {@code options}, which each entry point checks with {@link ParquetOptions#check}.
     *
     * @param options how pages are read
     */
    public ParquetReader(final ParquetOptions options) {
        this.options = Objects.requireNonNull(options, "options");
        this.budget = new Budget(options.page());
    }

    /**
     * The schema of the file at {@code location}, reading only its footer: its columns, or the projected ones in
     * file order, with the nullability they are declared with; for nested fields, the reassembled fields its reads
     * carry.
     *
     * @param storage  where the file is
     * @param location the file
     * @param options  the projection
     * @return the schema, or the failure
     */
    public Result<Schema, ErrorDetails> schema(final Storage storage, final Location location,
            final ScanOptions options) {
        return Reader.schema(storage, location, null, this.options, options);
    }

    /**
     * The table in the file at {@code location}. Materialization stops with LIMIT once it would pass the
     * {@code maxRows} or {@code maxBytes} of {@code options} (null for no cap), checked against each row group's
     * declared size before it is decoded and against the decoded columns after; {@link #batches} reads in bounded
     * memory instead. With {@link ParquetOptions#tolerate}, every column not reassembled is nullable.
     *
     * @param storage  where the file is
     * @param location the file
     * @param options  the projection and caps
     * @return the table, or the failure
     */
    public Result<Table, ErrorDetails> read(final Storage storage, final Location location,
            final ScanOptions options) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(options, "options");
        if (options.limit() != null) {
            // Batch by batch under this reader's budget, stopping at the limit; columns in file order either way.
            final var size = (int) Math.max(1, Math.min(options.limit(), Scan.BATCH));
            final var batches = options.limit() == 0 ? Stream.<Result<Table, ErrorDetails>>empty()
                    : Reader.batches(storage, location, null, this.options, size, options, budget);
            return Prefix.read(batches, options, "Parquet result", () -> Reader.schema(storage, location, null,
                    this.options, options).map(schema -> Table.empty("parquet_data", schema)));
        }
        return Reader.read(storage, location, null, this.options, options, budget);
    }

    /**
     * The file at {@code location} as tables of at most {@code size} rows, each row group read page by page so a
     * batch holds about one page of each column; nested fields are assembled a row group at a time, in windows of
     * {@code size} records. Every batch has the schema {@link #schema} gives. The caps of
     * {@code options} are not applied: a stream is bounded by what its consumer keeps. The stream holds the open file
     * until it ends or is closed: close it, as {@code Files.lines} is closed.
     *
     * @param storage  where the file is
     * @param location the file
     * @param size     the most rows in a batch
     * @param options  the projection
     * @return the batches, none for a file with no row groups; a failure ends the stream with an Err, and options
     * that fail {@link ParquetOptions#check} or a size below 1 (INVALID) are its only element
     */
    public Stream<Result<Table, ErrorDetails>> batches(final Storage storage, final Location location,
            final int size, final ScanOptions options) {
        return Reader.batches(storage, location, null, this.options, size, options, budget);
    }
}

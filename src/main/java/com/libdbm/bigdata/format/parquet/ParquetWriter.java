package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.internal.writer.Writer;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Stream;

/**
 * Writes tables as Parquet files: a whole table, a stream of batches, or
 * batches handed to a {@link Sink} one at a time. Every write goes through {@link Storage#create}, so nothing is
 * visible at the location until the footer is written and the file committed, and a failure leaves no partial file
 * and any earlier file intact. Peak memory is one row group of {@link ParquetOptions#rows} rows.
 *
 * <p>Columns are written so: integers and byte arrays dictionary-encoded when at most half their
 * values are distinct, other integers DELTA_BINARY_PACKED, the rest PLAIN; version 1 data pages, compressed with
 * {@link ParquetOptions#compression}, with CRC32 checksums and statistics unless the options turn them off. Nested
 * (LIST, MAP and STRUCT) columns, to any depth, are shredded into their leaves, each written PLAIN with its
 * repetition and definition levels: a list in the standard three levels, a map as {@code key_value} groups of a
 * required key and a value. A list value is a {@code List}, a struct or map value a {@code Map}.
 *
 * <p>A failure is an Err, never thrown: INVALID, before anything is created, for options that fail
 * {@link ParquetOptions#check}, a list or map field with no child, or a map field whose child is not a struct of a
 * key and a value, and for a value its column's physical type would truncate, a value of the wrong class, a null in a
 * required column or nested leaf, a value of a {@link #UUID} field that is not a UUID or of a {@link #FIXED} field of
 * another length, or a list field without exactly
 * one child; SCHEMA for a batch whose schema differs
 * from the first; and the storage's kinds (IO and others) when the file cannot be written.
 */
public final class ParquetWriter {

    /**
     * The field metadata key that, mapped to {@code true} on a TIMESTAMP field, writes it as a wall-clock time:
     * {@code isAdjustedToUTC} false, the value's microseconds unchanged, as an Iceberg {@code timestamp} column (no
     * zone) is declared. Any other field, or value, is written adjusted to UTC.
     */
    public static final String LOCAL = "parquet.local";

    /**
     * The field metadata key that, mapped to {@code true} on a STRING field (at the top level or nested), writes it as
     * the UUID logical type over a 16-byte {@code FIXED_LEN_BYTE_ARRAY}, as an Iceberg {@code uuid} column is stored:
     * each value is a UUID's text ({@code 8-4-4-4-12} hexadecimal digits, either case) written as its 16 bytes, and
     * any other text is INVALID. The column reads back as its canonical text. Any other field, or value, is written
     * as it is.
     */
    public static final String UUID = "parquet.uuid";

    /**
     * The field metadata key that, mapped to a length {@code n} (an {@code Integer} above 0) on a BINARY field (at the
     * top level or nested), writes it as a {@code FIXED_LEN_BYTE_ARRAY(n)}, as an Iceberg {@code fixed[n]} column is
     * declared. A value of another length is INVALID. Any other field, or value,
     * is written as it is.
     */
    public static final String FIXED = "parquet.fixed";

    private final ParquetOptions options;

    /**
     * A writer with {@code options}, which each entry point checks with {@link ParquetOptions#check}.
     *
     * @param options how files are written
     */
    public ParquetWriter(final ParquetOptions options) {
        this.options = Objects.requireNonNull(options, "options");
    }

    /**
     * Writes {@code table} to {@code location}, in row groups sliced from it. Each column is optional when its field is
     * nullable, otherwise required.
     *
     * @param storage  where to write
     * @param location the file
     * @param table    the table
     * @return Ok once the file is published, or the failure, with nothing published
     */
    public Result<Void, ErrorDetails> write(final Storage storage, final Location location, final Table table) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(table, "table");
        final var checked = options.check();
        if (!checked.ok()) {
            return checked;
        }
        return Malformed.capture(() -> {
            final var writer = Writer.begin(storage, location, table.schema(), options);
            try {
                writer.table(table);
                writer.close();
            } catch (final RuntimeException error) {
                writer.abort();
                throw error;
            }
            return null;
        });
    }

    /**
     * Writes {@code batches} to {@code location} one at a time: the first fixes the schema, and each column is
     * optional when its field is nullable. An empty stream writes nothing. The stream is closed.
     *
     * @param storage  where to write
     * @param location the file
     * @param batches  the tables, in order
     * @return Ok once the file is published, or the failure (a failed batch's own), with nothing published
     */
    public Result<Void, ErrorDetails> write(final Storage storage, final Location location,
            final Stream<Result<Table, ErrorDetails>> batches) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(batches, "batches");
        final var checked = options.check();
        if (!checked.ok()) {
            batches.close();
            return checked;
        }
        final Writer[] open = new Writer[1];
        try (batches) {
            final Result<Void, ErrorDetails> written = Malformed.capture(() -> {
                for (final var iterator = batches.iterator(); iterator.hasNext();) {
                    final var batch = iterator.next();
                    if (!(batch instanceof Ok<Table, ErrorDetails>(var table))) {
                        throw new Malformed(batch.error());
                    }
                    if (open[0] == null) {
                        open[0] = Writer.begin(storage, location, table.schema(), options);
                    }
                    open[0].batch(table);
                }
                if (open[0] != null) {
                    open[0].close();
                }
                return null;
            });
            if (!written.ok() && open[0] != null) {
                open[0].abort();
            }
            return written;
        } catch (final RuntimeException error) {
            if (open[0] != null) {
                open[0].abort();
            }
            throw error;
        }
    }

    /**
     * Starts a streaming write of files with {@code schema} at {@code location}. Every column is optional when its
     * field is nullable, so any batch may carry nulls there.
     *
     * @param storage  where to write
     * @param location the file
     * @param schema   the schema of every batch
     * @return the sink, or the failure, with nothing published
     */
    public Result<Sink, ErrorDetails> open(final Storage storage, final Location location, final Schema schema) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(schema, "schema");
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        return Malformed.capture(() -> new Open(Writer.begin(storage, location, schema, options), options));
    }

    /**
     * A streaming write: batches handed over one at a time, then {@link #close}. A row group is written each time
     * {@link ParquetOptions#rows} rows are buffered, and when {@link #flush} ends one early. A failure of
     * {@link #write}, {@link #flush} or {@link #close} abandons the file.
     */
    public interface Sink {

        /**
         * Appends {@code batch}, writing each row group it fills.
         *
         * @param batch the rows, with the schema the sink was opened with
         * @return Ok, or an Err (the file is abandoned): SCHEMA for a batch whose fields differ in name, order or exact
         * type (a wider type is not narrowed), INVALID for a value the file cannot hold or for a sink already
         * closed or abandoned, or the storage's failure
         */
        Result<Void, ErrorDetails> write(Table batch);

        /**
         * Writes the buffered rows as a row group now, ending it before it holds {@link ParquetOptions#rows} rows,
         * and keeps the sink open: the next rows start a new group. A caller that ends each group where its key
         * changes keeps each key's rows, and so each group's statistics, to one group. Does nothing when no row is
         * buffered.
         *
         * @return Ok, or an Err (the file is abandoned): INVALID for a value the file cannot hold or for a sink
         * already closed or abandoned, or the storage's failure
         */
        Result<Void, ErrorDetails> flush();

        /**
         * Writes the buffered rows and the footer, its key-value metadata holding {@link ParquetOptions#metadata}'s
         * pairs, and publishes the file.
         *
         * @return Ok, or an Err (the file is abandoned): INVALID for a value the file cannot hold or for a sink
         * already closed or abandoned, or the storage's failure
         */
        Result<Void, ErrorDetails> close();

        /**
         * As {@link #close()}, with {@code metadata}'s pairs written into the footer too, for what is known only once
         * the rows are written (the range of keys the file holds, say): each follows
         * {@link ParquetOptions#metadata}'s pairs, and replaces the one of the same key there.
         *
         * @param metadata the footer pairs, neither key nor value null
         * @return Ok, or an Err (the file is abandoned): INVALID for a key the writer sets ({@code writer},
         * {@code writer.version}, {@code libbigdata.interval}), a value the file cannot hold or a sink already
         * closed or abandoned, or the storage's failure
         */
        Result<Void, ErrorDetails> close(Map<String, String> metadata);

        /**
         * Abandons the file, leaving the location as it was; does nothing after {@link #close} or when repeated.
         */
        void abort();
    }

    /**
     * A {@link Sink} over one file.
     */
    private static final class Open implements Sink {

        /**
         * The write, or null once closed or abandoned.
         */
        private Writer writer;
        private final ParquetOptions options;
        private boolean closed;

        Open(final Writer writer, final ParquetOptions options) {
            this.writer = writer;
            this.options = options;
        }

        @Override
        public Result<Void, ErrorDetails> write(final Table batch) {
            Objects.requireNonNull(batch, "batch");
            if (writer == null) {
                return finished();
            }
            return run(() -> writer.batch(batch));
        }

        @Override
        public Result<Void, ErrorDetails> flush() {
            if (writer == null) {
                return finished();
            }
            return run(writer::flush);
        }

        @Override
        public Result<Void, ErrorDetails> close() {
            return close(Map.of());
        }

        @Override
        public Result<Void, ErrorDetails> close(final Map<String, String> metadata) {
            final var given = Map.copyOf(metadata);
            // A second close is INVALID.
            if (writer == null) {
                return finished();
            }
            final var pairs = new HashMap<>(options.metadata());
            pairs.putAll(given);
            final var result = run(() -> {
                for (final var key : given.keySet()) {
                    if (ParquetOptions.reserved(key)) {
                        throw new Malformed(new ErrorDetails(Kind.INVALID, "The Parquet footer metadata cannot set \""
                                + key + "\", which the writer sets"));
                    }
                }
                writer.close(pairs);
            });
            if (result.ok()) {
                writer = null;
                closed = true;
            }
            return result;
        }

        @Override
        public void abort() {
            if (writer != null) {
                writer.abort();
                writer = null;
            }
        }

        private Result<Void, ErrorDetails> finished() {
            return Result.fail(Kind.INVALID, closed ? "The Parquet sink is closed" : "The Parquet sink was abandoned");
        }

        /**
         * Runs {@code step}, abandoning the file when it fails.
         */
        private Result<Void, ErrorDetails> run(final Runnable step) {
            try {
                final Result<Void, ErrorDetails> result = Malformed.capture(() -> {
                    step.run();
                    return null;
                });
                if (!result.ok()) {
                    abort();
                }
                return result;
            } catch (final RuntimeException error) {
                abort();
                throw error;
            }
        }
    }
}

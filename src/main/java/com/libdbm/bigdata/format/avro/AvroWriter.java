package com.libdbm.bigdata.format.avro;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Forms;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.avro.internal.Blocks;
import com.libdbm.bigdata.format.avro.internal.Encoder;
import com.libdbm.bigdata.format.avro.internal.Parser;
import com.libdbm.bigdata.format.avro.internal.Tables;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Output;
import com.libdbm.bigdata.storage.Storage;

import java.io.ByteArrayOutputStream;
import java.security.SecureRandom;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Stream;

/**
 * Writes records under a schema as an Avro object container file: the magic,
 * the {@code avro.schema} and {@code avro.codec} metadata, a sync marker from {@link SecureRandom}, then the records
 * in blocks of at most {@link AvroOptions#rows} records or 1 MiB of encoded records,
 * under the codec of the options (no block when there are none). Every codec is written: {@code null},
 * {@code deflate} (raw), {@code snappy} (with the CRC32 of the encoded records) and {@code zstandard}.
 * Each record is encoded as the encoder does, a union's branch chosen by the value. A core
 * {@link Table} is written too, under the Avro schema derived from its own: a whole table, a stream of
 * tables, or batches handed to a {@link Sink} one at a time, so a write of tables holds one block at a time.
 *
 * <p>A write to storage goes through {@link Storage#create}, so nothing is visible at the location until the file is
 * complete and committed, and a failure leaves no partial file and any earlier file intact.
 *
 * <p>A failure is an Err, never thrown: INVALID for options that fail {@link AvroOptions#check}, a schema that does
 * not parse, a value the schema cannot hold, a table batch whose
 * schema differs from the write's, a stream with no tables and no schema, and a {@link Sink} written after it is
 * closed or abandoned; the storage's failure for a write. Only a null argument throws.
 */
public final class AvroWriter {

    // A secure random source: the sync marker must be unpredictable and unique per file.
    private static final SecureRandom RANDOM = new SecureRandom();

    private final AvroOptions options;

    /**
     * A writer with {@code options}, which each entry point checks with {@link AvroOptions#check}.
     *
     * @param options the codec and block size of a write
     */
    public AvroWriter(final AvroOptions options) {
        this.options = Objects.requireNonNull(options, "options");
    }

    /**
     * Write the file of {@code records} under {@code schema} at {@code location}, in blocks of
     * {@link AvroOptions#rows} records. The file is published through {@link Storage#create} and committed only
     * when whole; a failure aborts it and publishes nothing.
     *
     * @param storage  where the file goes
     * @param location the file
     * @param schema   the schema JSON
     * @param records  the records
     * @return Ok once the file is visible and durable, or the failure
     */
    public Result<Void, ErrorDetails> write(final Storage storage, final Location location, final String schema,
            final List<? extends Map<String, ?>> records) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(location, "location");
        final var made = bytes(schema, records);
        if (!(made instanceof Ok<byte[], ErrorDetails>(var bytes))) {
            return made.cast();
        }
        final var created = storage.create(location);
        if (!(created instanceof Ok<Output, ErrorDetails>(var output))) {
            return created.cast();
        }
        final var written = output.write(bytes);
        final var result = written.ok() ? output.commit() : written;
        if (!result.ok()) {
            output.abort();
        }
        return result;
    }

    /**
     * Write the file of {@code table} at {@code location}, under the Avro schema {@link #bytes(Table)} derives, in
     * blocks of {@link AvroOptions#rows} records: the stream write of the one table under its schema. A table with
     * no rows is a file of the header alone.
     *
     * @param storage  where the file goes
     * @param location the file
     * @param table    the table
     * @return Ok once the file is visible and durable, or the failure, with nothing published
     */
    public Result<Void, ErrorDetails> write(final Storage storage, final Location location, final Table table) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(table, "table");
        // The values are checked before the schema is converted, which refuses what Avro cannot hold.
        final var formed = Forms.form(table.schema(), "Avro", true, false).then(_ -> Forms.fit(table, "Avro"));
        if (!formed.ok()) {
            return formed;
        }
        return write(storage, location, table.schema(), Stream.of(Result.ok(table)));
    }

    /**
     * Write {@code batches} to {@code location} as they arrive, through a {@link Sink}: each table
     * written as blocks of at most {@link AvroOptions#rows} records, so only one block is held at a time. The schema
     * is {@code schema}, or the first table's when null; every table must match it exactly. With no rows at all the
     * file is the header alone. The stream is closed; a stream that throws abandons the file and the exception
     * propagates.
     *
     * @param storage  where the file goes
     * @param location the file
     * @param schema   the schema of every batch, or null for the first table's
     * @param batches  the tables, in order
     * @return Ok once the file is published, or the failure (a failed batch's own), with nothing published: INVALID
     * also for no tables and no schema, or a table whose schema differs
     */
    public Result<Void, ErrorDetails> write(final Storage storage, final Location location, final Schema schema,
            final Stream<Result<Table, ErrorDetails>> batches) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(batches, "batches");
        final Sink[] sink = new Sink[1];
        try (batches) {
            final var checked = options.check();
            if (!checked.ok()) {
                return checked;
            }
            for (final var iterator = batches.iterator(); iterator.hasNext();) {
                final var batch = iterator.next();
                if (!(batch instanceof Ok<Table, ErrorDetails>(var table))) {
                    if (sink[0] != null) {
                        sink[0].abort();
                    }
                    return batch.cast();
                }
                if (sink[0] == null) {
                    final var opened = open(storage, location, schema == null ? table.schema() : schema);
                    if (!opened.ok()) {
                        return opened.cast();
                    }
                    sink[0] = opened.value();
                }
                final var written = sink[0].write(table);
                if (!written.ok()) {
                    return written;
                }
            }
            if (sink[0] == null) {
                if (schema == null) {
                    return Result.fail(Kind.INVALID, "An Avro write needs a schema when no tables are given");
                }
                final var opened = open(storage, location, schema);
                if (!opened.ok()) {
                    return opened.cast();
                }
                sink[0] = opened.value();
            }
            return sink[0].close();
        } catch (final RuntimeException error) {
            if (sink[0] != null) {
                sink[0].abort();
            }
            throw error;
        }
    }

    /**
     * Starts a streaming write of a file of tables with {@code schema} at {@code location}, under the Avro schema
     * {@link #bytes(Table)} derives from it. Nothing is created until the first batch or {@link Sink#close}.
     *
     * @param storage  where the file goes
     * @param location the file
     * @param schema   the schema of every batch
     * @return the sink, or the failure, with nothing created: INVALID for options that fail
     * {@link AvroOptions#check}, a column name Avro does not allow or a column with no Avro form
     */
    public Result<Sink, ErrorDetails> open(final Storage storage, final Location location, final Schema schema) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(schema, "schema");
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        final var formed = Forms.form(schema, "Avro", true, false);
        if (!formed.ok()) {
            return formed.cast();
        }
        return Malformed.capture(() -> {
            final var text = Tables.avro(schema);
            final var encoder = new Encoder(Malformed.unwrap(Parser.parse(text)));
            final var sync = new byte[16];
            RANDOM.nextBytes(sync);
            return new Open(storage, location, schema, Blocks.head(text, options.codec(), sync), encoder, sync,
                    options);
        });
    }

    /**
     * The file of {@code table}: the Avro schema is derived from the table's (a record named
     * {@code record} whose fields are the columns, a nullable column a {@code ["null", T]} union, the inverse of the
     * table read's mapping), and each row is a record, in blocks of {@link AvroOptions#rows} records.
     *
     * @param table the table
     * @return the whole file, or the failure: INVALID for a column name Avro does not allow or a column with no Avro
     * form, naming the column
     */
    public Result<byte[], ErrorDetails> bytes(final Table table) {
        Objects.requireNonNull(table, "table");
        final var formed = Forms.form(table.schema(), "Avro", true, false).then(_ -> Forms.fit(table, "Avro"));
        if (!formed.ok()) {
            return formed.cast();
        }
        final var schema = Malformed.capture(() -> Tables.avro(table.schema()));
        if (!(schema instanceof Ok<String, ErrorDetails>(var text))) {
            return schema.cast();
        }
        return bytes(text, Tables.records(table));
    }

    /**
     * The file of {@code records} under {@code schema}, in blocks of at most
     * {@link AvroOptions#rows} records or 1 MiB of encoded records, so a file of any size is read back in bounded
     * blocks.
     *
     * @param schema  the schema JSON, written into the file as given
     * @param records the records
     * @return the whole file, or the failure
     */
    public Result<byte[], ErrorDetails> bytes(final String schema, final List<? extends Map<String, ?>> records) {
        Objects.requireNonNull(schema, "schema");
        Objects.requireNonNull(records, "records");
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        // The schema is the caller's input, so a schema that does not parse is INVALID rather than CORRUPT.
        final var parsed = Parser.parse(schema);
        if (!parsed.ok()) {
            return Result.fail(Kind.INVALID, parsed.error().message());
        }
        final var encoder = new Encoder(parsed.value());
        return Malformed.capture(() -> {
            final var sync = new byte[16];
            RANDOM.nextBytes(sync);
            final var out = new ByteArrayOutputStream();
            out.writeBytes(Blocks.head(schema, options.codec(), sync));
            for (final var block : Blocks.blocks(encoder, options.codec(), records, sync, options.rows())) {
                out.writeBytes(block);
            }
            return out.toByteArray();
        });
    }

    /**
     * A streaming write of tables: batches handed over one at a time, each written at once as blocks of
     * at most {@link AvroOptions#rows} records, then {@link #close}. The file is created and its header written on
     * the first batch; nothing is visible until {@link #close}. A failure of {@link #write} or {@link #close}
     * abandons the file.
     */
    public interface Sink {

        /**
         * Appends the rows of {@code batch} as blocks of at most {@link AvroOptions#rows} records; a batch with no
         * rows adds no block.
         *
         * @param batch the rows, with the schema the sink was opened with
         * @return Ok, or an Err (the file is abandoned): INVALID for a batch whose fields differ in name, order or
         * exact type (a wider type is not narrowed), for a value the file cannot hold, or for a sink already
         * closed or abandoned; or the storage's failure
         */
        Result<Void, ErrorDetails> write(Table batch);

        /**
         * Publishes the file; with no batch written, a file of the header alone, as the write of an empty table
         * gives.
         *
         * @return Ok, also when already closed, or an Err (the file is abandoned): INVALID for a sink already
         * abandoned, or the storage's failure
         */
        Result<Void, ErrorDetails> close();

        /**
         * Abandons the file, leaving the location as it was; does nothing after {@link #close} or when repeated.
         */
        void abort();
    }

    /**
     * A {@link Sink} over one file, created on its first batch or on close.
     */
    private static final class Open implements Sink {

        private final Storage storage;
        private final Location location;
        private final Schema schema;
        /**
         * The file's header.
         */
        private final byte[] head;
        private final Encoder encoder;
        private final byte[] sync;
        private final AvroOptions options;
        /**
         * The file, from the first batch until closed or abandoned.
         */
        private Output output;
        private boolean closed;
        private boolean abandoned;

        Open(final Storage storage, final Location location, final Schema schema, final byte[] head,
                final Encoder encoder, final byte[] sync, final AvroOptions options) {
            this.storage = storage;
            this.location = location;
            this.schema = schema;
            this.head = head;
            this.encoder = encoder;
            this.sync = sync;
            this.options = options;
        }

        @Override
        public Result<Void, ErrorDetails> write(final Table batch) {
            Objects.requireNonNull(batch, "batch");
            if (closed || abandoned) {
                return finished();
            }
            // Records are encoded positionally against the schema, so a reordered, renamed or wider batch would be
            // stored under the wrong field or narrowed: it must match exactly, as arrow's sink requires.
            if (!schema.encodes(batch.schema())) {
                abort();
                return Result.fail(Kind.INVALID, "Batch schema does not match the Avro writer schema; every batch "
                        + "must have the same columns in the same order and EXACT type (a wider batch is not "
                        + "narrowed: declare the wider type when opening the writer)");
            }
            final var fits = Forms.fit(batch, "Avro");
            if (!fits.ok()) {
                abort();
                return fits;
            }
            return run(() -> {
                start();
                for (var first = 0; first < batch.size(); first += options.rows()) {
                    final var end = (int) Math.min((long) first + options.rows(), batch.size());
                    final var records = Tables.records(batch.slice(first, end));
                    for (final var block : Blocks.blocks(encoder, options.codec(), records, sync, options.rows())) {
                        Malformed.unwrap(output.write(block));
                    }
                }
            });
        }

        @Override
        public Result<Void, ErrorDetails> close() {
            if (abandoned || closed) {
                return abandoned ? finished() : Result.ok(null);
            }
            return run(() -> {
                // With no batch written the file is created here: the header alone.
                start();
                Malformed.unwrap(output.commit());
                output = null;
                closed = true;
            });
        }

        @Override
        public void abort() {
            if (closed || abandoned) {
                return;
            }
            abandoned = true;
            if (output != null) {
                output.abort();
                output = null;
            }
        }

        // Creates the file and writes its header, once.
        private void start() {
            if (output == null) {
                output = Malformed.unwrap(storage.create(location));
                Malformed.unwrap(output.write(head));
            }
        }

        private Result<Void, ErrorDetails> finished() {
            return Result.fail(Kind.INVALID, closed ? "The Avro sink is closed" : "The Avro sink was abandoned");
        }

        // Runs step, abandoning the file when it fails.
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

package com.libdbm.bigdata.format.arrow;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Encodings;
import com.libdbm.bigdata.core.internal.Forms;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.arrow.internal.Encoder;
import com.libdbm.bigdata.format.arrow.internal.Frames;
import com.libdbm.bigdata.format.arrow.internal.Messages;
import com.libdbm.bigdata.format.arrow.internal.Messages.Block;
import com.libdbm.bigdata.format.arrow.internal.Messages.Node;
import com.libdbm.bigdata.format.arrow.internal.Messages.Slice;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Output;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.compress.lz4.LZ4Codec;
import com.libdbm.compress.zstd.ZSTDCodec;
import com.libdbm.compress.zstd.ZSTDOptions;

import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.stream.Stream;

/**
 * Writes tables as Apache Arrow IPC files: the padded {@code ARROW1} magic, the Schema message, one RecordBatch message
 * per {@link ArrowOptions#rows} rows, and the Footer, its length and the magic, readable by pyarrow, DuckDB and
 * {@link ArrowReader}; or with {@link ArrowOptions#stream} the IPC stream format, the same messages with no magic or
 * footer, ending with the end-of-stream marker.
 *
 * <p>A whole table, a stream of tables, or batches handed to a {@link Sink} one at a time. A write goes through
 * {@link Storage#create}, so nothing is visible at the location until the footer (or the end-of-stream marker) is
 * written and the file committed, and a failure leaves no partial file and any earlier file intact. Peak memory is
 * one record batch.
 *
 * <p>A failure is an Err, never thrown: INVALID for options that fail {@link ArrowOptions#check}, a LIST or MAP
 * field with no child, a value its column's Arrow form cannot hold, each naming the column, a batch whose schema
 * differs from the write's, a stream with no tables and no schema, or a {@link Sink} written after it is closed or
 * abandoned; LIMIT for a STRING or BINARY column whose bytes in one record batch
 * pass its 32-bit offsets; and the storage's kinds (IO and others) when the file cannot be written. Only a null
 * argument throws.
 */
public final class ArrowWriter {

    private final ArrowOptions options;

    /**
     * A writer with {@code options}, which each entry point checks with {@link ArrowOptions#check}.
     *
     * @param options the batch size, format and compression of a write
     */
    public ArrowWriter(final ArrowOptions options) {
        this.options = Objects.requireNonNull(options, "options");
    }

    // The whole file of batches under schema, in the format of the options.
    private static byte[] encode(final Schema schema, final List<Table> batches, final ArrowOptions options) {
        final var fields = schema.fields();
        final var out = new ByteArrayOutputStream();
        if (!options.stream()) {
            out.writeBytes(Frames.head());
        }
        Frames.message(out, Messages.schema(fields), new byte[0]);
        final var blocks = new ArrayList<Block>(batches.size());
        for (final var batch : batches) {
            blocks.add(batch(out, out.size(), fields, batch, options.compression()));
        }
        out.writeBytes(options.stream() ? Frames.end() : Frames.tail(Messages.footer(fields, blocks)));
        return out.toByteArray();
    }

    // One RecordBatch message written to out, which starts at offset in the file, its buffers compressed with
    // compression. Returns its footer block.
    private static Block batch(final ByteArrayOutputStream out, final long offset, final List<Field> fields,
            final Table batch, final ArrowCompression compression) {
        Malformed.unwrap(Encodings.paired(batch));
        final var codec = switch (compression) {
            case NONE -> null;
            case LZ4 -> new LZ4Codec();
            // With a content checksum.
            case ZSTD -> new ZSTDCodec(ZSTDOptions.defaults().withChecksum(true));
        };
        final var body = new ByteArrayOutputStream();
        final var nodes = new ArrayList<Node>();
        final var slices = new ArrayList<Slice>();
        for (var i = 0; i < fields.size(); i++) {
            final var encoded = Encoder.column(batch.column(i), fields.get(i));
            nodes.addAll(encoded.nodes());
            for (final var raw : encoded.buffers()) {
                slices.add(Encoder.append(body, raw, codec));
            }
        }
        final var bytes = body.toByteArray();
        final var message = Messages.batch(batch.size(), nodes, slices, bytes.length, compression.code());
        final var metadata = Frames.message(out, message, bytes);
        return new Block(offset, metadata, bytes.length);
    }

    /**
     * Writes {@code table} to {@code location}, one record batch per {@link ArrowOptions#rows} rows: the stream write
     * of the one table under its schema. A table with no rows is a schema-only file (no batch, where {@link #bytes}
     * writes one empty batch). The schema is built before the file is created, so a LIST or MAP field with no child
     * creates nothing.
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
        return write(storage, location, table.schema(), Stream.of(Result.ok(table)));
    }

    /**
     * Writes {@code batches} to {@code location} as they arrive: each table sliced into record batches of at most
     * {@link ArrowOptions#rows} rows, a table with no rows adding none, so only one batch is held at a time. The schema
     * is {@code schema}, or the first table's when null; every table must match it exactly. With no rows at all the
     * file is schema-only. The stream is closed.
     *
     * @param storage  where to write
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
        final Open[] sink = new Open[1];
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
                    sink[0] = (Open) opened.value();
                }
                for (var start = 0L; start < table.size(); start += options.rows()) {
                    final var end = (int) Math.min(start + options.rows(), table.size());
                    final var written = sink[0].write(start == 0 && end == table.size() ? table
                            : table.slice((int) start, end));
                    if (!written.ok()) {
                        sink[0].abort();
                        return written;
                    }
                }
            }
            if (sink[0] == null) {
                if (schema == null) {
                    return Result.fail(Kind.INVALID, "writeBatches needs a schema when no tables are given");
                }
                final var opened = open(storage, location, schema);
                if (!opened.ok()) {
                    return opened.cast();
                }
                sink[0] = (Open) opened.value();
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
     * Starts a streaming write of files with {@code schema} at {@code location}.
     * Nothing is created until the first batch, or the close of a sink that received none.
     *
     * @param storage  where to write
     * @param location the file
     * @param schema   the schema of every batch
     * @return the sink, or the failure, with nothing created: INVALID for options that fail
     * {@link ArrowOptions#check} or a LIST or MAP field with no child
     */
    public Result<Sink, ErrorDetails> open(final Storage storage, final Location location, final Schema schema) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(schema, "schema");
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        final var formed = Forms.form(schema, "Arrow", true, false);
        if (!formed.ok()) {
            return formed.cast();
        }
        return Malformed.capture(() -> {
            final var head = new ByteArrayOutputStream();
            if (!options.stream()) {
                head.writeBytes(Frames.head());
            }
            Frames.message(head, Messages.schema(schema.fields()), new byte[0]);
            return new Open(storage, location, schema, head.toByteArray(), options);
        });
    }

    /**
     * The file of {@code table}, one record batch per {@link ArrowOptions#rows} rows, its buffers compressed with
     * {@link ArrowOptions#compression}, in the format of {@link ArrowOptions#stream}. A
     * table with no rows is written as one empty batch.
     *
     * @param table the table
     * @return the whole file, or the failure
     */
    public Result<byte[], ErrorDetails> bytes(final Table table) {
        Objects.requireNonNull(table, "table");
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        final var formed = Forms.form(table.schema(), "Arrow", true, false).then(_ -> Forms.fit(table, "Arrow"));
        if (!formed.ok()) {
            return formed.cast();
        }
        final var batches = new ArrayList<Table>();
        if (table.size() == 0) {
            batches.add(table);
        } else {
            for (var start = 0; start < table.size(); start += options.rows()) {
                batches.add(table.slice(start, (int) Math.min((long) start + options.rows(), table.size())));
            }
        }
        return Malformed.capture(() -> encode(table.schema(), batches, options));
    }

    /**
     * A streaming write: batches handed over one at a time, each written at once as one record batch, then
     * {@link #close}. The file is created on the first batch, or by {@link #close} when there is none; nothing is
     * visible until {@link #close}. A failure of {@link #write} or {@link #close} abandons the file.
     */
    public interface Sink {

        /**
         * Appends {@code batch} as one record batch, whatever its size.
         *
         * @param batch the rows, with the schema the sink was opened with
         * @return Ok, or an Err: INVALID for a batch whose fields differ in name, order or exact type (a wider type
         * is not narrowed), for a value the file cannot hold, or for a sink already closed or abandoned; LIMIT for
         * a STRING or BINARY column past its 32-bit offsets; or the storage's failure, which abandons the file.
         * A batch refused before any byte is written leaves the sink usable, so a later {@link #close} publishes
         * the batches written before it
         */
        Result<Void, ErrorDetails> write(Table batch);

        /**
         * Writes the footer, or the end-of-stream marker of a stream, and publishes the file; with no batch written,
         * the schema-only file, the bytes {@link ArrowWriter#write} writes for an empty table.
         *
         * @return Ok, also when already closed or after {@link #abort}, which write nothing more; or an Err (the
         * file is abandoned): INVALID for a sink a failed storage write abandoned, or the storage's failure
         */
        Result<Void, ErrorDetails> close();

        /**
         * Abandons the file, leaving the location as it was; does nothing after {@link #close} or when repeated.
         */
        void abort();
    }

    /**
     * A {@link Sink} over one file, created on its first batch.
     */
    private static final class Open implements Sink {

        private final Storage storage;
        private final Location location;
        private final Schema schema;
        /**
         * The magic of a file and the Schema message.
         */
        private final byte[] head;
        private final ArrowOptions options;
        private final List<Block> blocks = new ArrayList<>();
        /**
         * The file, from the first batch until closed or abandoned.
         */
        private Output output;
        private boolean closed;
        /**
         * Abandoned by {@link #abort}.
         */
        private boolean aborted;
        /**
         * Abandoned by a failed storage write.
         */
        private boolean failed;

        Open(final Storage storage, final Location location, final Schema schema, final byte[] head,
                final ArrowOptions options) {
            this.storage = storage;
            this.location = location;
            this.schema = schema;
            this.head = head;
            this.options = options;
        }

        @Override
        public Result<Void, ErrorDetails> write(final Table batch) {
            Objects.requireNonNull(batch, "batch");
            if (closed || aborted || failed) {
                return finished();
            }
            // Encoding is positional against the schema, so a reordered, renamed or wider batch would be stored
            // under the wrong field or truncated: it must match exactly. It is refused before anything is
            // written, so the sink stays usable.
            if (!schema.encodes(batch.schema())) {
                return Result.fail(Kind.INVALID, "Batch schema does not match the Arrow writer schema; every batch "
                        + "must have the same columns in the same order and EXACT type (a wider batch is not "
                        + "narrowed: declare the wider type when opening the writer)");
            }
            final var fits = Forms.fit(batch, "Arrow");
            if (!fits.ok()) {
                return fits;
            }
            // The batch is encoded whole before any byte is written, so a value it cannot hold leaves the file as
            // it was; only a failed storage write abandons it.
            final var out = new ByteArrayOutputStream();
            final var position = output == null ? head.length : output.position();
            final Result<Block, ErrorDetails> encoded = Malformed.capture(() -> batch(out, position, schema.fields(),
                    batch, options.compression()));
            if (!(encoded instanceof Ok<Block, ErrorDetails>(var block))) {
                return encoded.cast();
            }
            return run(() -> {
                start();
                Malformed.unwrap(output.write(out.toByteArray()));
                blocks.add(block);
            });
        }

        @Override
        public Result<Void, ErrorDetails> close() {
            // A second close, or one after abort, does nothing.
            if (closed || aborted) {
                return Result.ok(null);
            }
            if (failed) {
                return finished();
            }
            return run(() -> {
                // With no batch written the file is created here: the schema-only file.
                start();
                Malformed.unwrap(output.write(options.stream() ? Frames.end()
                        : Frames.tail(Messages.footer(schema.fields(), blocks))));
                Malformed.unwrap(output.commit());
                output = null;
                closed = true;
            });
        }

        @Override
        public void abort() {
            if (closed || aborted || failed) {
                return;
            }
            aborted = true;
            discard();
        }

        // Discards the file, once created.
        private void discard() {
            if (output != null) {
                output.abort();
                output = null;
            }
        }

        // Creates the file and writes its head, once.
        private void start() {
            if (output == null) {
                output = Malformed.unwrap(storage.create(location));
                Malformed.unwrap(output.write(head));
            }
        }

        private Result<Void, ErrorDetails> finished() {
            return Result.fail(Kind.INVALID, closed ? "The Arrow sink is closed" : "The Arrow sink was abandoned");
        }

        // Runs step, abandoning the file when it fails.
        private Result<Void, ErrorDetails> run(final Runnable step) {
            try {
                final Result<Void, ErrorDetails> result = Malformed.capture(() -> {
                    step.run();
                    return null;
                });
                if (!result.ok()) {
                    abandon();
                }
                return result;
            } catch (final RuntimeException error) {
                abandon();
                throw error;
            }
        }

        // Abandons the file after a failure.
        private void abandon() {
            failed = true;
            discard();
        }
    }
}

package org.libdbm.bigdata.sql.internal.spill;

import org.libdbm.bigdata.core.*;
import org.libdbm.bigdata.core.internal.Ids;
import org.libdbm.bigdata.core.internal.Key;
import org.libdbm.bigdata.sql.internal.Batch;
import org.libdbm.bigdata.sql.internal.MemoryManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.function.IntFunction;

/**
 * Batches appended to one spill file, then finished as a {@link Run}. The file, {@code spill-<token>} with the codec's
 * extension, is created on the first batch with rows, so a spill finished with none leaves no file. Each batch is
 * charged to the budget before it is written, at its in-memory size, and the charge is then reconciled with the bytes
 * the file grew by, so the budget follows the bytes on disk and the cap is never silently passed.
 *
 * <p>A failure (a charge past the cap, an I/O error) closes the spill: its file is deleted and its bytes are
 * released, and so does {@link #close} before {@link #finish}. Once finished, the file and its bytes belong to the
 * run.
 */
public final class Spill implements AutoCloseable {

    /**
     * The codec spills use unless told otherwise.
     */
    public static final Codec CODEC = new CoreCodec();
    // The most rows and bytes a batch is written as, so a reader holds one bounded batch of a run at a time.
    static final int ROWS = 8192;
    static final long BYTES = 1L << 20;
    private static final Logger LOGGER = LoggerFactory.getLogger(Spill.class);
    private final Path path;
    private final Schema schema;
    private final SpillBudget budget;
    private final Codec codec;
    // The batches not yet written, all of one set of column types, their rows and estimated bytes, held while the
    // memory manager in force has room for them.
    private final List<Batch> held = new ArrayList<>();
    private final MemoryManager.Reservation reservation = MemoryManager.reservation();
    private Codec.Writer writer;
    // The bytes charged and not yet released.
    private long bytes;
    private int rows;
    private long size;
    private boolean finished;
    private boolean closed;

    private Spill(final Path path, final Schema schema, final SpillBudget budget, final Codec codec) {
        this.path = path;
        this.schema = schema;
        this.budget = budget;
        this.codec = codec;
    }

    /**
     * A spill into a new file in {@code directory}, through the core codec. Nothing is created yet.
     *
     * @param directory the directory of the file: the session directory
     * @param schema    the schema of the batches, which the run gives back with every field nullable
     * @param budget    the budget the file is charged to
     * @return the spill
     */
    public static Spill open(final Path directory, final Schema schema, final SpillBudget budget) {
        return open(directory, schema, budget, CODEC);
    }

    /**
     * A spill into a new file in {@code directory}, through {@code codec}. Nothing is created yet.
     *
     * @param directory the directory of the file: the session directory
     * @param schema    the schema of the batches, which the run gives back with every field nullable
     * @param budget    the budget the file is charged to
     * @param codec     the format of the file
     * @return the spill
     */
    public static Spill open(final Path directory, final Schema schema, final SpillBudget budget,
                             final Codec codec) {
        Objects.requireNonNull(schema, "schema");
        Objects.requireNonNull(budget, "budget");
        return new Spill(directory.resolve("spill-" + Ids.token() + codec.extension()), nullable(schema), budget,
                codec);
    }

    /**
     * {@code schema} with every field nullable, its metadata kept: spilled intermediates may carry nulls in any column
     * across the stream, so a run's schema is all nullable.
     */
    private static Schema nullable(final Schema schema) {
        if (schema.fields().stream().allMatch(Field::nullable)) {
            return schema;
        }
        return new Schema(schema.fields().stream().map(field -> field.withNullable(true)).toList(), schema.metadata());
    }

    /**
     * Route the rows of {@code batch} to {@code spills} by the hash of each row's key, so rows with equal keys go to
     * one spill and each partition can be finished on its own: the one router of the aggregate,
     * join and set-operation spills. {@code salt} spreads keys that shared a partition when it is partitioned again.
     *
     * @param batch  the rows
     * @param spills the partitions
     * @param key    the key of a row, compared as {@link Key} compares parts
     * @param salt   0, or the depth of a re-partition
     * @param schema the schema each routed batch carries
     * @return Ok, or the first Err of an {@link #add}
     */
    public static Result<Void, ErrorDetails> route(final Batch batch, final List<Spill> spills,
                                                   final IntFunction<Object> key, final int salt, final Schema schema) {
        final var parts = new int[batch.rows()];
        final var counts = new int[spills.size()];
        for (var row = 0; row < batch.rows(); row++) {
            parts[row] = Key.partition(key.apply(row), spills.size(), salt, null);
            counts[parts[row]]++;
        }
        // A counting scatter: each partition's rows in one array at offsets a prefix sum gives, in O(N + P), rather
        // than a scan of every row for every partition, O(N P).
        final var starts = new int[spills.size() + 1];
        for (var part = 0; part < spills.size(); part++) {
            starts[part + 1] = starts[part] + counts[part];
        }
        final var order = new int[parts.length];
        final var next = Arrays.copyOf(starts, spills.size());
        for (var row = 0; row < parts.length; row++) {
            order[next[parts[row]]++] = row;
        }
        for (var part = 0; part < spills.size(); part++) {
            if (counts[part] == 0) {
                continue;
            }
            final var indices = Arrays.copyOfRange(order, starts[part], starts[part + 1]);
            final var added = spills.get(part).add(new Batch(batch.gather(indices).columns(), schema,
                    indices.length));
            if (!added.ok()) {
                return added;
            }
        }
        return Result.ok(null);
    }

    /**
     * Whether {@code a} and {@code b} have the same column types, so one batch holds both.
     */
    private static boolean same(final Batch a, final Batch b) {
        for (var i = 0; i < a.columns().size(); i++) {
            if (a.columns().get(i).type() != b.columns().get(i).type()) {
                return false;
            }
        }
        return true;
    }

    /**
     * The spill file, which exists once a batch with rows is added.
     *
     * @return the path
     */
    public Path path() {
        return path;
    }

    /**
     * The schema of the batches, every field nullable.
     *
     * @return the schema
     */
    public Schema schema() {
        return schema;
    }

    /**
     * Append {@code batch}; a batch with no rows is skipped, and one past 8,192 rows or 1 MiB is written in slices
     * within them. Small batches (a router's pieces) of the same column types are held and written as one, up to those
     * bounds, while the memory manager in force has room for them. Refreshes the session's live marker. Throws
     * {@link IllegalStateException} once the spill is finished or closed.
     *
     * @param batch the rows, with one column per field of the schema
     * @return Ok, or an Err of kind LIMIT when the budget's cap would be passed, or the codec's Err; either way the
     * spill is then closed
     */
    public Result<Void, ErrorDetails> add(final Batch batch) {
        if (finished || closed) {
            throw new IllegalStateException("Spill \"" + path + "\" is " + (finished ? "finished" : "closed"));
        }
        final var rows = batch.rows();
        if (rows == 0) {
            return Result.ok(null);
        }
        final var step = (int) Math.max(1, Math.min(ROWS, rows * BYTES / Math.max(1, batch.memory())));
        if (step >= rows) {
            return hold(batch);
        }
        for (var start = 0; start < rows; start += step) {
            final var held = hold(batch.slice(start, Math.min(rows, start + step)));
            if (!held.ok()) {
                return held;
            }
        }
        return Result.ok(null);
    }

    /**
     * Hold {@code batch}, of at least one row and within the bounds, writing what is held when it must go.
     */
    private Result<Void, ErrorDetails> hold(final Batch batch) {
        Session.touch(path.getParent());
        // Charged before writing, so a spill past the cap fails before the file grows.
        final var estimate = batch.memory();
        final var charged = budget.charge(estimate);
        if (!charged.ok()) {
            return failed(charged);
        }
        bytes += estimate;
        // The file is there from the first batch.
        if (writer == null) {
            final var opened = codec.writer(path);
            if (!(opened instanceof Ok<Codec.Writer, ErrorDetails>(var value))) {
                return failed(opened.cast());
            }
            writer = value;
        }
        if (!held.isEmpty() && (!same(held.getFirst(), batch) || rows + batch.rows() > ROWS
                || size + estimate > BYTES)) {
            final var written = write();
            if (!written.ok()) {
                return written;
            }
        }
        held.add(batch);
        rows += batch.rows();
        size += estimate;
        // Past what the memory manager gives, the batches and the codec's buffer go to the file now.
        final var kept = reservation.within(estimate);
        if (!kept || rows >= ROWS || size >= BYTES) {
            final var written = write();
            if (!written.ok()) {
                return written;
            }
        }
        if (!kept) {
            final var flushed = writer.flush();
            if (!flushed.ok()) {
                return failed(flushed);
            }
        }
        return Result.ok(null);
    }

    /**
     * Write the held batches as one batch of the file, the budget adjusted from their estimate to its bytes.
     */
    private Result<Void, ErrorDetails> write() {
        if (held.isEmpty()) {
            return Result.ok(null);
        }
        final Batch batch;
        if (held.size() == 1) {
            batch = held.getFirst();
        } else {
            // Under the spill's schema, every field nullable, as one piece's may say a field holds no NULL.
            final var joined = Batch.concat(held, schema);
            if (!(joined instanceof Ok<Batch, ErrorDetails>(var value))) {
                return failed(joined.cast());
            }
            batch = value;
        }
        final var estimate = size;
        held.clear();
        rows = 0;
        size = 0;
        reservation.release();
        final var written = writer.write(batch);
        if (!(written instanceof Ok<Long, ErrorDetails>(var length))) {
            return failed(written.cast());
        }
        final var adjusted = budget.adjust(length - estimate);
        if (!adjusted.ok()) {
            return failed(adjusted);
        }
        bytes += length - estimate;
        return Result.ok(null);
    }

    /**
     * Finish the file and hand it, and its bytes, to a run. A spill with no rows gives a run with no file. Throws
     * {@link IllegalStateException} once the spill is finished or closed.
     *
     * @return the run, or the codec's Err, the spill then closed
     */
    public Result<Run, ErrorDetails> finish() {
        if (finished || closed) {
            throw new IllegalStateException("Spill \"" + path + "\" is " + (finished ? "finished" : "closed"));
        }
        if (writer != null) {
            final var written = write();
            if (!written.ok()) {
                return written.cast();
            }
            final var done = writer.finish();
            if (!done.ok()) {
                return failed(done.cast());
            }
        }
        finished = true;
        reservation.release();
        return Result.ok(new Run(path, schema, writer != null, budget, bytes, codec));
    }

    /**
     * Close the spill without finishing it. The file is closed and deleted and its bytes are
     * released. Idempotent, and a no-op once finished.
     */
    @Override
    public void close() {
        if (finished || closed) {
            return;
        }
        closed = true;
        held.clear();
        reservation.release();
        if (writer != null) {
            writer.close();
        }
        try {
            Files.deleteIfExists(path);
        } catch (final IOException error) {
            LOGGER.warn("Failed to delete spill file {}", path, error);
        }
        budget.release(bytes);
        bytes = 0;
    }

    private <T> Result<T, ErrorDetails> failed(final Result<T, ErrorDetails> failure) {
        close();
        return failure;
    }
}

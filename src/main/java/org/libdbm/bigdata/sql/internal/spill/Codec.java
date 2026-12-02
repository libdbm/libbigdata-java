package org.libdbm.bigdata.sql.internal.spill;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Result;
import org.libdbm.bigdata.core.Schema;
import org.libdbm.bigdata.sql.internal.Batch;

import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Optional;

/**
 * How a spill file holds batches: written one batch at a time and read back one batch at a time, so neither side
 * holds more than a batch. {@link CoreCodec} is the first, the core columns' own buffers; Parquet or Arrow may be
 * added with those modules.
 */
public interface Codec {

    /**
     * The extension of the files this codec writes, with its dot.
     *
     * @return the extension
     */
    String extension();

    /**
     * A writer creating the file at {@code path}.
     *
     * @param path the file, which must not exist; its directory must
     * @return the writer, or an Err of kind IO when the file cannot be created
     */
    Result<Writer, ErrorDetails> writer(Path path);

    /**
     * A reader of the file at {@code path}, its batches carrying {@code schema}. The file must hold exactly the
     * {@code bytes} its writer gave: one that ends before them, or runs past them, reads as CORRUPT.
     *
     * @param path   a file this codec wrote and finished
     * @param schema the schema the batches were written with
     * @param bytes  the bytes its writer wrote, the sum of each {@link Writer#write}
     * @return the reader, or an Err of kind IO when the file cannot be opened
     */
    Result<Reader, ErrorDetails> reader(Path path, Schema schema, long bytes);

    /**
     * Appends batches to one file.
     */
    interface Writer extends AutoCloseable {

        /**
         * Append {@code batch}, which may be held in the writer's buffer until {@link #flush} or {@link #finish}.
         *
         * @param batch the rows
         * @return the bytes the file grows by, or an Err of kind IO, or UNSUPPORTED for a value the codec cannot hold
         */
        Result<Long, ErrorDetails> write(Batch batch);

        /**
         * Write what the writer holds to the file.
         *
         * @return Ok, or an Err of kind IO
         */
        Result<Void, ErrorDetails> flush();

        /**
         * Flush and close the file, leaving it complete.
         *
         * @return Ok, or an Err of kind IO
         */
        Result<Void, ErrorDetails> finish();

        /**
         * Close the file without finishing it. Idempotent, and a no-op after {@link #finish}.
         */
        @Override
        void close();
    }

    /**
     * Reads a file's batches back in the order they were written.
     */
    interface Reader extends AutoCloseable {

        /**
         * A reader of {@code batches} held in memory, in order: rows held for a second read that did not spill.
         *
         * @param batches the batches, copied
         * @return the reader, giving no more batches once closed
         */
        static Reader of(final List<Batch> batches) {
            final var pending = new ArrayDeque<>(batches);
            return new Reader() {
                @Override
                public Result<Optional<Batch>, ErrorDetails> next() {
                    return Result.ok(Optional.ofNullable(pending.poll()));
                }

                @Override
                public void close() {
                    pending.clear();
                }
            };
        }

        /**
         * The next batch.
         *
         * @return the batch, empty at the end of the file, or an Err of kind CORRUPT for a truncated or damaged
         * file, or IO
         */
        Result<Optional<Batch>, ErrorDetails> next();

        /**
         * Close the file. Idempotent.
         */
        @Override
        void close();
    }
}

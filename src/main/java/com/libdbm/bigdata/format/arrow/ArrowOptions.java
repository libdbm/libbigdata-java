package com.libdbm.bigdata.format.arrow;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.scan.Sink;
import com.libdbm.bigdata.scan.Source;

import java.util.Objects;

/**
 * How Arrow IPC data is written. Reading takes no options of its own: the caps, projection and filter come from the
 * scan options, and the reader finds the format by its magic. Build options with {@link #builder}, and derive them with
 * {@link #toBuilder}. Options out of range are built, and {@link #check} reports them; every writer and reader entry
 * point returns that Err before touching a file.
 *
 * <p>As a frame, {@code DataFrame.read} reads an Arrow IPC file or stream lazily, the format found by its magic; these
 * options are the writer's, checked but not otherwise used to read. The footer, or a stream's Schema message, is read
 * at the call, so a missing or malformed file, or an unknown column in the scan's projection, is an Err then, and the
 * record batches are read when a terminal runs, decoding only the projection's columns, a later {@code select}
 * narrowing them. A stream is as lazy as a file. A record batch larger than the scan's {@code maxBytes} is refused
 * before it is read. Arrow has no statistics, so the filter prunes nothing (every row comes back), and a filtered
 * column the file lacks is INVALID when the frame runs. Its limit keeps the first rows. {@code DataFrame.batches} reads
 * one frame per record batch, a batch of more than the size sliced, as {@link ArrowReader#batches} reads it, the scan's
 * {@code maxBytes} the largest record batch read and its {@code maxRows} not applied.
 *
 * <p>{@code DataFrame.write} writes one record batch per {@link #rows} rows, compressed as these options say; the file
 * is published only once it is complete. The format is the extension's: a {@code .arrows} location is written in the
 * stream format and a {@code .arrow} or {@code .feather} location in the file format, whatever {@link #stream} says,
 * which chooses for any other extension. In the file format the result is executed under the write's caps first, so it
 * is held whole. In the stream format the result is streamed batch by batch through an {@link ArrowWriter.Sink}, so no
 * cap applies and one batch is held at a time. A stream of frames is written batch by batch in either format.
 *
 * @param stream      whether the IPC stream format is written rather than the file format
 * @param rows        the rows per record batch written, at least 1
 * @param compression the body compression record batches are written with
 */
public record ArrowOptions(boolean stream, int rows, ArrowCompression compression) implements Source, Sink<Void> {

    /**
     * Throws {@link NullPointerException} for a missing compression.
     *
     * @param stream      whether the IPC stream format is written
     * @param rows        the rows per record batch written
     * @param compression the body compression record batches are written with
     */
    public ArrowOptions {
        Objects.requireNonNull(compression, "compression");
    }

    /**
     * The defaults.
     *
     * @return the default options
     */
    public static ArrowOptions defaults() {
        return builder().build();
    }

    /**
     * A builder starting from the defaults.
     *
     * @return the builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Whether every option is in range: {@link #rows} at least 1.
     *
     * @return Ok, or an Err of kind INVALID naming the option out of range and its value
     */
    public Result<Void, ErrorDetails> check() {
        if (rows < 1) {
            return Result.fail(Kind.INVALID, "ArrowOptions.rows must be at least 1 (got " + rows + ")");
        }
        return Result.ok(null);
    }

    /**
     * A builder starting from these options.
     *
     * @return the builder
     */
    public Builder toBuilder() {
        final var builder = new Builder();

        builder.stream = stream;
        builder.rows = rows;
        builder.compression = compression;
        return builder;
    }

    /**
     * Builds {@link ArrowOptions}.
     */
    public static final class Builder {

        private boolean stream = false;
        // The default record batch size.
        private int rows = 65_536;
        private ArrowCompression compression = ArrowCompression.NONE;

        private Builder() {
        }

        /**
         * Sets {@link ArrowOptions#stream}.
         *
         * @param value whether the IPC stream format is written rather than the file format
         * @return this builder
         */
        public Builder stream(final boolean value) {
            stream = value;
            return this;
        }

        /**
         * Sets {@link ArrowOptions#rows}.
         *
         * @param value the rows per record batch written
         * @return this builder
         */
        public Builder rows(final int value) {
            rows = value;
            return this;
        }

        /**
         * Sets {@link ArrowOptions#compression}.
         *
         * @param value the body compression record batches are written with
         * @return this builder
         */
        public Builder compression(final ArrowCompression value) {
            compression = value;
            return this;
        }

        /**
         * The options.
         *
         * @return the options as set
         */
        public ArrowOptions build() {
            return new ArrowOptions(stream, rows, compression);
        }
    }
}

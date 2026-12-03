package com.libdbm.bigdata.format.avro;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.scan.Sink;
import com.libdbm.bigdata.scan.Source;

import java.util.Objects;

/**
 * How Avro object container files are read and written. Build options with {@link #builder}.
 * Options out of range are built, and {@link #check} reports them; every reader and writer entry point returns that
 * Err before reading or writing anything.
 *
 * <p>As a frame, {@code DataFrame.read} reads an Avro file lazily, as a Parquet file is read: the header
 * is read at the call, so a missing or malformed file, or an unknown column in the scan's projection, is an Err then,
 * and the file is scanned when a terminal runs, decoding only the projection's columns. Avro has no statistics, so the
 * scan's filter prunes nothing (every record comes back), and a filtered column the file lacks is INVALID when the
 * frame runs. Its limit keeps the first rows. {@code DataFrame.batches} reads as {@link AvroReader#batches} does, an
 * unknown projected or filtered column INVALID, the stream's only element.
 *
 * <p>{@code DataFrame.write} streams a frame's result batch by batch through an
 * {@link AvroWriter.Sink} in blocks of {@link #rows} records, so no result cap applies and one batch is held at a
 * time, as the Parquet write streams; an empty result is a file of the header alone. The file is published only once
 * it is complete.
 *
 * @param records    the most records a read materializes, or null for no cap
 * @param bytes      the most decompressed block bytes a read materializes, or null for no cap
 * @param compressed the most compressed block bytes a read of a file takes in, or null for no cap
 * @param codec      the codec blocks are written with
 * @param rows       the most records in a block written, at least 1 (10,000 by default); a block also
 *                   closes at 1 MiB of encoded records
 */
public record AvroOptions(Long records, Long bytes, Long compressed, AvroCodec codec, int rows)
        implements
            Source,
            Sink<Void> {

    /**
     * Throws {@link NullPointerException} for a missing codec.
     *
     * @param records    the most records a read materializes, or null
     * @param bytes      the most decompressed block bytes a read materializes, or null
     * @param compressed the most compressed block bytes a read takes in, or null
     * @param codec      the codec blocks are written with
     * @param rows       the most records in a block written
     */
    public AvroOptions {
        Objects.requireNonNull(codec, "codec");
    }

    private static Result<Void, ErrorDetails> negative(final String name, final long value) {
        return Result.fail(Kind.INVALID, "AvroOptions." + name + " must not be negative (got " + value + ")");
    }

    /**
     * The defaults.
     *
     * @return the default options
     */
    public static AvroOptions defaults() {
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
     * Whether every option is in range: each cap null or at least 0, and {@link #rows} at least 1.
     *
     * @return Ok, or an Err of kind INVALID naming the first option out of range and its value
     */
    public Result<Void, ErrorDetails> check() {
        if (records != null && records < 0) {
            return negative("records", records);
        }
        if (bytes != null && bytes < 0) {
            return negative("bytes", bytes);
        }
        if (compressed != null && compressed < 0) {
            return negative("compressed", compressed);
        }
        if (rows < 1) {
            return Result.fail(Kind.INVALID, "AvroOptions.rows must be at least 1 (got " + rows + ")");
        }
        return Result.ok(null);
    }

    /**
     * Builds {@link AvroOptions}.
     */
    public static final class Builder {

        // The materialization caps of Limits.
        private Long records = Limits.ROWS;
        private Long bytes = Limits.BYTES;
        private Long compressed = Limits.BYTES;
        private AvroCodec codec = AvroCodec.DEFLATE;
        private int rows = 10_000;

        private Builder() {
        }

        /**
         * Sets {@link AvroOptions#records}.
         *
         * @param value the most records a read materializes, or null for no cap
         * @return this builder
         */
        public Builder records(final Long value) {
            records = value;
            return this;
        }

        /**
         * Sets {@link AvroOptions#bytes}.
         *
         * @param value the most decompressed block bytes a read materializes, or null for no cap
         * @return this builder
         */
        public Builder bytes(final Long value) {
            bytes = value;
            return this;
        }

        /**
         * Sets {@link AvroOptions#compressed}.
         *
         * @param value the most compressed block bytes a read of a file takes in, or null for no cap
         * @return this builder
         */
        public Builder compressed(final Long value) {
            compressed = value;
            return this;
        }

        /**
         * Sets {@link AvroOptions#codec}.
         *
         * @param value the codec blocks are written with
         * @return this builder
         */
        public Builder codec(final AvroCodec value) {
            codec = value;
            return this;
        }

        /**
         * Sets {@link AvroOptions#rows}.
         *
         * @param value the most records in a block written
         * @return this builder
         */
        public Builder rows(final int value) {
            rows = value;
            return this;
        }

        /**
         * The options.
         *
         * @return the options as set
         */
        public AvroOptions build() {
            return new AvroOptions(records, bytes, compressed, codec, rows);
        }
    }
}

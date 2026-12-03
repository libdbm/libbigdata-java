package com.libdbm.bigdata.format.dataset;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.scan.Formats;
import com.libdbm.bigdata.scan.Source;

import java.util.Objects;
import java.util.ServiceConfigurationError;
import java.util.function.Supplier;

/**
 * How a dataset is read: the parameters the scan options do not carry, in one record. The caps, projection, filter
 * and limit of a read come from the scan options. Build
 * options with {@link #builder}. Options out of range are built, and {@link #check} reports them; every reader entry
 * point returns that Err before touching storage.
 *
 * <p>As a frame, {@code DataFrame.read} reads a dataset (a file, a directory or prefix, or a glob) lazily as one
 * table: the dataset is listed and its unified schema read from the files' metadata at
 * the call, so a missing location, conflicting column types across files, a table below the location or an unknown
 * column in the scan's projection is an Err then, and the files are scanned when a terminal runs: the scan's filter
 * and a later filter skip files by their partition values and row groups by their statistics (a group kept comes back
 * whole), and only the projected columns, or a later {@code select}'s, are read. The listing and the schema found at
 * the call are kept, as a Delta frame keeps its version: a file added later is not seen by the frame, and a terminal
 * opens each kept file once, with no listing and no stat. Its {@code count()} adds the files' footer counts when no
 * filter or one on partition columns alone applies, reading no column data. A {@link #concurrency} above 1 with both
 * caps of the scan off reads the dataset at the call, its files in parallel, as {@link DatasetReader#read} does, as
 * does a dataset with no file or no column. Its limit keeps the first rows. {@code DataFrame.batches} reads it in
 * batches, each batch conformed to the unified schema, as {@link DatasetReader#batches} reads it.
 *
 * @param concurrency how many files are read at once, from 1 to {@link #CONCURRENCY} (64); the footer pass, which reads
 *                    only the files' schemas, runs at least {@code DatasetReader}'s 16 at once whatever this is (a pruned read of
 *                    400 files at 3 ms a read takes 1.8 s serially)
 * @param schema      the schema a streaming read is pinned to, skipping the schema pass, or null to unify the files'
 *                    schemas
 * @param formats     the registry whose formats read the files and place a table, or null for {@link
 *                    Formats#installed()}, the default, found when first used (not when this class is loaded, so a
 *                    provider that fails to load is an Err of {@link #check}); a file of an extension no format of it reads is
 *                    not listed
 * @param ahead       the bytes of batches, by {@code Table.memory()}, a streamed read holds read ahead for each file it
 *                    reads at once, from 1 to {@link #CEILING} (256 MiB); {@link #AHEAD} (32 MiB) by default. Above a {@code
 *                    concurrency} of 1 the files in flight share one budget of {@code concurrency} times {@code ahead}, so a
 *                    stream holds about that much of batches (one more queued a file, and one in each file's reader's hand)
 *                    whatever the files' sizes. The
 *                    files' rows are taken in order, so a file past the first decodes in parallel only as far as the budget
 *                    lets it: a larger setting buys speed on large files with heap. Measured on 8 files of 2,000,000 rows
 *                    (about 100 MB of batches each) at a {@code concurrency} of 8 (BENCHMARKS.md): 32 MiB
 *                    reads them in 590 to 674 ms in 366 MB of heap, 64 MiB in 444 to 490 ms in 621 MB, and 96 MiB in 389 to 408
 *                    ms in 757 MB, against 393 to 484 ms in 860 MB when each file is read whole and 1 s at a {@code
 *                    concurrency} of 1. Files whose batches fit the budget are read in parallel at any setting
 * @param footers     the bytes of the footers a reader keeps once read, at least 0; {@link #FOOTERS} (64 MiB) by
 *                    default, 0 for none. A reader keeps each file's scan and schema by its location and its listed length, the
 *                    least recently used dropped first, so a read, stream, count or frame over the same reader reads no footer
 *                    again. Each is charged an estimate of its heap: a Parquet
 *                    footer's tail bytes (up to 64 KiB) and its decoded metadata (128 bytes a schema element, 96 a row group,
 *                    400 a column chunk and its statistics' bytes), and 64 bytes plus 96 a field for the schema. A file
 *                    rewritten to the same length is not told apart
 */
public record DatasetOptions(int concurrency, Schema schema, Formats formats, long ahead, long footers)
        implements
            Source {

    /**
     * The default {@link #ahead}: 32 MiB of batches a file in flight.
     */
    public static final long AHEAD = 32L << 20;

    /**
     * The default {@link #footers}: 64 MiB, about a thousand Parquet footers with full tails, as Iceberg's cache.
     */
    public static final long FOOTERS = 64L << 20;

    /**
     * The most {@link #concurrency}: each file read at once holds an open input, a file descriptor on local
     * storage, where macOS allows 256 a process by default, shared with the JVM's own files, spill files and the
     * caller's; and an S3 storage sends at most its {@code S3Options.connections} (64 by default) requests at once,
     * so more files at once only queue for them. {@code concurrency(1000)} would open 1,000 files.
     */
    public static final int CONCURRENCY = 64;

    /**
     * The most {@link #ahead}: 256 MiB of batches a file, so a stream's read-ahead holds at most {@link
     * #CONCURRENCY} times this, 16 GiB. 96 MiB already reads files of about 100 MB
     * of batches nearly as fast as reading each whole (BENCHMARKS.md), so this leaves room for files about two and
     * a half times larger.
     */
    public static final long CEILING = 256L << 20;

    /**
     * The registry {@code loader} loads, a provider that fails to load an Err.
     *
     * @param loader loads the registry, as {@link Formats#installed()} does
     * @return the registry, or an Err of kind INVALID ({@code The installed formats cannot be loaded: <reason>})
     */
    static Result<Formats, ErrorDetails> load(final Supplier<Formats> loader) {
        try {
            return Result.ok(loader.get());
        } catch (final ServiceConfigurationError error) {
            return Result.fail(Kind.INVALID, "The installed formats cannot be loaded: " + error.getMessage());
        }
    }

    /**
     * The defaults.
     *
     * @return the default options: serial, no pinned schema, and the installed registry, with {@link #AHEAD} and
     * {@link #FOOTERS}
     */
    public static DatasetOptions defaults() {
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
     * The registry of these options: {@link #formats} as given, or the installed one, found when first used. Throws
     * {@link ServiceConfigurationError} for a provider that fails to load, which {@link #check} reports as an Err; a
     * reader asks for it only after {@link #check} is Ok.
     *
     * @return the registry
     */
    @Override
    public Formats formats() {
        return formats != null ? formats : Formats.installed();
    }

    /**
     * Whether every option is in range: {@link #concurrency} from 1 to {@link #CONCURRENCY}, {@link #ahead} from 1
     * to {@link #CEILING}, {@link #footers} at least 0; and whether the installed registry loads, when it is the
     * one.
     *
     * @return Ok, or an Err of kind INVALID naming the option out of range and its value, or ({@code The installed
     * formats cannot be loaded: <reason>}) for a format provider that fails to load
     */
    public Result<Void, ErrorDetails> check() {
        if (concurrency < 1) {
            return Result.fail(Kind.INVALID, "DatasetOptions.concurrency must be at least 1 (got " + concurrency + ")");
        }
        if (concurrency > CONCURRENCY) {
            return Result.fail(Kind.INVALID, "DatasetOptions.concurrency must be at most " + CONCURRENCY + " (got "
                    + concurrency + ")");
        }
        if (ahead < 1) {
            return Result.fail(Kind.INVALID, "DatasetOptions.ahead must be at least 1 (got " + ahead + ")");
        }
        if (ahead > CEILING) {
            return Result.fail(Kind.INVALID, "DatasetOptions.ahead must be at most " + CEILING + " (got " + ahead
                    + ")");
        }
        if (footers < 0) {
            return Result.fail(Kind.INVALID, "DatasetOptions.footers must be at least 0 (got " + footers + ")");
        }
        return formats != null ? Result.ok(null) : load(Formats::installed).map(ignored -> null);
    }

    /**
     * Builds {@link DatasetOptions}.
     */
    public static final class Builder {

        private int concurrency = 1;
        private Schema schema = null;
        private Formats formats;
        private long ahead = AHEAD;
        private long footers = FOOTERS;

        private Builder() {
        }

        /**
         * Sets {@link DatasetOptions#concurrency}.
         *
         * @param value how many files are read at once
         * @return this builder
         */
        public Builder concurrency(final int value) {
            concurrency = value;
            return this;
        }

        /**
         * Sets {@link DatasetOptions#schema}.
         *
         * @param value the schema a streaming read is pinned to, or null
         * @return this builder
         */
        public Builder schema(final Schema value) {
            schema = value;
            return this;
        }

        /**
         * Sets {@link DatasetOptions#formats} (the registry injectable, as a test or an application with its
         * own formats needs).
         *
         * @param value the registry; throws {@link NullPointerException} when null
         * @return this builder
         */
        public Builder formats(final Formats value) {
            formats = Objects.requireNonNull(value, "formats");
            return this;
        }

        /**
         * Sets {@link DatasetOptions#ahead} (the read-ahead's memory against its speed on large files).
         *
         * @param value the bytes of batches read ahead for each file in flight
         * @return this builder
         */
        public Builder ahead(final long value) {
            ahead = value;
            return this;
        }

        /**
         * Sets {@link DatasetOptions#footers} (the footer cache's bound).
         *
         * @param value the bytes of footers a reader keeps, 0 for none
         * @return this builder
         */
        public Builder footers(final long value) {
            footers = value;
            return this;
        }

        /**
         * The options.
         *
         * @return the options as set
         */
        public DatasetOptions build() {
            return new DatasetOptions(concurrency, schema, formats, ahead, footers);
        }
    }
}

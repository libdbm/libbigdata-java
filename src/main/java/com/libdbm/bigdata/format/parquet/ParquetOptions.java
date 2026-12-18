package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.format.parquet.internal.schema.Converter;
import com.libdbm.bigdata.scan.Sink;
import com.libdbm.bigdata.scan.Source;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * How Parquet is read and written. The columns, filter and caps of a read come from the scan options, as for CSV and
 * JSON. Build options with {@link #builder}, and derive them with
 * {@link #toBuilder}. Options out of range are built, and {@link #check} reports them; every reader and writer entry
 * point returns that Err before touching a file.
 *
 * <p>As a frame, {@code DataFrame.read} reads a Parquet file lazily: the footer is read
 * at the call, so a missing or malformed file, or an unknown column in the scan's projection, is an Err then, and the
 * file is scanned when a terminal runs: the scan's filter prunes the row groups whose statistics prove no row matches
 * (a row group kept comes back whole), only the projection's columns are decoded, and a later filter and projection
 * prune row groups and columns the same way. Its limit keeps the first rows. {@code DataFrame.batches} reads page by
 * page, so a batch holds about one page of each column, as {@link ParquetReader#batches} reads it.
 *
 * <p>{@code DataFrame.write} streams a frame's result batch by batch into row groups, so no result cap applies and at
 * most one row group is held; the file is published only once it is complete.
 *
 * @param optional    whether a projected name the file lacks is passed over rather than INVALID: for a reader asking for
 *                    the columns a format allows, any of which a file may hold
 * @param verify      whether page checksums are verified when present
 * @param tolerate    whether a page that declares more values than it stores is read best-effort, rather than CORRUPT
 * @param page        the most bytes a page may hold, compressed and decompressed, at least 1
 * @param concurrency how many row groups a read decodes at once, at least 1
 * @param version     the metadata version written, 1 or 2
 * @param rows        the rows per row group written, at least 1
 * @param compression the codec pages are written with
 * @param statistics  whether column statistics are written
 * @param checksums   whether page checksums are written
 * @param creator     the {@code created_by} text written, or null for the library's own
 * @param blooms      the columns, by their dotted paths, a bloom filter is written for in each row group, sized for a 1%
 *                    false-positive rate from the group's distinct values, at most 1 MiB; none by default
 * @param indexes     whether page indexes (each page's min, max and NULL count, and where each page is) are written
 *                    for every column, after the row groups; on by default
 * @param metadata    the pairs written into the footer's key/value metadata after the writer's own; none by default.
 *                    A key the writer sets ({@code writer}, {@code writer.version}, {@code libbigdata.interval}) is
 *                    INVALID
 * @param gap         the most bytes between two column chunks of a row group read whose ranges are read as one storage
 *                    read, 64 KiB by default; 0 merges only touching chunks, and -1 reads each chunk by itself
 * @param span        the most bytes one merged read holds, 64 MiB by default; a chunk is merged only when it would
 *                    also be read whole by itself
 * @param split       the estimated bytes at which the writer starts a new data page, 1 MiB by default, at least 1: a
 *                    PLAIN or DELTA page holds values up to that many PLAIN bytes, and at most {@code split / 8} of
 *                    them, and a dictionary-encoded column's page holds indices up to that many packed bytes, at least
 *                    one bit each; a repeated column's page then runs on to the next record's start. Smaller pages let
 *                    a page index skip more of a chunk, for more pages and bigger indexes
 * @param level       the ZSTD level pages are written at, 1 to 22, 3 by default; other codecs ignore it
 * @param sorting     the order the rows are written in, recorded in each row group; none by default. Each column must
 *                    be a leaf of the file, or the write is INVALID
 */
public record ParquetOptions(boolean optional, boolean verify, boolean tolerate, long page, int concurrency,
        int version, int rows, ParquetCompression compression, boolean statistics,
        boolean checksums, String creator,
        Set<String> blooms, boolean indexes, Map<String, String> metadata, long gap,
        long span, long split, int level, List<ParquetSort> sorting)
        implements
            Source,
            Sink<Void> {

    /**
     * The footer keys the writer sets itself.
     */
    private static final Set<String> KEYS = Set.of("writer", "writer.version", Converter.INTERVALS);

    /**
     * The default ZSTD level.
     */
    private static final int LEVEL = 3;

    /**
     * Throws {@link NullPointerException} for a missing compression.
     *
     * @param optional    whether a projected name the file lacks is passed over
     * @param verify      whether page checksums are verified
     * @param tolerate    whether a truncated page is read best-effort
     * @param page        the most bytes a page may hold
     * @param concurrency how many row groups a read decodes at once
     * @param version     the metadata version written
     * @param rows        the rows per row group written
     * @param compression the codec pages are written with
     * @param statistics  whether column statistics are written
     * @param checksums   whether page checksums are written
     * @param creator     the {@code created_by} text written, or null
     * @param blooms      the columns a bloom filter is written for, copied; null for none
     * @param indexes     whether page indexes are written
     * @param metadata    the footer pairs written, copied; null for none
     * @param gap         the most bytes between chunks read as one
     * @param span        the most bytes one merged read holds
     * @param split       the estimated bytes at which a new data page starts
     * @param level       the ZSTD level
     * @param sorting     the order the rows are written in, copied; null for none
     */
    public ParquetOptions {
        Objects.requireNonNull(compression, "compression");
        blooms = blooms == null ? Set.of() : Set.copyOf(blooms);
        metadata = metadata == null ? Map.of() : Map.copyOf(metadata);
        sorting = sorting == null ? List.of() : List.copyOf(sorting);
    }

    /**
     * The options of 1.0, at the default ZSTD level and with no sort order.
     *
     * @param optional    whether a projected name the file lacks is passed over
     * @param verify      whether page checksums are verified
     * @param tolerate    whether a truncated page is read best-effort
     * @param page        the most bytes a page may hold
     * @param concurrency how many row groups a read decodes at once
     * @param version     the metadata version written
     * @param rows        the rows per row group written
     * @param compression the codec pages are written with
     * @param statistics  whether column statistics are written
     * @param checksums   whether page checksums are written
     * @param creator     the {@code created_by} text written, or null
     * @param blooms      the columns a bloom filter is written for, copied; null for none
     * @param indexes     whether page indexes are written
     * @param metadata    the footer pairs written, copied; null for none
     * @param gap         the most bytes between chunks read as one
     * @param span        the most bytes one merged read holds
     * @param split       the estimated bytes at which a new data page starts
     */
    public ParquetOptions(final boolean optional, final boolean verify, final boolean tolerate, final long page,
            final int concurrency, final int version, final int rows, final ParquetCompression compression,
            final boolean statistics, final boolean checksums, final String creator, final Set<String> blooms,
            final boolean indexes, final Map<String, String> metadata, final long gap, final long span,
            final long split) {
        this(optional, verify, tolerate, page, concurrency, version, rows, compression, statistics, checksums, creator,
                blooms, indexes, metadata, gap, span, split, LEVEL, null);
    }

    /**
     * Whether {@code key} is one of the footer keys the writer sets itself, which no caller's pair may set.
     */
    static boolean reserved(final String key) {
        return KEYS.contains(key);
    }

    private static Result<Void, ErrorDetails> least(final String name, final long value) {
        return Result.fail(Kind.INVALID, "ParquetOptions." + name + " must be at least 1 (got " + value + ")");
    }

    /**
     * The defaults.
     *
     * @return the default options
     */
    public static ParquetOptions defaults() {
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
     * Whether every option is in range: {@link #version} 1 or 2, the versions the reader reads back;
     * {@link #rows}, {@link #page}, {@link #concurrency} and {@link #split} at least 1; {@link #gap} at least -1 and {@link #span}
     * at least 0; {@link #level} 1 to 22; and no {@link #metadata} key the writer sets.
     *
     * @return Ok, or an Err of kind INVALID naming the first option out of range and its value
     */
    public Result<Void, ErrorDetails> check() {
        if (version != 1 && version != 2) {
            return Result.fail(Kind.INVALID, "ParquetOptions.version must be 1 or 2 (got " + version + ")");
        }
        if (rows < 1) {
            return least("rows", rows);
        }
        if (page < 1) {
            return least("page", page);
        }
        if (concurrency < 1) {
            return least("concurrency", concurrency);
        }
        if (split < 1) {
            return least("split", split);
        }
        if (gap < -1) {
            return Result.fail(Kind.INVALID, "ParquetOptions.gap must be at least -1 (got " + gap + ")");
        }
        if (span < 0) {
            return Result.fail(Kind.INVALID, "ParquetOptions.span must be at least 0 (got " + span + ")");
        }
        if (level < 1 || level > 22) {
            return Result.fail(Kind.INVALID, "ParquetOptions.level must be 1 to 22 (got " + level + ")");
        }
        for (final var key : metadata.keySet()) {
            if (KEYS.contains(key)) {
                return Result.fail(Kind.INVALID, "ParquetOptions.metadata cannot set \"" + key
                        + "\", which the writer sets");
            }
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

        builder.optional = optional;
        builder.verify = verify;
        builder.tolerate = tolerate;
        builder.page = page;
        builder.concurrency = concurrency;
        builder.version = version;
        builder.rows = rows;
        builder.compression = compression;
        builder.statistics = statistics;
        builder.checksums = checksums;
        builder.creator = creator;
        builder.blooms = blooms;
        builder.indexes = indexes;
        builder.metadata = metadata;
        builder.gap = gap;
        builder.span = span;
        builder.split = split;
        builder.level = level;
        builder.sorting = sorting;
        return builder;
    }

    /**
     * Builds {@link ParquetOptions}.
     */
    public static final class Builder {

        private boolean optional = false;
        private boolean verify = true;
        private boolean tolerate = false;
        // The default page cap: 256 MiB.
        private long page = 256L << 20;
        private int concurrency = 1;
        private int version = 1;
        private int rows = 100_000;
        private ParquetCompression compression = ParquetCompression.SNAPPY;
        private boolean statistics = true;
        private boolean checksums = true;
        private String creator = null;
        private Set<String> blooms = Set.of();
        private boolean indexes = true;
        private Map<String, String> metadata = Map.of();
        private long gap = 64L << 10;
        private long span = 64L << 20;
        private long split = 1L << 20;
        private int level = LEVEL;
        private List<ParquetSort> sorting = List.of();

        private Builder() {
        }

        /**
         * Sets {@link ParquetOptions#optional}.
         *
         * @param value whether a projected name the file lacks is passed over rather than INVALID
         * @return this builder
         */
        public Builder optional(final boolean value) {
            optional = value;
            return this;
        }

        /**
         * Sets {@link ParquetOptions#verify}.
         *
         * @param value whether page checksums are verified when present
         * @return this builder
         */
        public Builder verify(final boolean value) {
            verify = value;
            return this;
        }

        /**
         * Sets {@link ParquetOptions#tolerate}.
         *
         * @param value whether a page that declares more values than it stores is read best-effort
         * @return this builder
         */
        public Builder tolerate(final boolean value) {
            tolerate = value;
            return this;
        }

        /**
         * Sets {@link ParquetOptions#page}.
         *
         * @param value the most bytes a page may hold, compressed and decompressed
         * @return this builder
         */
        public Builder page(final long value) {
            page = value;
            return this;
        }

        /**
         * Sets {@link ParquetOptions#concurrency}.
         *
         * @param value how many row groups a read decodes at once
         * @return this builder
         */
        public Builder concurrency(final int value) {
            concurrency = value;
            return this;
        }

        /**
         * Sets {@link ParquetOptions#version}.
         *
         * @param value the metadata version written, 1 or 2
         * @return this builder
         */
        public Builder version(final int value) {
            version = value;
            return this;
        }

        /**
         * Sets {@link ParquetOptions#rows}.
         *
         * @param value the rows per row group written
         * @return this builder
         */
        public Builder rows(final int value) {
            rows = value;
            return this;
        }

        /**
         * Sets {@link ParquetOptions#compression}.
         *
         * @param value the codec pages are written with
         * @return this builder
         */
        public Builder compression(final ParquetCompression value) {
            compression = value;
            return this;
        }

        /**
         * Sets {@link ParquetOptions#statistics}.
         *
         * @param value whether column statistics are written
         * @return this builder
         */
        public Builder statistics(final boolean value) {
            statistics = value;
            return this;
        }

        /**
         * Sets {@link ParquetOptions#checksums}.
         *
         * @param value whether page checksums are written
         * @return this builder
         */
        public Builder checksums(final boolean value) {
            checksums = value;
            return this;
        }

        /**
         * Sets {@link ParquetOptions#creator}.
         *
         * @param value the {@code created_by} text written, or null for the library's own
         * @return this builder
         */
        public Builder creator(final String value) {
            creator = value;
            return this;
        }

        /**
         * Sets {@link ParquetOptions#blooms}.
         *
         * @param value the columns, by their dotted paths
         * @return this builder
         */
        public Builder blooms(final Set<String> value) {
            blooms = value;
            return this;
        }

        /**
         * Sets {@link ParquetOptions#indexes}.
         *
         * @param value whether page indexes are written
         * @return this builder
         */
        public Builder indexes(final boolean value) {
            indexes = value;
            return this;
        }

        /**
         * Sets {@link ParquetOptions#metadata}.
         *
         * @param value the pairs written into the footer after the writer's own
         * @return this builder
         */
        public Builder metadata(final Map<String, String> value) {
            metadata = value;
            return this;
        }

        /**
         * Sets {@link ParquetOptions#gap}.
         *
         * @param value the most bytes between chunks read as one, or -1 to read each by itself
         * @return this builder
         */
        public Builder gap(final long value) {
            gap = value;
            return this;
        }

        /**
         * Sets {@link ParquetOptions#span}.
         *
         * @param value the most bytes one merged read holds
         * @return this builder
         */
        public Builder span(final long value) {
            span = value;
            return this;
        }

        /**
         * Sets {@link ParquetOptions#split}.
         *
         * @param value the estimated bytes at which a new data page starts
         * @return this builder
         */
        public Builder split(final long value) {
            split = value;
            return this;
        }

        /**
         * Sets {@link ParquetOptions#level}.
         *
         * @param value the ZSTD level, 1 to 22
         * @return this builder
         */
        public Builder level(final int value) {
            level = value;
            return this;
        }

        /**
         * Sets {@link ParquetOptions#sorting}.
         *
         * @param value the order the rows are written in, or null for none
         * @return this builder
         */
        public Builder sorting(final List<ParquetSort> value) {
            sorting = value;
            return this;
        }

        /**
         * The options.
         *
         * @return the options as set
         */
        public ParquetOptions build() {
            return new ParquetOptions(optional, verify, tolerate, page, concurrency, version, rows, compression,
                    statistics, checksums, creator, blooms, indexes, metadata, gap, span, split, level, sorting);
        }
    }
}

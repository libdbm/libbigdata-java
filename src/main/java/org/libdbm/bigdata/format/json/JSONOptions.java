package org.libdbm.bigdata.format.json;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.Result;
import org.libdbm.bigdata.scan.Sink;
import org.libdbm.bigdata.scan.Source;

import java.util.Objects;

/**
 * How JSON is read and written. Build options with {@link #builder} or a preset, and derive them with
 * {@link #toBuilder}. Options out of range are built, and {@link #check} reports them; every {@link JSONReader} and
 * {@link JSONWriter} entry point returns that Err before reading or writing anything.
 *
 * <p>As a frame, {@code DataFrame.read} reads a JSON file as a JSON array, or as JSON Lines when the options are JSON
 * Lines ({@link #ndjson}); a {@code .jsonl} or {@code .ndjson} location is JSON Lines either way. The schema
 * is inferred from a leading sample at the call, so a missing or malformed file, or an unknown column in the scan's
 * projection or filter, is an Err then, and the file is scanned when a terminal runs, keeping exactly the rows the
 * filter matches ({@code RowFilter.matches}), the projection's columns in that order, and the first {@code limit} rows
 * after the filter. Read at the call, with the same selection: {@link #expand}, which the scan cannot do, both caps
 * null, which infers the schema from every record, and an empty file. {@code DataFrame.batches} reads it in batches
 * (default size {@code Scan.BATCH}), with the same selection; an unknown column in the filter or projection is
 * INVALID, the stream's only element.
 *
 * <p>{@code DataFrame.write} streams a frame's result batch by batch into a JSON file, as JSON Lines when the options
 * are JSON Lines. A {@code .jsonl} or {@code .ndjson} location is written as JSON Lines whatever the options, so the
 * default options give JSON Lines there.
 *
 * @param lines          whether the writer writes JSON Lines, one object per line, rather than an array; a location
 *                       ending in {@code .jsonl} or {@code .ndjson} is written as JSON Lines either way. The reader reads the
 *                       layout from the content, whatever this says
 * @param flatten        whether nested objects become dotted columns when reading; off by default, so an object is a
 *                       STRUCT, or a MAP when its keys are unstable, as DuckDB reads it
 * @param separator      what joins a nested key to its parent's when flattening
 * @param depth          how many levels flattening goes down before keeping an object whole, at least 0, where 0 keeps every
 *                       object whole
 * @param infer          whether column types are inferred when reading; false reads every column as a string
 * @param sample         how many records a streamed read infers the schema from, at least 1
 * @param limit          how many records a streamed read infers from while a field is null in every record read so far, at
 *                       least 1: it reads on past {@code sample} until each field has a value or this many records are read, and a
 *                       field still null is a string (20,480 by default, as in DuckDB)
 * @param expand         whether a record's arrays become one row per element when reading
 * @param pretty         whether an array is written indented
 * @param nulls          whether a null field is written, rather than left out
 * @param encoding       the character encoding's name
 * @param strict         whether a malformed or non-object record is CORRUPT, rather than skipped with a warning
 * @param maxRecordBytes the longest record, line or array element, in characters, before it is CORRUPT, at least 1
 * @param maxColumns     the most columns inference may make, counting the members of STRUCTs, at least 1: past it the
 *                       read is LIMIT; 2,048 by default, as for CSV
 */
public record JSONOptions(boolean lines, boolean flatten, String separator, int depth, boolean infer, int sample,
                          int limit, boolean expand, boolean pretty, boolean nulls, String encoding, boolean strict,
                          int maxRecordBytes,
                          int maxColumns) implements Source, Sink<Void> {

    /**
     * Throws {@link NullPointerException} for a missing separator or encoding.
     *
     * @param lines          whether the writer writes JSON Lines
     * @param flatten        whether nested objects are flattened
     * @param separator      what joins nested keys
     * @param depth          how deep flattening goes
     * @param infer          whether types are inferred
     * @param sample         how many records a streamed read infers from
     * @param limit          how many records a streamed read infers from while a field is null
     * @param expand         whether arrays become rows
     * @param pretty         whether an array is written indented
     * @param nulls          whether a null field is written
     * @param encoding       the character encoding's name
     * @param strict         whether a bad record is CORRUPT
     * @param maxRecordBytes the longest record
     * @param maxColumns     the most columns inference may make
     */
    public JSONOptions {
        Objects.requireNonNull(separator, "separator");
        Objects.requireNonNull(encoding, "encoding");
    }

    private static Result<Void, ErrorDetails> least(final String name, final int value, final int minimum) {
        return Result.fail(Kind.INVALID, "JSONOptions." + name + " must be at least " + minimum + " (got " + value
                + ")");
    }

    /**
     * The defaults.
     *
     * @return the default options
     */
    public static JSONOptions defaults() {
        return builder().build();
    }

    /**
     * JSON Lines.
     *
     * @return the options
     */
    public static JSONOptions ndjson() {
        return builder().lines(true).build();
    }

    /**
     * An indented array.
     *
     * @return the options
     */
    public static JSONOptions indented() {
        return builder().pretty(true).build();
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
     * Whether every option is in range: {@link #sample}, {@link #limit}, {@link #maxRecordBytes} and
     * {@link #maxColumns} at least 1, since a streamed read that samples no records finds no
     * schema and reads the file as empty, a record of at most
     * 0 characters rejects every record, and no record fits in no columns; and {@link #depth} at least 0, since 0
     * already keeps every object whole. The separator may be empty, joining nested keys directly; a key that then
     * collides is CORRUPT, as with any separator.
     *
     * @return Ok, or an Err of kind INVALID naming the first option out of range and its value
     */
    public Result<Void, ErrorDetails> check() {
        if (sample < 1) {
            return least("sample", sample, 1);
        }
        if (limit < 1) {
            return least("limit", limit, 1);
        }
        if (depth < 0) {
            return least("depth", depth, 0);
        }
        if (maxRecordBytes < 1) {
            return least("maxRecordBytes", maxRecordBytes, 1);
        }
        if (maxColumns < 1) {
            return least("maxColumns", maxColumns, 1);
        }
        return Result.ok(null);
    }

    /**
     * A builder starting from these options.
     *
     * @return the builder
     */
    public Builder toBuilder() {
        return new Builder().lines(lines).flatten(flatten).separator(separator).depth(depth).infer(infer)
                .sample(sample).limit(limit).expand(expand).pretty(pretty).nulls(nulls).encoding(encoding)
                .strict(strict).maxRecordBytes(maxRecordBytes).maxColumns(maxColumns);
    }

    /**
     * Builds {@link JSONOptions}.
     */
    public static final class Builder {

        private boolean lines;
        private boolean flatten = false;
        private String separator = ".";
        private int depth = 3;
        private boolean infer = true;
        private int sample = 1000;
        private int limit = 20_480;
        private boolean expand;
        private boolean pretty;
        private boolean nulls = true;
        private String encoding = "utf-8";
        private boolean strict = true;
        private int maxRecordBytes = 16 << 20;
        private int maxColumns = 2048;

        private Builder() {
        }

        /**
         * Sets {@link JSONOptions#lines}.
         *
         * @param value whether the writer writes JSON Lines
         * @return this builder
         */
        public Builder lines(final boolean value) {
            lines = value;
            return this;
        }

        /**
         * Sets {@link JSONOptions#flatten}.
         *
         * @param value whether nested objects are flattened
         * @return this builder
         */
        public Builder flatten(final boolean value) {
            flatten = value;
            return this;
        }

        /**
         * Sets {@link JSONOptions#separator}.
         *
         * @param value what joins nested keys
         * @return this builder
         */
        public Builder separator(final String value) {
            separator = value;
            return this;
        }

        /**
         * Sets {@link JSONOptions#depth}.
         *
         * @param value how deep flattening goes
         * @return this builder
         */
        public Builder depth(final int value) {
            depth = value;
            return this;
        }

        /**
         * Sets {@link JSONOptions#infer}.
         *
         * @param value whether types are inferred
         * @return this builder
         */
        public Builder infer(final boolean value) {
            infer = value;
            return this;
        }

        /**
         * Sets {@link JSONOptions#sample}.
         *
         * @param value how many records a streamed read infers from
         * @return this builder
         */
        public Builder sample(final int value) {
            sample = value;
            return this;
        }

        /**
         * Sets {@link JSONOptions#limit}.
         *
         * @param value how many records a streamed read infers from while a field is null
         * @return this builder
         */
        public Builder limit(final int value) {
            limit = value;
            return this;
        }

        /**
         * Sets {@link JSONOptions#expand}.
         *
         * @param value whether arrays become rows
         * @return this builder
         */
        public Builder expand(final boolean value) {
            expand = value;
            return this;
        }

        /**
         * Sets {@link JSONOptions#pretty}.
         *
         * @param value whether an array is written indented
         * @return this builder
         */
        public Builder pretty(final boolean value) {
            pretty = value;
            return this;
        }

        /**
         * Sets {@link JSONOptions#nulls}.
         *
         * @param value whether a null field is written
         * @return this builder
         */
        public Builder nulls(final boolean value) {
            nulls = value;
            return this;
        }

        /**
         * Sets {@link JSONOptions#encoding}.
         *
         * @param value the character encoding's name
         * @return this builder
         */
        public Builder encoding(final String value) {
            encoding = value;
            return this;
        }

        /**
         * Sets {@link JSONOptions#strict}.
         *
         * @param value whether a bad record is CORRUPT
         * @return this builder
         */
        public Builder strict(final boolean value) {
            strict = value;
            return this;
        }

        /**
         * Sets {@link JSONOptions#maxRecordBytes}.
         *
         * @param value the longest record, in characters
         * @return this builder
         */
        public Builder maxRecordBytes(final int value) {
            maxRecordBytes = value;
            return this;
        }

        /**
         * Sets {@link JSONOptions#maxColumns}.
         *
         * @param value the most columns inference may make, counting STRUCT members
         * @return this builder
         */
        public Builder maxColumns(final int value) {
            maxColumns = value;
            return this;
        }

        /**
         * The options.
         *
         * @return the options as set
         */
        public JSONOptions build() {
            return new JSONOptions(lines, flatten, separator, depth, infer, sample, limit, expand, pretty, nulls,
                    encoding, strict, maxRecordBytes, maxColumns);
        }
    }
}

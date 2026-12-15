package com.libdbm.bigdata.format.csv;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.scan.Sink;
import com.libdbm.bigdata.scan.Source;

import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Stream;

/**
 * How CSV is read and written. Build options with {@link #builder} or a preset, and derive them with
 * {@link #toBuilder}. Options that fail {@link #check} are built, and every {@link CSVReader} and {@link CSVWriter}
 * entry point returns that Err before reading or writing anything.
 *
 * <p>As a frame, {@code DataFrame.read} reads a CSV file lazily: the header and the inference sample are read at the
 * call, so a missing file, a malformed header, or an unknown column in the scan's projection or filter is an Err then,
 * and the file is scanned when a terminal runs, keeping exactly the rows the filter matches
 * ({@code RowFilter.matches}), the projection's columns in that order, and the first {@code limit} rows after the
 * filter. A read the scan cannot stream is made at the call: a custom line terminator, a {@code maxFileBytes} ceiling,
 * and a file with no header and no rows. {@code DataFrame.batches} reads it in batches (whose default size is
 * {@code Scan.BATCH}): the schema is fixed across the batches, and the filter keeps exactly the rows it matches.
 *
 * <p>{@code DataFrame.write} streams a frame's result batch by batch into a CSV file, so no result cap applies and the
 * whole result is never held. Options that fail {@link #check} are INVALID before the frame runs; a file that cannot
 * be written is IO.
 *
 * @param delimiter      the field separator, one character
 * @param quote          the quote character, one character
 * @param escape         the character that escapes a quote inside a quoted field, one character; the quote itself by default
 *                       (RFC 4180)
 * @param terminator     the line terminator the writer writes; the reader also splits on it when it is not {@code \n}
 * @param header         whether the first record names the columns
 * @param names          the column names of a file without a header; null for generated names
 * @param nulls          the field texts read as null, besides an empty unquoted field, which is always null
 * @param sentinel       the text the writer writes for null, and the reader reads as null; null to write nothing
 * @param skipBlank      whether blank lines are skipped
 * @param trim           whether unquoted fields are trimmed of surrounding whitespace
 * @param maxRows        the most data rows to read; null for no cap
 * @param maxRecordBytes the longest record, in characters, before it is CORRUPT
 * @param maxColumns     the most fields a record may hold, 2,048 by default as DuckDB detects; a record past it is LIMIT
 *                       while it is parsed
 * @param maxFileBytes   the largest file to read; null for no cap
 * @param skipRows       how many lines to skip before the header
 * @param infer          whether column types are inferred; false reads every column as a string
 * @param sample         how many rows type inference reads
 * @param limit          how many rows type inference reads while a column has no non-empty value: it reads on past
 *                       {@code sample} until each column has one or this many rows are read, and a column still empty is a string
 *                       (20,480 by default, as in DuckDB)
 * @param encoding       the character encoding's name
 * @param comment        the prefix of a comment line to skip; null for none
 * @param ragged         whether a record may have fewer or more fields than the header
 * @param date           the pattern of date fields; null for ISO
 * @param timestamp      the pattern of timestamp fields; null for ISO
 * @param decimal        the decimal separator of numbers
 * @param grouping       the thousands separator of numbers; null for none
 * @param schema         the columns' types, which skips inference; null to infer
 * @param strict         whether a field that does not parse as its column type is CORRUPT, rather than null
 */
public record CSVOptions(String delimiter, String quote, String escape, String terminator, boolean header,
        List<String> names, Set<String> nulls, String sentinel, boolean skipBlank, boolean trim,
        Long maxRows,
        int maxRecordBytes, int maxColumns, Long maxFileBytes, int skipRows, boolean infer, int sample,
        int limit,
        String encoding, String comment, boolean ragged, String date, String timestamp, String decimal,
        String grouping,
        Schema schema, boolean strict) implements Source, Sink<Void> {

    /**
     * Copies the collections. Throws {@link NullPointerException} for a missing delimiter, quote, escape,
     * terminator, null token set, encoding or decimal separator.
     *
     * @param delimiter      the field separator, one character
     * @param quote          the quote character, one character; empty for none, which a read takes and a write refuses
     * @param escape         the character that escapes a quote inside a quoted field, one character; the quote itself by
     *                       default (RFC 4180); empty for none, which a read takes and a write refuses
     * @param terminator     the line terminator the writer writes; the reader also splits on it when it is not {@code \n}
     * @param header         whether the first record names the columns
     * @param names          the column names of a file without a header; null for generated names
     * @param nulls          the field texts read as null, besides an empty unquoted field
     * @param sentinel       the text the writer writes for null, and the reader reads as null; null to write nothing
     * @param skipBlank      whether blank lines are skipped
     * @param trim           whether unquoted fields are trimmed of surrounding whitespace
     * @param maxRows        the most data rows to read; null for no cap
     * @param maxRecordBytes the longest record, in characters, before it is CORRUPT
     * @param maxColumns     the most fields a record may hold
     * @param maxFileBytes   the largest file to read; null for no cap
     * @param skipRows       how many lines to skip before the header
     * @param infer          whether column types are inferred; false reads every column as a string
     * @param sample         how many rows type inference reads
     * @param limit          how many rows type inference reads while a column has no non-empty value
     * @param encoding       the character encoding's name
     * @param comment        the prefix of a comment line to skip; null for none
     * @param ragged         whether a record may have fewer or more fields than the header
     * @param date           the pattern of date fields; null for ISO
     * @param timestamp      the pattern of timestamp fields; null for ISO
     * @param decimal        the decimal separator of numbers
     * @param grouping       the thousands separator of numbers; null for none
     * @param schema         the columns' types, which skips inference; null to infer
     * @param strict         whether a field that does not parse as its column type is CORRUPT, rather than null
     */
    public CSVOptions {
        Objects.requireNonNull(delimiter, "delimiter");
        Objects.requireNonNull(quote, "quote");
        Objects.requireNonNull(escape, "escape");
        Objects.requireNonNull(terminator, "terminator");
        Objects.requireNonNull(encoding, "encoding");
        Objects.requireNonNull(decimal, "decimal");
        nulls = Set.copyOf(Objects.requireNonNull(nulls, "nulls"));
        names = names == null ? null : List.copyOf(names);
    }

    /**
     * The defaults.
     *
     * @return the default options
     */
    public static CSVOptions defaults() {
        return builder().build();
    }

    /**
     * European numerics: {@code ;} between fields, {@code ,} as the decimal separator and {@code .} between thousands.
     *
     * @return the options
     */
    public static CSVOptions european() {
        return builder().delimiter(";").decimal(",").grouping(".").build();
    }

    private static Result<Void, ErrorDetails> single(final String name, final String value) {
        if (value.length() != 1) {
            return Result.fail(Kind.INVALID, "CSVOptions." + name + " must be exactly one character (got \""
                    + value + "\")");
        }
        return Result.ok(null);
    }

    // An empty quote or escape is none, which a read takes and a write refuses.
    private static Result<Void, ErrorDetails> optional(final String name, final String value) {
        return value.isEmpty() ? Result.ok(null) : single(name, value);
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
     * Whether an unquoted field's text is read as null: empty, one of {@link #nulls}, or the {@link #sentinel}.
     * An empty unquoted field is null, as in DuckDB and PostgreSQL. A quoted field is
     * never null, so {@code ""} is an empty string, as in PostgreSQL.
     *
     * @param value the field's text
     * @return true when it is null
     */
    public boolean isNull(final String value) {
        return value.isEmpty() || nulls.contains(value) || value.equals(sentinel);
    }

    /**
     * Whether the options hold what the reader and writer assume: a one-character delimiter, a quote and escape of one
     * character or none (empty), a null
     * sentinel that is never quoted, date and timestamp patterns whose quotes are closed, and a schema of types CSV
     * holds. Options that fail are still built; every {@link CSVReader} and {@link CSVWriter} entry point returns
     * this Err before reading or writing anything.
     *
     * @return Ok, or an Err of kind INVALID naming the first option that fails
     */
    public Result<Void, ErrorDetails> check() {
        return Result.all(() -> single("delimiter", delimiter), () -> optional("quote", quote),
                () -> optional("escape", escape), () -> Patterns.check("date", date),
                () -> Patterns.check("timestamp", timestamp), this::unquoted, this::types);
    }

    /**
     * Whether the sentinel is one the writer never quotes, so it reads back as null: it holds no comment text either,
     * which a written value is quoted for.
     */
    private Result<Void, ErrorDetails> unquoted() {
        if (sentinel != null && (sentinel.isEmpty() || Stream.of(delimiter, quote, escape, "\n", "\r")
                .anyMatch(sentinel::contains) || comment != null && sentinel.contains(comment))) {
            return Result.fail(Kind.INVALID, "CSVOptions.sentinel \"" + sentinel + "\" must be non-empty and "
                    + "contain no delimiter, quote, escape, comment, or newline character");
        }
        return Result.ok(null);
    }

    /**
     * Whether every column of the schema has a type a CSV field can be read as.
     */
    private Result<Void, ErrorDetails> types() {
        if (schema == null) {
            return Result.ok(null);
        }
        for (final var field : schema.fields()) {
            if (!Cells.holds(field.type())) {
                return Result.fail(Kind.INVALID, "A CSV column cannot be " + field.type());
            }
        }
        return Result.ok(null);
    }

    /**
     * A builder starting from these options. Setting a nullable option to null clears it.
     *
     * @return the builder
     */
    public Builder toBuilder() {
        final var builder = new Builder();

        builder.delimiter = delimiter;
        builder.quote = quote;
        builder.escape = escape;
        builder.terminator = terminator;
        builder.header = header;
        builder.names = names;
        builder.nulls = nulls;
        builder.sentinel = sentinel;
        builder.skipBlank = skipBlank;
        builder.trim = trim;
        builder.maxRows = maxRows;
        builder.maxRecordBytes = maxRecordBytes;
        builder.maxColumns = maxColumns;
        builder.maxFileBytes = maxFileBytes;
        builder.skipRows = skipRows;
        builder.infer = infer;
        builder.sample = sample;
        builder.limit = limit;
        builder.encoding = encoding;
        builder.comment = comment;
        builder.ragged = ragged;
        builder.date = date;
        builder.timestamp = timestamp;
        builder.decimal = decimal;
        builder.grouping = grouping;
        builder.schema = schema;
        builder.strict = strict;
        return builder;
    }

    /**
     * Builds {@link CSVOptions}.
     */
    public static final class Builder {

        private String delimiter = ",";
        private String quote = "\"";
        private String escape = "\"";
        private String terminator = "\n";
        private boolean header = true;
        private List<String> names = null;
        // Only an empty unquoted field, as in DuckDB: a country code NA or the text NaN is kept.
        private Set<String> nulls = Set.of("");
        private String sentinel = null;
        private boolean skipBlank = true;
        private boolean trim = false;
        private Long maxRows = null;
        private int maxRecordBytes = 16 << 20;
        private int maxColumns = 2048;
        private Long maxFileBytes = null;
        private int skipRows = 0;
        private boolean infer = true;
        private int sample = 1000;
        private int limit = 20_480;
        private String encoding = "utf-8";
        private String comment = null;
        private boolean ragged = false;
        private String date = null;
        private String timestamp = null;
        private String decimal = ".";
        private String grouping = null;
        private Schema schema = null;
        private boolean strict = true;

        private Builder() {
        }

        /**
         * Sets {@link CSVOptions#delimiter}.
         *
         * @param value the field separator, one character
         * @return this builder
         */
        public Builder delimiter(final String value) {
            delimiter = value;
            return this;
        }

        /**
         * Sets {@link CSVOptions#quote}.
         *
         * @param value the quote character, one character
         * @return this builder
         */
        public Builder quote(final String value) {
            quote = value;
            return this;
        }

        /**
         * Sets {@link CSVOptions#escape}.
         *
         * @param value the character that escapes a quote inside a quoted field, one character; the quote itself by
         *              default (RFC 4180)
         * @return this builder
         */
        public Builder escape(final String value) {
            escape = value;
            return this;
        }

        /**
         * Sets {@link CSVOptions#terminator}.
         *
         * @param value the line terminator the writer writes; the reader also splits on it when it is not {@code \n}
         * @return this builder
         */
        public Builder terminator(final String value) {
            terminator = value;
            return this;
        }

        /**
         * Sets {@link CSVOptions#header}.
         *
         * @param value whether the first record names the columns
         * @return this builder
         */
        public Builder header(final boolean value) {
            header = value;
            return this;
        }

        /**
         * Sets {@link CSVOptions#names}.
         *
         * @param value the column names of a file without a header; null for generated names
         * @return this builder
         */
        public Builder names(final List<String> value) {
            names = value;
            return this;
        }

        /**
         * Sets {@link CSVOptions#nulls}.
         *
         * @param value the field texts read as null, besides an empty unquoted field
         * @return this builder
         */
        public Builder nulls(final Set<String> value) {
            nulls = value;
            return this;
        }

        /**
         * Sets {@link CSVOptions#sentinel}.
         *
         * @param value the text the writer writes for null, and the reader reads as null; null to write nothing
         * @return this builder
         */
        public Builder sentinel(final String value) {
            sentinel = value;
            return this;
        }

        /**
         * Sets {@link CSVOptions#skipBlank}.
         *
         * @param value whether blank lines are skipped
         * @return this builder
         */
        public Builder skipBlank(final boolean value) {
            skipBlank = value;
            return this;
        }

        /**
         * Sets {@link CSVOptions#trim}.
         *
         * @param value whether unquoted fields are trimmed of surrounding whitespace
         * @return this builder
         */
        public Builder trim(final boolean value) {
            trim = value;
            return this;
        }

        /**
         * Sets {@link CSVOptions#maxRows}.
         *
         * @param value the most data rows to read; null for no cap
         * @return this builder
         */
        public Builder maxRows(final Long value) {
            maxRows = value;
            return this;
        }

        /**
         * Sets {@link CSVOptions#maxRecordBytes}.
         *
         * @param value the longest record, in characters, before it is CORRUPT
         * @return this builder
         */
        public Builder maxRecordBytes(final int value) {
            maxRecordBytes = value;
            return this;
        }

        /**
         * Sets {@link CSVOptions#maxColumns}.
         *
         * @param value the most fields a record may hold
         * @return this builder
         */
        public Builder maxColumns(final int value) {
            maxColumns = value;
            return this;
        }

        /**
         * Sets {@link CSVOptions#maxFileBytes}.
         *
         * @param value the largest file to read; null for no cap
         * @return this builder
         */
        public Builder maxFileBytes(final Long value) {
            maxFileBytes = value;
            return this;
        }

        /**
         * Sets {@link CSVOptions#skipRows}.
         *
         * @param value how many lines to skip before the header
         * @return this builder
         */
        public Builder skipRows(final int value) {
            skipRows = value;
            return this;
        }

        /**
         * Sets {@link CSVOptions#infer}.
         *
         * @param value whether column types are inferred; false reads every column as a string
         * @return this builder
         */
        public Builder infer(final boolean value) {
            infer = value;
            return this;
        }

        /**
         * Sets {@link CSVOptions#sample}.
         *
         * @param value how many rows type inference reads
         * @return this builder
         */
        public Builder sample(final int value) {
            sample = value;
            return this;
        }

        /**
         * Sets {@link CSVOptions#limit}.
         *
         * @param value how many rows type inference reads while a column has no non-empty value
         * @return this builder
         */
        public Builder limit(final int value) {
            limit = value;
            return this;
        }

        /**
         * Sets {@link CSVOptions#encoding}.
         *
         * @param value the character encoding's name
         * @return this builder
         */
        public Builder encoding(final String value) {
            encoding = value;
            return this;
        }

        /**
         * Sets {@link CSVOptions#comment}.
         *
         * @param value the prefix of a comment line to skip; null for none
         * @return this builder
         */
        public Builder comment(final String value) {
            comment = value;
            return this;
        }

        /**
         * Sets {@link CSVOptions#ragged}.
         *
         * @param value whether a record may have fewer or more fields than the header
         * @return this builder
         */
        public Builder ragged(final boolean value) {
            ragged = value;
            return this;
        }

        /**
         * Sets {@link CSVOptions#date}.
         *
         * @param value the pattern of date fields; null for ISO
         * @return this builder
         */
        public Builder date(final String value) {
            date = value;
            return this;
        }

        /**
         * Sets {@link CSVOptions#timestamp}.
         *
         * @param value the pattern of timestamp fields; null for ISO
         * @return this builder
         */
        public Builder timestamp(final String value) {
            timestamp = value;
            return this;
        }

        /**
         * Sets {@link CSVOptions#decimal}.
         *
         * @param value the decimal separator of numbers
         * @return this builder
         */
        public Builder decimal(final String value) {
            decimal = value;
            return this;
        }

        /**
         * Sets {@link CSVOptions#grouping}.
         *
         * @param value the thousands separator of numbers; null for none
         * @return this builder
         */
        public Builder grouping(final String value) {
            grouping = value;
            return this;
        }

        /**
         * Sets {@link CSVOptions#schema}.
         *
         * @param value the columns' types, which skips inference; null to infer
         * @return this builder
         */
        public Builder schema(final Schema value) {
            schema = value;
            return this;
        }

        /**
         * Sets {@link CSVOptions#strict}.
         *
         * @param value whether a field that does not parse as its column type is CORRUPT, rather than null
         * @return this builder
         */
        public Builder strict(final boolean value) {
            strict = value;
            return this;
        }

        /**
         * The options.
         *
         * @return the options as set
         */
        public CSVOptions build() {
            return new CSVOptions(delimiter, quote, escape, terminator, header, names, nulls, sentinel, skipBlank,
                    trim, maxRows, maxRecordBytes, maxColumns, maxFileBytes, skipRows, infer, sample, limit, encoding,
                    comment, ragged, date, timestamp, decimal, grouping, schema, strict);
        }
    }
}

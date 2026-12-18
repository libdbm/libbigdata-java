package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.ColumnBounds;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.internal.reader.Budget;
import com.libdbm.bigdata.format.parquet.internal.reader.Reader;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnChunk;
import com.libdbm.bigdata.format.parquet.internal.thrift.KeyValue;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * A Parquet file opened once: its footer read and kept with the open file, so its row groups are listed, and later
 * read, with no further read of the footer. On S3 the open is one ranged read of the file's last 64 KiB, which holds
 * the footer of most files; a larger footer is a second read.
 *
 * <p>The handle holds the file open until {@link #close}. On local storage, at most the storage's cap of channels
 * stays open across its handles (256 by default), a file past it opened again at its next read. The handle assumes
 * the file does not change while it is open, as lakehouse data files do not. Its methods may be called from several
 * threads at once.
 *
 * <p>A failure is an Err, never thrown, but for a call after {@link #close}, which throws
 * {@link IllegalStateException}. A read already in progress when another thread closes the handle completes, or
 * fails with an Err of kind IO.
 */
public final class ParquetFile implements AutoCloseable {

    private final Input input;
    private final Reader.Parsed parsed;
    private final ParquetOptions options;
    private final Budget budget;
    private final Schema schema;
    private final List<Group> groups;
    private final Map<String, String> metadata;
    private volatile boolean closed;

    private ParquetFile(final Input input, final Reader.Parsed parsed, final ParquetOptions options,
            final Schema schema) {
        this.input = input;
        this.parsed = parsed;
        this.options = options;
        this.budget = new Budget(options.page());
        this.schema = schema;
        this.groups = groups(parsed);
        this.metadata = metadata(parsed);
    }

    /**
     * The file at {@code location}, opened and its footer read.
     *
     * @param storage  where the file is
     * @param location the file
     * @param options  how the file is read
     * @return the open file, or an Err: INVALID, before the file is opened, for options that fail
     * {@link ParquetOptions#check}; MISSING or IO when the file cannot be opened or read; CORRUPT for a malformed
     * footer; LIMIT for a footer past the cap; UNSUPPORTED for a codec the reader does not read
     */
    public static Result<ParquetFile, ErrorDetails> open(final Storage storage, final Location location,
            final ParquetOptions options) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(options, "options");
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        final var opened = storage.open(location);
        if (!(opened instanceof Ok<Input, ErrorDetails>(var input))) {
            return opened.cast();
        }
        try {
            final var parsed = Reader.parsed(input);
            if (!(parsed instanceof Ok<Reader.Parsed, ErrorDetails>(var footer))) {
                input.close();
                return parsed.cast();
            }
            final var schema = Reader.schema(storage, location, footer, options, ScanOptions.defaults());
            if (!(schema instanceof Ok<Schema, ErrorDetails>(var fields))) {
                input.close();
                return schema.cast();
            }
            final var file = Malformed.capture(() -> new ParquetFile(input, footer, options, fields));
            if (!file.ok()) {
                input.close();
            }
            return file;
        } catch (final RuntimeException error) {
            input.close();
            throw error;
        }
    }

    /**
     * The row groups of {@code parsed}, in file order.
     */
    private static List<Group> groups(final Reader.Parsed parsed) {
        final var footer = parsed.footer();
        final var out = new ArrayList<Group>(footer.groups().size());
        var first = 0L;
        for (var index = 0; index < footer.groups().size(); index++) {
            final var group = footer.groups().get(index);
            var start = Long.MAX_VALUE;
            var end = 0L;
            for (final ColumnChunk chunk : group.columns()) {
                final var data = chunk.metadata();
                if (data == null) {
                    continue;
                }
                final var dictionary = data.dictionaryOffset();
                final var from = dictionary != null && dictionary > 0 && dictionary < data.dataOffset() ? dictionary
                        : data.dataOffset();
                start = Math.min(start, from);
                end = Math.max(end, from + data.compressed());
            }
            final var offset = start == Long.MAX_VALUE ? 0 : start;
            out.add(new Group(index, first, group.rows(), offset, Math.max(0, end - offset),
                    Reader.bounds(parsed, index)));
            first += group.rows();
        }
        return Collections.unmodifiableList(out);
    }

    /**
     * The key/value pairs of {@code parsed}'s footer, in file order; a later pair of a repeated key wins.
     */
    private static Map<String, String> metadata(final Reader.Parsed parsed) {
        final var pairs = parsed.footer().metadata();
        final var out = new LinkedHashMap<String, String>();
        for (final KeyValue pair : pairs == null ? List.<KeyValue>of() : pairs) {
            out.put(pair.key(), pair.value());
        }
        return Collections.unmodifiableMap(out);
    }

    /**
     * The file's schema: every column, as {@link ParquetReader#schema} gives it.
     *
     * @return the schema
     */
    public Schema schema() {
        return schema;
    }

    /**
     * The rows the footer declares.
     *
     * @return the rows
     */
    public long rows() {
        return parsed.footer().rows();
    }

    /**
     * Every row group, in file order.
     *
     * @return the row groups
     */
    public List<Group> groups() {
        return groups;
    }

    /**
     * The row groups whose statistics and bloom filters do not rule out {@code filter}, as a read with the filter
     * keeps them. A bloom filter is read from the file on first use by each call.
     *
     * @param filter the filter
     * @return the kept groups, in file order, or an Err: INVALID for a filtered column the file lacks, IO or CORRUPT
     * for a bloom filter that cannot be read
     */
    public Result<List<Group>, ErrorDetails> groups(final RowFilter filter) {
        Objects.requireNonNull(filter, "filter");
        live();
        return Malformed.capture(() -> Reader.kept(input, parsed, options, filter, budget).stream()
                .map(groups::get).toList());
    }

    /**
     * As {@link #groups(RowFilter)}, judging only the row groups {@code candidates} names: the statistics and bloom
     * filters of no other group are read, so a caller that has already chosen groups by other means pays only for
     * those.
     *
     * @param filter     the filter
     * @param candidates the row groups' indexes, in any order; a repeat is judged once
     * @return the kept groups among them, in file order, or an Err: INVALID for a candidate out of range or a filtered
     * column the file lacks, IO or CORRUPT for a bloom filter that cannot be read
     */
    public Result<List<Group>, ErrorDetails> groups(final RowFilter filter, final List<Integer> candidates) {
        Objects.requireNonNull(filter, "filter");
        Objects.requireNonNull(candidates, "candidates");
        live();
        return Malformed.capture(() -> Reader.kept(input, parsed, options, filter, candidates, budget).stream()
                .map(groups::get).toList());
    }

    /**
     * The top-level {@code columns} of row group {@code group}, in the order named, with no read of the footer: the
     * storage reads are the columns' chunks, or their pages as {@link ParquetOptions#page} and the handle's read
     * budget decide.
     *
     * @param group   the row group's index
     * @param columns the top-level columns, at least one
     * @return the group's rows of those columns, or an Err: INVALID for a group index out of range, no columns, a
     * column the file lacks or a dotted leaf name; IO, CORRUPT, LIMIT or UNSUPPORTED as {@link ParquetReader} fails
     */
    public Result<Table, ErrorDetails> read(final int group, final List<String> columns) {
        return read(group, columns, null);
    }

    /**
     * As {@link #read(int, List)}, only the rows at the places {@code rows} names within the group, in that order.
     * For a flat column whose chunk has an offset index, the pages that hold none of the rows are not read; any other
     * chunk is read whole and the rows taken after decoding. Each column has the same class whatever the rows
     * selected: a selection of none decodes the group's first row to learn it.
     *
     * @param group   the row group's index
     * @param columns the top-level columns, at least one
     * @param rows    the rows' places in the group, ascending and distinct, each from 0 to the group's rows less 1;
     *                null for every row
     * @return the selected rows of those columns, or an Err: INVALID also for {@code rows} out of order, repeated or
     * out of range, and as {@link #read(int, List)} fails
     */
    public Result<Table, ErrorDetails> read(final int group, final List<String> columns, final int[] rows) {
        Objects.requireNonNull(columns, "columns");
        live();
        if (group < 0 || group >= groups.size()) {
            return Result.fail(Kind.INVALID, "Row group " + group + " is out of range: the file has " + groups.size());
        }
        if (columns.isEmpty()) {
            return Result.fail(Kind.INVALID, "A row group read names no columns");
        }
        final var chosen = rows == null ? null : rows.clone();
        if (chosen != null) {
            final var limit = groups.get(group).rows();
            for (var i = 0; i < chosen.length; i++) {
                if (chosen[i] < 0 || chosen[i] >= limit || i > 0 && chosen[i] <= chosen[i - 1]) {
                    return Result.fail(Kind.INVALID, "Rows must be ascending, distinct and from 0 to " + (limit - 1)
                            + " in row group " + group + " (row " + chosen[i] + " at place " + i + ")");
                }
            }
        }
        return Malformed.capture(() -> Reader.group(input, parsed, options, columns, group, chosen, budget))
                .then(table -> table.select(columns));
    }

    /**
     * The footer's key/value metadata, in file order: the writer's pairs and any others the file carries.
     *
     * @return the pairs
     */
    public Map<String, String> metadata() {
        return metadata;
    }

    /**
     * Releases the file. Closing again does nothing.
     */
    @Override
    public void close() {
        if (!closed) {
            closed = true;
            input.close();
        }
    }

    private void live() {
        if (closed) {
            throw new IllegalStateException("ParquetFile is closed");
        }
    }

    /**
     * One row group, as the footer describes it.
     *
     * @param index  its index in the file
     * @param first  the file row of its first row
     * @param rows   its rows
     * @param offset where its first column chunk starts in the file
     * @param size   the bytes from {@code offset} to the end of its last column chunk
     * @param bounds the decoded statistics of each flat top-level column, by name; a column without statistics has
     *               {@link ColumnBounds#stats()} false
     */
    public record Group(int index, long first, long rows, long offset, long size, Map<String, ColumnBounds> bounds) {

        /**
         * Copies {@code bounds}.
         */
        public Group {
            bounds = Collections.unmodifiableMap(new LinkedHashMap<>(bounds));
        }
    }
}

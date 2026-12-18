package com.libdbm.bigdata.format.parquet.internal.reader;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.ColumnBounds;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Bloom;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.core.internal.Ending;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.core.internal.Profile;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.internal.Bounds;
import com.libdbm.bigdata.format.parquet.internal.schema.Converter;
import com.libdbm.bigdata.format.parquet.internal.schema.Layout;
import com.libdbm.bigdata.format.parquet.internal.schema.Leaf;
import com.libdbm.bigdata.format.parquet.internal.schema.Tree;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnIndex;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompactReader;
import com.libdbm.bigdata.format.parquet.internal.thrift.FileMetaData;
import com.libdbm.bigdata.format.parquet.internal.thrift.OffsetIndex;
import com.libdbm.bigdata.format.parquet.internal.thrift.Repetition;
import com.libdbm.bigdata.format.parquet.internal.thrift.RowGroup;
import com.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;
import com.libdbm.bigdata.format.parquet.internal.thrift.Statistics;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * Reads a Parquet file: the body behind the public {@code ParquetReader}. Each entry point checks the options, opens
 * the file, reads its footer (or takes one already parsed from the same file with its tail, {@link Parsed}, which the
 * scan, Delta and Iceberg readers pass to skip a second parse), and closes the file on every path.
 *
 * <p>A projection names top-level fields: the schema is cut to the subtrees of the
 * fields it names, and only the column chunks under them are read. When those fields have a group or a repeated
 * field, they are reassembled to any depth by {@link Dremel}, following the Parquet backward-compatibility rules;
 * otherwise their columns are read in step. A row group whose statistics prove that no row matches the filter of the
 * scan options is skipped and counted ({@link Counters#pruned}); every other row group is read whole. {@link #read}
 * and {@link #batches} share one loop over the kept row groups and one reader of a group ({@code Part}):
 * {@link #read} takes each group as one batch. With a
 * {@link ParquetOptions#concurrency} above 1, a flat file's read decodes its row groups ahead on a pool of threads for
 * the read, with the serial read's result; a nested file's read, and every read of batches, is serial.
 *
 * <p>{@link #spans} give each batch with its first row's place in the file, counting the groups before it, pruned or
 * not, for a reader that addresses rows by their place (a Delta deletion vector).
 */
public final class Reader {

    private static final String LABEL = "Parquet result";

    /**
     * The name of the table {@link #read} gives.
     */
    private static final String NAME = "parquet_data";

    /**
     * The name of the threads of a concurrent read, numbered from 0 within the read.
     */
    private static final String THREAD = "parquet-read-";

    private final Input input;
    private final FileMetaData footer;
    private final List<Leaf> leaves;
    private final Layout layout;
    private final ParquetOptions options;
    private final List<String> projection;
    private final RowFilter filter;

    /**
     * The bytes the whole-chunk buffers of the read may hold at once.
     */
    private final Budget budget;

    /**
     * The schema cut to the projected top-level fields, root first.
     */
    private final List<SchemaElement> selected;

    /**
     * Whether {@link #selected} needs {@link Dremel}.
     */
    private final boolean nested;

    /**
     * The dotted paths of {@link #selected}'s leaves, in schema order.
     */
    private final Set<String> paths;

    /**
     * The columns of a read {@link Dremel} does not assemble, the selected leaves in file order, or null.
     */
    private final List<Leaf> fields;

    /**
     * The schema of {@code fields}, which every batch of a flat read carries.
     */
    private final Schema output;

    /**
     * The types of {@code fields} by name, as a flat read judges statistics; null for a nested read.
     */
    private final Map<String, DataType> types;

    /**
     * The file row each row group's first row is, every group counted, pruned or not.
     */
    private final long[] starts;

    /**
     * Each row group's verdict of {@link #skip}, once judged: the read-ahead judges the groups after the one it takes
     * as it fills, so each group is judged once rather than up to {@code concurrency} times. Read and
     * written by the reading thread alone.
     */
    private final Boolean[] verdicts;

    /**
     * The rows of a group a read of chosen rows keeps ({@link #group}), which the page indexes then map to the pages
     * read in place of a filter's; null for any other read.
     */
    private final Ranges chosen;

    /**
     * Reads the footer from {@code input}, unless {@code parsed} gives it, and lays out its schema. A footer read here
     * is read from the file's tail ({@link Tail}), which then serves the chunks inside it; a given footer brings its
     * tail, which serves them the same way. A null {@code budget} is one of this read alone.
     */
    private Reader(final Input input, final Parsed parsed, final ParquetOptions options,
            final ScanOptions scan, final Budget budget) {
        this(input, parsed, options, scan, budget, null);
    }

    /**
     * As the other constructor, a read of the rows {@code chosen} keeps of a group, or of every row for null.
     */
    private Reader(final Input input, final Parsed parsed, final ParquetOptions options,
            final ScanOptions scan, final Budget budget, final Ranges chosen) {
        this.chosen = chosen;
        this.input = input == null ? null : parsed != null ? parsed.tail().on(input) : Tail.of(input);
        this.footer = parsed != null ? parsed.footer() : parse(this.input);
        this.leaves = Converter.leaves(this.footer.schema());
        this.layout = Layout.of(this.footer.schema());
        this.options = options;
        this.projection = scan.projection();
        this.filter = scan.filter();
        this.budget = budget != null ? budget : new Budget(options.page());
        this.selected = select();
        this.nested = Dremel.nested(selected);
        this.paths = new LinkedHashSet<>(Layout.of(selected).paths());
        this.fields = nested ? null : fields();
        this.output = nested ? null : schema(fields);
        this.types = nested ? null : types(fields);
        this.starts = starts(this.footer.groups());
        this.verdicts = new Boolean[this.footer.groups().size()];
    }

    /**
     * The file row each of {@code groups}' first row is.
     */
    private static long[] starts(final List<RowGroup> groups) {
        final var out = new long[groups.size()];
        var start = 0L;
        for (var i = 0; i < out.length; i++) {
            out[i] = start;
            start += groups.get(i).rows();
        }
        return out;
    }

    private static FileMetaData parse(final Input input) {
        Counters.footer();
        return Footer.read(input);
    }

    /**
     * The footer of the file at {@code location}, parsed and counted, to pass to a later read of the same file.
     *
     * @param storage  the storage holding the file
     * @param location the file
     * @return the footer, or an Err: MISSING or IO when the file cannot be opened, CORRUPT when it is malformed
     */
    public static Result<FileMetaData, ErrorDetails> footer(final Storage storage, final Location location) {
        Counters.footer();
        return Footer.read(storage, location);
    }

    /**
     * The footer of the file at {@code location}, parsed and counted, with the tail it was read from, to pass to a
     * later read of the same file: the reads {@link #footer} makes, the file closed on every path.
     *
     * @param storage  the storage holding the file
     * @param location the file
     * @return the footer and tail, or an Err as {@link #footer} fails
     */
    public static Result<Parsed, ErrorDetails> parsed(final Storage storage, final Location location) {
        final var opened = storage.open(location);
        if (!(opened instanceof Ok<Input, ErrorDetails>(var input))) {
            return opened.cast();
        }
        try (input) {
            return parsed(input);
        }
    }

    /**
     * The footer of the file open as {@code input}, parsed and counted, with the tail it was read from, to pass to a
     * later read of the same file, which may be a read of {@code input} itself ({@link #read(Input, Parsed,
     * ParquetOptions, ScanOptions, Budget)}): the file is then opened once. The caller closes {@code input}.
     *
     * @param input the open file
     * @return the footer and tail, or an Err: IO when the file cannot be read, CORRUPT when it is malformed
     */
    public static Result<Parsed, ErrorDetails> parsed(final Input input) {
        Counters.footer();
        return Malformed.capture(() -> {
            final var tail = Tail.of(input);
            return new Parsed(Footer.read(tail), tail);
        });
    }

    /**
     * The file at {@code location} opened once, its footer parsed from it ({@link #parsed(Input)}), and both handed to
     * {@code plan}, which decides how the file is read: the one open of a lakehouse data file (Delta's and Iceberg's),
     * whose rows are then read through the same input ({@link #batches(Input, Parsed, ParquetOptions, int,
     * ScanOptions, Budget)}, {@link #spans(Input, Parsed, ParquetOptions, int, ScanOptions, Budget)}), which close it.
     * The input is closed here when the footer cannot be read, when {@code plan} returns null (the file is not read)
     * and when it throws.
     *
     * @param <T>      what {@code plan} gives
     * @param storage  the storage holding the file
     * @param location the file
     * @param plan     how the open file, with its footer, is read, or null when it is not
     * @return what {@code plan} gives, or an Err: MISSING or IO when the file cannot be opened or read, CORRUPT when
     * it is malformed
     */
    public static <T> Result<T, ErrorDetails> opened(final Storage storage, final Location location,
            final BiFunction<Input, Parsed, T> plan) {
        final var opened = storage.open(location);
        if (!(opened instanceof Ok<Input, ErrorDetails>(var input))) {
            return opened.cast();
        }
        try {
            final var parsed = parsed(input);
            if (!(parsed instanceof Ok<Parsed, ErrorDetails>(var footer))) {
                input.close();
                return parsed.cast();
            }
            final var out = plan.apply(input, footer);
            if (out == null) {
                input.close();
            }
            return Result.ok(out);
        } catch (final RuntimeException error) {
            input.close();
            throw error;
        }
    }

    /**
     * The schema of the file at {@code location}: its columns, or the projected ones in file order, as declared.
     * Only the footer is read.
     *
     * @param storage  the storage holding the file
     * @param location the file
     * @param parsed   the file's footer, already parsed (the file is then not opened), or null to read it
     * @param options  how the file is read, checked first
     * @param scan     the projection
     * @return the schema, or an Err: INVALID for options out of range or a projected name that is not a top-level
     * field, MISSING or IO when the file cannot be opened, CORRUPT when it is malformed; for nested fields, the
     * reassembled fields its reads carry
     */
    public static Result<Schema, ErrorDetails> schema(final Storage storage, final Location location,
            final Parsed parsed, final ParquetOptions options, final ScanOptions scan) {
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        // A given footer holds the schema: the file is not opened again.
        if (parsed != null) {
            return Malformed.capture(() -> new Reader(null, parsed, options, scan, null).schema());
        }
        final var opened = storage.open(location);
        if (!(opened instanceof Ok<Input, ErrorDetails>(var input))) {
            return opened.cast();
        }
        try (input) {
            return Malformed.capture(() -> new Reader(input, null, options, scan, null).schema());
        }
    }

    /**
     * The table in the file at {@code location}, as {@link #read(Storage, Location, Parsed, ParquetOptions,
     * ScanOptions, Budget)} reads it under a budget of this read alone.
     *
     * @param storage  the storage holding the file
     * @param location the file
     * @param parsed   the file's footer and tail, already read, or null to read them
     * @param options  how the file is read, checked first
     * @param scan     the projection and caps
     * @return the table, or the failure
     */
    public static Result<Table, ErrorDetails> read(final Storage storage, final Location location,
            final Parsed parsed, final ParquetOptions options, final ScanOptions scan) {
        return read(storage, location, parsed, options, scan, null);
    }

    /**
     * The table in the file at {@code location}: its batches collected, each kept row group one batch, checked
     * against the caps of {@code scan} before and after each.
     *
     * @param storage  the storage holding the file
     * @param location the file
     * @param parsed   the file's footer and tail, already read, or null to read them
     * @param options  how the file is read, checked first
     * @param scan     the projection and caps
     * @param budget   the bytes the whole-chunk buffers of the reader's reads may hold at once ({@link Budget})
     * @return the table, or an Err: LIMIT past a cap, and as {@link #schema} fails, or CORRUPT for malformed data
     */
    public static Result<Table, ErrorDetails> read(final Storage storage, final Location location,
            final Parsed parsed, final ParquetOptions options, final ScanOptions scan, final Budget budget) {
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        final var opened = storage.open(location);
        if (!(opened instanceof Ok<Input, ErrorDetails>(var input))) {
            return opened.cast();
        }
        return read(input, parsed, options, scan, budget);
    }

    /**
     * The table in the file open as {@code input}, as {@link #read(Storage, Location, Parsed, ParquetOptions,
     * ScanOptions, Budget)} reads it, {@code input} closed on every path: the read of a file already open, its
     * footer parsed from it ({@link #parsed(Input)}), so the file is opened once.
     *
     * @param input   the open file, which the read closes
     * @param parsed  the file's footer and tail, already read, or null to read them
     * @param options how the file is read, checked first
     * @param scan    the projection and caps
     * @param budget  the bytes the whole-chunk buffers of the reader's reads may hold at once, or null for a budget of
     *                this read alone
     * @return the table, or the failure, as the other {@code read} reports it
     */
    public static Result<Table, ErrorDetails> read(final Input input, final Parsed parsed,
            final ParquetOptions options, final ScanOptions scan, final Budget budget) {
        try (input) {
            final var checked = options.check();
            if (!checked.ok()) {
                return checked.cast();
            }
            return Malformed.capture(() -> new Reader(input, parsed, options, scan, budget).table(scan));
        }
    }

    /**
     * The statistics of each flat top-level column of {@code parsed}'s row group {@code index}, by name, decoded as a
     * filter judges them; a column in a sort order this reader does not know has none.
     *
     * @param parsed the parsed footer
     * @param index  the row group's index, a precondition
     * @return the bounds, in file order
     */
    public static Map<String, ColumnBounds> bounds(final Parsed parsed, final int index) {
        final var footer = parsed.footer();
        final var group = footer.groups().get(index);
        final var orders = footer.orders();
        final var columns = Groups.columns(footer.schema(), group, Layout.of(footer.schema()));
        final var out = new LinkedHashMap<String, ColumnBounds>();
        for (var i = 0; i < columns.size(); i++) {
            final var info = columns.get(i);
            final var element = info.element();
            if (info.name().contains(".") || element.repetition() == Repetition.REPEATED) {
                continue;
            }
            final var typed = orders == null || i >= orders.size() || orders.get(i).typed();
            final var metadata = info.chunk().metadata();
            final var unsigned = Converter.unsigned(element);
            out.put(info.name(), !typed ? new ColumnBounds(null, null, null, null, group.rows(), false)
                    : Bounds.of(metadata == null ? null : metadata.statistics(), Converter.type(element),
                            group.rows(), unsigned == null ? null : unsigned.bits(), element));
        }
        return out;
    }

    /**
     * The indexes of {@code parsed}'s row groups that {@code filter} keeps, judged as a read judges them: by their
     * statistics and their bloom filters, read from {@code input}, which stays open. Throws {@link Malformed}: INVALID
     * for a filtered column the file lacks, IO or CORRUPT for a bloom filter that cannot be read.
     *
     * @param input   the open file
     * @param parsed  its parsed footer and tail
     * @param options how the file is read
     * @param filter  the filter
     * @param budget  the bytes the reads' whole-chunk buffers may hold at once
     * @return the kept indexes, ascending
     */
    public static List<Integer> kept(final Input input, final Parsed parsed, final ParquetOptions options,
            final RowFilter filter, final Budget budget) {
        return kept(input, parsed, options, filter, null, budget);
    }

    /**
     * As {@link #kept(Input, Parsed, ParquetOptions, RowFilter, Budget)}, judging only the groups {@code candidates}
     * names: no other group's statistics or bloom filter is read. Throws {@link Malformed} (INVALID) for a candidate
     * out of range, before any group is judged.
     *
     * @param input      the open file
     * @param parsed     its parsed footer and tail
     * @param options    how the file is read
     * @param filter     the filter
     * @param candidates the groups to judge, in any order, a repeat judged once; null for every group
     * @param budget     the bytes the reads' whole-chunk buffers may hold at once
     * @return the kept groups' indexes, in file order
     */
    public static List<Integer> kept(final Input input, final Parsed parsed, final ParquetOptions options,
            final RowFilter filter, final List<Integer> candidates, final Budget budget) {
        final var count = parsed.footer().groups().size();
        final var chosen = new BitSet(count);
        if (candidates == null) {
            chosen.set(0, count);
        } else {
            for (final var index : candidates) {
                if (index == null || index < 0 || index >= count) {
                    throw Malformed.invalid("Row group " + index + " is out of range: the file has " + count);
                }
                chosen.set(index);
            }
        }
        final var reader = new Reader(input, parsed, options, ScanOptions.builder().filter(filter).build(), budget);
        reader.known();
        final var out = new ArrayList<Integer>();
        for (var index = chosen.nextSetBit(0); index >= 0; index = chosen.nextSetBit(index + 1)) {
            if (!reader.skip(index)) {
                out.add(index);
            }
        }
        return out;
    }

    /**
     * The top-level {@code columns} of {@code parsed}'s row group {@code index}, in file order, from {@code input},
     * which stays open; with {@code rows}, only the rows at those places in the group. A selection is mapped to the
     * pages that hold it when every projected column has an offset index, and those pages alone are read; otherwise
     * the group is read whole and the rows taken. Throws {@link Malformed}: INVALID for a column the file lacks or a
     * dotted leaf name, and as a read fails.
     *
     * @param input   the open file
     * @param parsed  its parsed footer and tail
     * @param options how the file is read
     * @param columns the top-level columns to read
     * @param index   the row group's index, a precondition
     * @param rows    the places of the rows to keep, ascending and distinct within the group, or null for every row
     * @param budget  the bytes the reads' whole-chunk buffers may hold at once
     * @return the rows
     */
    public static Table group(final Input input, final Parsed parsed, final ParquetOptions options,
            final List<String> columns, final int index, final int[] rows, final Budget budget) {
        final var chosen = rows == null ? null : ranges(rows);
        final var reader = new Reader(input, parsed, options, ScanOptions.builder().projection(columns).build(),
                budget, chosen);
        final var spans = reader.new Part(index, Integer.MAX_VALUE).all();
        if (spans.isEmpty() && rows != null && reader.footer.groups().get(index).rows() > 0) {
            // The decoder picks each column's class from its chunk's encoding: decode the group's first row and keep
            // none, so a selection of no rows has the column classes a selection of rows has.
            return group(input, parsed, options, columns, index, new int[]{0}, budget).slice(0, 0);
        }
        final var table = spans.isEmpty() ? Table.empty(NAME, reader.schema())
                : joined(spans.stream().map(Span::rows).toList());
        return rows == null || table.size() == rows.length ? table : table.filter(rows);
    }

    /**
     * {@code rows}, ascending and distinct, as the ranges of their consecutive runs.
     */
    private static Ranges ranges(final int[] rows) {
        final var starts = new long[rows.length];
        final var ends = new long[rows.length];
        var count = 0;
        for (final var row : rows) {
            if (count > 0 && ends[count - 1] == row) {
                ends[count - 1] = row + 1L;
            } else {
                starts[count] = row;
                ends[count++] = row + 1L;
            }
        }
        return new Ranges(Arrays.copyOf(starts, count), Arrays.copyOf(ends, count));
    }

    /**
     * What {@code parsed}'s footer says of the top-level column {@code column}: its distinct count,
     * the sum of every row group's statistics' {@code distinct_count} (at most the file's rows) when each gives one,
     * and its least and greatest value across the groups when each states them in a known order. Nothing for a
     * nested or unknown column.
     *
     * @param parsed the parsed footer
     * @param column the column's name
     * @return the profile
     */
    public static Profile profile(final Parsed parsed, final String column) {
        final var footer = parsed.footer();
        final var layout = Layout.of(footer.schema());
        final var orders = footer.orders();
        var distinct = 0L;
        var counted = !footer.groups().isEmpty();
        Comparable<Object> low = null;
        Comparable<Object> high = null;
        var bounded = counted;
        for (final var group : footer.groups()) {
            final var columns = Groups.columns(footer.schema(), group, layout);
            Groups.Info info = null;
            var index = -1;
            for (var i = 0; i < columns.size(); i++) {
                if (columns.get(i).name().equals(column)) {
                    info = columns.get(i);
                    index = i;
                }
            }
            if (info == null) {
                return Profile.NONE;
            }
            final var metadata = info.chunk().metadata();
            final var stats = metadata == null ? null : metadata.statistics();
            if (stats == null) {
                return Profile.NONE;
            }
            if (stats.distinct() == null) {
                counted = false;
            } else {
                distinct += stats.distinct();
            }
            final var unsigned = Converter.unsigned(info.element());
            final var bounds = Bounds.of(stats, Converter.type(info.element()), group.rows(),
                    unsigned == null ? null : unsigned.bits(), info.element());
            final var typed = orders == null || index >= orders.size() || orders.get(index).typed();
            if (!typed || !(bounds.min() instanceof Long || bounds.min() instanceof Double
                    || bounds.min() instanceof String) || bounds.max() == null
                    || bounds.max().getClass() != bounds.min().getClass()) {
                bounded = false;
                continue;
            }
            @SuppressWarnings("unchecked")
            final var min = (Comparable<Object>) bounds.min();
            @SuppressWarnings("unchecked")
            final var max = (Comparable<Object>) bounds.max();
            if (low == null || min.compareTo(low) < 0) {
                low = min;
            }
            if (high == null || max.compareTo(high) > 0) {
                high = max;
            }
        }
        return new Profile(counted ? OptionalLong.of(Math.min(distinct, footer.rows())) : OptionalLong.empty(),
                bounded ? low : null, bounded ? high : null);
    }

    /**
     * The file open as {@code input} as {@link #read(Input, Parsed, ParquetOptions, ScanOptions, Budget)} reads it,
     * its batches (each kept row group one) left apart, each with its first row's place in the file ({@link Span}), so
     * a reader that addresses rows by their place may let the filter of {@code scan} prune row groups; {@link #join}
     * makes them the table {@code read} gives. {@code input} is closed on every path.
     *
     * @param input   the open file, which the read closes
     * @param parsed  the file's footer and tail, already read, or null to read them
     * @param options how the file is read, checked first
     * @param scan    the projection, filter and caps
     * @param budget  the bytes the whole-chunk buffers of the reader's reads may hold at once, or null for a budget of
     *                this read alone
     * @return the batches in file order, one empty batch at row 0 when no row group is kept; or the failure, as
     * {@code read} reports it
     */
    public static Result<List<Span>, ErrorDetails> spans(final Input input, final Parsed parsed,
            final ParquetOptions options, final ScanOptions scan, final Budget budget) {
        try (input) {
            final var checked = options.check();
            if (!checked.ok()) {
                return checked.cast();
            }
            return Malformed.capture(() -> new Reader(input, parsed, options, scan, budget).whole(scan));
        }
    }

    /**
     * The batches of one read, in file order, as one table: the table {@link #read} gives from the batches
     * {@link #spans} give, under the first one's schema.
     *
     * @param tables the batches, at least one
     * @return the table, or CORRUPT for batches whose columns cannot be joined
     */
    public static Result<Table, ErrorDetails> join(final List<Table> tables) {
        return Malformed.capture(() -> joined(tables));
    }

    private static Table joined(final List<Table> tables) {
        final var first = tables.getFirst();
        final var columns = new ArrayList<Column>(first.width());
        for (var i = 0; i < first.width(); i++) {
            final var at = i;
            final var pieces = tables.stream().map(table -> table.columns().get(at)).toList();
            columns.add(pieces.size() == 1 ? pieces.getFirst() : Malformed.unwrap(Column.concat(pieces)));
        }
        return corrupt(Table.of(NAME, columns, first.schema()));
    }

    /**
     * The file at {@code location} in batches, as {@link #batches(Storage, Location, Parsed, ParquetOptions,
     * int, ScanOptions, Budget)} reads them under a budget of this read alone.
     *
     * @param storage  the storage holding the file
     * @param location the file
     * @param parsed   the file's footer and tail, already read, or null to read them
     * @param options  how the file is read, checked first
     * @param size     the most rows in a batch
     * @param scan     the projection
     * @return the batches, or the failure
     */
    public static Stream<Result<Table, ErrorDetails>> batches(final Storage storage, final Location location,
            final Parsed parsed, final ParquetOptions options, final int size, final ScanOptions scan) {
        return batches(storage, location, parsed, options, size, scan, null);
    }

    /**
     * The file at {@code location} as tables of at most {@code size} rows, read page by page so a batch holds about
     * one page of each column, never a whole row group. The caps of {@code scan} are not applied. The stream holds
     * the open file until it ends or is closed.
     *
     * @param storage  the storage holding the file
     * @param location the file
     * @param parsed   the file's footer and tail, already read, or null to read them
     * @param options  how the file is read, checked first
     * @param size     the most rows in a batch
     * @param scan     the projection
     * @param budget   the bytes the whole-chunk buffers of the reader's reads may hold at once ({@link Budget}); a
     *                 stream closed early gives back what it holds
     * @return the batches, none for a file with no row groups; a failure, reported as {@link #read} reports it, ends
     * the stream with an Err, and options out of range or a size below 1 (INVALID) are its only element
     */
    public static Stream<Result<Table, ErrorDetails>> batches(final Storage storage, final Location location,
            final Parsed parsed, final ParquetOptions options, final int size, final ScanOptions scan,
            final Budget budget) {
        final var checked = options.check();
        if (!checked.ok()) {
            return Stream.of(checked.cast());
        }
        final var sized = Limits.batch(size);
        if (!sized.ok()) {
            return Stream.of(sized.cast());
        }
        final var opened = storage.open(location);
        if (!(opened instanceof Ok<Input, ErrorDetails>(var input))) {
            return Stream.of(opened.cast());
        }
        return batches(input, parsed, options, size, scan, budget);
    }

    /**
     * The file open as {@code input} in batches, as {@link #batches(Storage, Location, Parsed, ParquetOptions, int,
     * ScanOptions, Budget)} reads them: the batches of a file already open, its footer parsed from it
     * ({@link #parsed(Input)}), so the file is opened once. The stream closes {@code input} when it ends or is closed,
     * and at once when it fails before its first batch.
     *
     * @param input   the open file
     * @param parsed  the file's footer and tail, already read, or null to read them
     * @param options how the file is read, checked first
     * @param size    the most rows in a batch
     * @param scan    the projection
     * @param budget  the bytes the whole-chunk buffers of the reader's reads may hold at once, or null for a budget of
     *                this read alone
     * @return the batches, or the failure, as the other {@code batches} reports it
     */
    public static Stream<Result<Table, ErrorDetails>> batches(final Input input, final Parsed parsed,
            final ParquetOptions options, final int size, final ScanOptions scan, final Budget budget) {
        return spans(input, parsed, options, size, scan, budget).map(Reader::rows);
    }

    /**
     * The batch of {@code span}, or its failure.
     */
    private static Result<Table, ErrorDetails> rows(final Result<Span, ErrorDetails> span) {
        return span instanceof Ok<Span, ErrorDetails>(var value) ? Result.ok(value.rows()) : span.cast();
    }

    /**
     * The file open as {@code input} in batches, as {@link #batches(Input, Parsed, ParquetOptions, int, ScanOptions,
     * Budget)} reads them, each with its first row's place in the file ({@link Span}), so a
     * reader that addresses rows by their place (a Delta deletion vector) may let the filter of {@code scan} prune row
     * groups. The stream closes {@code input} when it ends or is closed, and at once when it fails before its first
     * batch.
     *
     * @param input   the open file
     * @param parsed  the file's footer and tail, already read, or null to read them
     * @param options how the file is read, checked first
     * @param size    the most rows in a batch
     * @param scan    the projection and filter
     * @param budget  the bytes the whole-chunk buffers of the reader's reads may hold at once, or null for a budget of
     *                this read alone
     * @return the batches, or the failure, as {@code batches} reports it
     */
    public static Stream<Result<Span, ErrorDetails>> spans(final Input input, final Parsed parsed,
            final ParquetOptions options, final int size, final ScanOptions scan, final Budget budget) {
        final var checked = options.check();
        if (!checked.ok()) {
            input.close();
            return Stream.of(checked.cast());
        }
        final var sized = Limits.batch(size);
        if (!sized.ok()) {
            input.close();
            return Stream.of(sized.cast());
        }
        final var reader = Malformed.capture(() -> {
            final var made = new Reader(input, parsed, options, scan, budget);
            made.known();
            return made;
        });
        if (!(reader instanceof Ok<Reader, ErrorDetails>(var opener))) {
            input.close();
            return Stream.of(reader.cast());
        }
        final var parts = opener.new Batches(size);
        final var batches = Ending.of(parts, parts::close);
        return StreamSupport.stream(Spliterators.spliteratorUnknownSize(batches, Spliterator.ORDERED), false)
                .onClose(batches::release);
    }

    /**
     * The value of {@code result}, or its failure as CORRUPT.
     */
    private static <T> T corrupt(final Result<T, ErrorDetails> result) {
        if (result instanceof Err<T, ErrorDetails>(var error)) {
            throw Malformed.corrupt(error.message());
        }
        return result.value();
    }

    /**
     * The types of {@code fields} by name, as the flat paths judge statistics.
     */
    private static Map<String, DataType> types(final List<Leaf> fields) {
        final var types = new HashMap<String, DataType>();
        for (final var field : fields) {
            types.put(field.name(), field.type());
        }
        return types;
    }

    /**
     * The {@code length} bytes at {@code offset} of a page index, or null when they pass {@code cap} (the page cap),
     * which leaves the chunk's pages unpruned, as a too-large bloom filter does, rather than reading them;
     * CORRUPT when they lie outside the file or read short.
     *
     * @param input  the file
     * @param offset where the index starts
     * @param length its stated length
     * @param cap    the most bytes read for it
     * @return the bytes, or null
     */
    static byte[] bounded(final Input input, final long offset, final int length, final long cap) {
        if (offset < 0 || length <= 0 || offset > input.length() - length) {
            throw Malformed.corrupt("A Parquet page index of " + length + " bytes at " + offset + " is damaged");
        }
        if (length > cap) {
            return null;
        }
        final var bytes = Malformed.unwrap(input.read(offset, length));
        if (bytes.length != length) {
            throw Malformed.corrupt("A Parquet page index of " + length + " bytes at " + offset + " is damaged");
        }
        return bytes;
    }

    /**
     * An empty column for {@code field}: a column no row group holds.
     */
    private static Column empty(final Field field) {
        return Malformed.unwrap(ListColumn.of(field.name(), field.type(), List.of(), field.nullable()));
    }

    /**
     * The footer's schema with only the top-level fields the projection names, in file order. A name that is not a
     * top-level field, a dotted leaf among them, is INVALID, unless {@link ParquetOptions#optional} passes over it.
     */
    private List<SchemaElement> select() {
        final var schema = footer.schema();
        if (projection == null) {
            return schema;
        }
        final var top = Tree.build(schema).children();
        final var names = new HashSet<String>();
        for (final var node : top) {
            names.add(node.element().name());
        }
        final var missing = projection.stream().filter(name -> !names.contains(name)).toList();
        if (!missing.isEmpty() && !options.optional()) {
            throw new Malformed(new ErrorDetails(Kind.INVALID, "Unknown column(s) in projection: "
                    + String.join(", ", missing)));
        }
        final var kept = top.stream().filter(node -> projection.contains(node.element().name())).toList();
        final var out = new ArrayList<SchemaElement>();
        out.add(SchemaElement.builder().name(schema.getFirst().name()).children(kept.size()).build());
        for (final var node : kept) {
            // A field's subtree is contiguous in the schema, up to its last leaf.
            var last = node;
            while (!last.leaf()) {
                last = last.children().getLast();
            }
            out.addAll(schema.subList(node.index(), last.index() + 1));
        }
        return out;
    }

    /**
     * The columns of a read {@link Dremel} does not assemble: the selected leaves, in file order.
     */
    private List<Leaf> fields() {
        if (projection == null) {
            return leaves;
        }
        return leaves.stream().filter(leaf -> paths.contains(leaf.name())).toList();
    }

    /**
     * The names of the selected columns, for the row group readers: null for all of them.
     */
    private List<String> names() {
        return projection == null ? null : List.copyOf(paths);
    }

    /**
     * Throws INVALID for a filtered column the file lacks, as for an unknown projected column, since a filter on a
     * column that does not exist is a caller's error.
     */
    private void known() {
        if (filter == null) {
            return;
        }
        final var names = new HashSet<>(layout.paths());
        final var missing = filter.columns().stream().filter(name -> !names.contains(key(name))).sorted().toList();
        if (!missing.isEmpty()) {
            throw new Malformed(new ErrorDetails(Kind.INVALID, "Unknown column(s) in filter: "
                    + String.join(", ", missing)));
        }
    }

    /**
     * The key ({@link Tree#key}) of the column a filter names: the top-level column of that name, else the nested leaf
     * whose dotted path it is; the name itself when neither is.
     */
    private String key(final String name) {
        final var paths = layout.paths();
        if (paths.contains(name)) {
            return name;
        }
        return paths.stream().filter(path -> Tree.name(path).equals(name)).findFirst().orElse(name);
    }

    private Schema schema() {
        return nested ? corrupt(Schema.of(Dremel.fields(selected))) : output;
    }

    /**
     * The schema of {@code fields}, the one {@link #schema()}, {@link #read} and {@link #batches} give. A tolerant read
     * pads a truncated page with nulls whatever the file declares, so in that mode every field is nullable; otherwise
     * each is nullable as declared.
     */
    private Schema schema(final List<Leaf> fields) {
        final var out = new ArrayList<Field>(fields.size());
        for (final var leaf : fields) {
            final var nullable = leaf.nullable() || options.tolerate();
            out.add(new Field(leaf.name(), leaf.type(), nullable, leaf.metadata(), null, List.of(), leaf.precision(),
                    leaf.scale(), leaf.id()));
        }
        return corrupt(Schema.of(out));
    }

    /**
     * Whether {@code group} can be skipped. The filter is judged against the group's statistics
     * for each column it names, so the group is skipped only when they prove no row matches. A filtered column whose
     * declared sort order this reader does not know has no bounds and keeps the group. A column absent from
     * {@code types}, one outside the projection, is judged by its own type, so that a numeric filter prunes whatever
     * is projected.
     *
     * @param index the row group's index
     */
    private boolean skip(final int index) {
        if (filter == null) {
            return false;
        }
        if (verdicts[index] == null) {
            verdicts[index] = judge(footer.groups().get(index));
        }
        return verdicts[index];
    }

    /**
     * Whether the leaf {@code info} lies under a list or map, whose statistics count its elements, not rows.
     */
    private boolean repeated(final Groups.Info info) {
        final var levels = layout.levels().get(info.index());
        return levels != null && levels.repetition() > 0;
    }

    /**
     * Whether {@code group}'s statistics prove no row matches the filter, as {@link #skip} judges it.
     */
    private boolean judge(final RowGroup group) {
        final var columns = Groups.columns(footer.schema(), group, layout);
        final var positions = new HashMap<String, Integer>();
        for (var i = 0; i < columns.size(); i++) {
            positions.put(columns.get(i).name(), i);
        }
        final var orders = footer.orders();
        final var bounds = new HashMap<String, ColumnBounds>();
        for (final var name : filter.columns()) {
            final var index = positions.get(key(name));
            if (index == null || orders != null && index < orders.size() && !orders.get(index).typed()) {
                continue;
            }
            final var info = columns.get(index);
            // A leaf under a list or map counts its elements, not rows, in null_count and bounds: no statistics.
            if (repeated(info)) {
                bounds.put(name, new ColumnBounds(null, null, null, null, group.rows(), false));
                continue;
            }
            final var type = types == null ? Converter.type(info.element())
                    : types.getOrDefault(name, Converter.type(info.element()));
            // An unsigned column's statistics are reinterpreted by its own element, never one sharing its name.
            final var unsigned = Converter.unsigned(info.element());
            final var metadata = info.chunk().metadata();
            bounds.put(name, Bounds.of(metadata == null ? null : metadata.statistics(), type, group.rows(),
                    unsigned == null ? null : unsigned.bits(), info.element()));
        }
        return !filter.keep(bounds) || absent(filter, columns, positions, new HashMap<>());
    }

    /**
     * Whether the bloom filters of a group's chunks prove no row matches {@code part}: an equality whose column's
     * filter says its value is absent, an AND of which one part is, an OR of which every part is.
     * Each chunk's filter is read once a group, into {@code filters}.
     */
    private boolean absent(final RowFilter part, final List<Groups.Info> columns, final Map<String, Integer> positions,
            final Map<Integer, Optional<Bloom>> filters) {
        return switch (part) {
            case RowFilter.Compare(var column, var operation, var value) when operation == FilterOp.EQ -> {
                final var index = positions.get(key(column));
                if (index == null) {
                    yield false;
                }
                final var info = columns.get(index);
                final var hash = Blooms.hash(value, info.element());
                final var metadata = info.chunk().metadata();
                if (hash == null || metadata == null) {
                    yield false;
                }
                final var filter = filters.computeIfAbsent(index, ignored -> Optional.ofNullable(Blooms.load(input,
                        metadata)));
                yield filter.isPresent() && !filter.get().contains(hash);
            }
            case RowFilter.And(var parts) -> parts.stream().anyMatch(each -> absent(each, columns, positions,
                    filters));
            case RowFilter.Or(var parts) -> !parts.isEmpty() && parts.stream().allMatch(each -> absent(each, columns,
                    positions, filters));
            default -> false;
        };
    }

    /**
     * What the page indexes leave of {@code group}, the rows kept those {@link #chosen} names or else those the filter's
     * pages may match: null to read it whole, when there is neither chosen rows nor a filter, a column is nested or reads tolerantly, a projected column has no offset index, or the indexes keep
     * every row. A filtered column's pages are judged by their min, max and NULL count as {@link #judge} judges a
     * group's; one without a column index keeps every row.
     */
    private Pruned pages(final RowGroup group) {
        if (filter == null && chosen == null || options.tolerate()) {
            return null;
        }
        final var columns = Groups.columns(footer.schema(), group, layout);
        final var positions = new HashMap<String, Integer>();
        for (var i = 0; i < columns.size(); i++) {
            positions.put(columns.get(i).name(), i);
        }
        final var names = names();
        final var offsets = new HashMap<Integer, OffsetIndex>();
        for (var i = 0; i < columns.size(); i++) {
            if (names == null || names.contains(columns.get(i).name())) {
                final var index = offsets(columns.get(i), group.rows());
                if (index == null) {
                    return null;
                }
                offsets.put(i, index);
            }
        }
        if (offsets.isEmpty()) {
            return null;
        }
        final var kept = chosen != null ? chosen : ranges(filter, columns, positions, offsets, group.rows());
        if (kept.count() == group.rows()) {
            return null;
        }
        final var skipped = new HashMap<String, Map<Long, Integer>>();
        final var read = new HashMap<String, Ranges>();
        for (final var entry : offsets.entrySet()) {
            final var pages = entry.getValue().pages();
            final var passed = new HashMap<Long, Integer>();
            final var reads = new Ranges.Builder();
            final var firsts = pages.stream().mapToLong(page -> page.first()).toArray();
            final var held = kept.pages(firsts, group.rows());
            for (var i = 0; i < pages.size(); i++) {
                if (held[i]) {
                    reads.add(firsts[i], i + 1 < pages.size() ? firsts[i + 1] : group.rows());
                } else {
                    passed.put(pages.get(i).offset(), pages.get(i).size());
                }
            }
            final var name = columns.get(entry.getKey()).name();
            skipped.put(name, passed);
            read.put(name, reads.build());
        }
        return new Pruned(kept, skipped, read);
    }

    /**
     * The rows of a group of {@code rows} that {@code part} may match, by the column indexes of the columns it names:
     * an AND the rows every part may, an OR those any part may.
     */
    private Ranges ranges(final RowFilter part, final List<Groups.Info> columns, final Map<String, Integer> positions,
            final Map<Integer, OffsetIndex> offsets, final long rows) {
        return switch (part) {
            case RowFilter.And(var parts) -> {
                var out = Ranges.all(rows);
                for (final var each : parts) {
                    out = out.and(ranges(each, columns, positions, offsets, rows));
                }
                yield out;
            }
            case RowFilter.Or(var parts) -> {
                var out = new Ranges(new long[0], new long[0]);
                for (final var each : parts) {
                    out = out.or(ranges(each, columns, positions, offsets, rows));
                }
                yield parts.isEmpty() ? Ranges.all(rows) : out;
            }
            case RowFilter.Compare compare -> column(part, compare.column(), columns, positions, offsets, rows);
            case RowFilter.Nulls nulls -> column(part, nulls.column(), columns, positions, offsets, rows);
            default -> Ranges.all(rows);
        };
    }

    /**
     * The rows whose pages of {@code name} may match {@code part}, a comparison or NULL test on that column.
     */
    private Ranges column(final RowFilter part, final String name, final List<Groups.Info> columns,
            final Map<String, Integer> positions, final Map<Integer, OffsetIndex> offsets, final long rows) {
        final var index = positions.get(key(name));
        final var orders = footer.orders();
        if (index == null || orders != null && index < orders.size() && !orders.get(index).typed()) {
            return Ranges.all(rows);
        }
        final var info = columns.get(index);
        final var chunk = info.chunk();
        if (repeated(info) || chunk.columnIndexOffset() == null || chunk.columnIndexLength() == null) {
            return Ranges.all(rows);
        }
        final var places = offsets.containsKey(index) ? offsets.get(index) : offsets(info, rows);
        if (places == null) {
            return Ranges.all(rows);
        }
        final var values = index(chunk.columnIndexOffset(), chunk.columnIndexLength(), ColumnIndex::read);
        if (values == null) {
            return Ranges.all(rows);
        }
        final var pages = places.pages();
        if (values.nulls().size() != pages.size() || values.mins().size() != pages.size()
                || values.maxes().size() != pages.size()
                || values.counts() != null && values.counts().size() != pages.size()) {
            throw Malformed.corrupt("The Parquet column index of " + name + " does not match its " + pages.size()
                    + " pages");
        }
        final var type = types == null ? Converter.type(info.element())
                : types.getOrDefault(name, Converter.type(info.element()));
        final var unsigned = Converter.unsigned(info.element());
        final var out = new Ranges.Builder();
        for (var i = 0; i < pages.size(); i++) {
            final var from = pages.get(i).first();
            final var to = i + 1 < pages.size() ? pages.get(i + 1).first() : rows;
            final var empty = values.nulls().get(i);
            final Long count = values.counts() != null ? values.counts().get(i) : empty ? Long.valueOf(to - from)
                    : null;
            final var stats = new Statistics(null, null, count, null, empty ? null : values.maxes().get(i),
                    empty ? null : values.mins().get(i));
            final var bounds = Bounds.of(stats, type, to - from, unsigned == null ? null : unsigned.bits(),
                    info.element());
            if (part.keep(Map.of(name, bounds))) {
                out.add(from, to);
            }
        }
        return out.build();
    }

    /**
     * The offset index of {@code info}'s chunk in a group of {@code rows}, or null when it has none; CORRUPT when its
     * pages are not in order from the group's first row or lie outside the chunk.
     */
    private OffsetIndex offsets(final Groups.Info info, final long rows) {
        final var chunk = info.chunk();
        final var metadata = chunk.metadata();
        if (chunk.offsetIndexOffset() == null || chunk.offsetIndexLength() == null || metadata == null) {
            return null;
        }
        final var index = index(chunk.offsetIndexOffset(), chunk.offsetIndexLength(), OffsetIndex::read);
        if (index == null) {
            return null;
        }
        final var dictionary = metadata.dictionaryOffset();
        final var start = dictionary != null && dictionary > 0 ? Math.min(dictionary, metadata.dataOffset())
                : metadata.dataOffset();
        // Each bound is checked as n > length - position, never position + n > length, which a value near 2^63 wraps.
        if (metadata.compressed() < 0 || start > Long.MAX_VALUE - metadata.compressed()) {
            throw Malformed.corrupt("The Parquet offset index of " + info.name() + " is damaged");
        }
        final var end = start + metadata.compressed();
        var last = -1L;
        for (final var page : index.pages()) {
            final var first = last < 0 ? page.first() == 0 : page.first() > last && page.first() < rows;
            if (!first || page.offset() < start || page.size() <= 0 || page.size() > end - page.offset()) {
                throw Malformed.corrupt("The Parquet offset index of " + info.name() + " is damaged");
            }
            last = page.first();
        }
        return index.pages().isEmpty() ? null : index;
    }

    /**
     * The index struct {@code parse} reads from the {@code length} bytes at {@code offset}, or null past the page cap.
     */
    private <T> T index(final long offset, final int length, final Function<CompactReader, T> parse) {
        final var bytes = bounded(input, offset, length, options.page());
        return bytes == null ? null : parse.apply(new CompactReader(bytes));
    }

    /**
     * The index of the first row group from {@code from} on that the filter keeps, counting the groups it passes over
     * as pruned and the kept group's columns as read: the one loop over the kept row groups
     * of {@link #read} and {@link #batches}.
     *
     * @return the index, or -1 when none is left
     */
    private int kept(final int from) {
        final var groups = footer.groups();
        for (var index = from; index < groups.size(); index++) {
            if (skip(index)) {
                Counters.prune();
                continue;
            }
            Counters.read(nested ? paths.size() : fields.size());
            return index;
        }
        return -1;
    }

    /**
     * The file as one table, which collects the batches with each row group one batch. The
     * caps of {@code scan} are checked on each group's declared size before it is decoded, and on the rows and bytes
     * read after it. With a {@link ParquetOptions#concurrency} above 1, a flat file's row groups are decoded ahead
     * ({@link Ahead}).
     */
    private Table table(final ScanOptions scan) {
        return joined(whole(scan).stream().map(Span::rows).toList());
    }

    /**
     * The batches of {@link #table}, each with its first row's place, in file order; one empty batch at row 0 when no
     * row group is kept.
     */
    private List<Span> whole(final ScanOptions scan) {
        known();
        final var tables = new ArrayList<Span>();
        var rows = 0L;
        var bytes = 0L;
        try (var ahead = options.concurrency() > 1 && !nested ? new Ahead(scan) : null) {
            for (var index = kept(0); index >= 0; index = kept(index + 1)) {
                final var group = footer.groups().get(index);
                // The declared size first: a single oversized group fails before it is decoded.
                Malformed.unwrap(Limits.enforce(rows + group.rows(), bytes + group.bytes(), scan.maxRows(),
                        scan.maxBytes(), LABEL));
                final var batches = ahead == null ? new Part(index, Integer.MAX_VALUE).all()
                        : ahead.take(index, rows, bytes);
                for (final var batch : batches) {
                    rows += batch.rows().size();
                    // Sizing a nested batch walks every value, so it is skipped with no byte cap.
                    bytes += nested && scan.maxBytes() == null ? 0 : batch.rows().memory();
                    Malformed.unwrap(Limits.enforce(rows, bytes, scan.maxRows(), scan.maxBytes(), LABEL));
                    tables.add(batch);
                }
            }
        }
        if (tables.isEmpty()) {
            final var schema = schema();
            final var columns = schema.fields().stream().map(Reader::empty).toList();
            return List.of(new Span(corrupt(Table.of(NAME, columns, schema)), 0));
        }
        return tables;
    }

    /**
     * A batch of a read with the file row its first row is: its row group's first, counting every group before it,
     * pruned or not, plus the rows before it in the group.
     *
     * @param rows  the batch
     * @param first the file row of the batch's first row
     */
    public record Span(Table rows, long first) {
    }

    /**
     * A footer parsed once and the tail of the file it was read from, to hand to a later read of the same file, whose
     * chunks inside the tail are then served from it with no read.
     *
     * @param footer the parsed footer
     * @param tail   the file's last 64 KiB, or all of a smaller file
     */
    public record Parsed(FileMetaData footer, Tail tail) {

        private static long length(final byte[] bytes) {
            return bytes == null ? 0 : bytes.length;
        }

        /**
         * An estimate of the heap this footer and its tail hold: the tail's bytes, and for the decoded footer 128 bytes
         * a schema element, 96 a row group, and 400 a column chunk (its metadata, encodings, path and statistics
         * objects) plus its statistics' bytes, measured against the heap a few thousand parsed footers took.
         *
         * @return the bytes
         */
        public long memory() {
            var bytes = 400L + tail.bytes().length + 128L * footer.schema().size();
            for (final var group : footer.groups()) {
                bytes += 96;
                for (final var chunk : group.columns()) {
                    bytes += 400;
                    final var statistics = chunk.metadata() == null ? null : chunk.metadata().statistics();
                    if (statistics != null) {
                        bytes += length(statistics.max()) + length(statistics.min()) + length(statistics.maxValue())
                                + length(statistics.minValue());
                    }
                }
            }
            return bytes;
        }
    }

    /**
     * The row groups of one flat read decoded ahead of it. Up to
     * {@link ParquetOptions#concurrency} groups are decoded at once on a pool of that many platform threads, created
     * for the read and shut down, its threads joined, when the read ends on any path. The read still takes each group
     * in file order and checks the caps before and after it as the serial read does, so its table, its failure (the
     * first in file order) and the counters are the serial read's. A group is decoded ahead only while the declared
     * sizes of the groups from the one taken to it keep the read under the caps: the declared size is a lower bound on
     * the decoded one, so a group the serial read rejects before decoding is not decoded either. The decoders share
     * the read's {@link Input}, whose reads are safe from several threads at once.
     */
    private final class Ahead implements AutoCloseable {

        private final ScanOptions scan;
        private final List<Thread> threads = new CopyOnWriteArrayList<>();
        private final Map<Integer, Future<List<Span>>> pending = new HashMap<>();
        private final ExecutorService pool;

        Ahead(final ScanOptions scan) {
            this.scan = scan;
            final var factory = Thread.ofPlatform().name(THREAD, 0).daemon(true).factory();
            this.pool = Executors.newFixedThreadPool(options.concurrency(), task -> {
                final var thread = factory.newThread(task);
                threads.add(thread);
                return thread;
            });
        }

        /**
         * The batches {@code future} decodes; its failure is thrown here, as the serial read throws it.
         */
        private static List<Span> join(final Future<List<Span>> future) {
            try {
                return future.get();
            } catch (final InterruptedException error) {
                Thread.currentThread().interrupt();
                throw new Malformed(new ErrorDetails(Kind.TIMEOUT, "Interrupted waiting for a Parquet row group",
                        error));
            } catch (final ExecutionException error) {
                // A Malformed is the group's failure; anything else is a programming error, thrown as itself.
                if (error.getCause() instanceof RuntimeException failure) {
                    throw failure;
                }
                if (error.getCause() instanceof Error failure) {
                    throw failure;
                }
                throw new IllegalStateException(error.getCause());
            }
        }

        /**
         * Row group {@code index}, which has passed its declared-size check, decoded into its batches; the unpruned
         * groups after it are started first, up to the concurrency, while their declared sizes keep the read under
         * the caps.
         *
         * @param rows  the rows of the groups taken before it
         * @param bytes the decoded bytes of the groups taken before it
         */
        List<Span> take(final int index, final long rows, final long bytes) {
            final var groups = footer.groups();
            var total = rows;
            var size = bytes;
            for (var next = index; next < groups.size() && pending.size() < options.concurrency(); next++) {
                final var group = groups.get(next);
                if (next > index) {
                    // A group whose pruning fails is left for the read to reach, and fail on, in file order.
                    final var at = next;
                    final var skipped = Malformed.capture(() -> skip(at));
                    if (!skipped.ok()) {
                        break;
                    }
                    if (skipped.value()) {
                        continue;
                    }
                }
                total += group.rows();
                size += group.bytes();
                if (next > index && !Limits.enforce(total, size, scan.maxRows(), scan.maxBytes(), LABEL).ok()) {
                    break;
                }
                final var start = next;
                pending.computeIfAbsent(start, key -> pool.submit(() -> new Part(start, Integer.MAX_VALUE).all()));
            }
            return join(pending.remove(index));
        }

        /**
         * Stops the pool, interrupting any group still decoding, and waits for its threads to end.
         */
        @Override
        public void close() {
            pool.shutdownNow();
            var interrupted = false;
            for (final var thread : threads) {
                while (true) {
                    try {
                        thread.join();
                        break;
                    } catch (final InterruptedException error) {
                        interrupted = true;
                    }
                }
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * One kept row group read in batches of at most {@code size} rows: the one driver of {@link #read} and {@link
     * #batches}. A flat group is read through a lockstep cursor over its columns ({@link Groups.Rows}), every column in
     * step, so the peak is about one batch and the open page of each column. A group {@link Dremel} reassembles is read
     * in windows of the batch size's records, each leaf ({@link Feed}) pulling page windows until it holds the window's
     * records whole and dropping what the assembler took, so the peak is a window of records and each leaf's current
     * page; its records must be its declared rows. Each part stands alone, holding nothing but the file, so row groups
     * can be read independently of each other.
     */
    private final class Part {

        private final int index;
        private final int size;
        private final long start;
        private final Groups.Rows cursor;
        private final Map<String, Feed> feeds;
        private final Dremel assembler;
        private long records;
        private int batch;

        // The row of the group the last batch of a flat group started at.
        private long first;

        Part(final int index, final int size) {
            this.index = index;
            this.size = size;
            this.start = starts[index];
            final var group = footer.groups().get(index);
            if (nested) {
                this.cursor = null;
                this.feeds = Groups.feeds(input, footer.schema(), group, layout, paths, options, budget);
                this.assembler = new Dremel(selected);
            } else {
                this.cursor = Groups.cursor(input, footer.schema(), group, layout, names(), options, budget,
                        pages(group));
                this.feeds = null;
                this.assembler = null;
            }
        }

        /**
         * Every batch of the group, its chunks' buffers given back on every path.
         */
        List<Span> all() {
            try {
                final var out = new ArrayList<Span>();
                for (var table = next(); table != null; table = next()) {
                    out.add(table);
                }
                return out;
            } finally {
                close();
            }
        }

        /**
         * Gives back the buffers of the group's chunks read whole and not read to their end.
         */
        void close() {
            if (nested) {
                feeds.values().forEach(Feed::close);
            } else {
                cursor.close();
            }
        }

        /**
         * The group's next batch with its first row's place in the file, or null after its last.
         */
        Span next() {
            final var table = nested ? window() : rows();
            if (table == null) {
                return null;
            }
            final var span = new Span(table, start + (cursor != null ? first : records));
            records += table.size();
            return span;
        }

        /**
         * The next rows of a flat group, every selected column in step.
         */
        private Table rows() {
            first = cursor.row();
            final var data = cursor.next(size);
            if (data == null) {
                return null;
            }
            final var columns = new ArrayList<Column>(fields.size());
            for (final var field : output.fields()) {
                final var column = data.get(field.name());
                columns.add(column != null ? column : empty(field));
            }
            return corrupt(Table.of("parquet_batch_" + index + "_" + batch++, columns, output));
        }

        /**
         * The next window of records of a group {@link Dremel} reassembles.
         */
        private Table window() {
            final var count = whole(size);
            if (count == 0) {
                for (final var feed : feeds.values()) {
                    feed.finish();
                }
                // The group's records are its declared rows.
                final var declared = footer.groups().get(index).rows();
                if (records != declared && !options.tolerate() && !feeds.isEmpty()) {
                    throw Malformed.corrupt("Parquet row group declares " + declared + " rows but holds " + records
                            + " records");
                }
                return null;
            }
            final var leaves = new LinkedHashMap<String, Dremel.Raw>();
            feeds.forEach((path, feed) -> leaves.put(path, feed.leaf()));
            final var built = assembler.assemble(leaves, count);
            feeds.forEach((path, feed) -> feed.drop(assembler.taken(path), count));
            return corrupt(Table.of("parquet_nested_batch_" + index + "_" + batch++, built.columns(),
                    corrupt(Schema.of(built.fields()))));
        }

        /**
         * The records every leaf holds whole, at most {@code limit}, after pulling windows into each until it holds
         * {@code limit} or is read to its end.
         */
        private int whole(final int limit) {
            // A schema with no leaf holds no records.
            var count = feeds.isEmpty() ? 0 : limit;
            for (final var feed : feeds.values()) {
                while (feed.whole() < limit && feed.pull(limit)) {
                    // Pulled a window.
                }
                count = Math.min(count, feed.whole());
            }
            return count;
        }
    }

    /**
     * The batches of a read: each kept row group's {@link Part} in turn, so a batch holds
     * about one page of each column, never a whole row group; a group's declared {@code total_byte_size} decides
     * nothing.
     */
    private final class Batches implements Supplier<Span> {

        private final int size;
        private int from;
        private Part part;

        Batches(final int size) {
            this.size = size;
        }

        /**
         * The next batch, or null at the end.
         */
        @Override
        public Span get() {
            while (true) {
                if (part == null) {
                    final var group = kept(from);
                    if (group < 0) {
                        return null;
                    }
                    from = group + 1;
                    part = new Part(group, size);
                }
                final var table = part.next();
                if (table != null) {
                    return table;
                }
                part = null;
            }
        }

        /**
         * Gives back the open group's buffers and closes the file; {@link Ending} runs it once.
         */
        void close() {
            if (part != null) {
                part.close();
                part = null;
            }
            input.close();
        }
    }
}

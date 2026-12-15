package com.libdbm.bigdata.format.dataset;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Copies;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Memo;
import com.libdbm.bigdata.format.dataset.internal.Hive;
import com.libdbm.bigdata.format.dataset.internal.Listing;
import com.libdbm.bigdata.format.dataset.internal.Pushdown;
import com.libdbm.bigdata.format.dataset.internal.Union;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.Formats;
import com.libdbm.bigdata.scan.Scan;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.scan.internal.Held;
import com.libdbm.bigdata.scan.internal.Sized;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.util.Parallel;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * Reads a directory, a glob or a single file as one table. The files are those a registered format reads, each
 * opened by its extension through the {@link Formats} registry of the
 * options ({@link DatasetOptions#formats}, the installed one by default) with no stat; a Delta or Iceberg table at
 * the location is read as that table, and one below it is refused. The {@code key=value} directories below the root
 * are columns, and the files' schemas are unified by name, a column a file lacks null-filled.
 */
public final class DatasetReader {

    /**
     * The least concurrency of the footer pass, whatever {@link DatasetOptions#concurrency} is: it reads only the
     * files' footers, a small read each that waits mostly on storage, so 16 at once take a pruned read of 400 files at
     * 3 ms a read from 1.8 s to about a sixteenth of it.
     */
    static final int PASS = 16;
    /**
     * The name of the table a read returns.
     */
    private static final String NAME = "dataset";
    /**
     * How the caps name a dataset in a failure.
     */
    private static final String LABEL = "dataset";
    /**
     * The most files whose scans the schema pass keeps for the stream, each with its parsed footer and no open file.
     * A Parquet scan keeps its footer and the tail of up to 64 KiB it was read from, so
     * this many hold at most about 16 MiB beyond their footers; past it, each file keeps only its pushdown and has its
     * footer parsed again when it is read.
     */
    private static final int SCANS = 256;
    private final DatasetOptions options;

    /**
     * The footers this reader read, by storage, location and listed length, up to {@link DatasetOptions#footers}
     * bytes.
     */
    private final Memo<Key, Footer> footers;

    /**
     * A reader with {@code options}. Throws {@link NullPointerException} for null options.
     *
     * @param options how the dataset is read
     */
    public DatasetReader(final DatasetOptions options) {
        this.options = Objects.requireNonNull(options, "options");
        this.footers = new Memo<>(options.footers());
    }

    /**
     * What the files read so far, {@code totals} of rows and bytes, leave of the caps of {@code scan}, as the next
     * file's caps: none past a cap that is off, and none below 0. The bytes left are the byte cap less the totals
     * with {@link Limits#OVERHEAD}, so a file passes them exactly when the totals with it pass the cap.
     */
    private static ScanOptions left(final ScanOptions scan, final long[] totals) {
        final var rows = scan.maxRows() == null ? null : Math.max(0, scan.maxRows() - totals[0]);
        final var bytes = scan.maxBytes() == null ? null : Math.max(0, scan.maxBytes()
                - (long) Math.ceil(totals[1] * Limits.OVERHEAD));
        return new ScanOptions(rows, bytes, scan.projection(), scan.filter(), scan.limit());
    }

    /**
     * The places in the listing of the files whose partition values {@code filter} keeps, in order.
     */
    private static List<Integer> kept(final Hive hive, final RowFilter filter) {
        final var out = new ArrayList<Integer>();
        for (var i = 0; i < hive.values().size(); i++) {
            if (hive.keep(filter, i)) {
                out.add(i);
            }
        }
        return out;
    }

    /**
     * The places {@code 0} to {@code count - 1}.
     */
    private static List<Integer> range(final int count) {
        return IntStream.range(0, count).boxed().toList();
    }

    /**
     * File {@code index} of the listing's key in the footer cache, or null when its length is not known (a table).
     */
    private static Key key(final Storage storage, final Listing listing, final int index) {
        final var length = listing.lengths().get(index);
        return length < 0 ? null : new Key(storage, listing.files().get(index), length);
    }

    /**
     * The batches of {@code reader}, file {@code index} of the listing, pushed down, conformed to {@code schema}.
     */
    private static Stream<Result<Table, ErrorDetails>> stream(final Scan reader, final Pushdown pushdown,
            final Hive hive, final int index, final Schema schema, final int size, final ScanOptions scan) {
        // Conformed to the projected fields alone: a pinned field the projection leaves out is not filled.
        final var shape = scan.projection() == null ? schema : new Schema(schema.fields().stream()
                .filter(field -> scan.projection().contains(field.name())).toList());
        return reader.batches(size, pushdown.projection(), pushdown.filter()).map(batch -> batch.then(table -> hive
                .columns(table, index)).then(table -> Union.fits(shape, table.schema()).then(
                        ignored -> Columns
                                .unify(NAME, List.of(table), shape)))
                .then(table -> scan.projection() == null ? Result.ok(table)
                        : table.select(scan.projection())));
    }

    /**
     * {@code read}, a cap passed by one file named as the dataset's: the
     * dataset's cap of {@code scan}, since the file was read against what was left of it.
     */
    private static Result<Table, ErrorDetails> relabel(final Result<Table, ErrorDetails> read, final String label,
            final ScanOptions scan) {
        if (read.ok() || read.error().kind() != Kind.LIMIT || !read.error().message().startsWith(label)) {
            return read;
        }
        final var rest = read.error().message().substring(label.length());
        if (rest.startsWith(" exceeds maxRows=") && scan.maxRows() != null) {
            return Limits.enforce(scan.maxRows() + 1, 0, scan.maxRows(), null, LABEL).cast();
        }
        if (rest.startsWith(" exceeds maxBytes=") && scan.maxBytes() != null) {
            return Limits.enforce(0, scan.maxBytes() / 2 + 1, null, scan.maxBytes(), LABEL).cast();
        }
        return Result.fail(Kind.LIMIT, LABEL + rest);
    }

    /**
     * {@code tables} as one table of {@code schema}, the dataset's, projected and limited as {@code scan} asks; an
     * empty table of it when no file is kept. {@code tables} is emptied, each file's columns released as their field
     * is joined.
     */
    private static Result<Table, ErrorDetails> unify(final List<Table> tables, final Schema schema,
            final ScanOptions scan) {
        final var known = known(scan.projection(), schema);
        if (!known.ok()) {
            return known.cast();
        }
        // Conformed to the projected fields alone, so a field the projection leaves out is not null-filled.
        final var shape = scan.projection() == null ? schema : new Schema(schema.fields().stream()
                .filter(field -> scan.projection().contains(field.name())).toList());
        final var joined = tables.isEmpty() ? Result.<Table, ErrorDetails>ok(Table.empty(NAME, shape))
                : Columns.join(NAME, tables, shape);
        if (!(joined instanceof Ok<Table, ErrorDetails>(var table))) {
            return joined;
        }
        // The rows kept, apart from the rest.
        final var limited = scan.limit() != null && table.size() > scan.limit() ? Copies.first(table, scan.limit())
                : table;
        return scan.projection() == null ? Result.ok(limited) : limited.select(scan.projection());
    }

    /**
     * Ok when every column of {@code projection} is in {@code schema}.
     *
     * @param projection the columns asked for, or null for all
     * @param schema     the dataset's schema
     * @return Ok, or an Err of kind INVALID naming the unknown columns
     */
    static Result<Void, ErrorDetails> known(final List<String> projection, final Schema schema) {
        if (projection == null) {
            return Result.ok(null);
        }
        final var names = schema.names();
        final var missing = projection.stream().filter(name -> !names.contains(name)).toList();
        if (!missing.isEmpty()) {
            return Result.fail(Kind.INVALID, "Unknown column(s) in projection: " + String.join(", ", missing));
        }
        return Result.ok(null);
    }

    /**
     * The bytes of the footers this reader keeps, as each is charged.
     *
     * @return the total, at most {@link DatasetOptions#footers}
     */
    long footers() {
        return footers.size();
    }

    /**
     * The whole dataset in one table named {@code dataset}, under the caps of {@code scan}. A file whose partition
     * values prove it holds no row the filter keeps is not read, only its schema (the
     * table's schema is every file's whatever the filter keeps, so a column only a skipped file holds reads as NULLs);
     * each other file is opened once and read, the projection (less the partition keys) and the filter's terms on its
     * own columns pushed into its reader. Under a cap the files are read one after another and charged to it; with
     * both caps off they are read in parallel, up to {@code concurrency} at a time, through {@code Parallel.map}, and
     * joined in file order.
     *
     * @param storage  where the dataset is
     * @param location a file, a directory or prefix, or a glob
     * @param scan     the caps, projection, filter and limit
     * @return the table (with no columns when no file is found, and no rows when none is kept), or an Err: INVALID
     * for options that fail
     * {@link DatasetOptions#check}, MISSING ({@code Dataset path not found: <location>}) for a location that
     * is not an object with nothing below it, UNSUPPORTED for a single file no format reads, INVALID
     * ({@code Unknown column(s) in projection: ...}) for a projected column no file has, LIMIT past a
     * cap, TIMEOUT for a caller interrupted while the files are read in parallel, and the file readers' kinds
     * otherwise
     */
    public Result<Table, ErrorDetails> read(final Storage storage, final Location location, final ScanOptions scan) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(scan, "scan");
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        return Listing.of(storage, location, options.formats(), null).then(listing -> read(storage, listing,
                Hive.of(listing.root(), listing.files()), null, scan));
    }

    /**
     * The files of {@code listing} in one table, as {@link #read(Storage, Location, ScanOptions)} reads them: for a
     * caller that has listed the dataset already, and may have its unified schema.
     *
     * @param storage where the dataset is
     * @param listing the files and the directory their partitions are read below
     * @param hive    the partitions of {@code listing}'s files
     * @param known   the unified schema of every file of {@code listing}, or null to find it
     * @param scan    the caps, projection, filter and limit
     * @return the table, or an Err as {@link #read(Storage, Location, ScanOptions)} gives
     */
    Result<Table, ErrorDetails> read(final Storage storage, final Listing listing, final Hive hive,
            final Schema known, final ScanOptions scan) {
        final var files = listing.files();
        if (files.isEmpty()) {
            return Result.ok(Table.empty(NAME, new Schema(List.of())));
        }
        final var kept = kept(hive, scan.filter());
        // The schema is every file's whatever the filter keeps: a skipped file has its schema read.
        final var skipped = new ArrayList<Integer>();
        if (known == null && kept.size() < files.size()) {
            final var keep = Set.copyOf(kept);
            range(files.size()).stream().filter(index -> !keep.contains(index)).forEach(skipped::add);
        }
        final var peeked = peek(storage, listing, hive, skipped, Set.of());
        if (!(peeked instanceof Ok<List<Peek>, ErrorDetails>(var peeks))) {
            return peeked.cast();
        }
        // A file whose schema is read for its pushdown is read through the input that read opened, within one call
        // of file(); every input is closed when this read returns or throws.
        try (var held = new Held()) {
            final var rows = rows(storage, listing, hive, kept, scan, Context.of(held));
            if (!(rows instanceof Ok<Rows, ErrorDetails>(var read))) {
                return rows.cast();
            }
            final var tables = read.tables();
            if (known != null) {
                return unify(tables, known, scan);
            }
            // A file the limit left unread has its schema read, as a skipped one.
            final var unread = peek(storage, listing, hive, read.unread(), Set.of());
            if (!(unread instanceof Ok<List<Peek>, ErrorDetails>(var later))) {
                return unread.cast();
            }
            final var others = new HashMap<Integer, Schema>();
            for (var i = 0; i < skipped.size(); i++) {
                others.put(skipped.get(i), peeks.get(i).schema());
            }
            for (var i = 0; i < read.unread().size(); i++) {
                others.put(read.unread().get(i), later.get(i).schema());
            }
            // Each file's schema in listing order: a read file's from its table, any other's from the pass.
            final var schemas = new ArrayList<Schema>(files.size());
            var table = 0;
            for (var index = 0; index < files.size(); index++) {
                final var other = others.get(index);
                schemas.add(other != null ? other : tables.get(table++).schema());
            }
            return Union.of(schemas).then(schema -> unify(tables, last(schema, hive), scan));
        }
    }

    /**
     * The rows of the kept files, each with its partition columns. Under the caps the files are read one after
     * another, each against what the files before it left of the caps (against the whole caps, a file could
     * hold about twice them before the totals failed), and charged to them before they are joined; with both off, in
     * parallel. With a limit, a file not started once the rows read
     * reach it is not read: serially every file after the one that meets it, in parallel every file but those
     * in flight; since the files are started in order, the files read are a first run of the kept ones, so the first
     * {@code limit} rows are theirs.
     */
    private Result<Rows, ErrorDetails> rows(final Storage storage, final Listing listing, final Hive hive,
            final List<Integer> kept, final ScanOptions scan, final Context context) {
        final var capped = scan.maxRows() != null || scan.maxBytes() != null;
        final var totals = new long[2];
        final var enough = new AtomicBoolean();
        final var read = Parallel.map(kept, index -> enough.get() ? Result.<Optional<Table>, ErrorDetails>ok(
                Optional.empty())
                : file(storage, listing, index, hive.keys(index), scan, left(scan, totals),
                        context).then(table -> hive.columns(table, index)).map(Optional::of),
                capped ? 1 : options.concurrency(), found -> {
                    if (found.isEmpty()) {
                        return Result.ok(null);
                    }
                    totals[0] += found.get().size();
                    totals[1] += found.get().memory();
                    if (scan.limit() != null && totals[0] >= scan.limit()) {
                        enough.set(true);
                    }
                    return Limits.enforce(totals[0], totals[1], scan.maxRows(), scan.maxBytes(), LABEL);
                });
        if (!(read instanceof Ok<List<Optional<Table>>, ErrorDetails>(var results))) {
            return read.cast();
        }
        final var tables = new ArrayList<Table>(results.size());
        final var unread = new ArrayList<Integer>();
        for (var i = 0; i < results.size(); i++) {
            final var found = results.get(i);
            if (found.isPresent()) {
                tables.add(found.get());
            } else {
                unread.add(kept.get(i));
            }
        }
        return Result.ok(new Rows(tables, unread));
    }

    /**
     * The dataset as a stream of tables of at most {@code size} rows, each conformed to one schema: the pinned schema
     * of the options or else the unified schema of every file, whatever the filter keeps, found by a schema pass that
     * opens each file once (up to {@code concurrency} at a time), closes it, and keeps a kept file's scan for the
     * stream with its parsed footer and no file open, so each file is opened again when it is read, its length checked
     * against the footer's, and a Parquet footer is parsed once (past 256 kept files, each keeps only its pushdown and
     * is parsed again). A pinned schema skips the pass. Files are pruned and the projection and filter pushed as
     * {@link #read} does. The files are read in order, up to {@code concurrency} of them ahead, each into its own
     * queue, the queues sharing one budget of {@code concurrency} times {@link DatasetOptions#ahead} (32 MiB by
     * default) of batches by their {@code Table.memory()}: a file's reader with batches queued waits while the budget
     * is full, and the first file's can always add one, so
     * the rows keep the files' order, the files past the first keep decoding until the budget is met, and the
     * batches held are about the budget whatever the files' sizes; at a {@code concurrency} of 1 each file is read
     * lazily, a batch at a time. The caps and limit of {@code scan} are not applied. The stream holds open only the
     * files it is reading, at most {@code concurrency}; close it, as {@code Files.lines} is closed. A stream left part
     * way and unreachable has its read-ahead and its open files closed once the collector finds it. A caller
     * interrupted while it waits for a file read ahead gets an Err of kind TIMEOUT ending the stream.
     *
     * @param storage  where the dataset is
     * @param location a file, a directory or prefix, or a glob
     * @param size     the most rows in a batch
     * @param scan     the projection and filter
     * @return the batches; a failure ends the stream with an Err, and INVALID for options that fail
     * {@link DatasetOptions#check} or a size below 1, a failure to list, INVALID ({@code Unknown column(s)
     * in projection: ...}) for a projected column the schema lacks, or a failure of the schema pass is its
     * only element; SCHEMA for a file's column whose type the schema does not hold, and the file
     * readers' kinds otherwise
     */
    public Stream<Result<Table, ErrorDetails>> batches(final Storage storage, final Location location,
            final int size, final ScanOptions scan) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(scan, "scan");
        final var checked = options.check().then(ignored -> Limits.batch(size));
        if (!checked.ok()) {
            return Stream.of(checked.cast());
        }
        final var listed = Listing.of(storage, location, options.formats(), null);
        if (!(listed instanceof Ok<Listing, ErrorDetails>(var listing))) {
            return Stream.of(listed.cast());
        }
        return batches(storage, listing, Hive.of(listing.root(), listing.files()), options.schema(), size, scan);
    }

    /**
     * The files of {@code listing} as a stream of batches, as {@link #batches(Storage, Location, int, ScanOptions)}
     * reads them: for a caller that has listed the dataset already, and may have its schema.
     *
     * @param storage where the dataset is
     * @param listing the files and the directory their partitions are read below
     * @param hive    the partitions of {@code listing}'s files
     * @param pinned  the schema to conform the batches to, skipping the schema pass, or null to find it
     * @param size    the most rows in a batch, at least 1
     * @param scan    the projection and filter
     * @return the batches, as {@link #batches(Storage, Location, int, ScanOptions)} gives them
     */
    Stream<Result<Table, ErrorDetails>> batches(final Storage storage, final Listing listing, final Hive hive,
            final Schema pinned, final int size, final ScanOptions scan) {
        final var files = listing.files();
        final var kept = kept(hive, scan.filter());
        if (kept.isEmpty()) {
            return Stream.empty();
        }
        // The pass holds no file open: each file is opened again when the stream reads it.
        final var passed = pinned != null ? Result.<Pass, ErrorDetails>ok(new Pass(pinned, null))
                : pass(storage, listing, hive, kept, scan);
        if (!(passed instanceof Ok<Pass, ErrorDetails>(var pass))) {
            return Stream.of(passed.cast());
        }
        final var known = known(scan.projection(), pass.schema());
        if (!known.ok()) {
            return Stream.of(known.cast());
        }
        final var places = new ArrayList<Integer>(kept.size());
        for (var i = 0; i < kept.size(); i++) {
            places.add(i);
        }
        return Parallel.ahead(places, place -> stream(storage, listing, hive, kept.get(place), pass.opened() == null
                ? null : pass.opened().get(place), pass.schema(), size, scan), options.concurrency(), options.ahead(),
                Table::memory);
    }

    /**
     * The dataset's schema, read from its files' metadata with no batch read: the pinned schema of the options, or
     * else the unified schema of every file and its partition columns, found by the schema pass, each file opened
     * once, up to {@code concurrency} at a time.
     *
     * @param storage  where the dataset is
     * @param location a file, a directory or prefix, or a glob
     * @return the schema (of no columns when no file is found), or an Err: INVALID for options that fail
     * {@link DatasetOptions#check}, a failure to list as {@link #read(Storage, Location, ScanOptions)} gives,
     * SCHEMA for files whose types conflict, and the file readers' kinds otherwise
     */
    public Result<Schema, ErrorDetails> schema(final Storage storage, final Location location) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(location, "location");
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        if (options.schema() != null) {
            return Result.ok(options.schema());
        }
        return Listing.of(storage, location, options.formats(), null).then(listing -> schema(storage, listing,
                Hive.of(listing.root(), listing.files())));
    }

    /**
     * The unified schema of every file of {@code listing}, whatever a filter would keep, from the schema
     * pass, with no batch read and no scan kept but in the footer cache.
     *
     * @param storage where the dataset is
     * @param listing the files and the directory their partitions are read below
     * @param hive    the partitions of {@code listing}'s files
     * @return the schema (of no columns when there is no file), or the failure of the schema pass
     */
    Result<Schema, ErrorDetails> schema(final Storage storage, final Listing listing, final Hive hive) {
        return peek(storage, listing, hive, range(listing.files().size()), Set.of())
                .then(peeks -> Union.of(peeks.stream().map(Peek::schema).toList())).map(schema -> last(schema,
                        hive));
    }

    /**
     * {@code schema} with the columns {@code hive} adds (the path column, then the partition keys) after the files'
     * own, as DuckDB places them, so a key seen before a later file's column still comes after it.
     */
    private static Schema last(final Schema schema, final Hive hive) {
        final var keys = hive.types().keySet();
        final var fields = new ArrayList<>(schema.fields().stream().filter(field -> !keys.contains(field.name()))
                .toList());
        for (final var key : keys) {
            schema.fields().stream().filter(field -> field.name().equals(key)).findFirst().ifPresent(fields::add);
        }
        return new Schema(fields);
    }

    /**
     * The rows of the files of {@code listing} that {@code filter} keeps, from each file's metadata
     * ({@link Scan#count}), reading no column data: exact when {@code filter} is null or names only partition columns,
     * since a file holds one value a key. Each kept file whose footer this reader does not keep is opened once, as the
     * footer pass opens them, at least {@link #PASS} at a time.
     *
     * @param storage where the dataset is
     * @param listing the files and the directory their partitions are read below
     * @param hive    the partitions of {@code listing}'s files
     * @param filter  the dataset's filter, or null for none
     * @return the count, empty when the filter names a column that is no partition key or a file's metadata cannot
     * say, or the failure to open a file or read its metadata
     */
    Result<OptionalLong, ErrorDetails> count(final Storage storage, final Listing listing, final Hive hive,
            final RowFilter filter) {
        if (filter != null && !hive.types().keySet().containsAll(filter.columns())) {
            return Result.ok(OptionalLong.empty());
        }
        final var counted = Parallel.map(kept(hive, filter), index -> footer(storage, listing, index)
                .then(footer -> footer.scan().count()), breadth(), null);
        if (!(counted instanceof Ok<List<OptionalLong>, ErrorDetails>(var counts))) {
            return counted.cast();
        }
        var total = 0L;
        for (final var count : counts) {
            if (count.isEmpty()) {
                return Result.ok(OptionalLong.empty());
            }
            total += count.getAsLong();
        }
        return Result.ok(OptionalLong.of(total));
    }

    /**
     * The schema pass for a stream: every listed file's schema read, so the schema is the full listing's whatever the
     * filter keeps; each kept file's pushdown, and its
     * scan, with its footer and no file open, when at most 256 files are kept.
     */
    private Result<Pass, ErrorDetails> pass(final Storage storage, final Listing listing, final Hive hive,
            final List<Integer> kept, final ScanOptions scan) {
        final var keep = kept.size() <= SCANS ? Set.copyOf(kept) : Set.<Integer>of();
        final var peeked = peek(storage, listing, hive, range(listing.files().size()), keep);
        if (!(peeked instanceof Ok<List<Peek>, ErrorDetails>(var peeks))) {
            return peeked.cast();
        }
        final var opened = new ArrayList<Opened>(kept.size());
        for (final var index : kept) {
            final var peek = peeks.get(index);
            opened.add(new Opened(peek.scan(), Pushdown.of(peek.names(), hive.keys(index), scan.projection(),
                    scan.filter())));
        }
        return Union.of(peeks.stream().map(Peek::schema).toList()).map(schema -> new Pass(last(schema, hive),
                opened));
    }

    /**
     * The footer pass: files {@code indexes} of the listing opened, at least {@link #PASS} at a time, and their schemas
     * read, each with its partition columns as its table has them, each file closed once its schema is read, or their
     * footers found in this reader's cache. A file's scan is kept for the stream only when it is in {@code keep}, so
     * no other file's scan (its footer and tail) outlives its schema read but in the cache, which bounds them.
     */
    private Result<List<Peek>, ErrorDetails> peek(final Storage storage, final Listing listing, final Hive hive,
            final List<Integer> indexes, final Set<Integer> keep) {
        return Parallel.map(indexes, index -> footer(storage, listing, index).then(footer -> {
            final var fields = footer.schema().map(Schema::fields).orElse(List.of());
            final var column = hive.column();
            if (column != null && fields.stream().anyMatch(field -> field.name().equals(column))) {
                return Result.fail(Kind.INVALID, "Option filename adds the column \"" + column + "\", but "
                        + listing.files().get(index) + " also holds a column of that name; name another column: "
                        + "filename = '<name>'");
            }
            final var keys = hive.keys(index);
            final var extended = new ArrayList<>(fields.stream().filter(field -> !keys.contains(field.name()))
                    .toList());
            extended.addAll(hive.fields(index));
            return Result.ok(new Peek(keep.contains(index) ? footer.scan() : null, new Schema(extended),
                    footer.names()));
        }), breadth(), null);
    }

    /**
     * The footer pass's concurrency: {@link DatasetOptions#concurrency}, at least {@link #PASS}.
     */
    private int breadth() {
        return Math.max(PASS, options.concurrency());
    }

    /**
     * File {@code index} of the listing's footer: the one this reader keeps, or else its scan opened, its schema read
     * and the file closed, kept when the file's length is known.
     */
    private Result<Footer, ErrorDetails> footer(final Storage storage, final Listing listing, final int index) {
        final Supplier<Result<Footer, ErrorDetails>> load = () -> listing.open(options.formats(), storage,
                listing.files().get(index), Context.empty())
                .then(reader -> reader.schema().map(schema -> new Footer(reader, schema)));
        final var key = key(storage, listing, index);
        return key == null ? load.get() : footers.get(key, load, Footer::memory);
    }

    /**
     * Keeps {@code footer}, read by a file's read, in the cache under {@code key}, once that read has taken whatever
     * input the scan held.
     */
    private void remember(final Key key, final Footer footer) {
        if (key != null && footer != null) {
            footers.put(key, footer, footer.memory());
        }
    }

    /**
     * The batches of {@code file}, file {@code index} of the listing, conformed to {@code schema}: read through the
     * scan the schema pass kept, which opens the file again, or a scan opened now.
     */
    private Stream<Result<Table, ErrorDetails>> stream(final Storage storage, final Listing listing, final Hive hive,
            final int index, final Opened opened, final Schema schema, final int size, final ScanOptions scan) {
        if (opened != null && opened.scan() != null) {
            return stream(opened.scan(), opened.pushdown(), hive, index, schema, size, scan);
        }
        final var key = key(storage, listing, index);
        final var hit = key == null ? Optional.<Footer>empty() : footers.find(key);
        if (hit.isPresent()) {
            final var pushdown = opened != null ? opened.pushdown() : Pushdown.of(hit.get().names(),
                    hive.keys(index), scan.projection(), scan.filter());
            return stream(hit.get().scan(), pushdown, hive, index, schema, size, scan);
        }
        // A scan opened now reads its schema for its pushdown and its rows through one input, which its batches take
        // at once, so the holder holds nothing past this call.
        try (var held = new Held()) {
            final var found = opened(storage, listing, index, Context.of(held));
            if (!(found instanceof Ok<Opening, ErrorDetails>(var opening))) {
                return Stream.of(found.cast());
            }
            final var pushed = opened != null ? Result.<Pushdown, ErrorDetails>ok(opened.pushdown())
                    : opening.pushdown(hive.keys(index), scan);
            if (!(pushed instanceof Ok<Pushdown, ErrorDetails>(var pushdown))) {
                return Stream.of(pushed.cast());
            }
            final var batches = stream(opening.scan(), pushdown, hive, index, schema, size, scan);
            remember(key, opening.footer());
            return batches;
        }
    }

    /**
     * File {@code index} of the listing opened now with {@code context}: a scan that keeps what it reads
     * ({@link Sized}, a Parquet scan) has its schema read first, which costs its read nothing, so its footer can be
     * kept once the read has started; any other is left unread.
     */
    private Result<Opening, ErrorDetails> opened(final Storage storage, final Listing listing, final int index,
            final Context context) {
        final var found = listing.open(options.formats(), storage, listing.files().get(index), context);
        if (!(found instanceof Ok<Scan, ErrorDetails>(var reader))) {
            return found.cast();
        }
        if (!(reader instanceof Sized)) {
            return Result.ok(new Opening(reader, null));
        }
        return reader.schema().map(schema -> new Opening(reader, new Footer(reader, schema)));
    }

    /**
     * The rows of file {@code index}, a file holding the partition {@code keys}, opened as {@code listing} opens it,
     * under the caps of {@code caps}, what is left of the dataset's: the projection and filter of {@code scan}
     * pushed into the file's read as far as the file has their columns, and a cap it passes named as the dataset's.
     */
    private Result<Table, ErrorDetails> file(final Storage storage, final Listing listing, final int index,
            final Set<String> keys, final ScanOptions scan, final ScanOptions caps, final Context context) {
        final var key = key(storage, listing, index);
        final var hit = key == null ? Optional.<Footer>empty() : footers.find(key);
        final var found = hit.isPresent() ? Result.<Opening, ErrorDetails>ok(new Opening(hit.get().scan(),
                hit.get())) : opened(storage, listing, index, context);
        if (!(found instanceof Ok<Opening, ErrorDetails>(var opening))) {
            return found.cast();
        }
        final var pushed = opening.pushdown(keys, scan);
        if (!(pushed instanceof Ok<Pushdown, ErrorDetails>(var pushdown))) {
            return pushed.cast();
        }
        final var reader = opening.scan();
        final var read = reader.read(new ScanOptions(caps.maxRows(), caps.maxBytes(), pushdown.projection(),
                pushdown.filter(), scan.limit()));
        if (hit.isEmpty() && read.ok()) {
            remember(key, opening.footer());
        }
        return relabel(read, reader.label(), scan);
    }

    /**
     * The tables of the files read, in order, which the join empties ({@link Columns#join}), and the places of the
     * kept files the limit left unread.
     */
    private record Rows(List<Table> tables, List<Integer> unread) {
    }

    /**
     * The scan of a file and its schema from the footer {@link #schema} read, kept by its storage, location and
     * listed length: a Parquet scan keeps its parsed footer and tail, so a later read of it parses none.
     */
    private record Footer(Scan scan, Optional<Schema> schema) {

        /**
         * The names of the file's own columns.
         */
        List<String> names() {
            return schema.map(found -> found.fields().stream().map(Field::name).toList()).orElse(List.of());
        }

        /**
         * An estimate of the heap kept: what the scan says it keeps ({@link Sized}, a Parquet footer and its tail),
         * and 64 bytes plus 96 a field for the schema.
         */
        long memory() {
            final var kept = scan instanceof Sized sized ? sized.memory() : 0;
            return kept + 64 + 96L * schema.map(found -> found.fields().size()).orElse(0);
        }
    }

    /**
     * A footer's key: the file in its storage, by identity, and its length as listed.
     */
    private record Key(Storage storage, Location location, long length) {
    }

    /**
     * A scan opened for a read, and its footer when it keeps one (null otherwise).
     */
    private record Opening(Scan scan, Footer footer) {

        /**
         * What the scan is asked for, from the footer's columns when there is one.
         */
        Result<Pushdown, ErrorDetails> pushdown(final Set<String> keys, final ScanOptions options) {
            return footer != null ? Result.ok(Pushdown.of(footer.names(), keys, options.projection(),
                    options.filter())) : Pushdown.of(scan, keys, options.projection(), options.filter());
        }
    }

    /**
     * A file's scan, opened by the schema pass and kept for the stream (null when it is not), its schema with its
     * partition columns, and its own columns' names.
     */
    private record Peek(Scan scan, Schema schema, List<String> names) {
    }

    /**
     * A kept file's scan, kept for the stream (null when too many files are read to keep them), and its pushdown.
     */
    private record Opened(Scan scan, Pushdown pushdown) {
    }

    /**
     * The schema the batches are conformed to and, after a schema pass, each kept file's scan and pushdown (null for
     * a pinned schema).
     */
    private record Pass(Schema schema, List<Opened> opened) {
    }
}

package com.libdbm.bigdata.format.arrow;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Ending;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.arrow.internal.Bodies;
import com.libdbm.bigdata.format.arrow.internal.Cursor;
import com.libdbm.bigdata.format.arrow.internal.Declared;
import com.libdbm.bigdata.format.arrow.internal.Footer;
import com.libdbm.bigdata.format.arrow.internal.Messages.Block;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.function.BiFunction;
import java.util.function.Supplier;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * Reads Apache Arrow IPC files into tables: the footer from the end of the file, then each record batch it lists, every
 * block, node, buffer and offset checked against its bounds before it is used. A file in a {@link Storage} is read by
 * range through {@link Storage#open}: the last 10 bytes, the footer, then each block by its offset; the file is closed
 * on every path. The batches of a whole read are joined into one table named {@code arrow_table}; a file with no
 * batches is an empty table of the footer's schema.
 *
 * <p>Every entry point finds the format by its magic: data that does not begin with {@code ARROW1} is read as the IPC
 * stream format, its messages one at a time from the Schema to the end-of-stream marker or the end of the data.
 *
 * <p>A dictionary-encoded column reads as its values: a stream's dictionary batches, and a file's footer dictionary
 * blocks before its record batches, give each dictionary's values, a delta adding to them and another batch replacing
 * them, and each index is replaced by its value.
 *
 * <p>The columns come from the projection of the scan options, in file order: an unprojected field is skipped by its
 * node and buffer counts and never decoded. Arrow has no statistics, so a filter prunes nothing. A field is nullable
 * when it is declared so or its column holds nulls.
 *
 * <p>A failure is an Err, never thrown: INVALID for options that fail {@link ArrowOptions#check}, before the file is
 * opened, an unknown projected or filtered column or a batch size below 1; MISSING or IO when the file cannot be opened
 * or read; CORRUPT for a malformed file, an index outside its dictionary among them; LIMIT past a cap; UNSUPPORTED for
 * big-endian data or a type core cannot hold. Only a null argument throws.
 */
public final class ArrowReader {

    /**
     * The name of a table read whole.
     */
    private static final String NAME = "arrow_table";

    /**
     * The name of each table of {@link #batches}.
     */
    private static final String BATCH = "arrow_batch";
    private final ArrowOptions options;

    /**
     * A reader with {@code options}, which each entry point checks with {@link ArrowOptions#check}. Reading takes no
     * options of its own: the format is found by its magic, and the caps, projection and filter of a storage read
     * come from its scan options.
     *
     * @param options the options of the writer the data came from, checked but not otherwise used to read
     */
    public ArrowReader(final ArrowOptions options) {
        this.options = Objects.requireNonNull(options, "options");
    }

    // Whether bytes beginning head begin with the file's leading magic.
    private static boolean magic(final byte[] head) {
        return head.length >= 6 && Footer.magic(head, 0);
    }

    // Whether bytes beginning head begin with a stream message's continuation marker.
    private static boolean continued(final byte[] head) {
        return head.length >= 4 && (head[0] & head[1] & head[2] & head[3]) == (byte) 0xFF;
    }

    // The file or stream input holds, found by its leading magic. Bytes with neither the leading magic nor a
    // continuation marker that end with the trailing magic are a file whose leading magic is damaged, read by its
    // footer as pyarrow reads it.
    private static Source source(final Input input) {
        final var length = input.length();
        final var head = length == 0 ? new byte[0] : Malformed.unwrap(input.read(0, (int) Math.min(6, length)));
        if (magic(head) || !continued(head) && length >= 12
                && Footer.magic(Malformed.unwrap(input.read(length - 6, 6)), 0)) {
            final var footer = Footer.read(input);
            final var dictionaries = new HashMap<Long, Column>();
            final var blocks = blocks(footer.dictionaries(), footer.blocks()).listIterator();
            return new Source(footer.fields(), "Arrow file", (keep, cap) -> {
                while (blocks.hasNext()) {
                    final var index = blocks.nextIndex();
                    final var columns = Bodies.read(input, blocks.next(), footer.fields(), keep, cap, dictionaries);
                    if (columns != null) {
                        return placed(columns, index, footer.dictionaries().size());
                    }
                }
                return null;
            });
        }
        final var cursor = Cursor.open(input);
        return new Source(cursor.fields(), "Arrow stream", cursor::next);
    }

    // A file's blocks in the order they are read: its dictionaries, then its record batches.
    private static List<Block> blocks(final List<Block> dictionaries, final List<Block> batches) {
        final var out = new ArrayList<Block>(dictionaries);
        out.addAll(batches);
        return out;
    }

    // The columns of the record batch at index of a file's blocks, the first count of which its footer lists as
    // dictionaries: one of those holding a record batch is CORRUPT.
    private static List<Column> placed(final List<Column> columns, final int index, final int count) {
        if (index < count) {
            throw Malformed.corrupt("An Arrow footer dictionary block holds a record batch");
        }
        return columns;
    }

    // The declared fields in the projection, in file order; every projected name must be one of them.
    private static List<Field> fields(final List<Declared> declared, final List<String> projection) {
        final var fields = declared.stream().map(Declared::field).toList();
        if (projection == null) {
            return fields;
        }
        final var names = fields.stream().map(Field::name).toList();
        final var missing = projection.stream().filter(name -> !names.contains(name)).toList();
        if (!missing.isEmpty()) {
            throw new Malformed(new ErrorDetails(Kind.INVALID, "Unknown column(s) in projection: "
                    + String.join(", ", missing)));
        }
        return fields.stream().filter(field -> projection.contains(field.name())).toList();
    }

    // INVALID for a column of the filter the file lacks, with parquet's message: a filter prunes nothing, but a
    // filter on a column that does not exist is a caller's error, as for Parquet.
    private static void known(final List<Declared> declared, final RowFilter filter) {
        if (filter == null) {
            return;
        }
        final var names = declared.stream().map(field -> field.field().name()).toList();
        final var missing = filter.columns().stream().filter(name -> !names.contains(name)).sorted().toList();
        if (!missing.isEmpty()) {
            throw new Malformed(new ErrorDetails(Kind.INVALID, "Unknown column(s) in filter: "
                    + String.join(", ", missing)));
        }
    }

    private static Set<String> keep(final List<String> projection) {
        return projection == null ? null : new HashSet<>(projection);
    }

    // One table of the batches' columns. A field is nullable when it is declared so or a batch's
    // column holds nulls, so a file that declares a field non-nullable and holds nulls still reads.
    private static Table join(final String name, final List<Field> fields, final List<List<Column>> parts) {
        if (parts.isEmpty()) {
            return Table.empty(name, schema(fields));
        }
        final var nullable = new ArrayList<Field>(fields.size());
        for (var i = 0; i < fields.size(); i++) {
            final var index = i;
            final var field = fields.get(i);
            nullable.add(field.withNullable(field.nullable()
                    || parts.stream().anyMatch(part -> part.get(index).nulls())));
        }
        final var schema = schema(nullable);
        final var tables = new ArrayList<Table>(parts.size());
        for (final var part : parts) {
            tables.add(corrupt(Table.of(name, part, schema)));
        }
        return corrupt(Table.concat(tables));
    }

    // The schema of fields read from a file, a duplicate name CORRUPT.
    private static Schema schema(final List<Field> fields) {
        return corrupt(Schema.of(fields));
    }

    // The value of result, or its failure as CORRUPT: what a file's columns do not agree on is the file's fault.
    private static <T> T corrupt(final Result<T, ErrorDetails> result) {
        if (result instanceof Err<T, ErrorDetails>(var error)) {
            throw Malformed.corrupt(error.message());
        }
        return result.value();
    }

    /**
     * The schema of the file at {@code location}, reading only its footer, or only the first message of a stream,
     * and decoding no batch. The fields are the projected ones, in file order, as they are
     * declared.
     *
     * @param storage  where the file is
     * @param location the file
     * @param options  the projection
     * @return the schema, or the failure
     */
    public Result<Schema, ErrorDetails> schema(final Storage storage, final Location location,
            final ScanOptions options) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(options, "options");
        final var checked = this.options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        final var opened = storage.open(location);
        if (!(opened instanceof Ok<Input, ErrorDetails>(var input))) {
            return opened.cast();
        }
        try (input) {
            return Malformed.capture(() -> schema(fields(source(input).fields(), options.projection())));
        }
    }

    /**
     * The table in the file at {@code location}, decoded block by block. A block larger than
     * the {@code maxBytes} of {@code options} is LIMIT before it is read, and materialization stops with LIMIT once
     * the rows or bytes decoded would pass {@code maxRows} or {@code maxBytes} (null for no cap), checked after each
     * block; {@link #batches} reads in bounded memory instead. A stream is read message by message, under the
     * same caps.
     *
     * @param storage  where the file is
     * @param location the file
     * @param options  the projection, row limit and caps; a filter prunes nothing
     * @return the table, or the failure
     */
    public Result<Table, ErrorDetails> read(final Storage storage, final Location location,
            final ScanOptions options) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(options, "options");
        final var checked = this.options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        final var opened = storage.open(location);
        if (!(opened instanceof Ok<Input, ErrorDetails>(var input))) {
            return opened.cast();
        }
        try (input) {
            return read(input, options);
        }
    }

    /**
     * The table {@code input} holds, under the caps of {@code options}, as
     * {@link #read(Storage, Location, ScanOptions)}: with a limit, its first rows, no block after them read.
     */
    private static Result<Table, ErrorDetails> read(final Input input, final ScanOptions options) {
        return Malformed.capture(() -> {
            final var source = source(input);
            final var fields = fields(source.fields(), options.projection());
            known(source.fields(), options.filter());
            final var keep = keep(options.projection());
            final var parts = new ArrayList<List<Column>>();
            final var limit = options.limit();
            var rows = 0L;
            var bytes = 0L;
            while (limit == null || rows < limit) {
                final var block = source.next().apply(keep, options.maxBytes());
                if (block == null) {
                    break;
                }
                final var size = block.isEmpty() ? 0 : block.getFirst().size();
                final var count = limit == null ? size : (int) Math.min(size, limit - rows);
                final var columns = count == size ? block : block.stream().map(column -> column.slice(0, count)
                        .copy()).toList();
                rows += count;
                bytes += columns.stream().mapToLong(Column::memory).sum();
                Malformed.unwrap(Limits.enforce(rows, bytes, options.maxRows(), options.maxBytes(),
                        source.label()));
                parts.add(columns);
            }
            return join(NAME, fields, parts);
        });
    }

    /**
     * The file at {@code location} as one table per record batch, named {@code arrow_batch}, a batch of more than
     * {@code size} rows sliced. Each block is read when the stream reaches it, bounded by
     * the {@code maxBytes} of {@code options} before it is read; no materialization cap applies, a stream being
     * bounded by what its consumer keeps. A batch of no rows yields no table. An IPC stream yields its record
     * batches as it is read, message by message. The stream holds the open file until it ends or is
     * closed: close it, as {@code Files.lines} is closed.
     *
     * @param storage  where the file is
     * @param location the file
     * @param size     the most rows in a table
     * @param options  the projection and the block cap; a filter prunes nothing
     * @return the tables; a failure ends the stream with an Err, and options that fail {@link ArrowOptions#check} or
     * a size below 1 (INVALID), or a file that cannot be opened or whose footer (or a stream whose Schema
     * message) fails, are its only element
     */
    public Stream<Result<Table, ErrorDetails>> batches(final Storage storage, final Location location,
            final int size, final ScanOptions options) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(options, "options");
        final var checked = this.options.check();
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
        final var started = Malformed.capture(() -> {
            final var source = source(input);
            final var fields = fields(source.fields(), options.projection());
            known(source.fields(), options.filter());
            final var keep = keep(options.projection());
            return new Pieces(fields, () -> source.next().apply(keep, options.maxBytes()), size);
        });
        if (!(started instanceof Ok<Pieces, ErrorDetails>(var pieces))) {
            input.close();
            return Stream.of(started.cast());
        }
        final var batches = Ending.of(pieces, input::close);
        return StreamSupport.stream(Spliterators.spliteratorUnknownSize(batches, Spliterator.ORDERED), false)
                .onClose(batches::release);
    }

    /**
     * The table in the whole file held in {@code bytes}, under the default caps of {@link ScanOptions#defaults()}: a
     * batch that decompresses past its {@code maxBytes} is LIMIT. Bytes that do not begin with the magic are read as
     * a stream, unless they end with it and do not begin with a stream's continuation marker: a file with a damaged
     * leading magic, read by its footer.
     *
     * @param bytes the whole file or stream
     * @return the table, or the failure
     */
    public Result<Table, ErrorDetails> read(final byte[] bytes) {
        return read(bytes, ScanOptions.defaults());
    }

    /**
     * The table in the whole file held in {@code bytes}, under the projection and caps of {@code options}, as
     * {@link #read(Storage, Location, ScanOptions)} reads a file: {@code maxBytes(null)} lifts the byte cap.
     *
     * @param bytes   the whole file or stream
     * @param options the projection, row limit and caps; a filter prunes nothing
     * @return the table, or the failure
     */
    public Result<Table, ErrorDetails> read(final byte[] bytes, final ScanOptions options) {
        Objects.requireNonNull(bytes, "bytes");
        Objects.requireNonNull(options, "options");
        final var checked = this.options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        return read(new Bytes(bytes), options);
    }

    /**
     * The fields of a file or stream, the name of the reader in the caps' messages, and its record batches one at a
     * time: the columns of the next, given the fields to decode and the block cap, or null at the end.
     */
    private record Source(List<Declared> fields, String label, BiFunction<Set<String>, Long, List<Column>> next) {
    }

    /**
     * A file or stream held in memory, read as storage reads one.
     */
    private record Bytes(byte[] bytes) implements Input {

        @Override
        public long length() {
            return bytes.length;
        }

        @Override
        public Result<byte[], ErrorDetails> read(final long offset, final int count) {
            if (offset < 0 || count < 0 || offset > bytes.length) {
                return Result.fail(Kind.INVALID, "read of " + count + " bytes at " + offset + " outside "
                        + bytes.length);
            }
            return Result.ok(Arrays.copyOfRange(bytes, (int) offset, (int) Math.min(offset + count, bytes.length)));
        }

        @Override
        public Stream<Result<byte[], ErrorDetails>> stream(final long offset) {
            return Stream.of(read(offset, (int) Math.max(0, bytes.length - offset)));
        }

        @Override
        public void close() {
        }
    }

    /**
     * The tables of a stream, a block read at a time: the rest of the current block's, up to the batch size, or the
     * next block's; null at the end.
     */
    private static final class Pieces implements Supplier<Table> {

        private final List<Field> fields;
        /**
         * The columns of the next block, or null at the end.
         */
        private final Supplier<List<Column>> blocks;
        private final int size;
        private Table current;
        private int start;

        Pieces(final List<Field> fields, final Supplier<List<Column>> blocks, final int size) {
            this.fields = fields;
            this.blocks = blocks;
            this.size = size;
        }

        @Override
        public Table get() {
            while (current == null || start >= current.size()) {
                final var columns = blocks.get();
                if (columns == null) {
                    return null;
                }
                current = join(BATCH, fields, List.of(columns));
                start = 0;
            }
            final var end = (int) Math.min((long) start + size, current.size());
            final var piece = start == 0 && end == current.size() ? current : current.slice(start, end);
            start = end;
            return piece;
        }
    }
}

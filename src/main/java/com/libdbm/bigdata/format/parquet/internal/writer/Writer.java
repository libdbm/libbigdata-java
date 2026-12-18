package com.libdbm.bigdata.format.parquet.internal.writer;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Encodings;
import com.libdbm.bigdata.core.internal.Forms;
import com.libdbm.bigdata.core.internal.Internals;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.core.internal.Version;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.internal.encoding.Plain;
import com.libdbm.bigdata.format.parquet.internal.schema.Converter;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnChunk;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnOrder;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompactWriter;
import com.libdbm.bigdata.format.parquet.internal.thrift.FileMetaData;
import com.libdbm.bigdata.format.parquet.internal.thrift.KeyValue;
import com.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import com.libdbm.bigdata.format.parquet.internal.thrift.RowGroup;
import com.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;
import com.libdbm.bigdata.format.parquet.internal.thrift.SortingColumn;
import com.libdbm.bigdata.format.parquet.internal.thrift.Struct;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Output;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.util.JSON;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;

/**
 * Writes one Parquet file through a {@link Storage#create} output: the body of the public {@code ParquetWriter}, with
 * the file layout and the footer. Nothing is visible at the location until {@link #close} commits the
 * output, after the footer; {@link #abort} discards it. Rows are written a row group at a time, so peak memory is one
 * row group: a whole table is sliced, and streamed batches are buffered as they arrive and taken a row group at a
 * time.
 *
 * <p>A flat column is written from its top-level element; a nested (LIST, MAP or STRUCT) column is shredded into
 * its leaves, each written PLAIN with its repetition and definition levels.
 *
 * <p>Every method but {@link #abort} throws {@link Malformed} on failure: INVALID for a value the file cannot hold or
 * a malformed nested field, SCHEMA for a batch whose schema differs from the file's, and the storage's own kinds when
 * a write or the commit fails. The caller aborts the writer then.
 */
public final class Writer {

    private static final byte[] MAGIC = "PAR1".getBytes(StandardCharsets.US_ASCII);

    private final Output output;
    private final Schema schema;
    private final List<SchemaElement> elements;
    private final List<SchemaElement> tops;
    private final ParquetOptions options;
    // The options' sort order, each column as its leaf's index.
    private final List<SortingColumn> sorting;
    private final List<RowGroup> groups = new ArrayList<>();

    /**
     * Each row group's chunks' page indexes, or nulls, in chunk order.
     */
    private final List<List<Indexes>> indexes = new ArrayList<>();
    private final LinkedList<Table> pieces = new LinkedList<>();
    private long rows;
    private int head;
    private int buffered;

    private Writer(final Output output, final Schema schema, final List<SchemaElement> elements,
            final ParquetOptions options, final List<SortingColumn> sorting) {
        this.output = output;
        this.schema = schema;
        this.elements = elements;
        this.tops = tops(elements);
        this.options = options;
        this.sorting = sorting;
    }

    /**
     * Starts the file at {@code location}: converts {@code schema} before anything is created, then creates the
     * output and writes the magic. Each column is optional when its field is nullable, otherwise required.
     *
     * @param storage  where to write
     * @param location the file
     * @param schema   the file's schema
     * @param options  the checked options
     * @return the writer
     */
    public static Writer begin(final Storage storage, final Location location, final Schema schema,
            final ParquetOptions options) {
        // A file with no columns has a schema no reader accepts.
        if (schema.fields().isEmpty()) {
            throw Malformed.invalid("A Parquet file needs at least one column");
        }
        // Parquet has no group of no fields.
        Malformed.unwrap(Forms.form(schema, "Parquet", false, false));
        final var elements = Converter.elements(schema);
        final var sorting = sorting(elements, options);
        final var output = Malformed.unwrap(storage.create(location));
        final var writer = new Writer(output, schema, elements, options, sorting);
        try {
            Malformed.unwrap(output.write(MAGIC));
        } catch (final Malformed error) {
            output.abort();
            throw error;
        }
        return writer;
    }

    /**
     * The options' sort order, each column as the index of its leaf in {@code elements}, or null when there is none.
     * Throws {@link Malformed} (INVALID) for a column that is not a leaf of the file.
     */
    private static List<SortingColumn> sorting(final List<SchemaElement> elements, final ParquetOptions options) {
        if (options.sorting().isEmpty()) {
            return null;
        }
        // Each top-level field's leaves, in column order.
        final var leaves = new ArrayList<String>();
        var at = 1;
        while (at < elements.size()) {
            at = leaves(elements, at, "", leaves);
        }
        final var out = new ArrayList<SortingColumn>();
        for (final var sort : options.sorting()) {
            final var index = leaves.indexOf(sort.column());
            if (index < 0) {
                throw Malformed.invalid("ParquetOptions.sorting names \"" + sort.column()
                        + "\", which is not a column of the file: one of " + leaves);
            }
            out.add(new SortingColumn(index, sort.descending(), sort.first()));
        }
        return List.copyOf(out);
    }

    /**
     * Add the dotted paths of the leaves under the element at {@code at}, whose parent's path is {@code prefix}, to
     * {@code out}, returning the index after its subtree.
     */
    private static int leaves(final List<SchemaElement> elements, final int at, final String prefix,
            final List<String> out) {
        final var element = elements.get(at);
        final var path = prefix.isEmpty() ? element.name() : prefix + "." + element.name();
        final var children = element.children();
        if (children == null || children == 0) {
            out.add(path);
            return at + 1;
        }
        var next = at + 1;
        for (var i = 0; i < children; i++) {
            next = leaves(elements, next, path, out);
        }
        return next;
    }

    /**
     * Each top-level field's element in {@code elements}, in field order: the elements after the root, skipping each
     * field's subtree. A field's element is found by position, as a nested leaf can share a top-level column's name.
     */
    private static List<SchemaElement> tops(final List<SchemaElement> elements) {
        final var out = new ArrayList<SchemaElement>();
        for (var at = 1; at < elements.size(); at = end(elements, at)) {
            out.add(elements.get(at));
        }
        return List.copyOf(out);
    }

    /**
     * The index after the subtree of the element at {@code at}.
     */
    private static int end(final List<SchemaElement> elements, final int at) {
        var next = at + 1;
        final var children = elements.get(at).children();
        for (var i = 0; i < (children == null ? 0 : children); i++) {
            next = end(elements, next);
        }
        return next;
    }

    /**
     * The integers of a primitive {@code column} as its INT32 or INT64 pages hold them, with no value made (a date's
     * days, a timestamp's or a time's microseconds, a decimal's unscaled value), or null for any other column.
     */
    private static long[] integers(final Column column, final Field field, final ParquetType type) {
        final var access = Internals.access();
        if (!access.primitive(column) || column.type() != field.type()
                || type != ParquetType.INT32 && type != ParquetType.INT64) {
            return null;
        }
        // Indexed from 0: a slice's values from its first row.
        return (long[]) access.range(column);
    }

    /**
     * 10^{@code precision}, the bound of a decimal of at most 18 digits held in an INT32 or INT64.
     */
    private static long limit(final int precision) {
        var limit = 1L;
        for (var i = 0; i < precision; i++) {
            limit *= 10;
        }
        return limit;
    }

    /**
     * {@code value} in the Java form its physical type is encoded from, or {@link Malformed} (INVALID) for a value of
     * another class, an INT32 out of range, a {@link Converter#uuid(Field) UUID} field's text that is not a UUID
     * (the field's 16 bytes otherwise), or a {@link Converter#width fixed} field's bytes of another length.
     *
     * @param field the column's or the nested leaf's field, for messages
     * @param type  its physical type
     * @param value the value in its physical form, or null
     * @return the value to encode, or null
     */
    static Object physical(final Field field, final ParquetType type, final Object value) {
        if (value == null) {
            return null;
        }
        return switch (type) {
            case BOOLEAN -> value instanceof Boolean ? value : mistyped(field, "Boolean", value);
            case INT32, INT64 -> {
                if (!(value instanceof Long || value instanceof Integer || value instanceof Short
                        || value instanceof Byte)) {
                    yield mistyped(field, "integer", value);
                }
                final var integer = ((Number) value).longValue();
                yield type == ParquetType.INT32 ? (long) Plain.int32(integer) : integer;
            }
            case FLOAT, DOUBLE -> value instanceof Number number ? (Object) number.doubleValue()
                    : mistyped(field, "number", value);
            case FIXED_LEN_BYTE_ARRAY, INT96 -> {
                if (value instanceof String text && Converter.uuid(field)) {
                    final var bytes = Converter.uuid(text);
                    if (bytes == null) {
                        throw Malformed.invalid("Column " + field.name() + " holds \"" + text + "\", which is not a "
                                + "UUID");
                    }
                    yield bytes;
                }
                final var width = Converter.width(field);
                if (width != null && !(value instanceof byte[] bytes && bytes.length == width)) {
                    throw Malformed.invalid("Column \"" + field.name() + "\" is fixed[" + width + "], and a value is "
                            + (value instanceof byte[] bytes ? bytes.length + " bytes"
                                    : value.getClass().getSimpleName()));
                }
                yield value instanceof byte[] ? value : mistyped(field, "byte[]", value);
            }
            case BYTE_ARRAY -> value;
        };
    }

    private static Object mistyped(final Field field, final String kind, final Object value) {
        throw Malformed.invalid("Column " + field.name() + " of type " + field.type().label() + " holds a "
                + value.getClass().getSimpleName() + " where it needs a " + kind);
    }

    /**
     * Writes the rows of {@code table}, whose schema is the file's, in row groups of {@link ParquetOptions#rows}.
     *
     * @param table the table
     */
    public void table(final Table table) {
        Malformed.unwrap(Forms.fit(table, "Parquet"));
        Malformed.unwrap(Encodings.paired(table));
        for (var start = 0; start < table.size(); start += options.rows()) {
            final var end = Math.min(table.size(), start + options.rows());
            final var values = new ArrayList<List<Object>>();
            for (var c = 0; c < tops.size(); c++) {
                final var list = new ArrayList<Object>(end - start);
                append(table.column(c), start, end, c, list);
                values.add(list);
            }
            group(values, end - start);
        }
    }

    /**
     * Buffers {@code batch} and writes each row group it fills. Throws {@link Malformed}
     * (SCHEMA) for a batch whose fields differ from the file's in name, order or exact type.
     *
     * @param batch the batch
     */
    public void batch(final Table batch) {
        if (!schema.encodes(batch.schema())) {
            throw new Malformed(new ErrorDetails(Kind.SCHEMA, "Batch schema does not match the Parquet writer "
                    + "schema; every batch must have the same columns in the same order and EXACT type (a wider "
                    + "batch is not narrowed: declare the wider type when opening the writer)"));
        }
        Malformed.unwrap(Forms.fit(batch, "Parquet"));
        Malformed.unwrap(Encodings.paired(batch));
        pieces.add(batch);
        buffered += batch.size();
        while (buffered >= options.rows()) {
            flush(options.rows());
        }
    }

    /**
     * Writes the first {@code count} buffered rows as a row group, taking them from the head of the pieces.
     */
    private void flush(final int count) {
        final var values = new ArrayList<List<Object>>();
        for (var c = 0; c < tops.size(); c++) {
            values.add(new ArrayList<>(count));
        }
        var need = count;
        while (need > 0) {
            final var piece = pieces.getFirst();
            final var end = head + Math.min(piece.size() - head, need);
            for (var c = 0; c < tops.size(); c++) {
                append(piece.column(c), head, end, c, values.get(c));
            }
            need -= end - head;
            if (end >= piece.size()) {
                pieces.removeFirst();
                head = 0;
            } else {
                head = end;
            }
        }
        group(values, count);
        buffered -= count;
    }

    private void group(final List<List<Object>> values, final int count) {
        final var sink = new ArrayList<Indexes>();
        groups.add(Group.write(output, schema.fields(), tops, values, count, options, sorting, sink));
        indexes.add(sink);
        rows += count;
    }

    /**
     * Writes the page indexes of every chunk after the row groups, the column indexes and then the offset indexes, as
     * parquet-format lays them out, and names their places in each chunk.
     */
    private void place() {
        final var values = new ArrayList<List<long[]>>();
        for (final var group : indexes) {
            final var places = new ArrayList<long[]>();
            for (final var chunk : group) {
                places.add(chunk == null || chunk.values() == null ? null : put(chunk.values()));
            }
            values.add(places);
        }
        for (var g = 0; g < groups.size(); g++) {
            final var group = groups.get(g);
            final var chunks = new ArrayList<ColumnChunk>();
            for (var c = 0; c < group.columns().size(); c++) {
                final var chunk = group.columns().get(c);
                final var made = indexes.get(g).get(c);
                final var offset = made == null ? null : put(made.places());
                final var column = values.get(g).get(c);
                chunks.add(new ColumnChunk(chunk.path(), chunk.offset(), chunk.metadata(),
                        offset == null ? null : offset[0], offset == null ? null : (int) offset[1],
                        column == null ? null : column[0], column == null ? null : (int) column[1],
                        chunk.encrypted()));
            }
            groups.set(g, new RowGroup(List.copyOf(chunks), group.bytes(), group.rows(), group.sorting(),
                    group.offset(), group.compressed(), group.ordinal()));
        }
    }

    /**
     * Writes {@code index} at the end of the output, returning its offset and length.
     */
    private long[] put(final Struct index) {
        final var writer = new CompactWriter();
        index.write(writer);
        final var bytes = writer.bytes();
        final var offset = output.position();
        Malformed.unwrap(output.write(bytes));
        return new long[]{offset, bytes.length};
    }

    /**
     * The physical values of rows {@code start} to {@code end} of {@code column}, the file's column {@code c}; a nested
     * column's values as they are, for the shredder.
     */
    private void append(final Column column, final int start, final int end, final int c, final List<Object> out) {
        final var field = schema.fields().get(c);
        if (field.type().nested()) {
            for (var i = start; i < end; i++) {
                out.add(column.value(i));
            }
            return;
        }
        final var leaf = tops.get(c);
        final var precision = field.precision() != null ? field.precision() : 38;
        final var integers = integers(column, field, leaf.type());
        // A decimal's integer is written only within its precision; one past it takes the boxed path, which refuses it.
        final var limit = integers != null && field.type() == DataType.DECIMAL ? limit(precision) : 0L;
        for (var i = start; i < end; i++) {
            final var integral = integers != null && !column.isNull(i)
                    && (limit == 0 || integers[i] > -limit && integers[i] < limit);
            out.add(physical(field, leaf.type(), integral ? (Object) integers[i]
                    : Converter.physical(field.type(), precision, column.value(i))));
        }
    }

    /**
     * Writes the buffered rows as a row group, ending it before it holds {@link ParquetOptions#rows} rows; the next
     * rows start a new one. Does nothing when no row is buffered.
     */
    public void flush() {
        if (buffered > 0) {
            flush(buffered);
        }
    }

    /**
     * Writes the buffered rows, the footer and its length and magic, then commits the output, publishing the file.
     * The footer's key-value metadata holds {@link ParquetOptions#metadata}'s pairs.
     */
    public void close() {
        close(options.metadata());
    }

    /**
     * As {@link #close()}, the footer's key-value metadata holding {@code pairs} in place of
     * {@link ParquetOptions#metadata}'s, after the writer's own.
     *
     * @param pairs the caller's footer pairs, none the writer sets
     */
    public void close(final Map<String, String> pairs) {
        flush();
        if (options.indexes()) {
            place();
        }
        final var writer = new CompactWriter();
        metadata(pairs).write(writer);
        final var footer = writer.bytes();
        Malformed.unwrap(output.write(footer));
        Malformed.unwrap(output.write(ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putInt(footer.length)
                .put(MAGIC).array()));
        Malformed.unwrap(output.commit());
    }

    /**
     * Discards the write, leaving the location as it was; harmless after {@link #close}.
     */
    public void abort() {
        output.abort();
    }

    /**
     * The file's metadata. Every leaf's statistics follow its type's defined order,
     * an interval column's path is listed under {@link Converter#INTERVALS}, and the writer is named in the key-value
     * metadata and {@code created_by} with this library's {@link Version},
     * in the form parquet-mr parses; the caller's {@code pairs} follow the writer's own.
     */
    private FileMetaData metadata(final Map<String, String> pairs) {
        final var orders = new ArrayList<ColumnOrder>();
        for (final var element : elements.subList(1, elements.size())) {
            if (element.children() == null || element.children() == 0) {
                orders.add(new ColumnOrder(true));
            }
        }
        final var metadata = new ArrayList<>(List.of(new KeyValue("writer", "libbigdata"),
                new KeyValue("writer.version", Version.VALUE)));
        // The interval columns, which another reader sees as 16-byte binary.
        final var intervals = Converter.intervals(schema);
        if (!intervals.isEmpty()) {
            metadata.add(new KeyValue(Converter.INTERVALS, JSON.write(intervals)));
        }
        // The caller's pairs, in key order so the footer does not vary between runs.
        pairs.entrySet().stream().sorted(Map.Entry.comparingByKey())
                .forEach(entry -> metadata.add(new KeyValue(entry.getKey(), entry.getValue())));
        // parquet-mr's VersionParser reads `<application> version <version>`, and trusts binary statistics only from
        // a writer it can parse.
        return new FileMetaData(options.version(), elements, rows, List.copyOf(groups), List.copyOf(metadata),
                options.creator() != null ? options.creator() : "libbigdata version " + Version.VALUE,
                List.copyOf(orders));
    }
}

package com.libdbm.bigdata.format.iceberg.internal;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.ColumnBounds;
import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.iceberg.internal.Planner.File;
import com.libdbm.bigdata.format.iceberg.internal.Planner.Scan;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.internal.reader.Reader;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.scan.internal.Changes;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.function.Function;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * Each data file's live rows in the table schema. A data file is read a row group (or a batch) at a time through the
 * Parquet reader, its columns matched to the table schema by field id, through the name mapping when the file carries
 * no ids, else by name; a column it lacks is NULL, and an {@code int} or {@code float} column written before it was
 * promoted is widened to the table's type. Failures throw a {@link Malformed}.
 */
public final class Files {

    /**
     * The name of the tables read.
     */
    public static final String NAME = "iceberg";

    private static final ScanOptions WHOLE = new ScanOptions(null, null, null, null, null);

    private Files() {
    }

    /**
     * The live rows of {@code file}, one of {@code scan}'s data files, a batch at a time: its
     * rows that no delete of {@code deletes} removes ({@link Deletes#of}). Each batch is at most {@code size} rows
     * (fewer once deleted rows are dropped; a batch they empty is passed over), and with {@code columns} it holds
     * only those columns of the table, in table order, and only they and the key columns of the equality deletes
     * that apply are read from the file, matched by field id. A {@code filter} is applied as
     * Delta's is: a filtered column whose field id the file lacks is NULL in every row of it, so the file is skipped,
     * unread, when the filter cannot match that; and the file's row groups are pruned by the filter only when the
     * file holds every filtered column, is not nested, and no delete applies to it (a position delete counts rows
     * across the whole file). The file is opened once: its footer is parsed from the open file and its rows read
     * through it ({@link Reader#opened}). The stream holds the open file until it ends or is closed: close it.
     *
     * @param storage where the table is
     * @param scan    the scan
     * @param deletes the scan's delete indexes ({@link Deletes#index})
     * @param file    the data file
     * @param columns the columns to read, or null for every column
     * @param filter  the filter, a pruning hint, or null
     * @param parquet how the file is read
     * @param size    the most rows in a batch, at least 1
     * @return the batches, none when the filter rules the file out; reading one throws {@link Malformed} with the
     * Parquet reader's failure
     * @throws Malformed as the file's open or its footer read fails
     */
    public static Stream<Live> live(final Storage storage, final Scan scan, final Deletes deletes, final File file,
            final List<String> columns, final RowFilter filter, final ParquetOptions parquet, final int size) {
        final var schema = columns == null ? scan.schema() : project(scan.schema(), columns);
        final var applied = deletes.of(file);
        // The file is opened once: its footer is parsed from the open file and its rows read through it.
        final var read = Malformed.unwrap(Reader.opened(storage, scan.home().opened(file.path()),
                (input, footer) -> read(storage, input, footer, scan, applied, schema, file, columns, filter,
                        parquet)));
        if (read == null) {
            return Stream.empty();
        }
        final var batches = Reader.batches(read.input(), read.footer(), parquet, size, new ScanOptions(null, null,
                read.names(), read.pushed(), null), null);
        final var rows = new Rows(batches, scan, applied, schema, file.path());
        return StreamSupport.stream(Spliterators.spliteratorUnknownSize(rows, Spliterator.ORDERED), false)
                .onClose(batches::close);
    }

    /**
     * How {@code file}, open as {@code input} with its {@code footer}, is read, as {@link #live} describes; null when
     * the filter rules it out.
     */
    private static Read read(final Storage storage, final Input input, final Reader.Parsed footer, final Scan scan,
            final Deletes.Applied applied, final Schema schema, final File file, final List<String> columns,
            final RowFilter filter, final ParquetOptions parquet) {
        if (columns == null && filter == null) {
            return new Read(input, footer, null, null);
        }
        List<String> names = null;
        RowFilter pushed = null;
        final var fields = Malformed.unwrap(Reader.schema(storage, file.path(), footer, parquet, WHOLE)).fields();
        final var nested = fields.stream().anyMatch(field -> !field.children().isEmpty());
        if (filter != null) {
            final var found = physical(fields, scan.mapping());
            final var absent = new HashMap<String, ColumnBounds>();
            final var renamed = new HashMap<String, String>();
            for (final var name : filter.columns()) {
                final var field = scan.schema().field(name).orElseThrow();
                final var at = found.apply(field);
                if (at == null) {
                    absent.put(name, ColumnBounds.exact(null, file.entry().file().records()));
                } else {
                    renamed.put(name, at);
                }
            }
            if (!absent.isEmpty() && !Pruning.file(file.entry().file(), scan.specs().get(file.spec()), filter,
                    scan.schema(), absent, scan.uuids(), scan.nanos())) {
                return null;
            }
            if (absent.isEmpty() && !nested && !deleted(scan, file)) {
                pushed = Pruning.rename(filter, renamed);
            }
        }
        // A nested field is chosen by its top-level id, and Parquet reads only the leaves under it.
        if (columns != null) {
            final var ids = new HashSet<Integer>();
            final var named = new HashSet<String>();
            for (final var field : schema.fields()) {
                ids.add(field.id());
                named.add(field.name());
            }
            for (final var group : applied.groups()) {
                ids.addAll(group.ids());
                named.addAll(group.columns());
            }
            names = columns(fields, scan.mapping(), ids, named);
        }
        return new Read(input, footer, names, pushed);
    }

    /**
     * The name in a data file of each table field, or null when the file lacks it, matched as {@link #shape} matches
     * after {@link #mapped}: by id in a file carrying ids, by the id the mapping gives a name in a file without, by
     * name with no mapping.
     */
    private static Function<Field, String> physical(final List<Field> fields, final Map<String, Integer> mapping) {
        final var carries = fields.stream().anyMatch(field -> field.id() != null);
        final var ids = new HashMap<Integer, String>();
        final var names = new HashSet<String>();
        for (final var field : fields) {
            final var id = carries ? field.id() : mapping.get(field.name());
            if (id != null) {
                ids.putIfAbsent(id, field.name());
            }
            names.add(field.name());
        }
        if (carries || !mapping.isEmpty()) {
            return field -> ids.get(field.id());
        }
        return field -> names.contains(field.name()) ? field.name() : null;
    }

    /**
     * Whether a delete of {@code scan} may apply to {@code file}: a position delete of a sequence number at least
     * the file's that does not name another data file, or an equality delete of a later sequence number in the
     * file's partition or under an unpartitioned spec.
     */
    private static boolean deleted(final Scan scan, final File file) {
        final var recorded = file.entry().file().path();
        for (final var position : scan.positions()) {
            final var referenced = position.entry().file().referenced();
            if (position.sequence() >= file.sequence() && (referenced == null || referenced.equals(recorded))) {
                return true;
            }
        }
        final var global = Planner.part(0, Map.of());
        for (final var equality : scan.equalities()) {
            if (file.sequence() < equality.sequence() && (equality.part().equals(file.part())
                    || equality.part().equals(global))) {
                return true;
            }
        }
        return false;
    }

    /**
     * The fields of {@code schema} named in {@code columns}, in table order.
     */
    private static Schema project(final Schema schema, final List<String> columns) {
        return new Schema(schema.fields().stream().filter(field -> columns.contains(field.name())).toList(),
                schema.metadata());
    }

    /**
     * The columns of a data file whose fields are {@code fields} to read, through
     * {@code projected}. In a file carrying field ids, those whose id is in {@code ids}; in a file without ids, those
     * whose id {@code mapping} gives their name is, or, with no mapping, those whose name is in {@code names} (the
     * matches {@link #shape} and {@link #field} make after {@link #mapped}). A file holding none of them still reads
     * its first column, for its row count.
     *
     * @param fields  the file's top-level fields
     * @param mapping the table's name mapping
     * @param ids     the field ids wanted
     * @param names   the names wanted, for a file without ids and no mapping
     * @return the file's column names, in file order
     */
    public static List<String> columns(final List<Field> fields, final Map<String, Integer> mapping,
            final Set<Integer> ids, final Set<String> names) {
        final var carries = fields.stream().anyMatch(field -> field.id() != null);
        final var keyed = carries || !mapping.isEmpty();
        final var chosen = new ArrayList<String>();
        for (final var field : fields) {
            final var id = carries ? field.id() : mapping.get(field.name());
            if (keyed ? id != null && ids.contains(id) : names.contains(field.name())) {
                chosen.add(field.name());
            }
        }
        return chosen.isEmpty() && !fields.isEmpty() ? List.of(fields.getFirst().name()) : chosen;
    }

    /**
     * The column for field {@code id} in {@code table}, a batch of a data file. A file
     * carrying field ids is matched by id only (Iceberg's identity is the id: an old file keeps a renamed column's
     * old name, and a dropped then re-added column keeps its old name under a different id); a file without ids by
     * the bound schema's {@code name}.
     *
     * @param table the batch
     * @param id    the field id
     * @param name  the field's name in the bound schema
     * @return the column, or empty when the file lacks it; throws {@link Malformed} INVALID for a {@code name} more
     * than one of the file's columns carries, in a file without ids
     */
    public static Optional<Column> field(final Table table, final int id, final String name) {
        final var fields = table.schema().fields();
        if (fields.stream().noneMatch(field -> field.id() != null)) {
            return Malformed.unwrap(table.column(name));
        }
        for (var i = 0; i < fields.size(); i++) {
            if (fields.get(i).id() != null && fields.get(i).id() == id) {
                return Optional.of(table.column(i));
            }
        }
        return Optional.empty();
    }

    /**
     * {@code table}, a batch of a data file that carries no field ids, with each column stamped with the id
     * {@code mapping} gives its name. Matching then goes by id, as for any file with ids: a
     * column the mapping does not name is absent.
     *
     * @param table   the batch
     * @param mapping the table's name mapping
     * @return the batch, itself when it carries ids or there is no mapping
     */
    public static Table mapped(final Table table, final Map<String, Integer> mapping) {
        if (mapping.isEmpty() || table.schema().fields().stream().anyMatch(field -> field.id() != null)) {
            return table;
        }
        final var fields = new ArrayList<Field>(table.width());
        for (final var field : table.schema().fields()) {
            final var id = mapping.get(field.name());
            fields.add(id == null ? field : field.withId(id));
        }
        return Malformed.unwrap(Table.of(table.name(), table.columns(), new Schema(fields,
                table.schema().metadata()), table.metadata()));
    }

    /**
     * {@code table}, a batch of the data file {@code path}, in {@code schema}. Each field is
     * the file's column of its id in a file that carries ids, else of its name, renamed to the field; a field the
     * file lacks is NULL. An integer or float column narrower than its field (a file written before an {@code int}
     * was promoted to {@code long}, or a {@code float} to {@code double}) is widened to it. A {@code uuid} field's
     * value, at any depth, reads as a UUID from each of its three stored forms: a fixed of the UUID logical type (the
     * Iceberg spec's form), a 16-byte fixed or binary without it, and its text.
     *
     * @param table  the batch, after {@link #mapped}
     * @param schema the bound schema, or the projected part of it
     * @param uuids  the ids of the fields the bound schema declares {@code uuid}
     * @param path   the data file, for the message
     * @return the batch in {@code schema}, named {@value #NAME}
     * @throws Malformed CORRUPT for a column of a type its field cannot take, or a {@code uuid} stored as bytes
     *                   that are not 16 or as text that is not a UUID
     */
    public static Table shape(final Table table, final Schema schema, final Set<Integer> uuids,
            final Location path) {
        final var keyed = table.schema().fields().stream().anyMatch(field -> field.id() != null);
        final var ids = new HashMap<Integer, Column>();
        final var fields = table.schema().fields();
        for (var i = 0; i < fields.size(); i++) {
            if (fields.get(i).id() != null) {
                ids.put(fields.get(i).id(), table.column(i));
            }
        }
        final var columns = new ArrayList<Column>(schema.size());
        for (final var field : schema.fields()) {
            final var found = keyed ? ids.get(field.id()) : Malformed.unwrap(table.column(field.name())).orElse(null);
            columns.add(found == null
                    ? Malformed.unwrap(Columns.values(field.name(), field.type(),
                            Collections.nCopies(table.size(), null)))
                    : widen(uuid(found, field, uuids, path).withName(field.name()), field, path));
        }
        return Malformed.unwrap(Table.of(NAME, columns, schema));
    }

    /**
     * {@code column} with each {@code uuid} value of {@code field}, at any depth, as a UUID: itself when none.
     */
    private static Column uuid(final Column column, final Field field, final Set<Integer> uuids,
            final Location path) {
        // A UUID column needs nothing; a column of another type than a stored form is widen's to judge.
        final var stored = field.type() == DataType.UUID
                ? column.type() == DataType.BINARY || column.type() == DataType.STRING
                : column.type() == field.type();
        if (!declares(field, uuids) || !stored) {
            return column;
        }
        final var values = new ArrayList<Object>(column.size());
        for (var i = 0; i < column.size(); i++) {
            values.add(uuid(column.value(i), field, uuids, path));
        }
        return Malformed.unwrap(Columns.values(column.name(), field.type(), values));
    }

    /**
     * Whether {@code field}, or a field nested in it, is declared {@code uuid}.
     */
    private static boolean declares(final Field field, final Set<Integer> uuids) {
        return field.id() != null && uuids.contains(field.id())
                || field.children().stream().anyMatch(child -> declares(child, uuids));
    }

    /**
     * {@code value} of {@code field} with each {@code uuid} in it as a UUID, from its 16 bytes or its text.
     */
    private static Object uuid(final Object value, final Field field, final Set<Integer> uuids,
            final Location path) {
        switch (value) {
            case null -> {
                return null;
            }
            case Map<?, ?> map when field.type() == DataType.STRUCT -> {
                final var out = new LinkedHashMap<Object, Object>(map);
                for (final var child : field.children()) {
                    if (map.containsKey(child.name())) {
                        out.put(child.name(), uuid(map.get(child.name()), child, uuids, path));
                    }
                }
                return out;
            }
            case Map<?, ?> map when field.type() == DataType.MAP -> {
                final var entries = field.children().getFirst().children();
                final var out = new LinkedHashMap<Object, Object>();
                map.forEach((key, item) -> out.put(uuid(key, entries.getFirst(), uuids, path),
                        uuid(item, entries.get(1), uuids, path)));
                return out;
            }
            case List<?> list when field.type() == DataType.LIST -> {
                final var out = new ArrayList<Object>(list.size());
                for (final var item : list) {
                    out.add(uuid(item, field.children().getFirst(), uuids, path));
                }
                return out;
            }
            case byte[] bytes when field.id() != null && uuids.contains(field.id()) -> {
                if (bytes.length != 16) {
                    throw Malformed.corrupt("Iceberg data file " + path + " holds a uuid of " + bytes.length
                            + " bytes in column \"" + field.name() + "\", where a uuid is 16");
                }
                return Conversions.uuid(bytes);
            }
            case String text when field.id() != null && uuids.contains(field.id()) -> {
                return Conversions.uuid(text).orElseThrow(() -> Malformed.corrupt("Iceberg data file " + path
                        + " holds \"" + text + "\" in uuid column \"" + field.name() + "\", which is not a UUID"));
            }
            default -> {
                return value;
            }
        }
    }

    /**
     * {@code column} as its field's type: itself, or an integer or float widened; CORRUPT otherwise.
     */
    private static Column widen(final Column column, final Field field, final Location path) {
        final var type = column.type();
        if (type == field.type() || type == DataType.NULL) {
            return column;
        }
        final var promoted = (type.integer() && field.type().integer() && width(type) < width(field.type()))
                || (type == DataType.FLOAT32 && field.type() == DataType.FLOAT64);
        if (promoted && column.cast(field.type()) instanceof Ok<Column, ErrorDetails>(var cast)) {
            return cast;
        }
        // A column the table type cannot hold is corrupt data, the message naming the file.
        throw Malformed.corrupt("An Iceberg data file " + path + " does not match its schema: Column "
                + field.name() + " has type " + type.label() + " but schema field declares " + field.type().label());
    }

    private static int width(final DataType type) {
        return switch (type) {
            case INT8 -> 1;
            case INT16 -> 2;
            case INT32 -> 4;
            default -> 8;
        };
    }

    /**
     * One batch of a data file's live rows.
     *
     * @param rows      the rows, in the table schema (or the projected part of it)
     * @param positions the position in the file of each row
     */
    public record Live(Table rows, long[] positions) implements Changes.Live {

        @Override
        public long position(final int row) {
            return positions[row];
        }
    }

    /**
     * How a data file, open as {@code input}, is read: the open file, its footer, the file's columns to read (null
     * for all) and the filter its row groups are pruned by (null for none).
     */
    private record Read(Input input, Reader.Parsed footer, List<String> names, RowFilter pushed) {
    }

    /**
     * The live batches of one data file, by running row position, its deleted rows dropped.
     */
    private static final class Rows implements Iterator<Live> {

        private final Iterator<Result<Table, ErrorDetails>> batches;
        private final Scan scan;
        private final Deletes.Applied applied;
        private final Schema schema;
        private final Location path;
        private long offset;
        private Live next;

        Rows(final Stream<Result<Table, ErrorDetails>> batches, final Scan scan, final Deletes.Applied applied,
                final Schema schema, final Location path) {
            this.batches = batches.iterator();
            this.scan = scan;
            this.applied = applied;
            this.schema = schema;
            this.path = path;
        }

        @Override
        public boolean hasNext() {
            while (next == null && batches.hasNext()) {
                final var batch = mapped(Malformed.unwrap(batches.next()), scan.mapping());
                final var start = offset;
                offset += batch.size();
                if (batch.size() == 0) {
                    continue;
                }
                if (applied.none()) {
                    final var positions = new long[batch.size()];
                    for (var i = 0; i < positions.length; i++) {
                        positions[i] = start + i;
                    }
                    next = new Live(shape(batch, schema, scan.uuids(), path), positions);
                    continue;
                }
                final var resolved = applied.resolve(batch);
                final var keep = new int[batch.size()];
                var count = 0;
                for (var i = 0; i < batch.size(); i++) {
                    if (!applied.deleted(start + i, resolved, i)) {
                        keep[count++] = i;
                    }
                }
                if (count == 0) {
                    continue;
                }
                final var kept = count == batch.size() ? batch : batch.filter(Arrays.copyOf(keep, count));
                final var positions = new long[count];
                for (var i = 0; i < count; i++) {
                    positions[i] = start + keep[i];
                }
                next = new Live(shape(kept, schema, scan.uuids(), path), positions);
            }
            return next != null;
        }

        @Override
        public Live next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            final var out = next;
            next = null;
            return out;
        }
    }
}

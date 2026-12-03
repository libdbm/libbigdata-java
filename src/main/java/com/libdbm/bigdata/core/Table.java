package com.libdbm.bigdata.core;

import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Key;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Predicate;

/**
 * An immutable in-memory table: named columns, all of one length, described by a schema.
 */
public final class Table {

    private final String name;
    private final List<Column> columns;
    private final Schema schema;
    private final Map<String, Object> metadata;

    private Table(final String name, final List<Column> columns, final Schema schema,
            final Map<String, Object> metadata) {
        this.name = name;
        this.columns = columns;
        this.schema = schema;
        this.metadata = metadata;
    }

    /**
     * As {@link #of(String, List, Schema, Map)}, with no metadata.
     *
     * @param name    the table's name
     * @param columns the columns, in schema order
     * @param schema  one field per column
     * @return the table, or an Err of kind INVALID when the columns and schema disagree
     */
    public static Result<Table, ErrorDetails> of(final String name, final List<Column> columns, final Schema schema) {
        return of(name, columns, schema, Map.of());
    }

    /**
     * A table of {@code columns} described by {@code schema}, or {@link Kind#INVALID} when they disagree: a
     * different count, name, length or type, or a null in a non-nullable field or under a non-nullable child of a
     * nested one. A column of nulls fits any field.
     *
     * @param name     the table's name
     * @param columns  the columns, in schema order; the list is copied
     * @param schema   one field per column
     * @param metadata free-form annotations, copied; empty for none
     * @return the table, or an Err of kind INVALID when the columns and schema disagree
     */
    public static Result<Table, ErrorDetails> of(final String name, final List<Column> columns, final Schema schema,
            final Map<String, Object> metadata) {
        final var copy = List.copyOf(columns);
        final var valid = Columns.validate(copy, schema);
        if (!valid.ok()) {
            return valid.cast();
        }
        final var meta = metadata.isEmpty() ? Map.<String, Object>of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(metadata));
        return Result.ok(new Table(name, copy, schema, meta));
    }

    /**
     * An empty table of {@code schema}.
     *
     * @param name   the table's name
     * @param schema the fields, each given a zero-length column
     * @return a table with no rows and no metadata
     */
    public static Table empty(final String name, final Schema schema) {
        return new Table(name, Columns.empty(schema), schema, Map.of());
    }

    /**
     * A table built from row maps, its schema inferred from every row (not a sample: columns are built from every
     * row, so a sample that missed a wider value would truncate it).
     *
     * @param name the table's name
     * @param rows one map per row, column name to value
     * @return the table, or an Err of kind INVALID when a value cannot be stored under the inferred schema
     */
    public static Result<Table, ErrorDetails> rows(final String name, final List<? extends Map<String, ?>> rows) {
        @SuppressWarnings("unchecked")
        final var records = (List<Map<String, Object>>) rows;
        return rows(name, rows, Schema.infer(records, true, rows.size()), false);
    }

    /**
     * A table built from row maps under an explicit {@code schema}, strictly: a row key that is not a field, or a
     * value whose type contradicts its field, is {@link Kind#INVALID}.
     *
     * @param name   the table's name
     * @param rows   one map per row, column name to value
     * @param schema the fields every row must conform to
     * @return the table, or an Err of kind INVALID for an unknown key or a contradicting value
     */
    public static Result<Table, ErrorDetails> rows(final String name, final List<? extends Map<String, ?>> rows,
            final Schema schema) {
        return rows(name, rows, schema, true);
    }

    /**
     * A table built from row maps under {@code schema}. A caller whose schema was itself derived from these rows (a
     * format reader inferring and then pinning a schema) passes {@code strict} false, so a value already resolved to
     * a wider type (JSON {@code 1} under a string field) is coerced rather than rejected.
     *
     * @param name   the table's name
     * @param rows   one map per row, column name to value
     * @param schema the fields of the table
     * @param strict true to reject an unknown key or contradicting value, false to coerce the value
     * @return the table, an empty one for no rows, or an Err of kind INVALID when a value does not fit its field
     */
    public static Result<Table, ErrorDetails> rows(final String name, final List<? extends Map<String, ?>> rows,
            final Schema schema, final boolean strict) {
        if (rows.isEmpty()) {
            return Result.ok(empty(name, schema));
        }
        return Columns.rows(rows, schema, strict).then(columns -> of(name, columns, schema));
    }

    /**
     * A table of {@code chunks} concatenated, each column once across all chunks; a width promotion carries into the
     * schema. {@link Kind#INVALID} for chunks of incompatible schemas; throws {@link IllegalArgumentException} for no
     * chunks.
     *
     * @param name   the table's name
     * @param chunks at least one table, in row order
     * @return the concatenated table, or an Err of kind INVALID for incompatible schemas
     */
    public static Result<Table, ErrorDetails> from(final String name, final List<Table> chunks) {
        if (chunks.isEmpty()) {
            throw new IllegalArgumentException("Cannot create table from empty chunks");
        }
        final var schema = chunks.getFirst().schema();
        for (final var chunk : chunks.subList(1, chunks.size())) {
            if (!schema.compatible(chunk.schema())) {
                return Result.fail(Kind.INVALID, "All chunks must have compatible schemas");
            }
        }
        final var width = chunks.getFirst().width();
        final var columns = new ArrayList<Column>(width);
        for (var i = 0; i < width; i++) {
            final var index = i;
            final var joined = Column.concat(chunks.stream().map(chunk -> chunk.columns.get(index)).toList());
            if (!(joined instanceof Ok<Column, ErrorDetails>(var column))) {
                return joined.cast();
            }
            columns.add(column);
        }
        return of(name, columns, Columns.promoted(schema, columns));
    }

    /**
     * {@code tables}, of compatible schemas, joined with one concatenation per column, under the first table's name
     * and metadata; an empty list is an empty table. {@link Kind#INVALID} for incompatible schemas.
     *
     * @param tables the tables, in row order
     * @return the joined table, or an Err of kind INVALID for incompatible schemas
     */
    public static Result<Table, ErrorDetails> concat(final List<Table> tables) {
        if (tables.isEmpty()) {
            return Result.ok(empty("table", new Schema(List.of())));
        }
        if (tables.size() == 1) {
            return Result.ok(tables.getFirst());
        }
        final var first = tables.getFirst();
        for (final var other : tables.subList(1, tables.size())) {
            if (!first.schema.compatible(other.schema)) {
                return Result.fail(Kind.INVALID, "Cannot concat tables with incompatible schemas");
            }
        }
        return first.combine(tables);
    }

    /**
     * The table's name.
     *
     * @return the name given when the table was built
     */
    public String name() {
        return name;
    }

    /**
     * The columns, in schema order, as an unmodifiable list.
     *
     * @return the unmodifiable column list, one per field
     */
    public List<Column> columns() {
        return columns;
    }

    /**
     * The fields describing the columns.
     *
     * @return the schema, one field per column in column order
     */
    public Schema schema() {
        return schema;
    }

    /**
     * Free-form key/value annotations carried with the table.
     *
     * @return the unmodifiable annotations, empty when there are none
     */
    public Map<String, Object> metadata() {
        return metadata;
    }

    /**
     * The number of rows.
     *
     * @return the row count, 0 for a table with no columns
     */
    public int size() {
        return columns.isEmpty() ? 0 : columns.getFirst().size();
    }

    /**
     * The number of columns.
     *
     * @return the column count, 0 or more
     */
    public int width() {
        return columns.size();
    }

    /**
     * Whether there are no rows.
     *
     * @return true when {@link #size()} is 0
     */
    public boolean isEmpty() {
        return size() == 0;
    }

    /**
     * The column named {@code name}, if any.
     *
     * @param name a bare column name
     * @return the column, or empty when no field has that name, or an Err of kind INVALID for a name more than one
     * field carries (a join of inputs that share a column name), as {@link Schema#resolve} gives
     */
    public Result<Optional<Column>, ErrorDetails> column(final String name) {
        return schema.resolve(name).map(index -> index >= 0 ? Optional.of(columns.get(index)) : Optional.empty());
    }

    /**
     * The column at {@code index}; throws {@link IndexOutOfBoundsException} outside the table.
     *
     * @param index the zero-based column position, below {@link #width()}
     * @return the column at that position
     */
    public Column column(final int index) {
        return columns.get(Objects.checkIndex(index, columns.size()));
    }

    /**
     * Row {@code index} as a map in field order, a decimal as a {@link Decimal} so it round-trips through
     * {@link #rows(String, List, Schema)}; throws {@link IndexOutOfBoundsException} outside the table. A repeated
     * field name is keyed numbered from its second occurrence ({@code a}, {@code a_1}: {@link Schema#numbered}), so
     * no value is lost.
     *
     * @param index the zero-based row index, below {@link #size()}
     * @return a new map of field name to value, nulls included
     */
    public Map<String, Object> row(final int index) {
        return Columns.row(Schema.numbered(schema.names()), schema, columns, Objects.checkIndex(index, size()));
    }

    /**
     * Every row, as maps in field order, keyed as {@link #row(int)} keys them.
     *
     * @return a new list of one map per row, in row order
     */
    public List<Map<String, Object>> rows() {
        final var count = size();
        final var out = new ArrayList<Map<String, Object>>(count);
        final var keys = Schema.numbered(schema.names());
        for (var i = 0; i < count; i++) {
            out.add(Columns.row(keys, schema, columns, i));
        }
        return out;
    }

    /**
     * As {@link #chunks(int)} with 2,048 rows a chunk.
     *
     * @return the chunks in row order, at least one
     */
    public List<Table> chunks() {
        return chunks(2048);
    }

    /**
     * This table as consecutive slices of at most {@code rows} rows; an empty table is one empty table. Throws
     * {@link IllegalArgumentException} unless {@code rows} is positive.
     *
     * @param rows the maximum rows per chunk, at least 1
     * @return the chunks in row order, each a table of this table's name and schema, at least one
     */
    public List<Table> chunks(final int rows) {
        if (rows <= 0) {
            throw new IllegalArgumentException("chunk size must be positive: " + rows);
        }
        final var count = size();
        if (count == 0) {
            return List.of(this);
        }
        final var out = new ArrayList<Table>();
        for (var start = 0; start < count; start += rows) {
            out.add(slice(start, Math.min(start + rows, count)));
        }
        return out;
    }

    /**
     * The columns named {@code names}, in that order, or {@link Kind#INVALID} for a missing name or one more than one
     * field carries (a join's output).
     *
     * @param names the column names, in output order
     * @return a table of those columns with this table's name and metadata, or an Err of kind INVALID
     */
    public Result<Table, ErrorDetails> select(final List<String> names) {
        return schema.select(names).then(selected -> Columns.select(names, field -> column(field).or(Optional.empty()))
                .map(chosen -> new Table(name, chosen, selected, metadata)));
    }

    /**
     * The rows at {@code indices}, in that order; an index may repeat.
     *
     * @param indices zero-based row indices, in output order
     * @return a new table of those rows with this table's schema and metadata
     */
    public Table filter(final int[] indices) {
        return new Table(name, columns.stream().map(column -> column.filter(indices)).toList(), schema, metadata);
    }

    /**
     * The rows {@code predicate} accepts, each given as a map in field order.
     *
     * @param predicate true to keep a row
     * @return a new table of the kept rows, in their original order
     */
    public Table where(final Predicate<Map<String, Object>> predicate) {
        final var count = size();
        final var kept = new int[count];
        final var keys = Schema.numbered(schema.names());
        var found = 0;
        for (var i = 0; i < count; i++) {
            if (predicate.test(Columns.row(keys, schema, columns, i))) {
                kept[found++] = i;
            }
        }
        return filter(Arrays.copyOf(kept, found));
    }

    /**
     * One partition per distinct tuple of the {@code keys} columns, in order of first appearance, rows in their
     * original order. The index is built up front; the partition tables are made one at a time as they are iterated,
     * so a partitioned write holds one partition copy at once. {@code max} caps the number of distinct partitions
     * ({@link Kind#LIMIT} at the first key past it), so partitioning by an id fails before building millions of
     * groups; null disables the cap. {@link Kind#INVALID} for a key that is not a column, or that more than one
     * field names (a join's output).
     *
     * @param keys the partition column names, in key order
     * @param max  the most distinct partitions allowed, or null for no cap
     * @return the partitions, built lazily on iteration, or an Err of kind LIMIT or INVALID
     */
    public Result<Iterable<Partition>, ErrorDetails> split(final List<String> keys, final Integer max) {
        final var sources = new ArrayList<Column>(keys.size());
        for (final var key : keys) {
            // Resolved, so an ambiguous name is INVALID rather than column()'s throw.
            final var resolved = schema.resolve(key);
            if (!(resolved instanceof Ok<Integer, ErrorDetails>(var index))) {
                return resolved.cast();
            }
            if (index < 0) {
                return Result.fail(Kind.INVALID, "Column not found: " + key);
            }
            sources.add(columns.get(index));
        }
        final var order = new ArrayList<Key>();
        final var groups = new HashMap<Key, List<Integer>>();
        final var values = new HashMap<Key, Map<String, Object>>();
        for (var i = 0; i < size(); i++) {
            final var parts = new ArrayList<Object>(keys.size());
            for (final var source : sources) {
                parts.add(source.value(i));
            }
            // A structural key: element-wise equality cannot collide the way a string join can.
            final var id = new Key(parts);
            final var group = groups.get(id);
            if (group != null) {
                group.add(i);
                continue;
            }
            if (max != null && order.size() >= max) {
                return Result.fail(Kind.LIMIT, "partitioning by " + String.join(", ", keys)
                        + " would create more than " + max + " partitions; a high-cardinality partition column "
                        + "(e.g. an id) produces millions of tiny files: partition by a low-cardinality column");
            }
            order.add(id);
            final var rows = new ArrayList<Integer>();
            rows.add(i);
            groups.put(id, rows);
            final var entry = new LinkedHashMap<String, Object>();
            for (var j = 0; j < keys.size(); j++) {
                entry.put(keys.get(j), parts.get(j));
            }
            values.put(id, Collections.unmodifiableMap(entry));
        }
        final Iterable<Partition> partitions = () -> order.stream().map(id -> new Partition(values.get(id),
                filter(groups.get(id).stream().mapToInt(Integer::intValue).toArray()))).iterator();
        return Result.ok(partitions);
    }

    /**
     * Rows {@code start} (inclusive) to {@code end} (exclusive): views of this table's columns
     * ({@link Column#slice}), which hold their buffers reachable; {@link Column#copy} keeps a few rows alone.
     *
     * @param start the first row, from 0
     * @param end   the row after the last, from {@code start} to {@link #size()}
     * @return a new table of those rows with this table's schema and metadata
     */
    public Table slice(final int start, final int end) {
        Objects.checkFromToIndex(start, end, size());
        return new Table(name, columns.stream().map(column -> column.slice(start, end)).toList(), schema, metadata);
    }

    /**
     * Rows from {@code start} to the end.
     *
     * @param start the first row, from 0 to {@link #size()}
     * @return a new table of the rows from {@code start} onward
     */
    public Table slice(final int start) {
        return slice(start, size());
    }

    /**
     * The first 5 rows.
     *
     * @return a table of at most 5 leading rows
     */
    public Table head() {
        return head(5);
    }

    /**
     * The first {@code count} rows, or every row when there are fewer.
     *
     * @param count the number of rows wanted; a negative count is treated as 0
     * @return a table of at most {@code count} leading rows
     */
    public Table head(final int count) {
        return slice(0, Math.clamp(count, 0, size()));
    }

    /**
     * The last 5 rows.
     *
     * @return a table of at most 5 trailing rows
     */
    public Table tail() {
        return tail(5);
    }

    /**
     * The last {@code count} rows, or every row when there are fewer.
     *
     * @param count the number of rows wanted; a negative count is treated as 0
     * @return a table of at most {@code count} trailing rows
     */
    public Table tail(final int count) {
        return slice(Math.clamp((long) size() - count, 0, size()), size());
    }

    /**
     * This table with {@code column} appended, its field taken from the column's own type and nullability.
     * {@link Kind#INVALID} for a decimal or nested column, whose scale or children live on the field, which a bare
     * column cannot supply: use {@link #add(Column, Field)}.
     *
     * @param column the column to append, of the table's row count and neither decimal nor nested
     * @return the widened table, or an Err of kind INVALID
     */
    public Result<Table, ErrorDetails> add(final Column column) {
        if (column.type() == DataType.DECIMAL || column.type().nested()) {
            return Result.fail(Kind.INVALID, "add cannot infer the " + column.type() + " metadata from a bare column "
                    + "(a decimal's scale/precision and a nested type's children live on the Field): pass a field "
                    + "to supply it");
        }
        return add(column, Field.of(column.name(), column.type(), column.nullable()));
    }

    /**
     * This table with {@code column} appended under {@code field}, or {@link Kind#INVALID} when the column's length
     * differs from the table's, the field's name or type differs from the column's, or a field has its name.
     *
     * @param column the column to append, of the table's row count
     * @param field  the column's schema field, with the column's name and type
     * @return the widened table, or an Err of kind INVALID
     */
    public Result<Table, ErrorDetails> add(final Column column, final Field field) {
        if (column.size() != size()) {
            return Result.fail(Kind.INVALID, "Column length (" + column.size() + ") must match table row count ("
                    + size() + ")");
        }
        if (!field.name().equals(column.name()) || field.type() != column.type()) {
            return Result.fail(Kind.INVALID, "add field (" + field.name() + ":" + field.type()
                    + ") does not match the column (" + column.name() + ":" + column.type() + ")");
        }
        final var added = new ArrayList<>(columns);
        added.add(column);
        return schema.add(field).then(next -> of(name, added, next, metadata));
    }

    /**
     * This table with columns renamed by {@code renames}, or {@link Kind#INVALID} if that duplicates a name.
     *
     * @param renames old column name to new; columns not listed keep their names
     * @return the renamed table, or an Err of kind INVALID for a duplicate name
     */
    public Result<Table, ErrorDetails> rename(final Map<String, String> renames) {
        final var renamed = columns.stream().map(column -> {
            final var target = renames.get(column.name());
            return target == null ? column : column.withName(target);
        }).toList();
        return schema.rename(renames).map(next -> new Table(name, renamed, next, metadata));
    }

    /**
     * This table followed by {@code other}, which must have a compatible schema, else {@link Kind#INVALID}. Integer
     * and float widths promote, and the promotion is reflected in the schema. To join many tables use
     * {@link #concat}, which copies each row once.
     *
     * @param other the table whose rows follow this one's
     * @return the combined table under this table's name and metadata, or an Err of kind INVALID
     */
    public Result<Table, ErrorDetails> append(final Table other) {
        if (!schema.compatible(other.schema)) {
            return Result.fail(Kind.INVALID, "Cannot append tables with incompatible schemas");
        }
        return combine(List.of(this, other));
    }

    private Result<Table, ErrorDetails> combine(final List<Table> tables) {
        final var combined = new ArrayList<Column>(columns.size());
        for (var i = 0; i < columns.size(); i++) {
            final var index = i;
            final var joined = Column.concat(tables.stream().map(table -> table.columns.get(index)).toList());
            if (!(joined instanceof Ok<Column, ErrorDetails>(var column))) {
                return joined.cast();
            }
            combined.add(column);
        }
        return of(name, combined, Columns.promoted(schema, combined), metadata);
    }

    /**
     * The bytes of every column's buffers.
     *
     * @return the total buffer size in bytes
     */
    public long memory() {
        return columns.stream().mapToLong(Column::memory).sum();
    }

    /**
     * Statistics per column name, in column order: a decimal column's at its field's scale, empty when none.
     *
     * @return a map of column name to that column's statistics, in column order
     */
    public Map<String, Optional<ColumnStats>> stats() {
        final var out = new LinkedHashMap<String, Optional<ColumnStats>>();
        for (var i = 0; i < columns.size(); i++) {
            final var column = columns.get(i);
            final var scale = schema.get(i).scale();
            final var at = scale == null ? 0 : scale;
            out.put(column.name(), switch (column) {
                case ListColumn list when column.type() == DataType.DECIMAL -> list.stats(at);
                case PrimitiveColumn primitive when column.type() == DataType.DECIMAL -> primitive.stats(at);
                default -> column.stats();
            });
        }
        return out;
    }

    @Override
    public String toString() {
        return describe(5);
    }

    /**
     * A human-readable summary with up to {@code rows} preview rows.
     *
     * @param rows the most preview rows to print
     * @return the multi-line summary text
     */

    public String describe(final int rows) {
        final var out = new StringBuilder();
        out.append("Table: ").append(name).append('\n');
        out.append("Rows: ").append(size()).append(", Columns: ").append(width()).append('\n');
        final var megabytes = new BigDecimal(memory() / 1024.0 / 1024.0).setScale(2, RoundingMode.HALF_UP);
        out.append("Memory: ").append(megabytes.toPlainString()).append(" MB\n");
        if (!isEmpty()) {
            out.append("\nSchema:\n");
            for (final var field : schema.fields()) {
                out.append("  ").append(field.name()).append(": ").append(field.type().label())
                        .append(field.nullable() ? "?" : "").append('\n');
            }
            out.append("\nPreview (first ").append(rows).append(" rows):\n");
            final var preview = head(rows);
            for (var i = 0; i < preview.size(); i++) {
                out.append("  ").append(Columns.format(preview.row(i))).append('\n');
            }
            if (size() > rows) {
                out.append("  ... ").append(size() - rows).append(" more rows\n");
            }
        }
        return out.toString();
    }

    /**
     * One partition of a {@link #split}: the partition columns' values and the rows holding them.
     *
     * @param values the partition key, column name to value, in key order
     * @param table  the partition's rows, in their original order
     */
    public record Partition(Map<String, Object> values, Table table) {
    }
}

package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Malformed;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * The rows the engine's operators pass, one column per field. It is the engine's own type, separate from the core
 * {@code Table}, because a batch may have no columns and still have rows (a {@code SELECT 1} over a table, a
 * {@code COUNT(*)} input).
 *
 * <p>A filter whose parent reads a selection passes its input's columns with the rows it kept, rather than gathering
 * them: {@code selection} lists those rows, in order, and only that parent ever sees such a
 * batch; every other batch has none.
 *
 * @param columns   the columns, in schema order, each of {@code rows} values
 * @param schema    one field per column; the fields carry the qualifiers that tell joined inputs apart
 * @param rows      the number of rows of the columns
 * @param selection the rows of the columns this batch holds, in order, or null for every row
 */
public record Batch(List<Column> columns, Schema schema, int rows, int[] selection) {

    /**
     * Copies the columns. Throws {@link NullPointerException} for a null schema, and an unchecked exception, which
     * the engine's boundary reports as {@code internal error in Batch.check}, for a non-nullable field over a column
     * holding a NULL: the planner typed it wrong.
     *
     * @param columns   the columns, copied
     * @param schema    one field per column
     * @param rows      the number of rows of the columns, zero or more
     * @param selection the rows held, or null for every row
     */
    public Batch {
        columns = List.copyOf(columns);
        Objects.requireNonNull(schema, "schema");
        check(columns, schema);
    }

    /**
     * A batch of every row of its columns. Throws as the canonical constructor does.
     *
     * @param columns the columns, copied
     * @param schema  one field per column
     * @param rows    the number of rows, zero or more
     */
    public Batch(final List<Column> columns, final Schema schema, final int rows) {
        this(columns, schema, rows, null);
    }

    /**
     * The enforced invariant: no non-nullable field over a column holding a NULL, read from its cached flag.
     */
    private static void check(final List<Column> columns, final Schema schema) {
        final var count = Math.min(columns.size(), schema.size());
        for (var i = 0; i < count; i++) {
            final var field = schema.get(i);
            if (!field.nullable() && columns.get(i).nulls()) {
                throw new Mistyped("Field " + field.name() + " is non-nullable but its column holds a null");
            }
        }
    }

    /**
     * {@code batches} joined in one pass.
     *
     * @param batches batches of one width and compatible columns
     * @param schema  the schema of the result
     * @return an empty batch for no batches, the batch itself for one, otherwise the joined batch, or an Err of kind
     * INVALID when columns do not concat
     */
    public static Result<Batch, ErrorDetails> concat(final List<Batch> batches, final Schema schema) {
        if (batches.isEmpty()) {
            return Result.ok(new Batch(List.of(), schema, 0));
        }
        if (batches.size() == 1) {
            return Result.ok(batches.getFirst());
        }
        final var width = batches.getFirst().columns().size();
        final var merged = new ArrayList<Column>(width);
        for (var i = 0; i < width; i++) {
            final var pieces = new ArrayList<Column>(batches.size());
            for (final var batch : batches) {
                pieces.add(batch.columns().get(i));
            }
            final var column = Malformed.unwrap(Kernels.concat(pieces));
            merged.add(column);
        }
        var rows = 0;
        for (final var batch : batches) {
            rows += batch.rows();
        }
        return Result.ok(new Batch(merged, schema, rows));
    }

    /**
     * The schema of {@code columns} as they are (name, type, nullability), for an operator
     * that must recover the real schema of a batch it built. {@code template} carries what a column cannot: decimal
     * precision and scale, nested children and field id. With one template field per column, fields match by
     * position and keep their qualifiers, so a join's {@code t.id} and {@code u.id} stay two fields; otherwise by
     * name.
     *
     * @param columns  the columns
     * @param template the plan's schema to take field metadata from, or null for none
     * @return a field per column
     */
    public static Schema schema(final List<Column> columns, final Schema template) {
        final var positional = template != null && template.size() == columns.size();
        final var fields = new ArrayList<Field>(columns.size());
        for (var i = 0; i < columns.size(); i++) {
            final var column = columns.get(i);
            if (positional) {
                fields.add(template.get(i).withType(column.type()).withNullable(column.nullable()));
                continue;
            }
            final var field = Field.of(column.name(), column.type(), column.nullable());
            final var source = template == null ? Optional.<Field>empty() : template.field(column.name());
            fields.add(source.map(value -> field.withDecimal(value.precision(), value.scale())
                    .withChildren(value.children()).withId(value.id())).orElse(field));
        }
        return new Schema(fields);
    }

    /**
     * This batch with only its selected rows, gathered: itself when it has no selection.
     *
     * @return a batch of every row
     */
    public Batch dense() {
        return selection == null ? this : new Batch(columns, schema, rows).gather(selection);
    }

    /**
     * The bytes of the columns' buffers.
     *
     * @return the sum of the columns' {@link Column#memory()}
     */
    public long memory() {
        var total = 0L;
        for (final var column : columns) {
            total += column.memory();
        }
        return total;
    }

    /**
     * The column named {@code name}, disambiguated by table {@code qualifier} when one is given.
     *
     * @param name      the column's name
     * @param qualifier the table alias, or null for a bare name
     * @return the column, or empty when none matches, or an Err of kind INVALID when a bare name is ambiguous
     */
    public Result<Optional<Column>, ErrorDetails> column(final String name, final String qualifier) {
        return schema.resolve(name, qualifier, false)
                .map(index -> index < 0 ? Optional.empty() : Optional.of(columns.get(index)));
    }

    /**
     * The columns named {@code names}, in that order.
     *
     * @param names bare column names
     * @return the batch of those columns, or an Err of kind INVALID for an unknown or ambiguous name
     */
    public Result<Batch, ErrorDetails> select(final List<String> names) {
        final var selected = new ArrayList<Column>(names.size());
        final var fields = new ArrayList<Field>(names.size());
        for (final var name : names) {
            // An ambiguous bare name (a join's collision) fails rather than silently picking the left input.
            final var index = Malformed.unwrap(schema.resolve(name));
            if (index < 0) {
                return Result.fail(Kind.INVALID, "Field not found: " + name);
            }
            selected.add(columns.get(index));
            fields.add(schema.get(index));
        }
        return Schema.of(fields).map(value -> new Batch(selected, value, rows));
    }

    /**
     * The rows whose {@code mask} entry is true.
     *
     * @param mask one entry per row
     * @return the batch of the kept rows, in order
     */
    public Batch filter(final boolean[] mask) {
        final var indices = new int[mask.length];
        var count = 0;
        for (var i = 0; i < mask.length; i++) {
            if (mask[i]) {
                indices[count++] = i;
            }
        }
        return gather(Arrays.copyOf(indices, count));
    }

    /**
     * Rows {@code indices}, in order, keeping typed buffers; a negative index gives a null row.
     *
     * @param indices row positions below {@link #rows()}, or negative for a null row
     * @return a batch of {@code indices.length} rows with this schema
     */
    public Batch gather(final int[] indices) {
        final var out = new ArrayList<Column>(columns.size());
        for (final var column : columns) {
            out.add(Kernels.gather(column, indices));
        }
        return new Batch(out, schema, indices.length);
    }

    /**
     * Rows {@code start} (inclusive) to {@code end} (exclusive), both clamped to the batch.
     *
     * @param start the first row
     * @param end   the row after the last
     * @return a batch of the rows in range, with this schema
     */
    public Batch slice(final int start, final int end) {
        final var stop = Math.clamp(end, 0, rows);
        final var from = Math.clamp(start, 0, stop);
        final var out = new ArrayList<Column>(columns.size());
        for (final var column : columns) {
            out.add(column.slice(from, stop));
        }
        return new Batch(out, schema, stop - from);
    }

    /**
     * A batch whose schema contradicts its columns: a planning bug, never a caller's.
     */
    private static final class Mistyped extends RuntimeException {

        private static final long serialVersionUID = 1L;

        private Mistyped(final String message) {
            super(message);
        }
    }
}

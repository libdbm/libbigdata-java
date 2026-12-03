package com.libdbm.bigdata.format.dataset.internal;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Columns;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;

/**
 * The schema of a dataset's files read as one table. The columns are then aligned to it
 * by {@link Columns#unify}.
 */
public final class Union {

    private Union() {
    }

    /**
     * The union by name of {@code schemas}, in first-seen order, every field nullable: a field may be absent from
     * some file, where it is null-filled. A NULL field yields to the first concrete type; integers of different widths
     * widen to the wider, as DuckDB's {@code union_by_name} reads them; decimals take the union of their precisions
     * and scales ({@link Columns#decimal}); nested fields must be compatible; any other difference is a conflict.
     *
     * @param schemas each file's schema, partition columns included, in file order
     * @return the unified schema, or an Err of kind SCHEMA naming the first column whose types or nested shapes differ
     * across files
     */
    public static Result<Schema, ErrorDetails> of(final List<Schema> schemas) {
        final var fields = new LinkedHashMap<String, Field>();
        for (final var schema : schemas) {
            for (final var field : schema.fields()) {
                final var seen = fields.get(field.name());
                if (seen == null || (seen.type() == DataType.NULL && field.type() != DataType.NULL)) {
                    fields.put(field.name(), field.withNullable(true));
                    continue;
                }
                if (field.type() == DataType.NULL) {
                    continue;
                }
                if (seen.type().integer() && field.type().integer()) {
                    if (field.type().size() > seen.type().size()) {
                        fields.put(field.name(), field.withNullable(true));
                    }
                    continue;
                }
                if (seen.type() != field.type()) {
                    return Result.fail(Kind.SCHEMA, "Incompatible types for column \"" + field.name()
                            + "\" across dataset files: " + seen.type() + " vs " + field.type());
                }
                if (seen.type() == DataType.DECIMAL) {
                    fields.put(field.name(), Columns.decimal(seen.withDecimal(seen.precision(), scale(seen)),
                            field.withDecimal(field.precision(), scale(field))));
                    continue;
                }
                if (!seen.compatible(field)) {
                    return Result.fail(Kind.SCHEMA, "Incompatible " + field.type() + " shapes for column \""
                            + field.name() + "\" across dataset files (nested children differ)");
                }
            }
        }
        return Result.ok(new Schema(new ArrayList<>(fields.values())));
    }

    /**
     * Ok when every column of {@code batch} that {@code schema} names can be conformed to its field: the same type, a
     * NULL column, a narrower integer, or a decimal at no wider a scale. A column a pinned schema types otherwise is
     * SCHEMA, as every other type conflict across files.
     *
     * @param schema the unified or pinned schema
     * @param batch  a file's batch, partition columns included
     * @return Ok, or an Err of kind SCHEMA {@code Column <c> has type <t> but schema field declares <u>}
     */
    public static Result<Void, ErrorDetails> fits(final Schema schema, final Schema batch) {
        for (final var own : batch.fields()) {
            final var found = schema.field(own.name());
            if (found.isEmpty() || own.type() == DataType.NULL) {
                continue;
            }
            final var field = found.get();
            final var fits = own.type() == field.type() ? own.type() != DataType.DECIMAL
                    || scale(own) <= scale(field)
                    : own.type().integer() && field.type().integer()
                            && own.type().size() < field.type().size();
            if (!fits) {
                return Result.fail(Kind.SCHEMA, "Column " + own.name() + " has type " + label(own)
                        + " but schema field declares " + label(field));
            }
        }
        return Result.ok(null);
    }

    /**
     * {@code field}'s type, a decimal with its precision and scale.
     */
    private static String label(final Field field) {
        return field.type() == DataType.DECIMAL ? field.type() + "(" + field.precision() + ", " + scale(field) + ")"
                : field.type().toString();
    }

    /**
     * {@code field}'s decimal scale, 0 when it has none.
     */
    private static Integer scale(final Field field) {
        return field.scale() == null ? 0 : field.scale();
    }
}

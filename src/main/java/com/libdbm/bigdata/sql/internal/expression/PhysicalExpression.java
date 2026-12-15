package com.libdbm.bigdata.sql.internal.expression;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.BoolMask;
import com.libdbm.bigdata.sql.internal.Kernels;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;

/**
 * An expression of a physical plan, evaluated a batch at a time. {@link #column} is the one implementation of each
 * expression; the row and mask forms derive from it unless a boolean expression has a kernel of its own.
 */
public sealed interface PhysicalExpression
        permits PhysicalColumnExpression, PhysicalLiteralExpression, PhysicalBinaryExpression,
        PhysicalFunctionExpression, PhysicalCaseExpression, PhysicalCastExpression, PhysicalInExpression,
        PhysicalMarkedExpression {

    /**
     * The nested shape of a CASE or COALESCE over {@code branches}: the first branch's that has one.
     *
     * @param branches the results, a NULL among them
     * @return the children, empty when no branch is nested
     */
    static List<Field> children(final List<PhysicalExpression> branches) {
        for (final var branch : branches) {
            if (!branch.children().isEmpty()) {
                return branch.children();
            }
        }
        return List.of();
    }

    /**
     * The precision and scale of a decimal CASE or COALESCE over {@code branches}, as DuckDB types them. The widest
     * scale, and the widest integer part beside it, at most 38 digits: a decimal branch has its own precision and
     * scale, an integer its width's digits (3, 5, 10 or 19) at scale 0, and a NULL none. A decimal of unknown precision
     * makes the precision 38, and a branch of no decimal shape the whole 38 at scale 0.
     *
     * @param branches the results, a NULL among them
     * @return the precision and scale
     */
    static Conversions.Meta decimal(final List<PhysicalExpression> branches) {
        var known = true;
        var whole = 0;
        var scale = 0;
        for (final var branch : branches) {
            final var type = branch.type();
            if (type == DataType.NULL) {
                continue;
            }
            final Integer precision;
            final int places;
            if (type == DataType.DECIMAL && branch.scale() != null) {
                precision = branch.precision();
                places = branch.scale();
            } else if (type.integer()) {
                precision = switch (type) {
                    case INT8 -> 3;
                    case INT16 -> 5;
                    case INT32 -> 10;
                    default -> 19;
                };
                places = 0;
            } else {
                return new Conversions.Meta(38, 0);
            }
            scale = Math.max(scale, places);
            if (precision == null) {
                known = false;
            } else {
                whole = Math.max(whole, precision - places);
            }
        }
        return new Conversions.Meta(known ? Math.min(38, whole + scale) : 38, scale);
    }

    /**
     * The column references {@code expressions} read together.
     *
     * @param expressions the expressions
     * @return their references, or empty when any of them cannot say
     */
    static Optional<Set<PhysicalColumnExpression>> union(final List<PhysicalExpression> expressions) {
        final var out = new HashSet<PhysicalColumnExpression>();
        for (final var expression : expressions) {
            final var references = expression.references();
            if (references.isEmpty()) {
                return Optional.empty();
            }
            out.addAll(references.get());
        }
        return Optional.of(Set.copyOf(out));
    }

    /**
     * The {@code rows} of {@code batch}, with only the columns {@code expression} reads, so evaluating it on a few
     * rows copies the referenced columns rather than every column. Every column is kept when
     * {@code expression} cannot say what it reads. Each reference resolves against the whole batch, so an ambiguous
     * name fails as it would there.
     *
     * @param batch      the input rows
     * @param rows       the indices of the rows to keep, in order
     * @param expression the expression the rows are for
     * @return the smaller batch, or an Err of kind INVALID for an ambiguous reference
     */
    static Result<Batch, ErrorDetails> subset(final Batch batch, final int[] rows,
            final PhysicalExpression expression) {
        return subset(batch, rows, List.of(expression));
    }

    /**
     * {@link #subset(Batch, int[], PhysicalExpression)} for every one of {@code expressions}: the columns any of them
     * reads, or every column when one cannot say.
     *
     * @param batch       the input rows
     * @param rows        the indices of the rows to keep, in order
     * @param expressions the expressions the rows are for
     * @return the smaller batch, or an Err of kind INVALID for an ambiguous reference
     */
    static Result<Batch, ErrorDetails> subset(final Batch batch, final int[] rows,
            final List<PhysicalExpression> expressions) {
        final var references = union(expressions);
        if (references.isEmpty()) {
            return Result.ok(batch.gather(rows));
        }
        final var kept = new TreeSet<Integer>();
        for (final var reference : references.get()) {
            final var value = Malformed.unwrap(batch.schema().resolve(reference.name(), reference.qualifier(), false));
            if (value >= 0) {
                kept.add(value);
            }
        }
        final var columns = new ArrayList<Column>(kept.size());
        final var fields = new ArrayList<Field>(kept.size());
        for (final var index : kept) {
            columns.add(Kernels.gather(batch.columns().get(index), rows));
            fields.add(batch.schema().get(index));
        }
        return Result.ok(new Batch(columns, new Schema(fields), rows.length));
    }

    /**
     * The type of the expression's values.
     *
     * @return the result type
     */
    DataType type();

    /**
     * The decimal precision of a decimal result.
     *
     * @return the precision, or null when the result is not a decimal
     */
    default Integer precision() {
        return null;
    }

    /**
     * The decimal scale of a decimal result: a decimal column holds unscaled values, and the scale lives here.
     *
     * @return the scale, or null when the result is not a decimal
     */
    default Integer scale() {
        return null;
    }

    /**
     * The nested shape (list, struct or map children) of a column reference that passes a nested column through.
     *
     * @return the children, empty for a computed expression
     */
    default List<Field> children() {
        return List.of();
    }

    /**
     * The column references this expression reads, so a branch evaluated on a few rows can gather only those.
     *
     * @return the references, or empty when the expression cannot say (it must then see every column)
     */
    default Optional<Set<PhysicalColumnExpression>> references() {
        return Optional.empty();
    }

    /**
     * This expression over every row of {@code batch}.
     *
     * @param batch the input rows
     * @return one value per row, or an Err (kind INVALID for an unknown column or an integer overflow)
     */
    Result<Column, ErrorDetails> column(Batch batch);

    /**
     * This expression over every row of {@code batch} as a filter mask: TRUE keeps a row, NULL is unknown. The
     * default reads {@link #column}.
     *
     * @param batch the input rows
     * @return one entry per row, or an Err as {@link #column} gives
     */
    default Result<BoolMask, ErrorDetails> mask(final Batch batch) {
        return column(batch).map(column -> {
            final var mask = new BoolMask(batch.rows());
            for (var i = 0; i < batch.rows(); i++) {
                final var value = column.value(i);
                if (value == null) {
                    mask.nullify(i);
                } else if (Boolean.TRUE.equals(value)) {
                    mask.set(i);
                }
            }
            return mask;
        });
    }

    /**
     * The value at {@code row}, for the rare caller that needs one row (a {@code VALUES} row): {@link #column} over
     * a one-row slice, so the row and batch forms cannot disagree.
     *
     * @param batch the input rows
     * @param row   the row, from 0 to {@code batch.rows() - 1}
     * @return the value, null for SQL NULL, or an Err as {@link #column} gives
     */
    default Result<Object, ErrorDetails> evaluate(final Batch batch, final int row) {
        return column(batch.slice(row, row + 1)).map(column -> column.value(0));
    }
}

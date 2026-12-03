package com.libdbm.bigdata.sql.internal.expression;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.BoolMask;
import com.libdbm.bigdata.sql.internal.Kernels;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * A reference to a column of the input. It carries the source field's decimal precision and scale, so arithmetic over a
 * decimal column uses the right scale, and its nested children.
 *
 * @param name      the column's name
 * @param type      the column's type
 * @param qualifier the table alias, or null for a bare name
 * @param precision the decimal precision, or null
 * @param scale     the decimal scale, or null
 * @param children  the nested children, empty for a scalar
 */
public record PhysicalColumnExpression(String name, DataType type, String qualifier, Integer precision,
        Integer scale, List<Field> children) implements PhysicalExpression {

    /**
     * Checks the name and type and copies the children.
     *
     * @param name      the column's name
     * @param type      the column's type
     * @param qualifier the table alias, or null for a bare name
     * @param precision the decimal precision, or null
     * @param scale     the decimal scale, or null
     * @param children  the nested children; null reads as empty
     */
    public PhysicalColumnExpression {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(type, "type");
        children = children == null ? List.of() : List.copyOf(children);
    }

    /**
     * A reference to a scalar column that is not a decimal.
     *
     * @param name      the column's name
     * @param type      the column's type
     * @param qualifier the table alias, or null for a bare name
     */
    public PhysicalColumnExpression(final String name, final DataType type, final String qualifier) {
        this(name, type, qualifier, null, null, List.of());
    }

    @Override
    public Optional<Set<PhysicalColumnExpression>> references() {
        return Optional.of(Set.of(this));
    }

    /**
     * The column, from the batch. A missing column fails rather than becoming nulls: the planner checks references
     * first, and this is the backstop that keeps an unchecked path from giving a wrong answer.
     *
     * @param batch the input rows
     * @return the column, or an Err of kind INVALID for an unknown or ambiguous column
     */
    @Override
    public Result<Column, ErrorDetails> column(final Batch batch) {
        return batch.column(name, qualifier).then(found -> found.isPresent() ? Result.ok(found.get())
                : Result.fail(Kind.INVALID, "Unknown column: " + (qualifier == null ? "" : qualifier + ".") + name));
    }

    @Override
    public Result<BoolMask, ErrorDetails> mask(final Batch batch) {
        return column(batch).map(Kernels::mask);
    }
}

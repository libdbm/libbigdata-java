package com.libdbm.bigdata.sql.internal.expression;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.BoolMask;
import com.libdbm.bigdata.sql.internal.Kernels;

import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * A constant. A folded decimal holds its unscaled value at {@code scale}, as a decimal column does; a folded constant
 * keeps the precision and scale of the expression it replaced.
 *
 * @param value     the value, or null for SQL NULL
 * @param type      the value's type
 * @param precision the decimal precision, or null
 * @param scale     the decimal scale, or null
 */
public record PhysicalLiteralExpression(Object value, DataType type, Integer precision, Integer scale)
        implements
            PhysicalExpression {

    /**
     * Checks the type.
     *
     * @param value     the value, or null for SQL NULL
     * @param type      the value's type
     * @param precision the decimal precision, or null
     * @param scale     the decimal scale, or null
     */
    public PhysicalLiteralExpression {
        Objects.requireNonNull(type, "type");
    }

    /**
     * A constant of no decimal precision or scale.
     *
     * @param value the value, or null for SQL NULL
     * @param type  the value's type
     */
    public PhysicalLiteralExpression(final Object value, final DataType type) {
        this(value, type, null, null);
    }

    @Override
    public Optional<Set<PhysicalColumnExpression>> references() {
        return Optional.of(Set.of());
    }

    @Override
    public Result<Column, ErrorDetails> column(final Batch batch) {
        return Result.ok(Kernels.constant(value, type, "lit", batch.rows()));
    }

    @Override
    public Result<BoolMask, ErrorDetails> mask(final Batch batch) {
        final var mask = new BoolMask(batch.rows());
        for (var i = 0; i < batch.rows(); i++) {
            if (value == null) {
                mask.nullify(i);
            } else if (Boolean.TRUE.equals(value)) {
                mask.set(i);
            }
        }
        return Result.ok(mask);
    }
}

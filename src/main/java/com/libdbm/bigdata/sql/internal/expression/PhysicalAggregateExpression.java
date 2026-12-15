package com.libdbm.bigdata.sql.internal.expression;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.sql.internal.physical.PhysicalSort;

import java.util.List;
import java.util.Objects;

/**
 * One aggregate a hash aggregate computes, as one record whose {@code signature} the {@link Functions}
 * registry gave. It is not a {@link PhysicalExpression}: it has no value per row, only per group.
 *
 * @param function  the function's name, upper case, as written (an alias keeps its own name)
 * @param argument  the argument, or null for {@code COUNT(*)}
 * @param distinct  true for {@code AGG(DISTINCT x)}
 * @param filter    the {@code FILTER (WHERE ...)} condition, a boolean or NULL expression, or null for every row
 * @param signature the result's type, precision and scale
 * @param extras    the arguments after the first, each evaluated per row beside the argument
 * @param order     the ORDER BY inside the call, its keys evaluated per row after the extras
 */
public record PhysicalAggregateExpression(String function, PhysicalExpression argument, boolean distinct,
        PhysicalExpression filter, Builtin.Signature signature,
        List<PhysicalExpression> extras,
        List<PhysicalSort.Key> order) {

    /**
     * Checks the components.
     *
     * @param function  the function's name
     * @param argument  the argument, or null
     * @param distinct  true for DISTINCT
     * @param filter    the FILTER condition, or null
     * @param signature the result's signature
     * @param extras    the arguments after the first
     * @param order     the ORDER BY inside the call, empty for none
     */
    public PhysicalAggregateExpression {
        Objects.requireNonNull(function, "function");
        Objects.requireNonNull(signature, "signature");
        extras = List.copyOf(extras);
        order = List.copyOf(order);
    }

    /**
     * An aggregate of at most one argument.
     *
     * @param function  the function's name
     * @param argument  the argument, or null
     * @param distinct  true for DISTINCT
     * @param filter    the FILTER condition, or null
     * @param signature the result's signature
     */
    public PhysicalAggregateExpression(final String function, final PhysicalExpression argument,
            final boolean distinct, final PhysicalExpression filter, final Builtin.Signature signature) {
        this(function, argument, distinct, filter, signature, List.of(), List.of());
    }

    /**
     * The type of the result.
     *
     * @return the type
     */
    public DataType type() {
        return signature.type();
    }

    /**
     * The decimal precision of a decimal result.
     *
     * @return the precision, or null when the result is not a decimal
     */
    public Integer precision() {
        return signature.precision();
    }

    /**
     * The decimal scale of a decimal result.
     *
     * @return the scale, or null when the result is not a decimal
     */
    public Integer scale() {
        return signature.scale();
    }

    /**
     * The nested shape of a nested result.
     *
     * @return the children, empty when the result is not nested
     */
    public List<Field> children() {
        return signature.children();
    }
}

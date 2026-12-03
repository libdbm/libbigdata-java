package com.libdbm.bigdata.sql.internal.planner;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.sql.internal.BinaryOperator;
import com.libdbm.bigdata.sql.internal.expression.PhysicalExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalLiteralExpression;
import com.libdbm.bigdata.sql.internal.logical.LogicalExpression;

import java.math.BigInteger;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

/**
 * The prunable part of a logical predicate as a core {@link RowFilter}, for row-group and partition pruning. The
 * conversion is conservative, so it never gives a filter that could skip a unit holding a matching row:
 *
 * <ul>
 *   <li>{@code A AND B}: whichever sides are prunable (a subset of the constraints only keeps more);</li>
 *   <li>{@code A OR B}: only when both sides are (else any unit might match the side that is not);</li>
 *   <li>{@code col OP constant} and {@code constant OP col}: a comparison, the constant a literal or a subtree that
 *       reads no column folded as the plan folds it ({@link Folding}), so {@code d < DATE '...'},
 *       {@code d < DATE '...' - INTERVAL 90 DAY} and {@code m = 2.00} prune by a date or a decimal;</li>
 *   <li>{@code col LIKE 'prefix...'}: the range of the prefix;</li>
 *   <li>{@code col IS [NOT] NULL};</li>
 *   <li>{@code col [NOT] IN (constants)}: the OR of {@code =} (the AND of {@code <>}).</li>
 * </ul>
 *
 * <p>Anything else (functions of a column, NOT, NOT LIKE, arithmetic) gives nothing.
 */
public final class Pruning {

    private Pruning() {
    }

    /**
     * The filter {@code expression} prunes by.
     *
     * @param expression a predicate
     * @param builder    the builder whose conversion folds a constant comparand
     * @return the filter, or empty when nothing in it can prune
     */
    public static Optional<RowFilter> of(final LogicalExpression expression, final PhysicalPlanBuilder builder) {
        if (expression instanceof LogicalExpression.In in) {
            return in(in, builder);
        }
        if (!(expression instanceof LogicalExpression.Binary(var left, var operator, var right))) {
            return Optional.empty();
        }
        if (operator == BinaryOperator.AND) {
            final var first = of(left, builder);
            final var second = of(right, builder);
            if (first.isPresent() && second.isPresent()) {
                return Optional.of(RowFilter.and(List.of(first.get(), second.get())));
            }
            return first.isPresent() ? first : second;
        }
        if (operator == BinaryOperator.OR) {
            final var first = of(left, builder);
            final var second = of(right, builder);
            if (first.isPresent() && second.isPresent()) {
                return Optional.of(RowFilter.or(List.of(first.get(), second.get())));
            }
            return Optional.empty();
        }
        if (operator == BinaryOperator.ISNULL || operator == BinaryOperator.NOTNULL) {
            return left instanceof LogicalExpression.Column column
                    ? Optional.of(RowFilter.nulls(column.name(), operator == BinaryOperator.ISNULL))
                    : Optional.empty();
        }
        if (operator == BinaryOperator.LIKE) {
            return left instanceof LogicalExpression.Column column && value(right, builder) instanceof String pattern
                    ? prefixed(column.name(), pattern) : Optional.empty();
        }
        final var comparison = comparison(operator);
        if (comparison.isEmpty()) {
            return Optional.empty();
        }
        if (left instanceof LogicalExpression.Column column) {
            final var value = value(right, builder);
            return value == null ? Optional.empty()
                    : Optional.of(RowFilter.compare(column.name(), comparison.get(), value));
        }
        if (right instanceof LogicalExpression.Column column) {
            final var value = value(left, builder);
            return value == null ? Optional.empty()
                    : Optional.of(RowFilter.compare(column.name(), flip(comparison.get()), value));
        }
        return Optional.empty();
    }

    /**
     * The value {@code side} compares with when a {@link RowFilter} orders it, or null: a literal, or else the side
     * converted and folded by {@code builder} when it reads no column, that is a number, text, a boolean, a
     * {@link Decimal} or an {@link Instant}. A decimal folds to its unscaled value, so it is compared at its scale, or
     * not at all when the scale is unknown. A time of day or a binary value is left to the plan here, as the filter
     * documents no order for it.
     */
    private static Object value(final LogicalExpression side, final PhysicalPlanBuilder builder) {
        final var value = side instanceof LogicalExpression.Literal literal ? literal.value() : constant(side, builder);
        return value instanceof Number || value instanceof String || value instanceof Boolean
                || value instanceof Decimal || value instanceof Instant ? value : null;
    }

    /**
     * The value of {@code side} when it folds to a literal, a decimal as a {@link Decimal}; else null.
     */
    private static Object constant(final LogicalExpression side, final PhysicalPlanBuilder builder) {
        if (!(builder.expression(side,
                null) instanceof Ok<PhysicalExpression, ErrorDetails>(PhysicalLiteralExpression literal))) {
            return null;
        }
        if (literal.type() != DataType.DECIMAL) {
            return literal.value();
        }
        return literal.value() instanceof BigInteger unscaled && literal.scale() != null
                ? new Decimal(unscaled, literal.scale()) : null;
    }

    /**
     * {@code column LIKE pattern} as the range of the pattern's prefix, the text before its first {@code %} or
     * {@code _}. Every match is at least the prefix and below it with its last code point
     * one higher (past the surrogates to U+E000); only the lower bound when that code point is U+FFFF or above; empty
     * without a prefix.
     */
    private static Optional<RowFilter> prefixed(final String column, final String pattern) {
        final var points = pattern.codePoints().toArray();
        var end = 0;
        while (end < points.length && points[end] != '%' && points[end] != '_') {
            end++;
        }
        if (end == 0) {
            return Optional.empty();
        }
        final var low = RowFilter.compare(column, FilterOp.GE, new String(points, 0, end));
        final var last = points[end - 1];
        if (last >= 0xFFFF) {
            return Optional.of(low);
        }
        final var next = last + 1 >= 0xD800 && last + 1 <= 0xDFFF ? 0xE000 : last + 1;
        final var high = Arrays.copyOf(points, end);
        high[end - 1] = next;
        return Optional.of(RowFilter.and(List.of(low, RowFilter.compare(column, FilterOp.LT,
                new String(high, 0, end)))));
    }

    /**
     * {@code col [NOT] IN (constants)}, or empty when the probe is not a column or an element is not such a value.
     */
    private static Optional<RowFilter> in(final LogicalExpression.In in, final PhysicalPlanBuilder builder) {
        if (!(in.value() instanceof LogicalExpression.Column column)) {
            return Optional.empty();
        }
        final var leaves = new ArrayList<RowFilter>(in.list().size());
        for (final var value : in.list()) {
            final var constant = value instanceof LogicalExpression.Column ? null : value(value, builder);
            if (constant == null) {
                return Optional.empty();
            }
            leaves.add(RowFilter.compare(column.name(), in.negated() ? FilterOp.NE : FilterOp.EQ, constant));
        }
        if (leaves.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(in.negated() ? RowFilter.and(leaves) : RowFilter.or(leaves));
    }

    private static Optional<FilterOp> comparison(final BinaryOperator operator) {
        return Optional.ofNullable(switch (operator) {
            case EQUAL -> FilterOp.EQ;
            case UNEQUAL -> FilterOp.NE;
            case LESS -> FilterOp.LT;
            case LESSEQUAL -> FilterOp.LE;
            case GREATER -> FilterOp.GT;
            case GREATEREQUAL -> FilterOp.GE;
            default -> null;
        });
    }

    /**
     * A comparison turned round, for {@code literal OP column} read as {@code column OP' literal}.
     */
    private static FilterOp flip(final FilterOp operation) {
        return switch (operation) {
            case LT -> FilterOp.GT;
            case LE -> FilterOp.GE;
            case GT -> FilterOp.LT;
            case GE -> FilterOp.LE;
            case EQ, NE -> operation;
        };
    }
}

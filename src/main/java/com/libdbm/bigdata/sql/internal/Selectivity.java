package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.internal.Profile;
import com.libdbm.bigdata.sql.internal.expression.PhysicalBinaryExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalColumnExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalInExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalLiteralExpression;

import java.util.OptionalDouble;

/**
 * The share of its input's rows a filter keeps, from its predicate and its columns' profiles: an
 * equality with a constant 1 / the column's distinct values, an IN of n constants n / distinct (NOT IN the rest), a
 * comparison with a constant the part of the column's min-to-max span it keeps, an AND the product of what is known of
 * its parts, an OR the union of its parts when both are known. A predicate nothing is known of keeps {@link #FIXED}.
 */
public final class Selectivity {

    /**
     * The share a predicate nothing is known of keeps, as before profiles.
     */
    public static final double FIXED = 0.3;

    private Selectivity() {
    }

    /**
     * The share of {@code input}'s rows {@code predicate} keeps.
     *
     * @param predicate the filter's predicate
     * @param input     the filter's input
     * @return the share, from 0 to 1
     */
    public static double of(final PhysicalExpression predicate, final PhysicalPlan input) {
        return known(predicate, input).orElse(FIXED);
    }

    private static OptionalDouble known(final PhysicalExpression predicate, final PhysicalPlan input) {
        return switch (predicate) {
            case PhysicalBinaryExpression(var left, var operator, var right, var type) when operator == BinaryOperator.AND -> {
                final var a = known(left, input);
                final var b = known(right, input);
                yield a.isEmpty() ? b : b.isEmpty() ? a : OptionalDouble.of(a.getAsDouble() * b.getAsDouble());
            }
            case PhysicalBinaryExpression(var left, var operator, var right, var type) when operator == BinaryOperator.OR -> {
                final var a = known(left, input);
                final var b = known(right, input);
                yield a.isEmpty() || b.isEmpty() ? OptionalDouble.empty()
                        : OptionalDouble.of(a.getAsDouble() + b.getAsDouble() - a.getAsDouble() * b.getAsDouble());
            }
            case PhysicalBinaryExpression(var left, var operator, var right, var type) -> compare(left, operator,
                    right, input);
            case PhysicalInExpression(var value, var list, var negated) -> {
                final var profile = profile(value, input);
                final var constant = list.stream().allMatch(PhysicalLiteralExpression.class::isInstance);
                if (profile.distinct().isEmpty() || profile.distinct().getAsLong() == 0 || !constant) {
                    yield OptionalDouble.empty();
                }
                final var share = Math.min(1.0, (double) list.size() / profile.distinct().getAsLong());
                yield OptionalDouble.of(negated ? 1 - share : share);
            }
            default -> OptionalDouble.empty();
        };
    }

    /**
     * {@code left operator right}, a column compared with a constant either way round.
     */
    private static OptionalDouble compare(final PhysicalExpression left, final BinaryOperator operator,
            final PhysicalExpression right, final PhysicalPlan input) {
        if (left instanceof PhysicalLiteralExpression && right instanceof PhysicalColumnExpression) {
            final var flipped = switch (operator) {
                case LESS -> BinaryOperator.GREATER;
                case LESSEQUAL -> BinaryOperator.GREATEREQUAL;
                case GREATER -> BinaryOperator.LESS;
                case GREATEREQUAL -> BinaryOperator.LESSEQUAL;
                default -> operator;
            };
            return compare(right, flipped, left, input);
        }
        if (!(right instanceof PhysicalLiteralExpression(var value, var type, var precision, var scale))
                || !(left instanceof PhysicalColumnExpression)) {
            return OptionalDouble.empty();
        }
        final var profile = profile(left, input);
        if (operator == BinaryOperator.EQUAL || operator == BinaryOperator.UNEQUAL) {
            if (profile.distinct().isEmpty() || profile.distinct().getAsLong() == 0) {
                return OptionalDouble.empty();
            }
            final var share = 1.0 / profile.distinct().getAsLong();
            return OptionalDouble.of(operator == BinaryOperator.EQUAL ? share : 1 - share);
        }
        if (!(value instanceof Number number) || !(profile.low() instanceof Number least)
                || !(profile.high() instanceof Number greatest)) {
            return OptionalDouble.empty();
        }
        final var low = least.doubleValue();
        final var high = greatest.doubleValue();
        final var at = number.doubleValue();
        if (!(high > low)) {
            return OptionalDouble.empty();
        }
        final var below = Math.clamp((at - low) / (high - low), 0.0, 1.0);
        return switch (operator) {
            case LESS, LESSEQUAL -> OptionalDouble.of(below);
            case GREATER, GREATEREQUAL -> OptionalDouble.of(1 - below);
            default -> OptionalDouble.empty();
        };
    }

    /**
     * The profile of {@code expression} when it reads a column of {@code input} as it is.
     */
    private static Profile profile(final PhysicalExpression expression, final PhysicalPlan input) {
        if (!(expression instanceof PhysicalColumnExpression column)) {
            return Profile.NONE;
        }
        final var resolved = input.schema().resolve(column.name(), column.qualifier(), false);
        return resolved instanceof Ok<Integer, ErrorDetails>(var index) && index >= 0 ? input.profile(index)
                : Profile.NONE;
    }
}

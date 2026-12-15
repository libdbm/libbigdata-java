package com.libdbm.bigdata.sql.internal.expression;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Malformed;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * The common shape of values, as DuckDB 1.5.5 unifies a LIST's elements: integers the widest (an integer literal
 * taking the others' type when it fits), an integer with a decimal a decimal holding both, a number with a DOUBLE a
 * DOUBLE, a DATE with a TIMESTAMP a TIMESTAMP, NULL any type, lists by their elements, maps by their keys and values,
 * and structs member by member, matched regardless of case, a member one lacks NULL in it.
 */
public final class Shapes {

    private Shapes() {
    }

    /**
     * The field of a value of {@code expression}: its type, decimal precision and scale, and nested shape.
     *
     * @param name       the field's name
     * @param expression the expression
     * @return the field, nullable
     */
    public static Field field(final String name, final PhysicalExpression expression) {
        return Field.of(name, expression.type(), true).withDecimal(expression.precision(), expression.scale())
                .withChildren(expression.children());
    }

    /**
     * {@code value} cast to the shape {@code target} when its own is not that, else {@code value}; NULL takes any
     * shape as it is.
     *
     * @param value  the value
     * @param target the shape, one the value's converts to
     * @return the value, cast when its shape differs
     */
    public static PhysicalExpression conform(final PhysicalExpression value, final Field target) {
        final var shape = field(target.name(), value);
        if (target.type() == DataType.NULL || value.type() == DataType.NULL && target.type().nested()
                || shape.type() == target.type() && Objects.equals(shape.precision(), target.precision())
                        && Objects.equals(shape.scale(), target.scale()) && shape.children().equals(target
                                .children())) {
            return value;
        }
        return Malformed.unwrap(PhysicalCastExpression.of(value, target.type(), target.precision(), target.scale(),
                false, target.children()));
    }

    /**
     * {@code value} as one side of a comparison in the shape {@code target}: as it is when its shape differs from the
     * target's in no more than a decimal's precision, which a comparison does not read, else cast to it.
     *
     * @param value  the value
     * @param target the shape, one the value's converts to
     * @return the value, cast when its shape differs in more than precision
     */
    public static PhysicalExpression compared(final PhysicalExpression value, final Field target) {
        return alike(field(target.name(), value), target) ? value : conform(value, target);
    }

    // The same type, scale and members at every level, whatever the precision.
    private static boolean alike(final Field a, final Field b) {
        if (a.type() != b.type() || scale(a) != scale(b) || a.children().size() != b.children().size()) {
            return false;
        }
        for (var i = 0; i < a.children().size(); i++) {
            final var x = a.children().get(i);
            final var y = b.children().get(i);
            if (!x.name().equals(y.name()) || !alike(x, y)) {
                return false;
            }
        }
        return true;
    }

    /**
     * The common shape of {@code values}, named {@code name}.
     *
     * @param name   the field's name
     * @param values the values, at least one
     * @param what   what the values are, for the message ({@code The LIST elements})
     * @return the field, or INVALID naming the two shapes that have none
     */
    public static Result<Field, ErrorDetails> common(final String name, final List<PhysicalExpression> values,
            final String what) {
        final var widest = values.stream().filter(value -> !literal(value) && value.type().integer())
                .map(PhysicalExpression::type).reduce((a, b) -> a.size() >= b.size() ? a : b).orElse(null);
        Field shape = Field.of(name, DataType.NULL, true);
        for (final var value : values) {
            final var fitted = widest != null && literal(value) && fits(value, widest) ? Field.of(name, widest, true)
                    : field(name, value);
            final var next = common(shape, fitted);
            if (next == null) {
                return Result.fail(Kind.INVALID, what + " have no common type: " + label(fitted) + " and "
                        + label(shape) + "; CAST one to the other's type");
            }
            shape = next;
        }
        return Result.ok(shape);
    }

    /**
     * The common shape of {@code a} and {@code b}, named as {@code a}.
     *
     * @param a the first shape
     * @param b the second shape
     * @return the shape, or null when they have none
     */
    public static Field common(final Field a, final Field b) {
        if (b.type() == DataType.NULL) {
            return a;
        }
        if (a.type() == DataType.NULL) {
            return b.withName(a.name()).withNullable(a.nullable());
        }
        if (a.type().nested() || b.type().nested()) {
            return a.type() != b.type() ? null : switch (a.type()) {
                case LIST -> {
                    final var element = common(a.children().getFirst(), b.children().getFirst());
                    yield element == null ? null : a.withChildren(List.of(element));
                }
                case MAP -> {
                    final var key = common(a.children().getFirst().children().getFirst(), b.children().getFirst()
                            .children().getFirst());
                    final var value = common(a.children().getFirst().children().get(1), b.children().getFirst()
                            .children().get(1));
                    yield key == null || value == null ? null : a.withChildren(List.of(a.children().getFirst()
                            .withChildren(List.of(key, value))));
                }
                default -> members(a, b);
            };
        }
        final var decimal = a.type() == DataType.DECIMAL || b.type() == DataType.DECIMAL;
        if (decimal && (a.type().integer() || a.type() == DataType.DECIMAL)
                && (b.type().integer() || b.type() == DataType.DECIMAL)) {
            final var scale = Math.max(scale(a), scale(b));
            final var whole = Math.max(whole(a), whole(b));
            return Field.of(a.name(), DataType.DECIMAL, a.nullable()).withDecimal(Math.min(38, whole + scale), scale);
        }
        final var type = DataType.common(a.type(), b.type());
        if (type.isEmpty() || type.get() == DataType.TIMESTAMP && (a.type() == DataType.TIME
                || b.type() == DataType.TIME)) {
            return null;
        }
        return a.type() == type.get() ? a : b.type() == type.get() ? b.withName(a.name()).withNullable(a.nullable())
                : Field.of(a.name(), type.get(), a.nullable());
    }

    /**
     * The name DuckDB's messages give a shape: {@code int32}, {@code list(int32)}, {@code struct(a int32)},
     * {@code map(string, int32)}.
     *
     * @param field the shape
     * @return the label
     */
    public static String label(final Field field) {
        return switch (field.type()) {
            case LIST -> field.children().isEmpty() ? "list" : "list(" + label(field.children().getFirst()) + ")";
            case STRUCT -> field.children().stream().map(child -> child.name() + " " + label(child))
                    .collect(Collectors.joining(", ", "struct(", ")"));
            case MAP -> field.children().isEmpty() ? "map" : "map(" + label(field.children().getFirst().children()
                    .getFirst()) + ", " + label(field.children().getFirst().children().get(1)) + ")";
            default -> field.type().label();
        };
    }

    /**
     * Two structs' members, by name regardless of case: the first's, each unified with the second's of its name, then
     * the second's the first lacks.
     */
    private static Field members(final Field a, final Field b) {
        final var members = new ArrayList<Field>();
        for (final var member : a.children()) {
            final var other = b.children().stream().filter(child -> same(child, member)).findFirst();
            final var unified = other.isEmpty() ? member : common(member, other.get());
            if (unified == null) {
                return null;
            }
            members.add(unified);
        }
        for (final var member : b.children()) {
            if (a.children().stream().noneMatch(child -> same(child, member))) {
                members.add(member);
            }
        }
        return a.withChildren(members);
    }

    private static boolean same(final Field a, final Field b) {
        return a.name().toLowerCase(Locale.ROOT).equals(b.name().toLowerCase(Locale.ROOT));
    }

    private static int scale(final Field field) {
        return field.scale() == null ? 0 : field.scale();
    }

    /**
     * The digits of {@code field}'s integer part: an integer's width's (3, 5, 10 or 19), a decimal's precision less
     * its scale, 38 for a decimal of unknown precision.
     */
    private static int whole(final Field field) {
        return switch (field.type()) {
            case INT8 -> 3;
            case INT16 -> 5;
            case INT32 -> 10;
            case INT64 -> 19;
            default -> field.precision() == null ? 38 : field.precision() - scale(field);
        };
    }

    private static boolean literal(final PhysicalExpression value) {
        return value instanceof PhysicalLiteralExpression(var number, var type, var _, var _)
                && number instanceof Number && type.integer();
    }

    private static boolean fits(final PhysicalExpression value, final DataType type) {
        final var whole = ((Number) ((PhysicalLiteralExpression) value).value()).longValue();
        final var bits = type.size() * 8;
        final var limit = bits == 64 ? 0 : 1L << (bits - 1);
        return bits == 64 || whole >= -limit && whole < limit;
    }
}

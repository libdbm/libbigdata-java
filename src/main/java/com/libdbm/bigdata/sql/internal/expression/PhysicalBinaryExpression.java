package com.libdbm.bigdata.sql.internal.expression;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.internal.Internals;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.BinaryOperator;
import com.libdbm.bigdata.sql.internal.BoolMask;
import com.libdbm.bigdata.sql.internal.Kernels;

import java.math.BigInteger;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * {@code left OP right}. Comparisons, AND and OR, IS [NOT] NULL, IS [NOT] DISTINCT FROM, LIKE and NOT LIKE give
 * booleans; arithmetic gives a number of {@code type}.
 *
 * <p>A decimal result has precision 38, and its scale follows these rules: {@code *} adds the operand scales, the
 * other operators take the wider one, and an operand that is not a decimal contributes 0.
 *
 * @param left     the left operand
 * @param operator the operator
 * @param right    the right operand, ignored by IS [NOT] NULL
 * @param type     the result type the planner computed
 */
public record PhysicalBinaryExpression(PhysicalExpression left, BinaryOperator operator, PhysicalExpression right,
        DataType type) implements PhysicalExpression {

    /**
     * Checks the components.
     *
     * @param left     the left operand
     * @param operator the operator
     * @param right    the right operand
     * @param type     the result type
     */
    public PhysicalBinaryExpression {
        Objects.requireNonNull(left, "left");
        Objects.requireNonNull(operator, "operator");
        Objects.requireNonNull(right, "right");
        Objects.requireNonNull(type, "type");
    }

    /**
     * The type of {@code left OP right}'s output column. Boolean for a comparison, logical operator, LIKE or null test;
     * otherwise the type the arithmetic kernel gives, with integer arithmetic at the wider operand type, as DuckDB, so
     * {@code INTEGER + INTEGER} is an INTEGER and overflows as one. An integer literal takes the other side's type when
     * its value fits it, so {@code i + 1} stays an INTEGER, and NULL takes an integer's, so {@code NULL + 1} is an
     * INTEGER, as in DuckDB.
     *
     * @param operator the operator
     * @param left     the left operand
     * @param right    the right operand
     * @return the result type
     */
    public static DataType type(final BinaryOperator operator, final PhysicalExpression left,
            final PhysicalExpression right) {
        if (!operator.arithmetic()) {
            return DataType.BOOLEAN;
        }
        final var type = Kernels.type(left.type(), right.type(), operator);
        if (type == DataType.INT64 && left.type() == DataType.NULL && right.type().integer()) {
            return right.type();
        }
        if (type == DataType.INT64 && right.type() == DataType.NULL && left.type().integer()) {
            return left.type();
        }
        if (type != DataType.INT64 || !left.type().integer() || !right.type().integer()) {
            return type;
        }
        final var first = fitted(left, right.type());
        final var second = fitted(right, left.type());
        return first.size() >= second.size() ? first : second;
    }

    /**
     * The type of {@code side} beside an {@code other} integer: {@code other} when side is a literal that fits.
     */
    private static DataType fitted(final PhysicalExpression side, final DataType other) {
        if (!(side instanceof PhysicalLiteralExpression(var value, var _, var _, var _))
                || !(value instanceof Number number)) {
            return side.type();
        }
        final var bits = other.size() * 8;
        final var limit = bits == 64 ? 0 : 1L << (bits - 1);
        final var whole = number.longValue();
        return bits == 64 || (whole >= -limit && whole < limit) ? other : side.type();
    }

    private static int scale(final PhysicalExpression expression) {
        return expression.scale() == null ? 0 : expression.scale();
    }

    /**
     * {@code literal OP column} read as {@code column OP' literal}.
     */
    private static BinaryOperator flip(final BinaryOperator operator) {
        return switch (operator) {
            case LESS -> BinaryOperator.GREATER;
            case LESSEQUAL -> BinaryOperator.GREATEREQUAL;
            case GREATER -> BinaryOperator.LESS;
            case GREATEREQUAL -> BinaryOperator.LESSEQUAL;
            default -> operator;
        };
    }

    /**
     * Whether {@code expression} cannot fail on a row and costs less over a whole batch than gathering a part of it:
     * a comparison of a column with a constant or a column, or an AND or OR of such.
     */
    private static boolean cheap(final PhysicalExpression expression) {
        if (!(expression instanceof PhysicalBinaryExpression(var first, var operator, var second, var _))) {
            return false;
        }
        if (operator == BinaryOperator.AND || operator == BinaryOperator.OR) {
            return cheap(first) && cheap(second);
        }
        return operator.comparison() && plain(first) && plain(second);
    }

    private static boolean plain(final PhysicalExpression expression) {
        return expression instanceof PhysicalColumnExpression || expression instanceof PhysicalLiteralExpression;
    }

    /**
     * {@code side}'s value when it is a literal, else its evaluated column.
     */
    private static Result<Object, ErrorDetails> value(final PhysicalExpression side, final Batch batch) {
        return side instanceof PhysicalLiteralExpression literal ? Result.ok(literal.value())
                : side.column(batch).map(Object.class::cast);
    }

    @Override
    public Integer scale() {
        if (type != DataType.DECIMAL) {
            return null;
        }
        return operator == BinaryOperator.TIMES ? scale(left) + scale(right) : Math.max(scale(left), scale(right));
    }

    @Override
    public Integer precision() {
        return type == DataType.DECIMAL ? 38 : null;
    }

    @Override
    public Optional<Set<PhysicalColumnExpression>> references() {
        return PhysicalExpression.union(List.of(left, right));
    }

    @Override
    public Result<BoolMask, ErrorDetails> mask(final Batch batch) {
        if (operator == BinaryOperator.ISNULL || operator == BinaryOperator.NOTNULL) {
            final var wanted = operator == BinaryOperator.ISNULL;
            // IS [NOT] NULL is always TRUE or FALSE, never UNKNOWN.
            return left.column(batch).map(column -> {
                final var mask = new BoolMask(column.size());
                for (var i = 0; i < column.size(); i++) {
                    if (column.isNull(i) == wanted) {
                        mask.set(i);
                    }
                }
                return mask;
            });
        }
        if (operator.distinct()) {
            return distinct(batch);
        }
        if (operator.comparison()) {
            if (right instanceof PhysicalLiteralExpression literal) {
                return left.column(batch)
                        .then(column -> Kernels.compare(column, operator, literal.value(), scale(left),
                                scale(literal)));
            }
            // `1.00 = v` reads as `v = 1.00`, so the literal keeps the exact decimal alignment of a literal.
            if (left instanceof PhysicalLiteralExpression literal) {
                return right.column(batch)
                        .then(column -> Kernels.compare(column, flip(operator), literal.value(), scale(right),
                                scale(literal)));
            }
            return left.column(batch).then(a -> right.column(batch)
                    .then(b -> Kernels.compare(a, operator, b, scale(left), scale(right))));
        }
        if (operator == BinaryOperator.AND) {
            return left.mask(batch).then(a -> cheap(right) ? right.mask(batch).map(b -> Kernels.and(a, b))
                    : conjunction(a, batch));
        }
        if (operator == BinaryOperator.OR) {
            return left.mask(batch).then(a -> right.mask(batch).map(b -> Kernels.or(a, b)));
        }
        return likes(batch);
    }

    /**
     * IS [NOT] DISTINCT FROM: equality in which two NULLs are equal and a NULL and a value are not, so never NULL.
     */
    private Result<BoolMask, ErrorDetails> distinct(final Batch batch) {
        return left.column(batch).then(a -> right.column(batch).then(b -> {
            final var typed = left.type() != DataType.NULL && right.type() != DataType.NULL;
            final Result<BoolMask, ErrorDetails> compared = typed
                    ? Kernels.compare(a, BinaryOperator.EQUAL, b, scale(left), scale(right)) : Result.ok(null);
            return compared.map(equal -> {
                final var same = operator == BinaryOperator.NOTDISTINCT;
                final var mask = new BoolMask(batch.rows());
                for (var i = 0; i < batch.rows(); i++) {
                    final var first = a.isNull(i);
                    final var second = b.isNull(i);
                    final var match = first || second ? first && second : equal.isTrue(i);
                    if (match == same) {
                        mask.set(i);
                    }
                }
                return mask;
            });
        }));
    }

    /**
     * {@code left AND right} with the left's mask {@code first}, the right evaluated only on the rows the left does
     * not make FALSE, whatever their number: a FALSE left makes the row FALSE whatever the right is, so a right that
     * would fail there (a division by zero the left guards against) is never evaluated, in any clause.
     */
    private Result<BoolMask, ErrorDetails> conjunction(final BoolMask first, final Batch batch) {
        final var n = batch.rows();
        final var live = new int[n];
        var count = 0;
        for (var i = 0; i < n; i++) {
            if (!first.isFalse(i)) {
                live[count++] = i;
            }
        }
        if (count == 0) {
            return Result.ok(first);
        }
        if (count == n) {
            return right.mask(batch).map(second -> Kernels.and(first, second));
        }
        final var rows = Arrays.copyOf(live, count);
        return right.mask(batch.gather(rows)).map(second -> {
            final var out = new BoolMask(n);
            for (var k = 0; k < rows.length; k++) {
                final var row = rows[k];
                if (second.isFalse(k)) {
                    continue;
                }
                if (first.isNull(row) || second.isNull(k)) {
                    out.nullify(row);
                } else {
                    out.set(row);
                }
            }
            return out;
        });
    }

    @Override
    public Result<Column, ErrorDetails> column(final Batch batch) {
        if (operator.arithmetic()) {
            if (type == DataType.DECIMAL
                    && (left instanceof PhysicalLiteralExpression || right instanceof PhysicalLiteralExpression)) {
                return decimal(batch);
            }
            return left.column(batch).then(a -> operand(batch).then(b -> Kernels.arithmetic(a, operator, b, "expr",
                    scale(left), scale(right), scale(), type)));
        }
        if (operator == BinaryOperator.LIKE || operator == BinaryOperator.UNLIKE) {
            return like(batch);
        }
        return mask(batch).map(mask -> Kernels.column(mask, "expr"));
    }

    /**
     * Decimal arithmetic with a literal operand, read as one value and not a column of copies, so {@code 1 - d} runs
     * in int64 ({@link Kernels#decimals}); each side is evaluated once, whichever kernel then runs.
     */
    private Result<Column, ErrorDetails> decimal(final Batch batch) {
        return value(left, batch).then(x -> value(right, batch).then(y -> {
            final var fast = Kernels.decimals(x, operator, y, "expr", scale(left), scale(right), scale());
            if (fast.isPresent()) {
                return Result.ok(fast.get());
            }
            final Result<Column, ErrorDetails> a = x instanceof Column column ? Result.ok(column)
                    : left.column(batch);
            final Result<Object, ErrorDetails> b = y instanceof BigInteger ? right.column(batch).map(Object.class::cast)
                    : Result.ok(y);
            return a.then(first -> b.then(second -> Kernels.arithmetic(first, operator, second, "expr", scale(left),
                    scale(right), scale(), type)));
        }));
    }

    /**
     * The right operand of arithmetic: a literal's value as it is, or the evaluated column. A folded decimal, unscaled
     * at its scale, is evaluated as a column, as the expression it replaced was.
     */
    private Result<Object, ErrorDetails> operand(final Batch batch) {
        if (right instanceof PhysicalLiteralExpression literal && !(literal.value() instanceof BigInteger)) {
            return Result.ok(literal.value());
        }
        return right.column(batch).map(Object.class::cast);
    }

    /**
     * LIKE and NOT LIKE over every row, as a boolean column; a null value or pattern gives a null.
     */
    private Result<Column, ErrorDetails> like(final Batch batch) {
        return likes(batch).map(mask -> Kernels.column(mask, "expr"));
    }

    /**
     * LIKE and NOT LIKE over every row, as a mask; a null value or pattern gives a null. {@code %} matches any run,
     * {@code _} exactly one code point, anything else itself (line terminators included), through {@link Wildcard},
     * safe on untrusted patterns. A literal pattern over a string column is compiled once and matched on the
     * column's UTF-8 bytes, no value decoded where its shape allows.
     */
    private Result<BoolMask, ErrorDetails> likes(final Batch batch) {
        final var text = Malformed.unwrap(left.column(batch));
        final var negated = operator != BinaryOperator.LIKE;
        final var mask = new BoolMask(batch.rows());
        if (right instanceof PhysicalLiteralExpression literal && literal.value() instanceof String pattern
                && text instanceof StringColumn strings) {
            final var compiled = Wildcard.like(pattern);
            final var access = Internals.access();
            final var bytes = (byte[]) access.buffer(strings);
            final var offsets = access.offsets(strings);
            for (var i = 0; i < batch.rows(); i++) {
                if (strings.isNull(i)) {
                    mask.nullify(i);
                } else if (compiled.matches(bytes, offsets[i], offsets[i + 1]) != negated) {
                    mask.set(i);
                }
            }
            return Result.ok(mask);
        }
        final var glob = Malformed.unwrap(right.column(batch));
        String last = null;
        Wildcard compiled = null;
        for (var i = 0; i < batch.rows(); i++) {
            final var value = text.value(i);
            final var pattern = glob.value(i);
            if (value == null || pattern == null) {
                mask.nullify(i);
                continue;
            }
            final var written = pattern.toString();
            if (!written.equals(last)) {
                last = written;
                compiled = Wildcard.like(written);
            }
            if (compiled.matches(value.toString()) != negated) {
                mask.set(i);
            }
        }
        return Result.ok(mask);
    }
}

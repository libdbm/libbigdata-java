package com.libdbm.bigdata.sql.internal.expression;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.BinaryOperator;
import com.libdbm.bigdata.sql.internal.BoolMask;
import com.libdbm.bigdata.sql.internal.Kernels;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * {@code value [NOT] IN (list)} in three-valued logic.
 *
 * <p>When every element is a constant whose {@code equals} agrees with the engine's comparison against the probe,
 * the list becomes a set and the batch is scanned once ({@link Kernels#isIn}). Otherwise each element is compared
 * with {@code =} (or {@code <>} for NOT IN) and the masks are combined with OR (AND), as the expanded predicate
 * would be, which keeps a list that is not constant ({@code x IN (y, 2)}) working.
 *
 * <p>The set applies to an integer probe against integer constants, and a text or boolean probe against constants of
 * its own type. Floats are left out: Java's {@code Long} and {@code Double} do not hash alike, and {@code -0.0} and NaN
 * compare otherwise than they hash, so a float probe and a mixed list compare instead, with the same answer as
 * {@code =}. A decimal compares instead: its values are unscaled, so a set probe would miss. A binary probe compares by
 * bytes, as {@code =} does.
 *
 * @param value   the probe
 * @param list    the elements, at least one
 * @param negated true for NOT IN
 */
public record PhysicalInExpression(PhysicalExpression value, List<PhysicalExpression> list, boolean negated)
        implements
            PhysicalExpression {

    /**
     * Checks the probe and copies the list.
     *
     * @param value   the probe
     * @param list    the elements, at least one
     * @param negated true for NOT IN
     */
    public PhysicalInExpression {
        Objects.requireNonNull(value, "value");
        list = List.copyOf(list);
        if (list.isEmpty()) {
            throw new IllegalArgumentException("An IN list needs at least one element");
        }
    }

    private static int scale(final PhysicalExpression expression) {
        return expression.scale() == null ? 0 : expression.scale();
    }

    @Override
    public DataType type() {
        return DataType.BOOLEAN;
    }

    @Override
    public Optional<Set<PhysicalColumnExpression>> references() {
        final var all = new ArrayList<PhysicalExpression>(list.size() + 1);
        all.add(value);
        all.addAll(list);
        return PhysicalExpression.union(all);
    }

    /**
     * The list as a set, or null when its {@code equals} could disagree with a comparison against the probe.
     */
    private Set<Object> constants() {
        final Class<?> kind = switch (value.type()) {
            case INT8, INT16, INT32, INT64 -> Long.class;
            case STRING -> String.class;
            case BOOLEAN -> Boolean.class;
            default -> null;
        };
        if (kind == null) {
            return null;
        }
        final var out = new HashSet<>();
        for (final var element : list) {
            if (!(element instanceof PhysicalLiteralExpression(var constant, var _, var _, var _))
                    || constant != null && constant.getClass() != kind) {
                return null;
            }
            out.add(constant);
        }
        return out;
    }

    @Override
    public Result<Column, ErrorDetails> column(final Batch batch) {
        return mask(batch).map(mask -> Kernels.column(mask, "expr"));
    }

    @Override
    public Result<BoolMask, ErrorDetails> mask(final Batch batch) {
        final var column = Malformed.unwrap(value.column(batch));
        final var constants = constants();
        if (constants != null) {
            return Result.ok(Kernels.isIn(column, constants, negated));
        }
        final var operator = negated ? BinaryOperator.UNEQUAL : BinaryOperator.EQUAL;
        BoolMask mask = null;
        for (final var element : list) {
            final Result<BoolMask, ErrorDetails> next = element instanceof PhysicalLiteralExpression literal
                    ? Kernels.compare(column, operator, literal.value(), scale(value), scale(literal))
                    : element.column(batch).then(other -> Kernels.compare(column, operator, other, scale(value),
                            scale(element)));
            if (!(next instanceof Ok<BoolMask, ErrorDetails>(var current))) {
                return next;
            }
            mask = mask == null ? current : negated ? Kernels.and(mask, current) : Kernels.or(mask, current);
        }
        return Result.ok(mask);
    }
}

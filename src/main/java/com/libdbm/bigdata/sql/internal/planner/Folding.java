package com.libdbm.bigdata.sql.internal.planner;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.expression.PhysicalBinaryExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalCaseExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalCastExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalColumnExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalFunctionExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalInExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalLiteralExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalMarkedExpression;

import java.util.ArrayList;
import java.util.List;

/**
 * Constant folding. A subtree that reads no column is evaluated once, over a batch of one row and no column, and
 * replaced by a literal of its type, precision and scale, so it costs nothing per batch. Children fold first, so the
 * largest constant subtree folds, each evaluation one level deep. An evaluation that fails leaves the expression as it
 * is, so the error comes only if a row reaches it ({@code CASE WHEN ... THEN 1 / 0 END}).
 *
 * <p>It runs over an expression once it is converted and checked, so no check sees a folded literal where it saw an
 * expression. A nested value is not folded: a literal has no element fields, so folding would lose them.
 */
final class Folding {

    /**
     * A batch of one row and no column, to evaluate a constant on.
     */
    private static final Batch ONE = new Batch(List.of(), new Schema(List.of()), 1);

    private Folding() {
    }

    /**
     * {@code expression} with each subtree that reads no column folded into a literal.
     *
     * @param expression the converted expression
     * @return the folded expression, {@code expression} itself when nothing folds
     */
    static PhysicalExpression fold(final PhysicalExpression expression) {
        return switch (expression) {
            case PhysicalBinaryExpression binary -> {
                final var left = fold(binary.left());
                final var right = fold(binary.right());
                yield literal(new PhysicalBinaryExpression(left, binary.operator(), right, binary.type()),
                        List.of(left, right));
            }
            case PhysicalFunctionExpression call -> {
                final var arguments = all(call.arguments());
                yield literal(new PhysicalFunctionExpression(call.name(), call.function(), arguments,
                        call.signature()), arguments);
            }
            case PhysicalCaseExpression choice -> {
                final var whens = new ArrayList<PhysicalCaseExpression.When>(choice.whens().size());
                final var inputs = new ArrayList<PhysicalExpression>();
                for (final var when : choice.whens()) {
                    final var folded = new PhysicalCaseExpression.When(fold(when.condition()), fold(when.result()));
                    whens.add(folded);
                    inputs.add(folded.condition());
                    inputs.add(folded.result());
                }
                final var otherwise = choice.otherwise() == null ? null : fold(choice.otherwise());
                if (otherwise != null) {
                    inputs.add(otherwise);
                }
                yield literal(new PhysicalCaseExpression(whens, otherwise, choice.type()), inputs);
            }
            case PhysicalCastExpression cast -> {
                final var operand = fold(cast.expression());
                yield literal(new PhysicalCastExpression(operand, cast.type(), cast.digits(), cast.places(),
                        cast.lenient(), cast.children()), List.of(operand));
            }
            case PhysicalInExpression in -> {
                final var value = fold(in.value());
                final var list = all(in.list());
                final var inputs = new ArrayList<PhysicalExpression>(list.size() + 1);
                inputs.add(value);
                inputs.addAll(list);
                yield literal(new PhysicalInExpression(value, list, in.negated()), inputs);
            }
            case PhysicalColumnExpression _,PhysicalLiteralExpression _,PhysicalMarkedExpression _ -> expression;
        };
    }

    private static List<PhysicalExpression> all(final List<PhysicalExpression> expressions) {
        return expressions.stream().map(Folding::fold).toList();
    }

    /**
     * {@code expression} as a literal when each of its {@code inputs} is one and it evaluates; else itself.
     */
    private static PhysicalExpression literal(final PhysicalExpression expression,
            final List<PhysicalExpression> inputs) {
        if (expression.type().nested() || !inputs.stream().allMatch(PhysicalLiteralExpression.class::isInstance)) {
            return expression;
        }
        final var evaluated = Malformed.caught(() -> expression.column(ONE));
        if (!(evaluated instanceof Ok<Column, ErrorDetails>(var column))) {
            return expression;
        }
        return new PhysicalLiteralExpression(column.value(0), expression.type(), expression.precision(),
                expression.scale());
    }
}

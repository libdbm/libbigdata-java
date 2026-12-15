package com.libdbm.bigdata.sql.internal.logical;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.sql.internal.BinaryOperator;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * An expression of a logical plan. A column carries a placeholder type ({@link DataType#STRING}) until the physical
 * builder binds it against its input schema.
 */
public sealed interface LogicalExpression {

    /**
     * The ANDed parts of {@code expression}: {@code a = b AND c = d} is two. One splitter for the filter pushdown
     * and the join-key extraction.
     *
     * @param expression the expression
     * @return its conjuncts, in order; the expression itself when it is not an AND
     */
    static List<LogicalExpression> conjuncts(final LogicalExpression expression) {
        if (expression instanceof Binary(var left, var operator, var right) && operator == BinaryOperator.AND) {
            final var out = new ArrayList<LogicalExpression>(conjuncts(left));
            out.addAll(conjuncts(right));
            return List.copyOf(out);
        }
        return List.of(expression);
    }

    /**
     * The type of the expression's values, a placeholder for an unbound column.
     *
     * @return the type
     */
    DataType type();

    /**
     * Whether the expression may give a null.
     *
     * @return true when it may
     */
    boolean nullable();

    /**
     * A column reference.
     *
     * @param name     the column's name
     * @param table    the table alias, or null for a bare name
     * @param type     the column's type, a placeholder until bound
     * @param nullable whether the column may hold nulls
     */
    record Column(String name, String table, DataType type, boolean nullable) implements LogicalExpression {

        /**
         * Checks the name and type.
         *
         * @param name     the column's name
         * @param table    the table alias, or null
         * @param type     the column's type
         * @param nullable whether the column may hold nulls
         */
        public Column {
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(type, "type");
        }
    }

    /**
     * A constant.
     *
     * @param value the value, or null for SQL NULL
     * @param type  the value's type
     */
    record Literal(Object value, DataType type) implements LogicalExpression {

        /**
         * Checks the type.
         *
         * @param value the value, or null
         * @param type  the value's type
         */
        public Literal {
            Objects.requireNonNull(type, "type");
        }

        @Override
        public boolean nullable() {
            return value == null;
        }
    }

    /**
     * {@code value [NOT] IN (list)}. Kept as its own node rather than an OR chain of equalities, so a constant list can
     * be probed as a set in one pass.
     *
     * @param value   the probe
     * @param list    the values
     * @param negated true for NOT IN
     */
    record In(LogicalExpression value, List<LogicalExpression> list, boolean negated) implements LogicalExpression {

        /**
         * Checks the probe and copies the list.
         *
         * @param value   the probe
         * @param list    the values
         * @param negated true for NOT IN
         */
        public In {
            Objects.requireNonNull(value, "value");
            list = List.copyOf(list);
        }

        @Override
        public DataType type() {
            return DataType.BOOLEAN;
        }

        /**
         * A NULL anywhere (probe or list) makes the result UNKNOWN.
         */
        @Override
        public boolean nullable() {
            return true;
        }
    }

    /**
     * {@code left OP right}.
     *
     * @param left     the left operand
     * @param operator the operator
     * @param right    the right operand, ignored by IS [NOT] NULL
     */
    record Binary(LogicalExpression left, BinaryOperator operator, LogicalExpression right)
            implements
                LogicalExpression {

        /**
         * Checks the components.
         *
         * @param left     the left operand
         * @param operator the operator
         * @param right    the right operand
         */
        public Binary {
            Objects.requireNonNull(left, "left");
            Objects.requireNonNull(operator, "operator");
            Objects.requireNonNull(right, "right");
        }

        /**
         * Boolean for a predicate; for arithmetic, the wider operand type by simple promotion.
         */
        @Override
        public DataType type() {
            if (!operator.arithmetic()) {
                return DataType.BOOLEAN;
            }
            final var a = left.type();
            final var b = right.type();
            for (final var wider : List.of(DataType.FLOAT64, DataType.FLOAT32, DataType.INT64, DataType.INT32)) {
                if (a == wider || b == wider) {
                    return wider;
                }
            }
            return a;
        }

        @Override
        public boolean nullable() {
            return left.nullable() || right.nullable();
        }
    }

    /**
     * An aggregate call, with the {@code FILTER (WHERE ...)} condition that standard SQL allows on an aggregate.
     *
     * @param function the aggregate function
     * @param argument the argument, or null for {@code COUNT(*)}
     * @param distinct true for {@code AGG(DISTINCT x)}
     * @param filter   the condition a row must meet to be aggregated, or null for every row
     * @param extras   the arguments after the first ({@code QUANTILE_CONT(x, 0.25)})
     * @param order    the ORDER BY inside the call of an aggregate it changes ({@code STRING_AGG(x ORDER BY y)}), empty
     *                 for none
     */
    record Aggregate(Function function, LogicalExpression argument, boolean distinct, LogicalExpression filter,
            List<LogicalExpression> extras, List<LogicalPlan.Order> order) implements LogicalExpression {

        /**
         * Checks the function.
         *
         * @param function the aggregate function
         * @param argument the argument, or null
         * @param distinct true for DISTINCT
         * @param filter   the FILTER condition, or null
         * @param extras   the arguments after the first
         * @param order    the ORDER BY inside the call, empty for none
         */
        public Aggregate {
            Objects.requireNonNull(function, "function");
            extras = List.copyOf(extras);
            order = List.copyOf(order);
        }

        /**
         * An aggregate of at most one argument.
         *
         * @param function the aggregate function
         * @param argument the argument, or null
         * @param distinct true for DISTINCT
         * @param filter   the FILTER condition, or null
         */
        public Aggregate(final Function function, final LogicalExpression argument, final boolean distinct,
                final LogicalExpression filter) {
            this(function, argument, distinct, filter, List.of(), List.of());
        }

        @Override
        public DataType type() {
            return function.type();
        }

        /**
         * Every aggregate but COUNT gives NULL over no rows (or none but NULLs).
         */
        @Override
        public boolean nullable() {
            return !function.name().equals("COUNT");
        }

        /**
         * An aggregate function.
         *
         * @param name the function's name
         * @param type the type of its result
         */
        public record Function(String name, DataType type) {

            /**
             * Checks the components.
             *
             * @param name the function's name
             * @param type the result type
             */
            public Function {
                Objects.requireNonNull(name, "name");
                Objects.requireNonNull(type, "type");
            }
        }
    }

    /**
     * A scalar function call.
     *
     * @param name      the function's name, as written
     * @param arguments the arguments
     * @param type      the result type, a placeholder until bound
     */
    record Call(String name, List<LogicalExpression> arguments, DataType type) implements LogicalExpression {

        /**
         * Checks the name and type and copies the arguments.
         *
         * @param name      the function's name
         * @param arguments the arguments
         * @param type      the result type
         */
        public Call {
            Objects.requireNonNull(name, "name");
            arguments = List.copyOf(arguments);
            Objects.requireNonNull(type, "type");
        }

        @Override
        public boolean nullable() {
            return true;
        }
    }

    /**
     * A searched CASE. A simple CASE ({@code CASE x WHEN 1 ...}) is converted to this form.
     *
     * @param whens     the branches, at least one
     * @param otherwise the ELSE result, or null
     */
    record Case(List<When> whens, LogicalExpression otherwise) implements LogicalExpression {

        /**
         * Copies the branches.
         *
         * @param whens     the branches
         * @param otherwise the ELSE result, or null
         */
        public Case {
            whens = List.copyOf(whens);
        }

        @Override
        public DataType type() {
            return whens.getFirst().result().type();
        }

        @Override
        public boolean nullable() {
            return otherwise == null || otherwise.nullable()
                    || whens.stream().anyMatch(when -> when.result().nullable());
        }

        /**
         * One {@code WHEN condition THEN result}.
         *
         * @param condition the condition
         * @param result    the result when it holds
         */
        public record When(LogicalExpression condition, LogicalExpression result) {

            /**
             * Checks the components.
             *
             * @param condition the condition
             * @param result    the result
             */
            public When {
                Objects.requireNonNull(condition, "condition");
                Objects.requireNonNull(result, "result");
            }
        }
    }

    /**
     * An expression read over the rows it is evaluated over after {@code plan} has added to them the marks and
     * scalar subquery values it reads: the subqueries of an outer, semi or anti join's ON condition that read both
     * sides, decided for each pair before the join decides which rows match. The plan's leaf is a
     * {@link LogicalPlan.Input} of those rows.
     *
     * @param plan       the mark and scalar joins over the rows
     * @param expression the expression, over the plan's rows
     */
    record Marked(LogicalPlan plan, LogicalExpression expression) implements LogicalExpression {

        /**
         * Checks the components.
         *
         * @param plan       the joins over the rows
         * @param expression the expression
         */
        public Marked {
            Objects.requireNonNull(plan, "plan");
            Objects.requireNonNull(expression, "expression");
        }

        @Override
        public DataType type() {
            return expression.type();
        }

        @Override
        public boolean nullable() {
            return true;
        }
    }

    /**
     * {@code CAST(expression AS type)}.
     *
     * @param expression the operand
     * @param type       the target type
     * @param precision  the explicit {@code DECIMAL(p,s)} precision, or null for every other target and for a bare
     *                   {@code DECIMAL}
     * @param scale      the explicit {@code DECIMAL(p,s)} scale, or null
     * @param lenient    whether it is a TRY_CAST, whose value that does not convert is NULL instead of an error
     * @param children   the list element, struct members or map entry of a nested target; empty otherwise
     */
    record Cast(LogicalExpression expression, DataType type, Integer precision, Integer scale, boolean lenient,
            List<Field> children) implements LogicalExpression {

        /**
         * Checks the operand and type, and copies the children.
         *
         * @param expression the operand
         * @param type       the target type
         * @param precision  the decimal precision, or null
         * @param scale      the decimal scale, or null
         * @param lenient    whether it is a TRY_CAST
         * @param children   the nested target's shape, empty for none
         */
        public Cast {
            Objects.requireNonNull(expression, "expression");
            Objects.requireNonNull(type, "type");
            children = List.copyOf(children);
        }

        /**
         * A cast to a type that is not nested.
         *
         * @param expression the operand
         * @param type       the target type
         * @param precision  the decimal precision, or null
         * @param scale      the decimal scale, or null
         * @param lenient    whether it is a TRY_CAST
         */
        public Cast(final LogicalExpression expression, final DataType type, final Integer precision,
                final Integer scale, final boolean lenient) {
            this(expression, type, precision, scale, lenient, List.of());
        }

        /**
         * A TRY_CAST gives NULL for a value that does not convert.
         */
        @Override
        public boolean nullable() {
            return lenient || expression.nullable();
        }
    }
}

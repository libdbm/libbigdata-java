package com.libdbm.bigdata.sql.internal.planner;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.internal.Calls;
import com.libdbm.bigdata.sql.internal.logical.LogicalExpression;
import com.libdbm.bigdata.sql.internal.logical.LogicalPlan;
import com.libdbm.bigdata.sql.parser.Expression;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

/**
 * The SELECT list's {@code unnest} calls: each is lifted out of its expression and read from a column of one
 * {@link LogicalPlan.Unnest} over the query's rows, which zips the calls. The planner places the node above HAVING,
 * the windows and QUALIFY, and below the projection, DISTINCT, ORDER BY and LIMIT, as DuckDB places it. A call left
 * anywhere else is refused where it is converted ({@link Converter}).
 */
final class Unnests {

    /**
     * A lifted call: its list, and the name of the column it is read from.
     *
     * @param list the call's one argument
     * @param name the column's name, under {@link LogicalPlan.Unnest#SCOPE}
     */
    record Lifted(Expression list, String name) {
    }

    private Unnests() {
    }

    /**
     * Whether {@code call} is an {@code unnest} call.
     *
     * @param call the call
     * @return whether it unnests
     */
    static boolean unnest(final Expression.Call call) {
        return call.window() == null && call.name().equalsIgnoreCase("unnest");
    }

    /**
     * Whether {@code expression} holds an {@code unnest} call. Subqueries are their own scope and are not searched.
     *
     * @param expression the expression
     * @return whether it unnests
     */
    static boolean holds(final Expression expression) {
        final var pending = new ArrayDeque<Expression>();
        pending.push(expression);
        while (!pending.isEmpty()) {
            final var part = pending.pop();
            if (part instanceof Expression.Call call && unnest(call)) {
                return true;
            }
            Subqueries.children(part).forEach(pending::push);
        }
        return false;
    }

    /**
     * {@code expression} with each {@code unnest} call read from the column it becomes, the calls added to
     * {@code into}.
     *
     * @param expression the expression
     * @param into       the calls lifted so far, in order
     * @return the expression, or an Err of kind INVALID for a call of anything but one argument
     */
    static Result<Expression, ErrorDetails> lift(final Expression expression, final List<Lifted> into) {
        if (expression instanceof Expression.Call call && unnest(call)) {
            if (call.arguments().size() != 1) {
                return Result.fail(Kind.INVALID, Calls.SINGLE);
            }
            final var name = LogicalPlan.own("unnest$" + into.size());
            into.add(new Lifted(call.arguments().getFirst(), name));
            return Result.ok(new Expression.Column(LogicalPlan.Unnest.SCOPE, name, true));
        }
        if (!holds(expression)) {
            return Result.ok(expression);
        }
        return Subqueries.rebuild(expression, part -> lift(part, into));
    }

    /**
     * The node that unnests {@code lifted} over {@code input}, each list converted by {@code convert}.
     *
     * @param input   the query's rows
     * @param lifted  the calls
     * @param convert the conversion of a list over the input
     * @return the node, or the first Err of {@code convert}
     */
    static Result<LogicalPlan, ErrorDetails> plan(final LogicalPlan input, final List<Lifted> lifted,
            final Function<Expression, Result<LogicalExpression, ErrorDetails>> convert) {
        final var lists = new ArrayList<LogicalExpression>(lifted.size());
        final var fields = new ArrayList<Field>(lifted.size());
        for (final var call : lifted) {
            lists.add(Malformed.unwrap(convert.apply(call.list())));
            fields.add(Field.of(call.name(), DataType.STRING, true).withQualifier(LogicalPlan.Unnest.SCOPE));
        }
        return Result.ok(new LogicalPlan.Unnest(input, lists, fields));
    }
}

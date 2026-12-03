package com.libdbm.bigdata.sql.internal.planner;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.internal.Catalog;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;
import com.libdbm.bigdata.sql.internal.logical.LogicalExpression;
import com.libdbm.bigdata.sql.parser.Condition;
import com.libdbm.bigdata.sql.parser.Expression;
import com.libdbm.bigdata.sql.parser.Relation;
import com.libdbm.bigdata.sql.parser.Statement;

import java.math.BigInteger;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * The value of each uncorrelated scalar subquery and EXISTS of a statement, run once before the statement is planned,
 * which the plan reads as a literal. A subquery that does not plan alone reads the outer query (it is correlated), and
 * the planner joins it instead.
 *
 * <p>Each value is found by the subquery and the CTEs in scope where it is written, compared by content, as the
 * planner rewrites the expression around a subquery but not an uncorrelated subquery itself.
 */
public final class Constants {

    /**
     * No values: every subquery is planned as a join.
     */
    public static final Constants NONE = new Constants(Map.of());
    // Filled while the subqueries run, innermost first, each read by the plans of those around it.
    private final Map<Key, LogicalExpression> values;

    private Constants(final Map<Key, LogicalExpression> values) {
        this.values = values;
    }

    /**
     * Run each uncorrelated scalar subquery and EXISTS under {@code roots} once, innermost first.
     * A scalar subquery's value is its one row's (NULL for no row), an EXISTS's whether it has a
     * row. One that does not plan alone is left to the planner.
     *
     * @param catalog the tables the statement reads
     * @param shared  the CTEs and views whose results {@code catalog} holds
     * @param options the engine's settings
     * @param roots   the statement and the views it reads, each with its CTEs
     * @return the values, or an Err: INVALID {@code A scalar subquery returns one column, not 2}, INVALID {@code A
     * scalar subquery returned more than one row}, or a subquery's own Err as it runs
     */
    public static Result<Constants, ErrorDetails> run(final Catalog catalog, final Map<Object, String> shared,
            final EngineOptions options, final List<Statement.Query> roots) {
        Objects.requireNonNull(catalog, "catalog");
        Objects.requireNonNull(shared, "shared");
        Objects.requireNonNull(options, "options");
        final var found = new ArrayList<Visit>();
        for (final var root : roots) {
            walk(root, found);
        }
        final var constants = new Constants(new HashMap<>());
        for (final var visit : found) {
            final var exists = visit.node() instanceof Expression.Exists;
            final var select = exists ? ((Expression.Exists) visit.node()).select()
                    : ((Expression.Subquery) visit.node()).select();
            final var key = new Key(visit.scope(), select);
            if (constants.values.containsKey(key)) {
                continue;
            }
            final var planned = Malformed.caught(() -> new LogicalPlanBuilder(catalog, shared, constants)
                    .within(visit.scope(), select).then(new QueryPlanner(catalog, options)::lower));
            if (!(planned instanceof Ok<PhysicalPlan, ErrorDetails>(var plan))) {
                continue; // correlated, or wrong: the statement's plan says which
            }
            final var width = plan.schema().fields().size();
            if (!exists && width != 1) {
                return Result.fail(Kind.INVALID, "A scalar subquery returns one column, not " + width);
            }
            final var rows = Malformed.unwrap(first(plan, exists ? 1 : 2));
            if (exists) {
                constants.values.put(key, new LogicalExpression.Literal(rows.count() > 0, DataType.BOOLEAN));
                continue;
            }
            if (rows.count() > 1) {
                return Result.fail(Kind.INVALID, "A scalar subquery returned more than one row");
            }
            constants.values.put(key, literal(rows.value(), plan.schema().fields().getFirst()));
        }
        return Result.ok(constants);
    }

    /**
     * {@code plan}'s first value and its rows, read until {@code most} rows, its operators closed.
     */
    private static Result<Rows, ErrorDetails> first(final PhysicalPlan plan, final long most) {
        try (var operator = plan.execute()) {
            var count = 0L;
            Object value = null;
            while (count < most) {
                final var next = Malformed.unwrap(operator.next());
                if (next.isEmpty()) {
                    break;
                }
                final var batch = next.get();
                if (batch.rows() == 0) {
                    continue;
                }
                if (count == 0 && !batch.columns().isEmpty()) {
                    value = batch.columns().getFirst().value(0);
                }
                count += batch.rows();
            }
            return Result.ok(new Rows(count, value));
        }
    }

    /**
     * {@code value} of {@code field} as a literal of its type; a decimal keeps its precision and scale. Users: this
     * class and DML's subqueries, run before the statement.
     *
     * @param value a value as a column holds it (a decimal unscaled), or null
     * @param field the field it is a value of
     * @return the literal
     */
    public static LogicalExpression literal(final Object value, final Field field) {
        if (field.type() == DataType.DECIMAL) {
            final var text = value == null ? null : new Decimal((BigInteger) value, field.scale()).toString();
            return new LogicalExpression.Cast(new LogicalExpression.Literal(text, DataType.STRING), DataType.DECIMAL,
                    field.precision(), field.scale(), false);
        }
        return new LogicalExpression.Literal(value, field.type());
    }

    /**
     * Add to {@code found} each scalar subquery and EXISTS under {@code root}, after those inside it, with the CTEs
     * in scope where it is written: a CTE's body sees those before it, the SELECT all of them. Those in a recursive
     * CTE's body are left out. The walk keeps its own
     * stack, as a tree may be as deep as the parser's limit.
     */
    private static void walk(final Statement.Query root, final List<Visit> found) {
        final var stack = new ArrayDeque<Visit>();
        stack.push(new Visit(root, List.of(), false));
        while (!stack.isEmpty()) {
            final var visit = stack.pop();
            if (visit.walked()) {
                found.add(visit);
                continue;
            }
            if (visit.node() instanceof Expression.Subquery || visit.node() instanceof Expression.Exists) {
                stack.push(new Visit(visit.node(), visit.scope(), true));
            }
            final var parts = new ArrayList<Visit>();
            if (visit.node() instanceof Statement.Query(List<Statement.CTE> ctes, Statement.Select select1)) {
                // One in a recursive CTE's body may read the working table, so it stays in the plan.
                for (var i = 0; i < ctes.size(); i++) {
                    if (!ctes.get(i).recursive()) {
                        parts.add(new Visit(ctes.get(i).select(), ctes.subList(0, i), false));
                    }
                }
                parts.add(new Visit(select1, ctes, false));
            } else if (visit.node() instanceof Statement.Select select && !select.ctes().isEmpty()) {
                // A nested WITH's bodies first, each seeing those before it; the rest of the query all of them.
                final var scope = new ArrayList<>(visit.scope());
                for (final var cte : select.ctes()) {
                    if (!cte.recursive()) {
                        parts.add(new Visit(cte.select(), List.copyOf(scope), false));
                    }
                    scope.add(cte);
                }
                parts(select).forEach(part -> parts.add(new Visit(part, List.copyOf(scope), false)));
            } else {
                parts(visit.node()).forEach(part -> parts.add(new Visit(part, visit.scope(), false)));
            }
            // Pushed last first, so the parts are walked in order.
            for (final var part : parts.reversed()) {
                stack.push(part);
            }
        }
    }

    /**
     * The nodes directly under {@code node} that hold expressions or statements, entering subqueries, less a nested
     * WITH's bodies.
     *
     * @param node a statement, table reference or expression
     * @return its parts, in order
     */
    static List<Object> parts(final Object node) {
        final var out = new ArrayList<Object>();
        switch (node) {
            case Statement.Select select -> {
                out.addAll(select.from());
                if (select.where() != null) {
                    out.add(select.where());
                }
                if (select.having() != null) {
                    out.add(select.having());
                }
                select.operations().forEach(operation -> out.add(operation.select()));
                select.items().forEach(item -> out.add(item.expression()));
                out.addAll(select.groups());
                select.orders().forEach(order -> out.add(order.expression()));
                out.addAll(select.distinctOn());
                select.windows().values().forEach(window -> out.addAll(window.expressions()));
                if (select.qualify() != null) {
                    out.add(select.qualify());
                }
                if (select.limit() != null) {
                    out.add(select.limit());
                }
                if (select.offset() != null) {
                    out.add(select.offset());
                }
            }
            case Relation.Joined joined -> {
                out.add(joined.left());
                for (final var join : joined.joins()) {
                    out.add(join.right());
                    if (join.condition() instanceof Condition.On(var expression)) {
                        out.add(expression);
                    }
                }
            }
            case Relation.Derived derived -> out.add(derived.select());
            case Relation.Sampled sampled -> out.add(sampled.table());
            case Relation.Values values -> values.rows().forEach(out::addAll);
            case Expression.Binary(var left, var _, var right) -> {
                out.add(left);
                out.add(right);
            }
            case Expression.Unary(var _, var operand) -> out.add(operand);
            case Expression.Call call -> {
                out.addAll(call.arguments());
                if (call.filter() != null) {
                    out.add(call.filter());
                }
                call.orders().forEach(order -> out.add(order.expression()));
                if (call.window() != null) {
                    out.addAll(call.window().expressions());
                }
            }
            case Expression.Case(var operand, var whens, var otherwise) -> {
                if (operand != null) {
                    out.add(operand);
                }
                for (final var when : whens) {
                    out.add(when.condition());
                    out.add(when.result());
                }
                if (otherwise != null) {
                    out.add(otherwise);
                }
            }
            case Expression.In(var operand, var values, var select, var _) -> {
                out.add(operand);
                out.addAll(values);
                if (select != null) {
                    out.add(select);
                }
            }
            case Expression.Quantified(var operand, var _, var _, var select) -> {
                out.add(operand);
                out.add(select);
            }
            case Expression.Row(var values) -> out.addAll(values);
            case Expression.Cast(var operand, var _, var _) -> out.add(operand);
            case Expression.Exists(var select, var _) -> out.add(select);
            case Expression.Subquery(var select) -> out.add(select);
            case Expression.Grouping grouping -> grouping.sets().forEach(out::addAll);
            case Expression.Columns columns -> columns.replace().forEach(each -> out.add(each.expression()));
            default -> {
            }
        }
        return out;
    }

    /**
     * The value of {@code select}, written where {@code scope} is in scope, or null when it has none.
     *
     * @param scope  the CTEs in scope
     * @param select the subquery
     * @return its value, or null
     */
    LogicalExpression find(final List<Statement.CTE> scope, final Statement.Select select) {
        return values.isEmpty() ? null : values.get(new Key(scope, select));
    }

    /**
     * A subquery, with the CTEs in scope where it is written.
     */
    private record Key(List<Statement.CTE> scope, Statement.Select select) {
    }

    /**
     * A node to walk, the CTEs in scope there, and whether its parts have been walked.
     */
    private record Visit(Object node, List<Statement.CTE> scope, boolean walked) {
    }

    /**
     * How many rows a subquery gave, up to the most read, and the first value of its first.
     */
    private record Rows(long count, Object value) {
    }
}

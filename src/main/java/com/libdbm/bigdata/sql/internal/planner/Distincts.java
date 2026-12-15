package com.libdbm.bigdata.sql.internal.planner;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.internal.logical.LogicalPlan;
import com.libdbm.bigdata.sql.parser.Expression;
import com.libdbm.bigdata.sql.parser.Relation;
import com.libdbm.bigdata.sql.parser.Statement;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * {@code SELECT DISTINCT ON (k, ...) ... ORDER BY o} as DuckDB runs it. The query as written (WHERE, the window
 * functions, QUALIFY and its WITH included) is an inner SELECT that names each item, each key and each ORDER BY
 * expression by position; an outer SELECT groups it by the keys and takes each item as {@code FIRST(item ORDER BY o)},
 * one row per key, the first by ORDER BY, then sorts by ORDER BY and applies LIMIT. ORDER BY may name an expression
 * that is not selected. The aggregate keeps the row, so it holds the caps and spills as any grouping does.
 */
final class Distincts {

    /**
     * The alias of the inner SELECT.
     */
    static final String ALIAS = LogicalPlan.own("distinct_on");

    private Distincts() {
    }

    /**
     * {@code node}, a SELECT DISTINCT ON, as an outer SELECT grouping the inner one by its keys.
     *
     * @param builder the builder that plans a star's FROM
     * @param node    the SELECT
     * @return the outer SELECT, or an Err: UNSUPPORTED with GROUP BY or a set operation, or the Err of listing a star
     */
    static Result<Statement.Select, ErrorDetails> rewrite(final LogicalPlanBuilder builder,
            final Statement.Select node) {
        if (!node.groups().isEmpty() || !node.operations().isEmpty()) {
            return Result.fail(Kind.UNSUPPORTED, "DISTINCT ON with GROUP BY or a set operation is not supported");
        }
        final var lists = Malformed.unwrap(builder.listed(node));
        final var listed = lists.stream().flatMap(List::stream).toList();
        final var inner = new ArrayList<Statement.Item>();
        for (var i = 0; i < listed.size(); i++) {
            inner.add(new Statement.Item(listed.get(i).expression(), LogicalPlan.own("d" + i)));
        }
        for (var j = 0; j < node.distinctOn().size(); j++) {
            inner.add(new Statement.Item(node.distinctOn().get(j), LogicalPlan.own("k" + j)));
        }
        final var order = new ArrayList<Statement.Order>(node.orders().size());
        for (var m = 0; m < node.orders().size(); m++) {
            final var sort = node.orders().get(m);
            final var i = item(listed, sort.expression());
            final var column = LogicalPlan.own(i >= 0 ? "d" + i : "o" + m);
            if (i < 0) {
                inner.add(new Statement.Item(sort.expression(), column));
            }
            order.add(new Statement.Order(slot(column), sort.ascending(), sort.nullsFirst()));
        }
        final var items = new ArrayList<Statement.Item>(listed.size());
        for (var i = 0; i < listed.size(); i++) {
            final var item = listed.get(i);
            items.add(
                    new Statement.Item(first(slot(LogicalPlan.own("d" + i)), order), item.alias() != null ? item.alias()
                            : LogicalPlanBuilder.name(item.expression())));
        }
        final var keys = new ArrayList<Expression>(node.distinctOn().size());
        for (var j = 0; j < node.distinctOn().size(); j++) {
            keys.add(slot(LogicalPlan.own("k" + j)));
        }
        final var orders = order.stream().map(sort -> new Statement.Order(first(sort.expression(), order),
                sort.ascending(), sort.nullsFirst())).toList();
        // The query as written, DISTINCT kept, without its keys, ORDER BY and paging.
        final var query = new Statement.Select(node.distinct(), inner, node.from(), node.where(), node.groups(),
                node.having(), List.of(), null, null, false, node.operations(), node.ctes(), node.windows(),
                node.qualify());
        return Result.ok(new Statement.Select(false, items, List.of(new Relation.Derived(query, ALIAS, List.of(),
                false)), null, keys, null, orders, node.limit(), node.offset(), node.percent(), List.of(), List.of(),
                Map.of(), null));
    }

    /**
     * The index of the item an ORDER BY expression names, its expression or its alias; -1 for none.
     */
    private static int item(final List<Statement.Item> listed, final Expression expression) {
        for (var i = 0; i < listed.size(); i++) {
            final var item = listed.get(i);
            if (Groupings.alike(item.expression(), expression, false)) {
                return i;
            }
            if (expression instanceof Expression.Column(var table, var name, var _) && table == null
                    && item.alias() != null && item.alias().equalsIgnoreCase(name)) {
                return i;
            }
        }
        return -1;
    }

    private static Expression first(final Expression expression, final List<Statement.Order> order) {
        return new Expression.Call("FIRST", List.of(expression), false, null, order, null);
    }

    private static Expression slot(final String name) {
        return new Expression.Column(null, name, true);
    }
}

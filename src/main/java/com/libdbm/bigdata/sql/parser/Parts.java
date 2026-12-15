package com.libdbm.bigdata.sql.parser;

import java.util.ArrayList;
import java.util.List;

/**
 * The walk of a parsed tree, one level at a time.
 */
public final class Parts {

    private Parts() {
    }

    /**
     * The nodes directly under {@code node} that hold expressions or statements, entering subqueries.
     * Users: the parser's {@link Limits} and the engine's binding of a statement's parameters.
     *
     * @param node a statement, a relation or an expression
     * @return its direct parts; empty for a node that holds none
     */
    public static List<Object> of(final Object node) {
        final var out = new ArrayList<Object>();
        switch (node) {
            case Expression.Binary binary -> {
                out.add(binary.left());
                out.add(binary.right());
            }
            case Expression.Unary unary -> out.add(unary.operand());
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
            case Expression.Case branches -> {
                if (branches.operand() != null) {
                    out.add(branches.operand());
                }
                for (final var when : branches.whens()) {
                    out.add(when.condition());
                    out.add(when.result());
                }
                if (branches.otherwise() != null) {
                    out.add(branches.otherwise());
                }
            }
            case Expression.In in -> {
                out.add(in.operand());
                out.addAll(in.values());
                if (in.select() != null) {
                    out.add(in.select());
                }
            }
            case Expression.Exists exists -> out.add(exists.select());
            case Expression.Quantified quantified -> {
                out.add(quantified.operand());
                out.add(quantified.select());
            }
            case Expression.Row row -> out.addAll(row.values());
            case Expression.Subquery subquery -> out.add(subquery.select());
            case Expression.Cast cast -> out.add(cast.operand());
            case Expression.Grouping grouping -> grouping.sets().forEach(out::addAll);
            case Expression.Columns columns -> columns.replace().forEach(each -> out.add(each.expression()));
            case Statement.Query query -> {
                for (final var cte : query.ctes()) {
                    out.add(cte.select());
                }
                out.add(query.select());
            }
            case Statement.Select select -> {
                for (final var cte : select.ctes()) {
                    out.add(cte.select());
                }
                for (final var item : select.items()) {
                    out.add(item.expression());
                }
                out.addAll(select.from());
                if (select.where() != null) {
                    out.add(select.where());
                }
                out.addAll(select.groups());
                if (select.having() != null) {
                    out.add(select.having());
                }
                for (final var order : select.orders()) {
                    out.add(order.expression());
                }
                out.addAll(select.distinctOn());
                // A named window's keys and bounds, as an inline window's are walked through its call.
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
                for (final var operation : select.operations()) {
                    out.add(operation.select());
                }
            }
            case Relation.Joined joined -> {
                out.add(joined.left());
                for (final var join : joined.joins()) {
                    out.add(join.right());
                    if (join.condition() instanceof Condition.On(Expression expression)) {
                        out.add(expression);
                    }
                }
            }
            case Relation.Derived derived -> out.add(derived.select());
            case Relation.Sampled sampled -> out.add(sampled.table());
            case Relation.Values values -> values.rows().forEach(out::addAll);
            case Statement.Insert insert -> {
                insert.rows().forEach(out::addAll);
                if (insert.query() != null) {
                    out.add(insert.query());
                }
            }
            case Statement.Update update -> {
                out.addAll(update.from());
                for (final var assignment : update.assignments()) {
                    out.add(assignment.value());
                }
                if (update.where() != null) {
                    out.add(update.where());
                }
            }
            case Statement.Delete delete -> {
                if (delete.where() != null) {
                    out.add(delete.where());
                }
            }
            case Statement.Merge merge -> {
                if (merge.query() != null) {
                    out.add(merge.query());
                }
                // The SET values are walked too: they are expressions the engine recurses over.
                for (final var assignment : merge.assignments()) {
                    out.add(assignment.value());
                }
                if (merge.condition() != null) {
                    out.add(merge.condition());
                }
                if (merge.values() != null) {
                    out.addAll(merge.values());
                }
            }
            case Statement.CreateView view -> {
                for (final var cte : view.ctes()) {
                    out.add(cte.select());
                }
                out.add(view.select());
            }
            // A CREATE TABLE's query is walked, so it never fails deep in planning on what is checked here.
            case Statement.CreateTable table when table.query() != null -> out.add(table.query());
            // An explained query is walked too, as a CREATE TABLE's is.
            case Statement.Explain explain -> out.add(explain.query());
            // A copied query is walked, and so are the options, as a call's arguments are.
            case Statement.CopyFrom copy -> out.addAll(copy.options().values());
            case Statement.CopyTo copy -> {
                if (copy.query() != null) {
                    out.add(copy.query());
                }
                out.addAll(copy.options().values());
            }
            default -> {
            }
        }
        return out;
    }
}

package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.sql.parser.Condition;
import com.libdbm.bigdata.sql.parser.Expression;
import com.libdbm.bigdata.sql.parser.Relation;
import com.libdbm.bigdata.sql.parser.Statement;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * The file paths and the names of other tables (candidate views, CTEs or catalog tables) that a query references,
 * from every table and expression position: FROM entries and join ON conditions, the select list, WHERE, GROUP BY,
 * HAVING, ORDER BY, set-operation branches, CTE bodies, VALUES rows, and each subquery nested in an expression.
 *
 * @param files  the quoted file paths, in the order first reached
 * @param tables the names of non-file table references, in the order first reached
 * @param reads  every non-file table reference, once for each time it is written, leaving out those that name a CTE of
 *               a nested WITH: the planner reads them from that WITH alone
 * @param calls  the {@code read_*} table function calls, once for each key, in the order first reached
 */
public record References(Set<String> files, Set<String> tables, List<String> reads, List<Relation.Call> calls) {

    /**
     * Wraps the sets, which keep their order, and copies the reads.
     *
     * @param files  the file paths
     * @param tables the table names
     * @param reads  the table references as written
     * @param calls  the {@code read_*} calls
     */
    public References {
        files = Collections.unmodifiableSet(new LinkedHashSet<>(files));
        tables = Collections.unmodifiableSet(new LinkedHashSet<>(tables));
        reads = List.copyOf(reads);
        calls = List.copyOf(calls);
    }

    /**
     * The references of a query with a WITH: its CTE bodies, then its SELECT.
     *
     * @param query the query
     * @return the references
     */
    public static References of(final Statement.Query query) {
        final var walk = new Walk();
        for (final var cte : query.ctes()) {
            walk.select(cte.select());
        }
        walk.select(query.select());
        return walk.done();
    }

    /**
     * The references of a SELECT.
     *
     * @param select the SELECT
     * @return the references
     */
    public static References of(final Statement.Select select) {
        final var walk = new Walk();
        walk.select(select);
        return walk.done();
    }

    /**
     * The references of the subqueries in an expression.
     *
     * @param expression the expression
     * @return the references
     */
    public static References of(final Expression expression) {
        final var walk = new Walk();
        walk.expression(expression);
        return walk.done();
    }

    /**
     * The walk, gathering into its two sets.
     */
    private static final class Walk {

        private final Set<String> files = new LinkedHashSet<>();
        private final Set<String> tables = new LinkedHashSet<>();
        private final List<String> reads = new ArrayList<>();
        // The read_* calls by key, the first written of each.
        private final Map<String, Relation.Call> calls = new LinkedHashMap<>();
        // The lower-case names nested WITH clauses define around the node walked.
        private Set<String> hidden = Set.of();

        private References done() {
            return new References(files, tables, reads, List.copyOf(calls.values()));
        }

        private void select(final Statement.Select select) {
            if (select.ctes().isEmpty()) {
                core(select);
                return;
            }
            // A nested WITH's bodies first: each sees the names before it, the rest of the query all of them.
            final var outer = hidden;
            try {
                for (final var cte : select.ctes()) {
                    select(cte.select());
                    final var names = new HashSet<>(hidden);
                    names.add(cte.name().toLowerCase(Locale.ROOT));
                    hidden = names;
                }
                core(select);
            } finally {
                hidden = outer;
            }
        }

        private void core(final Statement.Select select) {
            for (final var relation : select.from()) {
                relation(relation);
            }
            expression(select.where());
            expression(select.having());
            expression(select.qualify());
            for (final var operation : select.operations()) {
                select(operation.select());
            }
            for (final var item : select.items()) {
                expression(item.expression());
            }
            all(select.groups());
            all(select.distinctOn());
            for (final var order : select.orders()) {
                expression(order.expression());
            }
        }

        private void relation(final Relation relation) {
            switch (relation) {
                case Relation.Named named when named.file() -> files.add(named.table());
                case Relation.Named named -> {
                    tables.add(named.table());
                    if (!hidden.contains(named.table().toLowerCase(Locale.ROOT))) {
                        reads.add(named.table());
                    }
                }
                case Relation.Joined joined -> {
                    relation(joined.left());
                    for (final var join : joined.joins()) {
                        relation(join.right());
                        if (join.condition() instanceof Condition.On(Expression expression)) {
                            expression(expression);
                        }
                    }
                }
                case Relation.Derived derived -> select(derived.select());
                case Relation.Call call -> {
                    if (!Calls.made(call.name())) {
                        calls.putIfAbsent(call.key(), call);
                    }
                    all(call.arguments());
                    all(List.copyOf(call.options().values()));
                }
                case Relation.Sampled sampled -> relation(sampled.table());
                case Relation.Values values -> {
                    for (final var row : values.rows()) {
                        all(row);
                    }
                }
            }
        }

        private void all(final List<Expression> expressions) {
            for (final var expression : expressions) {
                expression(expression);
            }
        }

        // A null expression (an absent WHERE or HAVING) references nothing.
        private void expression(final Expression expression) {
            switch (expression) {
                case null -> {
                }
                case Expression.Column _,Expression.Literal _,Expression.Parameter _,Expression.Star _,Expression.QualifiedStar _,Expression.All _ -> {
                }
                case Expression.Binary binary -> {
                    expression(binary.left());
                    expression(binary.right());
                }
                case Expression.Unary unary -> expression(unary.operand());
                case Expression.Call call -> {
                    all(call.arguments());
                    expression(call.filter());
                    call.orders().forEach(order -> expression(order.expression()));
                    if (call.window() != null) {
                        all(call.window().expressions());
                    }
                }
                case Expression.Case node -> {
                    expression(node.operand());
                    for (final var when : node.whens()) {
                        expression(when.condition());
                        expression(when.result());
                    }
                    expression(node.otherwise());
                }
                case Expression.In in -> {
                    expression(in.operand());
                    all(in.values());
                    if (in.select() != null) {
                        select(in.select());
                    }
                }
                case Expression.Exists exists -> select(exists.select());
                case Expression.Quantified quantified -> {
                    expression(quantified.operand());
                    select(quantified.select());
                }
                case Expression.Row row -> all(row.values());
                case Expression.Subquery subquery -> select(subquery.select());
                case Expression.Cast cast -> expression(cast.operand());
                case Expression.Grouping grouping -> grouping.sets().forEach(this::all);
                case Expression.Columns columns -> columns.replace().forEach(each -> expression(each.expression()));
            }
        }
    }
}

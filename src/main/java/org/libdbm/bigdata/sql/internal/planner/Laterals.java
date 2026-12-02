package org.libdbm.bigdata.sql.internal.planner;

import org.libdbm.bigdata.core.*;
import org.libdbm.bigdata.sql.internal.BinaryOperator;
import org.libdbm.bigdata.sql.internal.logical.LogicalExpression;
import org.libdbm.bigdata.sql.internal.logical.LogicalPlan;
import org.libdbm.bigdata.sql.parser.Condition;
import org.libdbm.bigdata.sql.parser.Expression;
import org.libdbm.bigdata.sql.parser.Relation;
import org.libdbm.bigdata.sql.parser.Statement;

import java.util.*;
import java.util.function.Supplier;

/**
 * LATERAL derived tables, decorrelated as DuckDB does. D is the distinct values of the left
 * columns the subquery reads; the subquery is planned over D with those columns read from it and its GROUP BY taken
 * per D row, and the result is joined back to the left side on D's columns, a NULL matching a NULL. A derived table
 * that reads the columns before it is one, with or without the keyword.
 */
final class Laterals {

    /**
     * The most LATERAL joins a statement plans: each plans the FROM entries before it again for its D, so a chain of
     * n plans 2^n - 1 of them.
     */
    static final int MOST = 256;

    private final LogicalPlanBuilder builder;
    // The LATERAL joins planned so far.
    private int count;
    // Numbers the scopes of D, so no two share a name.
    private int scopes;

    Laterals(final LogicalPlanBuilder builder) {
        this.builder = builder;
    }

    /**
     * The key {@code i} of a LATERAL subquery: a column no SQL text can name.
     */
    private static String key(final int i) {
        return "\u0000outer" + i;
    }

    /**
     * Whether {@code column} matches {@code name} as the binder matches it: a quoted one exactly, else in any case.
     */
    private static boolean names(final Expression.Column column, final String name) {
        return column.quoted() ? name.equals(column.name()) : name.equalsIgnoreCase(column.name());
    }

    /**
     * Whether {@code field} is a column the planner adds for itself, which {@code SELECT *} does not list.
     */
    static boolean hidden(final Field field) {
        return LogicalPlan.internal(field.qualifier()) || field.name().startsWith("\u0000");
    }

    private static Result<LogicalPlan, ErrorDetails> unsupported(final String what) {
        return Result.fail(Kind.UNSUPPORTED, "A LATERAL subquery that reads the columns before it cannot have "
                + what);
    }

    /**
     * {@code node} read against the left side's {@code left} fields: empty when it reads none of them, which makes
     * it a plain derived table.
     *
     * @param node the derived table
     * @param left the fields of the FROM entries before it
     * @return the correlated form, empty, or the Err of planning the subquery's own FROM entries
     */
    Result<Optional<Correlated>, ErrorDetails> correlated(final Relation.Derived node, final List<Field> left) {
        final var outers = new ArrayList<Field>();
        final var scope = "__lateral" + scopes++;
        return rewritten(node.select(), List.of(), left, outers, scope).map(query -> outers.isEmpty()
                ? Optional.empty() : Optional.of(new Correlated(query, List.copyOf(outers), scope)));
    }

    /**
     * The names {@code select}'s own FROM, with its nested WITH in scope, makes visible.
     */
    private Result<Scope, ErrorDetails> scope(final Statement.Select select) {
        final var qualifiers = new HashSet<>(Subqueries.scope(select.from()));
        // A D in its own FROM is read under its scope, the name it is injected under without the mark.
        for (final var qualifier : List.copyOf(qualifiers)) {
            if (qualifier.startsWith("\u0000")) {
                qualifiers.add(qualifier.substring(1));
            }
        }
        return builder.inside(select.ctes(), () -> {
            final var names = new ArrayList<String>();
            for (final var relation : select.from()) {
                final var found = names(relation);
                if (!(found instanceof Ok<List<String>, ErrorDetails>(var value))) {
                    return found.cast();
                }
                names.addAll(value);
            }
            for (final var item : select.items()) {
                if (item.alias() != null) {
                    names.add(item.alias());
                }
            }
            return Result.ok(new Scope(qualifiers, names));
        });
    }

    /**
     * The column names {@code relation} gives its query, from its tables: a join is not planned, as its ON may read
     * the columns being looked for, nor is a derived table that reads them, whose names are its own.
     */
    private Result<List<String>, ErrorDetails> names(final Relation relation) {
        return switch (relation) {
            case Relation.Joined joined -> {
                final var out = new ArrayList<String>();
                final var first = names(joined.left());
                if (!(first instanceof Ok<List<String>, ErrorDetails>(var value))) {
                    yield first;
                }
                out.addAll(value);
                for (final var join : joined.joins()) {
                    final var right = names(join.right());
                    if (!(right instanceof Ok<List<String>, ErrorDetails>(var more))) {
                        yield right;
                    }
                    out.addAll(more);
                }
                yield Result.ok(out);
            }
            case Relation.Derived derived -> {
                if (builder.relation(derived) instanceof Ok<LogicalPlan, ErrorDetails>(var plan)) {
                    yield Result.ok(LogicalPlanBuilder.fields(plan).stream().map(Field::name).toList());
                }
                final var out = new ArrayList<>(derived.columns());
                for (final var item : derived.select().items()) {
                    out.add(item.alias() != null ? item.alias()
                            : item.expression() instanceof Expression.Column column ? column.name() : "");
                }
                yield Result.ok(out);
            }
            default -> builder.relation(relation)
                    .map(plan -> LogicalPlanBuilder.fields(plan).stream().map(Field::name).toList());
        };
    }

    /**
     * {@code select} with each column that no scope of {@code scopes} (innermost first) nor its own FROM has, and that
     * {@code left} does, read from the key of {@code scope} that {@code outers} gives it.
     * Unchanged when it reads none, so a subquery inside keeps the constant the engine ran it as.
     */
    private Result<Statement.Select, ErrorDetails> rewritten(final Statement.Select select, final List<Scope> scopes,
                                                             final List<Field> left, final List<Field> outers, final String scope) {
        final var own = scope(select);
        if (!(own instanceof Ok<Scope, ErrorDetails>(var first))) {
            return own.cast();
        }
        final var inner = new ArrayList<Scope>();
        inner.add(first);
        inner.addAll(scopes);
        final var rewrite = new Rewrite(List.copyOf(inner), scopes, left, outers, scope);
        final var items = new ArrayList<Statement.Item>(select.items().size());
        for (final var item : select.items()) {
            if (item.expression() instanceof Expression.Star) {
                items.add(item);
                continue;
            }
            final var walked = rewrite.walk(item.expression());
            if (!(walked instanceof Ok<Expression, ErrorDetails>(var value))) {
                return walked.cast();
            }
            items.add(new Statement.Item(value, item.alias()));
        }
        final var from = new ArrayList<Relation>(select.from().size());
        for (final var relation : select.from()) {
            final var table = rewrite.table(relation);
            if (!(table instanceof Ok<Relation, ErrorDetails>(var value))) {
                return table.cast();
            }
            from.add(value);
        }
        final var where = rewrite.maybe(select.where());
        if (!(where instanceof Ok<Expression, ErrorDetails>(var condition))) {
            return where.cast();
        }
        final var groups = new ArrayList<Expression>(select.groups().size());
        for (final var group : select.groups()) {
            final var walked = rewrite.walk(group);
            if (!(walked instanceof Ok<Expression, ErrorDetails>(var value))) {
                return walked.cast();
            }
            groups.add(value);
        }
        final var having = rewrite.maybe(select.having());
        if (!(having instanceof Ok<Expression, ErrorDetails>(var test))) {
            return having.cast();
        }
        final var qualify = rewrite.maybe(select.qualify());
        if (!(qualify instanceof Ok<Expression, ErrorDetails>(var filter))) {
            return qualify.cast();
        }
        final var orders = new ArrayList<Statement.Order>(select.orders().size());
        for (final var order : select.orders()) {
            final var walked = rewrite.walk(order.expression());
            if (!(walked instanceof Ok<Expression, ErrorDetails>(var value))) {
                return walked.cast();
            }
            orders.add(new Statement.Order(value, order.ascending(), order.nullsFirst()));
        }
        // A set operand is a query of its own beside this one.
        final var operations = new ArrayList<Statement.Operation>(select.operations().size());
        for (final var operation : select.operations()) {
            final var nested = rewrite.nested(operation.select(), scopes);
            if (!(nested instanceof Ok<Statement.Select, ErrorDetails>(var value))) {
                return nested.cast();
            }
            operations.add(new Statement.Operation(operation.type(), value, operation.byName()));
        }
        if (!rewrite.changed) {
            return Result.ok(select);
        }
        return Result.ok(new Statement.Select(select.distinct(), items, from, condition, groups, test, orders,
                select.limit(), select.offset(), select.percent(), operations, select.ctes(), select.windows(),
                filter, select.distinctOn()));
    }

    /**
     * {@code left} joined with the LATERAL subquery {@code node}, whose {@code correlated} form reads the left side's
     * columns from D, by {@code type} and {@code on}. {@code again} plans the left side afresh, for D.
     *
     * @param left       the plan of the FROM entries before it
     * @param again      the left side planned again
     * @param node       the derived table
     * @param correlated its correlated form
     * @param type       the join, inner or LEFT
     * @param on         the ON condition; null for none
     * @return the join, or an Err: LIMIT past {@link #MOST} LATERAL joins, UNSUPPORTED for a form not decorrelated
     */
    Result<LogicalPlan, ErrorDetails> lateral(final LogicalPlan left,
                                              final Supplier<Result<LogicalPlan, ErrorDetails>> again, final Relation.Derived node,
                                              final Correlated correlated, final LogicalPlan.Join.Type type, final Expression on) {
        final var query = correlated.query();
        final var outers = correlated.outers();
        final var scope = correlated.scope();
        if (++count > MOST) {
            return Result.fail(Kind.LIMIT, "A statement plans at most " + MOST + " LATERAL joins, and each plans the "
                    + "FROM entries before it again: chain fewer LATERAL subqueries");
        }
        if (type != LogicalPlan.Join.Type.INNER && type != LogicalPlan.Join.Type.LEFT) {
            return Result.fail(Kind.UNSUPPORTED, "A LATERAL subquery is joined by an inner or a LEFT join, not "
                    + type.name());
        }
        if (!query.operations().isEmpty()) {
            return unsupported("a set operation");
        }
        if (query.percent()) {
            return unsupported("a LIMIT percentage");
        }
        if (!query.windows().isEmpty() || query.qualify() != null
                || query.items().stream().anyMatch(item -> LogicalPlanBuilder.windowed(item.expression()))) {
            return unsupported("a window function");
        }
        final var aggregate = !query.groups().isEmpty() || query.having() != null
                || query.items().stream().anyMatch(item -> LogicalPlanBuilder.aggregate(item.expression()));
        final var global = aggregate && query.groups().isEmpty();
        if (global && query.having() != null) {
            return unsupported("HAVING without GROUP BY");
        }
        final var limited = query.limit() != null || query.offset() != null;
        if (global && limited) {
            return unsupported("LIMIT over an aggregate without GROUP BY");
        }

        // D: the distinct left values the subquery reads, under the scope.
        final var table = "\u0000" + scope;
        builder.inject(table, () -> again.get().map(plan -> {
            final var columns = new ArrayList<LogicalExpression>(outers.size());
            final var keys = new ArrayList<String>(outers.size());
            for (var i = 0; i < outers.size(); i++) {
                final var field = outers.get(i);
                columns.add(new LogicalExpression.Column(field.name(), field.qualifier(), field.type(),
                        field.nullable()));
                keys.add(key(i));
            }
            return new LogicalPlan.Alias(scope, new LogicalPlan.Distinct(new LogicalPlan.Projection(plan, columns,
                    keys)));
        }));
        final var keys = new ArrayList<Expression>(outers.size());
        for (var i = 0; i < outers.size(); i++) {
            keys.add(new Expression.Column(scope, key(i), true));
        }
        final var d = new Relation.Named(table, null, false, List.of());

        // The subquery over D: D first, so the ON of a join inside reads it.
        final List<Relation> from;
        if (query.from().isEmpty()) {
            from = List.of(d);
        } else if (query.from().getFirst() instanceof Relation.Joined(Relation left1, List<Relation.Join> joins1)) {
            final var joins = new ArrayList<Relation.Join>();
            joins.add(new Relation.Join(Relation.Join.Type.CROSS, left1, null, false));
            joins.addAll(joins1);
            final var entries = new ArrayList<Relation>();
            entries.add(new Relation.Joined(d, joins));
            entries.addAll(query.from().subList(1, query.from().size()));
            from = entries;
        } else {
            final var entries = new ArrayList<Relation>();
            entries.add(d);
            entries.addAll(query.from());
            from = entries;
        }
        // LIMIT and OFFSET count per D row: each ORDER BY key is carried out, a select alias by its name, for a
        // ROW_NUMBER over the result.
        final var numbered = "\u0000q";
        final var orders = new ArrayList<Statement.Order>();
        final var carried = new ArrayList<Statement.Item>();
        if (limited) {
            for (final var item : query.orders()) {
                final var named = item.expression() instanceof Expression.Column(var qualifier, var column, var _)
                        && qualifier == null && query.items().stream().anyMatch(each -> column.equals(each.alias()))
                        ? column : null;
                final var name = named != null ? named : "\u0000order" + carried.size();
                if (named == null) {
                    carried.add(new Statement.Item(item.expression(), name));
                }
                orders.add(new Statement.Order(new Expression.Column(numbered, name, true), item.ascending(),
                        item.nullsFirst()));
            }
        }
        final var found = "\u0000found";
        final var items = new ArrayList<>(query.items());
        for (var i = 0; i < outers.size(); i++) {
            items.add(new Statement.Item(keys.get(i), key(i)));
        }
        items.addAll(carried);
        if (global) {
            items.add(new Statement.Item(new Expression.Literal(true), found));
        }
        final var groups = new ArrayList<Expression>();
        if (aggregate) {
            groups.addAll(query.groups());
            groups.addAll(keys);
        }
        var body = new Statement.Select(query.distinct(), items, from, query.where(), groups, query.having(),
                List.of(), null, null, false, List.of(), query.ctes(), Map.of(), null);
        if (global) {
            // Each D row has one row, a missing group the subquery's value over no rows: COUNT 0 and any other
            // aggregate NULL.
            final var group = "\u0000g";
            final var list = new ArrayList<Statement.Item>();
            for (final var item : query.items()) {
                final var name = item.alias() != null ? item.alias() : LogicalPlanBuilder.name(item.expression());
                list.add(new Statement.Item(new Expression.Case(null, List.of(new Expression.Case.When(
                        new Expression.Column(group, found, true), new Expression.Column(group, name, true))),
                        Subqueries.empty(item.expression())), name));
            }
            Expression condition = null;
            for (var i = 0; i < outers.size(); i++) {
                list.add(new Statement.Item(keys.get(i), key(i)));
                final Expression match = new Expression.Binary(keys.get(i), Expression.Binary.Operator.NOTDISTINCT,
                        new Expression.Column(group, key(i), true));
                condition = condition == null ? match
                        : new Expression.Binary(condition, Expression.Binary.Operator.AND, match);
            }
            body = new Statement.Select(false, list, List.of(new Relation.Joined(d, List.of(new Relation.Join(
                    Relation.Join.Type.LEFT, new Relation.Derived(body, group, List.of(), false),
                    new Condition.On(condition), false)))), null, List.of(), null, List.of(), null, null, false,
                    List.of(), List.of(), Map.of(), null);
        } else if (limited) {
            final var skipped = builder.count(query.offset(), "OFFSET");
            if (!(skipped instanceof Ok<Number, ErrorDetails>(var skip))) {
                return skipped.cast();
            }
            final var counted = builder.count(query.limit(), "LIMIT");
            if (!(counted instanceof Ok<Number, ErrorDetails>(var limit))) {
                return counted.cast();
            }
            final var offset = skip == null ? 0L : skip.longValue();
            final var partitions = new ArrayList<Expression>(outers.size());
            final var list = new ArrayList<Statement.Item>();
            list.add(new Statement.Item(new Expression.Star(), null));
            for (var i = 0; i < outers.size(); i++) {
                final var column = new Expression.Column(numbered, key(i), true);
                partitions.add(column);
                list.add(new Statement.Item(column, key(i)));
            }
            final var number = new Expression.Call("ROW_NUMBER", List.of(), false, null, List.of(),
                    new Expression.Window(null, partitions, orders, null));
            Expression qualify = null;
            if (offset > 0) {
                qualify = new Expression.Binary(number, Expression.Binary.Operator.GREATER,
                        new Expression.Literal(offset));
            }
            if (limit != null) {
                final Expression most = new Expression.Binary(number, Expression.Binary.Operator.LESSEQUAL,
                        new Expression.Literal(offset + limit.longValue()));
                qualify = qualify == null ? most : new Expression.Binary(qualify, Expression.Binary.Operator.AND,
                        most);
            }
            body = new Statement.Select(false, list, List.of(new Relation.Derived(body, numbered, List.of(), false)),
                    null, List.of(), null, List.of(), null, null, false, List.of(), List.of(), Map.of(), qualify);
        }
        final var planned = builder.select(body).then(plan -> LogicalPlanBuilder.renamed(new LogicalPlan.Alias(
                node.alias(), plan), node.columns(), node.alias()));
        if (!(planned instanceof Ok<LogicalPlan, ErrorDetails>(var right))) {
            return planned;
        }
        LogicalExpression condition = null;
        for (var i = 0; i < outers.size(); i++) {
            final var field = outers.get(i);
            final LogicalExpression match = new LogicalExpression.Binary(new LogicalExpression.Column(field.name(),
                    field.qualifier(), field.type(), field.nullable()), BinaryOperator.NOTDISTINCT,
                    new LogicalExpression.Column(key(i), node.alias(), field.type(), true));
            condition = condition == null ? match : new LogicalExpression.Binary(condition, BinaryOperator.AND, match);
        }
        if (on != null) {
            final var fields = new ArrayList<Field>(LogicalPlanBuilder.qualified(left));
            fields.addAll(LogicalPlanBuilder.qualified(right));
            final var converted = builder.canonical(on, fields).then(builder::convert);
            if (!(converted instanceof Ok<LogicalExpression, ErrorDetails>(var value))) {
                return converted.cast();
            }
            condition = new LogicalExpression.Binary(condition, BinaryOperator.AND, value);
        }
        return Result.ok(new LogicalPlan.Join(left, right, type, condition, null, null));
    }

    /**
     * A LATERAL subquery with each column it reads from the left side rewritten to a key of {@code scope}, and those
     * columns, key {@code i} reading {@code outers[i]}.
     *
     * @param query  the rewritten subquery
     * @param outers the left side's columns it reads
     * @param scope  the qualifier of D
     */
    record Correlated(Statement.Select query, List<Field> outers, String scope) {
    }

    /**
     * The names a query's own FROM makes visible: its qualifiers in lower case, its column names and aliases.
     */
    private record Scope(Set<String> qualifiers, List<String> names) {
    }

    /**
     * One rewrite of {@link #rewritten}, which records whether it changed anything.
     */
    private final class Rewrite {

        private final List<Scope> inner;
        private final List<Scope> around;
        private final List<Field> left;
        private final List<Field> outers;
        private final String scope;
        private boolean changed;

        Rewrite(final List<Scope> inner, final List<Scope> around, final List<Field> left, final List<Field> outers,
                final String scope) {
            this.inner = inner;
            this.around = around;
            this.left = left;
            this.outers = outers;
            this.scope = scope;
        }

        private boolean visible(final Expression.Column column) {
            for (final var each : inner) {
                if (column.table() != null ? each.qualifiers().contains(column.table().toLowerCase(Locale.ROOT))
                        : each.names().stream().anyMatch(name -> names(column, name))) {
                    return true;
                }
            }
            return false;
        }

        private Expression column(final Expression.Column column) {
            if (visible(column)) {
                return column;
            }
            final var matches = new ArrayList<Field>();
            for (final var field : left) {
                // A key of an enclosing LATERAL's D, which only the planner writes, matches as written: a derived
                // table inside the LATERAL that reads the left side then becomes a LATERAL over D.
                final var key = field.name().startsWith("\u0000") && field.name().equals(column.name())
                        && field.qualifier() != null && field.qualifier().equals(column.table());
                if ((key || !hidden(field)) && names(column, field.name()) && (column.table() == null
                        || field.qualifier() != null && field.qualifier().equalsIgnoreCase(column.table()))) {
                    matches.add(field);
                }
            }
            if (matches.size() != 1) {
                return column;
            }
            changed = true;
            final var field = matches.getFirst();
            var index = -1;
            for (var i = 0; i < outers.size() && index < 0; i++) {
                final var outer = outers.get(i);
                if (Objects.equals(outer.qualifier(), field.qualifier())
                        && outer.name().equals(field.name())) {
                    index = i;
                }
            }
            if (index < 0) {
                index = outers.size();
                outers.add(field);
            }
            return new Expression.Column(scope, key(index), true);
        }

        Result<Statement.Select, ErrorDetails> nested(final Statement.Select select, final List<Scope> scopes) {
            return rewritten(select, scopes, left, outers, scope).peek(result -> {
                if (result != select) {
                    changed = true;
                }
            });
        }

        Result<Expression, ErrorDetails> walk(final Expression expression) {
            return switch (expression) {
                case Expression.Column column -> Result.ok(column(column));
                case Expression.Subquery(var select) -> nested(select, inner).map(Expression.Subquery::new);
                case Expression.Exists(var select, var negated) -> nested(select, inner)
                        .map(query -> new Expression.Exists(query, negated));
                case Expression.In(var operand, var values, var select, var negated) when select != null ->
                        walk(operand).then(value -> nested(select, inner)
                                .map(query -> new Expression.In(value, values, query, negated)));
                case Expression.Quantified(var operand, var operator, var all, var select) -> walk(operand)
                        .then(value -> nested(select, inner)
                                .map(query -> new Expression.Quantified(value, operator, all, query)));
                default -> Subqueries.rebuild(expression, this::walk);
            };
        }

        Result<Expression, ErrorDetails> maybe(final Expression expression) {
            return expression == null ? Result.ok(null) : walk(expression);
        }

        Result<Relation, ErrorDetails> table(final Relation relation) {
            return switch (relation) {
                // A derived table sees the scopes around this query, not its siblings: one that reads the left side
                // becomes a LATERAL over D.
                case Relation.Derived derived -> nested(derived.select(), around).map(query ->
                        new Relation.Derived(query, derived.alias(), derived.columns(), derived.lateral()));
                case Relation.Joined joined -> {
                    final var first = table(joined.left());
                    if (!(first instanceof Ok<Relation, ErrorDetails>(var head))) {
                        yield first;
                    }
                    final var joins = new ArrayList<Relation.Join>(joined.joins().size());
                    for (final var join : joined.joins()) {
                        final var right = table(join.right());
                        if (!(right instanceof Ok<Relation, ErrorDetails>(var side))) {
                            yield right;
                        }
                        var condition = join.condition();
                        if (condition instanceof Condition.On(var on)) {
                            final var walked = walk(on);
                            if (!(walked instanceof Ok<Expression, ErrorDetails>(var value))) {
                                yield walked.cast();
                            }
                            condition = new Condition.On(value);
                        }
                        joins.add(new Relation.Join(join.type(), side, condition, join.natural()));
                    }
                    yield Result.ok(new Relation.Joined(head, joins));
                }
                default -> Result.ok(relation);
            };
        }
    }
}

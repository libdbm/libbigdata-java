package org.libdbm.bigdata.sql.internal.planner;

import org.libdbm.bigdata.core.*;
import org.libdbm.bigdata.sql.internal.BinaryOperator;
import org.libdbm.bigdata.sql.internal.expression.Functions;
import org.libdbm.bigdata.sql.internal.logical.LogicalExpression;
import org.libdbm.bigdata.sql.internal.logical.LogicalPlan;
import org.libdbm.bigdata.sql.parser.Condition;
import org.libdbm.bigdata.sql.parser.Expression;
import org.libdbm.bigdata.sql.parser.Relation;
import org.libdbm.bigdata.sql.parser.Statement;

import java.util.*;
import java.util.function.Function;

/**
 * Subqueries in expressions. A top-level WHERE conjunct {@code column [NOT] IN (SELECT ...)} or a correlated
 * {@code [NOT] EXISTS (...)} becomes a semi or anti join; every other IN, ANY, ALL and correlated EXISTS in WHERE,
 * HAVING, the SELECT list and an aggregate's argument is read from the mark column of a {@link LogicalPlan.Mark}, and
 * one anywhere else is refused.
 *
 * <p>An uncorrelated scalar subquery or EXISTS is the value it gave when it ran before planning ({@link Constants}); a
 * correlated scalar one is a LEFT join of its groups by its correlation columns, and a correlated EXISTS a semi join or
 * a mark.
 */
public final class Subqueries {

    // The messages, which name IN for EXISTS too.
    private static final String PLAIN = " is only supported over a plain SELECT (no GROUP BY / DISTINCT / aggregate "
            + "/ set operation / LIMIT / window function / QUALIFY)";

    // The message for a subquery a mark cannot read: in ORDER BY, GROUP BY or a join condition.
    private static final String PLACED = "A subquery is supported in WHERE, HAVING and the SELECT list, not here "
            + "(ORDER BY, GROUP BY, a JOIN condition)";

    private final LogicalPlanBuilder builder;

    // Distinguishes the synthetic columns of nested subquery joins so two never collide.
    private int count;

    /**
     * The subqueries of {@code builder}'s statements.
     *
     * @param builder the builder that plans each subquery's SELECT
     */
    Subqueries(final LogicalPlanBuilder builder) {
        this.builder = Objects.requireNonNull(builder, "builder");
    }

    private static Expression and(final List<Expression> conjuncts) {
        var out = conjuncts.getFirst();
        for (final var conjunct : conjuncts.subList(1, conjuncts.size())) {
            out = new Expression.Binary(out, Expression.Binary.Operator.AND, conjunct);
        }
        return out;
    }

    /**
     * The {@code type} (semi or anti) join of {@code left} with {@code right} on {@code condition}, placed as low in
     * {@code left} as the outer columns the condition reads allow, as DuckDB's filter pushdown moves a semi join: it
     * filters the rows of the input that holds those columns, so it moves below a Filter, below an inner or cross join
     * to that side, a LEFT join to its left side, a RIGHT join to its right and another semi or anti join to its left;
     * never below a FULL join, the padded side of an outer join, a DataFrame join naming its sides, or a join both or
     * neither of whose sides hold every column it reads. A USING or NATURAL join is moved below as any other. Where it
     * cannot move below a join, it stays over {@code left}.
     */
    private static LogicalPlan placed(final LogicalPlan left, final LogicalPlan right,
                                      final LogicalPlan.Join.Type type, final LogicalExpression condition) {
        final var top = new LogicalPlan.Join(left, right, type, condition, null, null);
        // The outer columns the condition reads.
        final var inner = LogicalPlanBuilder.fields(right);
        final var reads = new ArrayList<LogicalExpression.Column>();
        if (condition != null) {
            Aggregation.replace(condition, part -> {
                if (part instanceof LogicalExpression.Column column && inner.stream()
                        .noneMatch(field -> field.name().equals(column.name())
                                && Objects.equals(field.qualifier(), column.table()))) {
                    reads.add(column);
                }
                return null;
            });
        }
        if (reads.isEmpty()) {
            return top;
        }
        final var lower = lower(left, reads, top);
        return lower == null ? top : lower;
    }

    /**
     * {@code plan} with the join {@code top} (over {@code plan}) moved below it to the input that holds every column
     * of {@code reads}, as low as it goes; null when it cannot move below {@code plan}.
     */
    private static LogicalPlan lower(final LogicalPlan plan, final List<LogicalExpression.Column> reads,
                                     final LogicalPlan.Join top) {
        return switch (plan) {
            case LogicalPlan.Filter filter -> {
                final var lower = lower(filter.input(), reads, top);
                yield lower == null ? null : new LogicalPlan.Filter(lower, filter.predicate());
            }
            case LogicalPlan.Join join when join.sides() == null -> {
                final var into = holds(join, true, reads);
                // A column both sides hold is not placed.
                if (into == holds(join, false, reads)) {
                    yield null;
                }
                final var type = join.type();
                final var down = type == LogicalPlan.Join.Type.INNER || type == LogicalPlan.Join.Type.CROSS
                        || (into ? type == LogicalPlan.Join.Type.LEFT || type.semi()
                        : type == LogicalPlan.Join.Type.RIGHT);
                if (!down) {
                    yield null;
                }
                final var side = into ? join.left() : join.right();
                final var placed = lower(side, reads, top);
                final var below = placed != null ? placed
                        : new LogicalPlan.Join(side, top.right(), top.type(), top.condition(), null, null);
                yield new LogicalPlan.Join(into ? below : join.left(), into ? join.right() : below, type,
                        join.condition(), join.using(), join.sides());
            }
            default -> null;
        };
    }

    /**
     * Whether every column of {@code reads} is a field of {@code join}'s {@code left} or right side. An unqualified
     * USING key reads the key the join merges: the left side's, the right's under a RIGHT join, and both sides' under a
     * FULL join (COALESCE).
     */
    private static boolean holds(final LogicalPlan.Join join, final boolean left,
                                 final List<LogicalExpression.Column> reads) {
        final var fields = LogicalPlanBuilder.fields(left ? join.left() : join.right());
        final var type = join.type();
        return reads.stream().allMatch(column -> column.table() == null && join.using() != null
                && join.using().stream().anyMatch(key -> key.equalsIgnoreCase(column.name()))
                ? left ? type != LogicalPlan.Join.Type.RIGHT
                : type == LogicalPlan.Join.Type.RIGHT || type == LogicalPlan.Join.Type.FULL
                : fields.stream().anyMatch(field -> field.name().equals(column.name())
                && (column.table() == null || column.table().equals(field.qualifier()))));
    }

    private static LogicalExpression both(final LogicalExpression a, final LogicalExpression b) {
        return a == null ? b : new LogicalExpression.Binary(a, BinaryOperator.AND, b);
    }

    /**
     * Whether EXISTS over {@code select} holds whatever its rows, when its form decides it (null when it does not), and
     * {@code select} with what cannot change whether it has a row removed. A LIMIT 0 has none, an aggregate without
     * GROUP BY or HAVING always one; DISTINCT, ORDER BY, a LIMIT above 0 and a GROUP BY without HAVING change only
     * which rows.
     */
    private static Existence existence(final Statement.Select select) {
        if (!select.operations().isEmpty() || select.having() != null || windowing(select)) {
            return new Existence(null, select);
        }
        if (select.limit() instanceof Expression.Literal(Long value) && value == 0 && !select.percent()) {
            return new Existence(false, select);
        }
        final var offset = select.offset();
        if (offset != null && !(offset instanceof Expression.Literal(var value) && (value == null
                || value instanceof Long number && number == 0))) {
            return new Existence(null, select);
        }
        if (select.groups().isEmpty()
                && select.items().stream().anyMatch(item -> LogicalPlanBuilder.aggregate(item.expression()))) {
            return new Existence(true, select);
        }
        return new Existence(null, new Statement.Select(false, List.of(new Statement.Item(new Expression.Literal(1L),
                null)), select.from(), select.where(), List.of(), null, List.of(), null, null, false, List.of(),
                select.ctes(), Map.of(), null));
    }

    /**
     * The values of an IN's operand: each of a row value, or the one value.
     */
    private static List<Expression> probes(final Expression operand) {
        return operand instanceof Expression.Row(var values) ? values : List.of(operand);
    }

    /**
     * Each comparison operator's negation.
     */
    private static Expression.Binary.Operator negation(final Expression.Binary.Operator operator) {
        return switch (operator) {
            case EQUAL -> Expression.Binary.Operator.UNEQUAL;
            case UNEQUAL -> Expression.Binary.Operator.EQUAL;
            case LESS -> Expression.Binary.Operator.GREATEREQUAL;
            case GREATER -> Expression.Binary.Operator.LESSEQUAL;
            case LESSEQUAL -> Expression.Binary.Operator.GREATER;
            case GREATEREQUAL -> Expression.Binary.Operator.LESS;
            default -> throw new IllegalArgumentException("Not a comparison: " + operator);
        };
    }

    /**
     * {@code expression} with each expression directly under it replaced by {@code walk}'s answer for it.
     * A subquery's body is not entered. Users: this class, and DML's UPDATE ... FROM.
     *
     * @param expression the expression
     * @param walk       the replacement of each part
     * @return the rebuilt expression, or the first Err of {@code walk}
     */
    public static Result<Expression, ErrorDetails> rebuild(final Expression expression,
                                                           final Function<Expression, Result<Expression, ErrorDetails>> walk) {
        return switch (expression) {
            case Expression.Binary(var left, var operator, var right) -> walk.apply(left)
                    .then(first -> walk.apply(right).map(second -> new Expression.Binary(first, operator, second)));
            case Expression.Unary(var operator, var operand) ->
                    walk.apply(operand).map(value -> new Expression.Unary(operator, value));
            case Expression.Cast(var operand, var type, var lenient) ->
                    walk.apply(operand).map(value -> new Expression.Cast(value, type, lenient));
            case Expression.Call call -> all(call.arguments(), walk).then(arguments -> (call.filter() == null
                    ? Result.<Expression, ErrorDetails>ok(null) : walk.apply(call.filter())).then(filter -> {
                final var orders = new ArrayList<Statement.Order>(call.orders().size());
                for (final var order : call.orders()) {
                    final var walked = walk.apply(order.expression());
                    if (!(walked instanceof Ok<Expression, ErrorDetails>(var value))) {
                        return walked;
                    }
                    orders.add(new Statement.Order(value, order.ascending(), order.nullsFirst()));
                }
                return window(call.window(), walk).map(window -> new Expression.Call(call.name(),
                        arguments, call.distinct(), filter, orders, window));
            }));
            case Expression.Case(var operand, var whens, var otherwise) -> (operand == null
                    ? Result.<Expression, ErrorDetails>ok(null) : walk.apply(operand)).then(subject -> {
                final var branches = new ArrayList<Expression.Case.When>(whens.size());
                for (final var when : whens) {
                    final var condition = walk.apply(when.condition());
                    if (!(condition instanceof Ok<Expression, ErrorDetails>(var test))) {
                        return condition;
                    }
                    final var result = walk.apply(when.result());
                    if (!(result instanceof Ok<Expression, ErrorDetails>(var value))) {
                        return result;
                    }
                    branches.add(new Expression.Case.When(test, value));
                }
                return (otherwise == null ? Result.<Expression, ErrorDetails>ok(null)
                        : walk.apply(otherwise)).map(fallback -> new Expression.Case(subject, branches,
                        fallback));
            });
            case Expression.In(var operand, var values, var select, var negated) -> walk.apply(operand)
                    .then(value -> all(values, walk).map(list -> new Expression.In(value, list, select, negated)));
            case Expression.Quantified(var operand, var operator, var all, var select) ->
                    walk.apply(operand).map(value -> new Expression.Quantified(value, operator, all, select));
            case Expression.Row(var values) -> all(values, walk).map(Expression.Row::new);
            case Expression.Columns(var table, var pattern, var exclude, var replace) -> {
                final var replaced = new ArrayList<Expression.Columns.Replace>(replace.size());
                for (final var each : replace) {
                    final var walked = walk.apply(each.expression());
                    if (!(walked instanceof Ok<Expression, ErrorDetails>(var value))) {
                        yield walked;
                    }
                    replaced.add(new Expression.Columns.Replace(value, each.name()));
                }
                yield Result.ok(new Expression.Columns(table, pattern, exclude, replaced));
            }
            default -> Result.ok(expression);
        };
    }

    /**
     * {@code window} with each of its expressions replaced by {@code walk}'s answer for it.
     *
     * @param window the window, or null
     * @param walk   the replacement of each expression
     * @return the window, null for none, or the first Err of {@code walk}
     */
    static Result<Expression.Window, ErrorDetails> window(final Expression.Window window,
                                                          final Function<Expression, Result<Expression, ErrorDetails>> walk) {
        if (window == null) {
            return Result.ok(null);
        }
        final var partitions = all(window.partitions(), walk);
        if (!(partitions instanceof Ok<List<Expression>, ErrorDetails>(var keys))) {
            return partitions.cast();
        }
        final var orders = new ArrayList<Statement.Order>(window.orders().size());
        for (final var order : window.orders()) {
            final var walked = walk.apply(order.expression());
            if (!(walked instanceof Ok<Expression, ErrorDetails>(var value))) {
                return walked.cast();
            }
            orders.add(new Statement.Order(value, order.ascending(), order.nullsFirst()));
        }
        final var frame = window.frame();
        if (frame == null) {
            return Result.ok(new Expression.Window(window.name(), keys, orders, null));
        }
        final var start = bound(frame.start(), walk);
        if (!(start instanceof Ok<Expression.Bound, ErrorDetails>(var low))) {
            return start.cast();
        }
        final var end = bound(frame.end(), walk);
        if (!(end instanceof Ok<Expression.Bound, ErrorDetails>(var high))) {
            return end.cast();
        }
        return Result.ok(new Expression.Window(window.name(), keys, orders, new Expression.Frame(frame.rows(), low,
                high)));
    }

    /**
     * {@code bound} with its offset replaced by {@code walk}'s answer for it.
     */
    private static Result<Expression.Bound, ErrorDetails> bound(final Expression.Bound bound,
                                                                final Function<Expression, Result<Expression, ErrorDetails>> walk) {
        return bound.offset() == null ? Result.ok(bound)
                : walk.apply(bound.offset()).map(offset -> new Expression.Bound(bound.kind(), offset));
    }

    private static Result<List<Expression>, ErrorDetails> all(final List<Expression> expressions,
                                                              final Function<Expression, Result<Expression, ErrorDetails>> walk) {
        final var out = new ArrayList<Expression>(expressions.size());
        for (final var expression : expressions) {
            final var walked = walk.apply(expression);
            if (!(walked instanceof Ok<Expression, ErrorDetails>(var value))) {
                return walked.cast();
            }
            out.add(value);
        }
        return Result.ok(out);
    }

    /**
     * The parsed column reading {@code key}, a join side's output, exactly.
     */
    private static Expression column(final LogicalExpression.Column key) {
        return new Expression.Column(key.table(), key.name(), true);
    }

    /**
     * {@code expression} over no rows: each aggregate in it replaced by its value for no rows, 0 for COUNT and NULL
     * for any other.
     *
     * @param expression the expression
     * @return it over no rows
     */
    static Expression empty(final Expression expression) {
        if (expression instanceof Expression.Call call && Functions.aggregate(call.name())) {
            return new Expression.Literal(call.name().equalsIgnoreCase("COUNT") ? 0L : null);
        }
        return rebuild(expression, part -> Result.ok(empty(part))).value();
    }

    /**
     * The correlated subquery rebuilt for its join: {@code items}, then each correlation's inner column, then each
     * mixed conjunct's inner column, each uniquely aliased so it cannot collide with the IN column when they are the
     * same column ({@code SELECT c.x ... WHERE c.x = o.x}), over its own conditions alone.
     */
    private static Statement.Select rebuilt(final Statement.Select select, final List<Statement.Item> items,
                                            final Split split) {
        final var list = new ArrayList<>(items);
        for (var i = 0; i < split.correlations().size(); i++) {
            list.add(new Statement.Item(split.correlations().get(i).inner(), "__corr" + i));
        }
        for (var i = 0; i < split.mixed().columns().size(); i++) {
            list.add(new Statement.Item(split.mixed().columns().get(i), "__res" + i));
        }
        final var where = split.local().isEmpty() ? null : and(split.local());
        return new Statement.Select(select.distinct(), list, select.from(), where, select.groups(), select.having(),
                List.of(), null, null, false, List.of(), select.ctes(), Map.of(), null);
    }

    /**
     * {@code plan} when it has {@code count} columns besides its {@code extra} correlation columns; otherwise INVALID,
     * with the message for an IN.
     */
    private static Result<LogicalPlan, ErrorDetails> width(final LogicalPlan plan, final int extra,
                                                           final int count) {
        final var columns = fields(plan).size() - extra;
        if (columns != count) {
            return Result.fail(Kind.INVALID, "IN (SELECT …) must return exactly " + count + " column"
                    + (count == 1 ? "" : "s") + ", got " + columns);
        }
        return Result.ok(plan);
    }

    /**
     * The output fields of a subquery's plan, read below its sort, limit and DISTINCT, which keep its columns.
     */
    private static List<Field> fields(final LogicalPlan plan) {
        return switch (plan) {
            case LogicalPlan.Sort sort -> fields(sort.input());
            case LogicalPlan.Limit limit -> fields(limit.input());
            case LogicalPlan.Distinct distinct -> fields(distinct.input());
            default -> LogicalPlanBuilder.fields(plan);
        };
    }

    /**
     * Whether {@code select} has no grouping, aggregate, DISTINCT, set operation or paging.
     */
    private static boolean plain(final Statement.Select select) {
        return select.groups().isEmpty() && select.having() == null && !select.distinct()
                && select.operations().isEmpty() && select.limit() == null && select.offset() == null
                && !windowing(select)
                && select.items().stream().noneMatch(item -> LogicalPlanBuilder.aggregate(item.expression()));
    }

    /**
     * Whether {@code select} has a window function or a QUALIFY, which a correlated body cannot keep when it is
     * rewritten into a join, as the window would run over every outer row's rows at once.
     */
    private static boolean windowing(final Statement.Select select) {
        return select.qualify() != null || !select.windows().isEmpty()
                || select.items().stream().anyMatch(item -> LogicalPlanBuilder.windowed(item.expression()))
                || select.orders().stream().anyMatch(order -> LogicalPlanBuilder.windowed(order.expression()));
    }

    /**
     * Whether {@code select} has no grouping: over no rows it gives none, so a condition on the outer row alone can
     * move out of its WHERE.
     */
    private static boolean ungrouped(final Statement.Select select) {
        return select.groups().isEmpty() && select.having() == null
                && select.items().stream().noneMatch(item -> LogicalPlanBuilder.aggregate(item.expression()));
    }

    /**
     * {@code select}'s WHERE split into correlation equalities, mixed outer conditions and its own conditions, and,
     * when {@code hoist}, the conditions on the outer row alone, which a semi join leaves to the outer WHERE.
     */
    private static Split split(final Statement.Select select, final Set<String> scope, final boolean hoist) {
        final var correlations = new ArrayList<Correlation>();
        final var local = new ArrayList<Expression>();
        final var hoisted = new ArrayList<Expression>();
        if (select.where() != null) {
            for (final var conjunct : LogicalPlanBuilder.conjuncts(select.where())) {
                final var correlation = correlation(conjunct, scope);
                if (correlation != null) {
                    correlations.add(correlation);
                } else if (hoist && only(conjunct, scope)) {
                    hoisted.add(conjunct);
                } else {
                    local.add(conjunct);
                }
            }
        }
        final var mixed = mixed(local, scope);
        return new Split(List.copyOf(correlations), List.copyOf(local), mixed, List.copyOf(hoisted));
    }

    /**
     * Whether every column {@code conjunct} reads (outside its own subqueries) is qualified by a table outside
     * {@code scope}, and it reads one: a condition on the outer row alone.
     */
    private static boolean only(final Expression conjunct, final Set<String> scope) {
        var found = false;
        final var pending = new ArrayList<Expression>();
        pending.add(conjunct);
        while (!pending.isEmpty()) {
            final var next = pending.removeLast();
            if (next instanceof Expression.Column column) {
                if (column.table() == null || inside(column.table(), scope)) {
                    return false;
                }
                found = true;
            }
            pending.addAll(children(next));
        }
        return found;
    }

    /**
     * Moves out of {@code local} the conjuncts that reference an outer column, and returns them with the inner columns
     * they read (an unqualified one counts as inner, as PostgreSQL's innermost-scope rule has it).
     */
    private static Mixed mixed(final List<Expression> local, final Set<String> scope) {
        final var conjuncts = new ArrayList<Expression>();
        final var columns = new ArrayList<Expression.Column>();
        for (final var conjunct : List.copyOf(local)) {
            final var used = new LinkedHashSet<String>();
            qualifiers(conjunct, used);
            used.removeIf(qualifier -> inside(qualifier, scope));
            if (used.isEmpty()) {
                continue;
            }
            local.remove(conjunct);
            conjuncts.add(conjunct);
            collect(conjunct, scope, columns);
        }
        return new Mixed(List.copyOf(conjuncts), List.copyOf(columns));
    }

    // The inner columns of expression, each once, in order.
    private static void collect(final Expression expression, final Set<String> scope,
                                final List<Expression.Column> columns) {
        switch (expression) {
            case Expression.Column column -> {
                if ((column.table() == null || inside(column.table(), scope)) && !columns.contains(column)) {
                    columns.add(column);
                }
            }
            case Expression.Binary(var left, var _, var right) -> {
                collect(left, scope, columns);
                collect(right, scope, columns);
            }
            case Expression.Unary(var _, var operand) -> collect(operand, scope, columns);
            case Expression.Call call -> {
                call.arguments().forEach(argument -> collect(argument, scope, columns));
                if (call.window() != null) {
                    call.window().expressions().forEach(part -> collect(part, scope, columns));
                }
            }
            case Expression.Cast(var operand, var _, var _) -> collect(operand, scope, columns);
            case Expression.Case(var operand, var whens, var otherwise) -> {
                if (operand != null) {
                    collect(operand, scope, columns);
                }
                for (final var when : whens) {
                    collect(when.condition(), scope, columns);
                    collect(when.result(), scope, columns);
                }
                if (otherwise != null) {
                    collect(otherwise, scope, columns);
                }
            }
            // An inner column inside an IN list; a subquery is a scope of its own.
            case Expression.In(var operand, var values, var select, var _) when select == null -> {
                collect(operand, scope, columns);
                values.forEach(value -> collect(value, scope, columns));
            }
            case Expression.Row(var values) -> values.forEach(value -> collect(value, scope, columns));
            default -> {
            }
        }
    }

    /**
     * {@code conjunct} as {@code inner = outer} (or {@code outer = inner}): a plain column equality relating one of
     * the subquery's own columns to an outer one, whose qualifier is not in {@code scope}. An unqualified column
     * counts as inner. Null for anything else.
     */
    private static Correlation correlation(final Expression conjunct, final Set<String> scope) {
        if (!(conjunct instanceof Expression.Binary(var a, var operator, var b))
                || operator != Expression.Binary.Operator.EQUAL || !(a instanceof Expression.Column first)
                || !(b instanceof Expression.Column second)) {
            return null;
        }
        final var firstOuter = first.table() != null && !inside(first.table(), scope);
        final var secondOuter = second.table() != null && !inside(second.table(), scope);
        if (firstOuter && !secondOuter) {
            return new Correlation(first, second);
        }
        if (secondOuter && !firstOuter) {
            return new Correlation(second, first);
        }
        return null; // both inner, both outer
    }

    /**
     * Fail when the correlated {@code construct} over {@code select} reads a table outside its own scope anywhere but a
     * top-level {@code inner = outer} equality of its WHERE (whose other conjuncts are {@code local}): in another
     * clause, a join condition, a derived table or a nested subquery. The subquery is planned on its own, where such a
     * reference cannot bind, so this says why rather than reporting an unknown column.
     */
    private static Result<Void, ErrorDetails> outer(final Statement.Select select, final List<Expression> local,
                                                    final Set<String> scope, final String construct) {
        final var used = free(new Statement.Select(select.distinct(), select.items(), select.from(),
                local.isEmpty() ? null : and(local), select.groups(), select.having(), select.orders(),
                select.limit(), select.offset(), select.percent(), select.operations(), select.ctes(),
                select.windows(), select.qualify(), select.distinctOn()));
        used.removeAll(scope);
        if (!used.isEmpty()) {
            return Result.fail(Kind.UNSUPPORTED, "a correlated " + construct + " supports only top-level `inner = "
                    + "outer` equalities in its WHERE; " + String.join(", ", used) + " is referenced elsewhere (in "
                    + "another clause, a join condition, a derived table or a nested subquery)");
        }
        return Result.ok(null);
    }

    /**
     * The table qualifiers {@code select} reads, in lower case, that none of its own scopes make visible: in its
     * clauses, its join conditions, its derived tables, its set-operation branches, its nested subqueries and its own
     * WITH bodies, each nested scope less the tables it names itself.
     */
    private static Set<String> free(final Statement.Select select) {
        final var used = new LinkedHashSet<String>();
        select.from().forEach(relation -> free(relation, used));
        final var expressions = new ArrayList<Expression>();
        if (select.where() != null) {
            expressions.add(select.where());
        }
        if (select.having() != null) {
            expressions.add(select.having());
        }
        if (select.qualify() != null) {
            expressions.add(select.qualify());
        }
        select.items().forEach(item -> expressions.add(item.expression()));
        expressions.addAll(select.groups());
        select.orders().forEach(order -> expressions.add(order.expression()));
        expressions.forEach(expression -> read(expression, used));
        select.operations().forEach(operation -> used.addAll(free(operation.select())));
        select.ctes().forEach(cte -> used.addAll(free(cte.select())));
        used.removeAll(scope(select.from()));
        select.ctes().forEach(cte -> used.remove(cte.name().toLowerCase(Locale.ROOT)));
        return used;
    }

    /**
     * Adds to {@code used} the free qualifiers of {@code relation}'s derived tables and join conditions.
     */
    private static void free(final Relation relation, final Set<String> used) {
        switch (relation) {
            case Relation.Derived derived -> used.addAll(free(derived.select()));
            case Relation.Sampled sampled -> free(sampled.table(), used);
            case Relation.Joined joined -> {
                free(joined.left(), used);
                for (final var join : joined.joins()) {
                    free(join.right(), used);
                    if (join.condition() instanceof Condition.On(var expression)) {
                        read(expression, used);
                    }
                }
            }
            default -> {
            }
        }
    }

    /**
     * Whether {@code expression} reads only columns of {@code fields}: each qualifier it reads, its nested subqueries'
     * free ones included, is one of theirs, and each bare name it reads outside its subqueries is one of their names.
     * A mark of it can then be joined onto the plan of those fields alone.
     *
     * @param expression the expression
     * @param fields     the fields of one side, each with its qualifier
     * @return whether it reads that side alone
     */
    static boolean within(final Expression expression, final List<Field> fields) {
        final var used = new LinkedHashSet<String>();
        read(expression, used);
        final var qualifiers = new HashSet<String>();
        final var names = new HashSet<String>();
        for (final var field : fields) {
            if (field.qualifier() != null) {
                qualifiers.add(field.qualifier().toLowerCase(Locale.ROOT));
            }
            names.add(field.name());
        }
        if (!qualifiers.containsAll(used)) {
            return false;
        }
        final var pending = new ArrayList<Expression>();
        pending.add(expression);
        while (!pending.isEmpty()) {
            final var next = pending.removeLast();
            if (next instanceof Expression.Column column && column.table() == null && !names.contains(column.name())) {
                return false;
            }
            pending.addAll(children(next));
        }
        return true;
    }

    /**
     * Adds to {@code used} the qualifiers {@code expression} reads and the free ones of its nested subqueries.
     */
    private static void read(final Expression expression, final Set<String> used) {
        qualifiers(expression, used);
        nested(expression, used);
    }

    /**
     * Adds to {@code out} the free qualifiers ({@link #free}) of every subquery nested in {@code expression}.
     */
    private static void nested(final Expression expression, final Set<String> out) {
        switch (expression) {
            case Expression.Exists(var select, var _) -> out.addAll(free(select));
            case Expression.Subquery(var select) -> out.addAll(free(select));
            case Expression.Quantified quantified -> out.addAll(free(quantified.select()));
            case Expression.In(var _, var _, var select, var _) when select != null -> out.addAll(free(select));
            default -> {
            }
        }
        children(expression).forEach(child -> nested(child, out));
    }

    /**
     * Whether {@code qualifier}, in any case, is one of {@code scope}'s, which are in lower case.
     */
    private static boolean inside(final String qualifier, final Set<String> scope) {
        return scope.contains(qualifier.toLowerCase(Locale.ROOT));
    }

    /**
     * The qualifiers a FROM makes visible to its own scope, in lower case, as an unquoted qualifier matches in any
     * case.
     *
     * @param from the FROM entries
     * @return the qualifiers, in lower case
     */
    static Set<String> scope(final List<Relation> from) {
        final var out = new LinkedHashSet<String>();
        from.forEach(relation -> scope(relation, out));
        return out;
    }

    private static void scope(final Relation relation, final Set<String> out) {
        switch (relation) {
            case Relation.Named named -> out.add(LogicalPlanBuilder.qualifier(named).toLowerCase(Locale.ROOT));
            case Relation.Derived derived -> out.add(derived.alias().toLowerCase(Locale.ROOT));
            case Relation.Sampled sampled -> scope(sampled.table(), out);
            case Relation.Values values -> {
                if (values.alias() != null) {
                    out.add(values.alias().toLowerCase(Locale.ROOT));
                }
            }
            case Relation.Joined joined -> {
                scope(joined.left(), out);
                joined.joins().forEach(join -> scope(join.right(), out));
            }
        }
    }

    /**
     * The table qualifiers the column references of {@code expression} use, in lower case, without descending into a
     * nested subquery, a scope of its own.
     */
    private static void qualifiers(final Expression expression, final Set<String> out) {
        if (expression instanceof Expression.Column column && column.table() != null) {
            out.add(column.table().toLowerCase(Locale.ROOT));
        }
        children(expression).forEach(child -> qualifiers(child, out));
    }

    /**
     * The expressions directly under {@code expression}, a subquery's body not among them.
     * Users: this class and DML's subqueries, run before the statement.
     *
     * @param expression the expression
     * @return its direct parts, in order
     */
    public static List<Expression> children(final Expression expression) {
        final var out = new ArrayList<Expression>();
        switch (expression) {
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
            case Expression.Cast(var operand, var _, var _) -> out.add(operand);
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
            case Expression.In(var operand, var values, var _, var _) -> {
                out.add(operand);
                out.addAll(values);
            }
            case Expression.Quantified quantified -> out.add(quantified.operand());
            case Expression.Row(var values) -> out.addAll(values);
            default -> {
            }
        }
        return out;
    }

    /**
     * WHERE. An aggregate cannot be computed before grouping. Each top-level conjunct that is an IN or EXISTS subquery
     * that can be decorrelated becomes a semi or anti join; the rest stay one filter. A conjunct holding any other IN
     * or correlated EXISTS (under OR or NOT, an IN whose value is not a column, a correlated NOT IN) reads a mark,
     * computed for the rows the other conjuncts keep, in a filter of its own. A semi join hoists the conjuncts of its
     * subquery that read only this query's columns, which are planned here in turn.
     *
     * @param plan  the plan the WHERE filters
     * @param where the WHERE condition
     * @return the plan, or an Err as conversion and the subqueries' plans give
     */
    Result<LogicalPlan, ErrorDetails> where(final LogicalPlan plan, final Expression where) {
        if (LogicalPlanBuilder.aggregate(where)) {
            return Result.fail(Kind.INVALID, "An aggregate function is not allowed in WHERE; use HAVING");
        }
        final var residual = new ArrayList<Expression>();
        final var marked = new ArrayList<Expression>();
        var result = plan;
        final var pending = new ArrayList<>(LogicalPlanBuilder.conjuncts(where));
        for (var i = 0; i < pending.size(); i++) {
            final var conjunct = pending.get(i);
            var joined = in(conjunct, result);
            if (joined instanceof Ok<Optional<Joined>, ErrorDetails>(var value) && value.isEmpty()) {
                joined = exists(conjunct, result);
            }
            if (!(joined instanceof Ok<Optional<Joined>, ErrorDetails>(var value))) {
                return joined.cast();
            }
            if (value.isPresent()) {
                result = value.get().plan();
                pending.addAll(value.get().hoisted());
            } else if (marks(conjunct)) {
                marked.add(conjunct);
            } else {
                residual.add(conjunct);
            }
        }
        if (!residual.isEmpty()) {
            final var converted = builder.converter().convert(and(residual));
            if (!(converted instanceof Ok<LogicalExpression, ErrorDetails>(var value))) {
                return converted.cast();
            }
            result = new LogicalPlan.Filter(result, value);
        }
        if (marked.isEmpty()) {
            return Result.ok(result);
        }
        return marked(result, and(marked)).then(joined -> builder.converter().convert(joined.expression())
                .map(value -> new LogicalPlan.Filter(joined.plan(), value)));
    }

    /**
     * A top-level {@code column [NOT] IN (SELECT ...)} as a SEMI (IN) or null-aware anti (NOT IN) join with the
     * subquery as the build side. An uncorrelated subquery joins on {@code column =
     * <its column>}; a correlated one is decorrelated, each {@code inner = outer} equality of its WHERE an extra key
     * and each other condition relating the two a residual. Empty when {@code conjunct} is not such a predicate, so
     * it stays in the filter.
     *
     * <p>A correlated NOT IN is no anti join, since one anti join decides "the build has a null" for every row at
     * once, where {@code x NOT IN S} is UNKNOWN only when this row's own S holds a null: it is left to a mark, which
     * decides it per row.
     */
    private Result<Optional<Joined>, ErrorDetails> in(final Expression conjunct, final LogicalPlan left) {
        if (!(conjunct instanceof Expression.In(var operand, var _, var select, var negated)) || select == null) {
            return Result.ok(Optional.empty());
        }
        // The IN columns: one, or each of a row value `(a, b) IN (SELECT ...)`.
        final var probes = probes(operand);
        if (probes.stream().anyMatch(probe -> !(probe instanceof Expression.Column))) {
            return Result.ok(Optional.empty());
        }
        // A row's NOT IN is NULL by position, which one anti join cannot say.
        if (probes.size() > 1 && negated) {
            return Result.ok(Optional.empty());
        }
        final var scope = scope(select.from());
        final var split = split(select, scope, !negated && ungrouped(select));
        final var mixed = split.mixed();
        final var correlated = !split.correlations().isEmpty() || !mixed.conjuncts().isEmpty();
        if (correlated && negated) {
            return Result.ok(Optional.empty());
        }
        // Aggregation, DISTINCT, set operations and paging over a correlated body change what "a matching row
        // exists" means per outer row.
        if (correlated && !plain(select)) {
            return Result.fail(Kind.UNSUPPORTED, "correlated IN (SELECT …)" + PLAIN);
        }
        final var outer = outer(select, split.local(), scope, "IN (SELECT …)");
        if (!outer.ok()) {
            return outer.cast();
        }
        final Result<LogicalPlan, ErrorDetails> built;
        if (!correlated) {
            // The subquery unchanged, so its GROUP BY, HAVING, LIMIT and set operations hold; only the conditions
            // hoisted out of its WHERE are gone.
            final var kept = split.hoisted().isEmpty() ? select : new Statement.Select(select.distinct(),
                    select.items(), select.from(), split.local().isEmpty() ? null : and(split.local()),
                    select.groups(), select.having(), select.orders(), select.limit(), select.offset(),
                    select.percent(), select.operations(), select.ctes(), select.windows(), select.qualify(),
                    select.distinctOn());
            built = builder.select(kept).then(plan -> width(plan, 0, probes.size()));
        } else {
            final var extra = split.correlations().size() + mixed.columns().size();
            built = builder.select(rebuilt(select, select.items(), split))
                    .then(plan -> width(plan, extra, probes.size()));
        }
        if (!(built instanceof Ok<LogicalPlan, ErrorDetails>(var plan))) {
            return built.cast();
        }
        // The first keys are the IN columns; the rest are the correlation columns.
        final var keys = new ArrayList<Expression>(probes);
        split.correlations().forEach(correlation -> keys.add(correlation.outer()));
        return join(left, plan, keys, negated ? LogicalPlan.Join.Type.ANTI_NULL_AWARE : LogicalPlan.Join.Type.SEMI,
                "in", mixed).map(joined -> Optional.of(new Joined(joined, split.hoisted())));
    }

    /**
     * A top-level {@code [NOT] EXISTS (SELECT ... WHERE inner = outer ...)} as a SEMI (EXISTS) or plain anti (NOT
     * EXISTS) join keyed on the correlation equalities alone. NOT EXISTS is TRUE exactly when the subquery has no row,
     * indifferent to nulls, so a row with a null key is kept. Empty when {@code conjunct} is not an EXISTS.
     *
     * <p>An uncorrelated EXISTS stays in the filter as a subquery expression, run once before
     * planning.
     */
    private Result<Optional<Joined>, ErrorDetails> exists(final Expression conjunct, final LogicalPlan left) {
        var node = conjunct;
        var negated = false;
        if (node instanceof Expression.Unary(var operator, var operand) && operator == Expression.Unary.Operator.NOT
                && operand instanceof Expression.Exists) {
            negated = true;
            node = operand;
        }
        if (!(node instanceof Expression.Exists(Statement.Select select1, boolean negated1))) {
            return Result.ok(Optional.empty());
        }
        negated = negated != negated1;
        // An uncorrelated EXISTS is already a value (Constants).
        if (builder.constant(select1) != null) {
            return Result.ok(Optional.empty());
        }
        final var existence = existence(select1);
        // Decided by its form alone: marked gives the value.
        if (existence.known() != null) {
            return Result.ok(Optional.empty());
        }
        final var select = existence.select();
        final var scope = scope(select.from());
        final var split = split(select, scope, !negated && ungrouped(select));
        // With no correlation left, a mark decides it.
        if (split.correlations().isEmpty() && split.mixed().conjuncts().isEmpty()) {
            return Result.ok(Optional.empty());
        }
        if (!plain(select)) {
            return Result.fail(Kind.UNSUPPORTED, "correlated EXISTS (SELECT …)" + PLAIN);
        }
        final var outer = outer(select, split.local(), scope, "EXISTS (SELECT …)");
        if (!outer.ok()) {
            return outer.cast();
        }
        // EXISTS ignores the subquery's SELECT list: the build side is its correlation columns.
        final var built = builder.select(rebuilt(select, List.of(), split));
        if (!(built instanceof Ok<LogicalPlan, ErrorDetails>(var plan))) {
            return built.cast();
        }
        final var keys = split.correlations().stream().map(correlation -> (Expression) correlation.outer()).toList();
        return join(left, plan, keys, negated ? LogicalPlan.Join.Type.ANTI : LogicalPlan.Join.Type.SEMI, "ex",
                split.mixed()).map(joined -> Optional.of(new Joined(joined, split.hoisted())));
    }

    /**
     * The {@code type} (semi or anti) join of {@code left} with {@code subquery}, matching each {@code outer} key to
     * the subquery's output at the same position. The outputs are renamed to synthetic keys under a synthetic alias, so
     * a key never collides with an outer column of its name and the physical builder routes it to this side. The mixed
     * conjuncts, each inner column read from its projected key, are the join's residual. The join is {@link #placed} as
     * low in {@code left} as the columns its condition reads allow.
     */
    private Result<LogicalPlan, ErrorDetails> join(final LogicalPlan left, final LogicalPlan subquery,
                                                   final List<Expression> outer, final LogicalPlan.Join.Type type, final String prefix, final Mixed mixed) {
        return side(subquery, outer, prefix, mixed, 0)
                .map(side -> placed(left, side.right(), type, side.condition()));
    }

    /**
     * {@code subquery} as a join's right side, and the condition matching each {@code outer} key to the subquery
     * output {@code offset} positions after its own. The outputs are renamed to synthetic
     * keys under a synthetic alias ({@code prefix} tells the uses apart), so a key never collides with an outer column
     * of its name and the physical builder routes it to this side. The mixed conjuncts, each inner column read from
     * its projected key, follow in the condition.
     */
    private Result<Side, ErrorDetails> side(final LogicalPlan subquery, final List<Expression> outer,
                                            final String prefix, final Mixed mixed, final int offset) {
        final var fields = fields(subquery);
        final var n = count++;
        final var alias = "__" + prefix + "_sub" + n;
        final var names = new ArrayList<String>(fields.size());
        final var columns = new ArrayList<LogicalExpression>(fields.size());
        final var keys = new ArrayList<LogicalExpression.Column>(fields.size());
        for (var i = 0; i < fields.size(); i++) {
            final var field = fields.get(i);
            names.add("__" + prefix + "_key" + n + "_" + i);
            columns.add(new LogicalExpression.Column(field.name(), null, field.type(), field.nullable()));
            keys.add(new LogicalExpression.Column(names.get(i), alias, field.type(), field.nullable()));
        }
        final var right = new LogicalPlan.Alias(alias, new LogicalPlan.Projection(subquery, columns, names));
        LogicalExpression condition = null;
        for (var i = 0; i < outer.size(); i++) {
            final var converted = builder.converter().convert(outer.get(i));
            if (!(converted instanceof Ok<LogicalExpression, ErrorDetails>(var value))) {
                return converted.cast();
            }
            condition = both(condition, new LogicalExpression.Binary(value, BinaryOperator.EQUAL,
                    keys.get(offset + i)));
        }
        for (final var conjunct : mixed.conjuncts()) {
            final var converted = builder.converter().convert(conjunct);
            if (!(converted instanceof Ok<LogicalExpression, ErrorDetails>(var value))) {
                return converted.cast();
            }
            final var rewritten = Aggregation.replace(value, part -> {
                if (!(part instanceof LogicalExpression.Column column)) {
                    return null;
                }
                for (var i = 0; i < mixed.columns().size(); i++) {
                    final var inner = mixed.columns().get(i);
                    if (Objects.equals(inner.table(), column.table()) && inner.name().equals(column.name())) {
                        return keys.get(offset + outer.size() + i);
                    }
                }
                return null;
            });
            condition = both(condition, rewritten);
        }
        return Result.ok(new Side(right, condition, keys));
    }

    /**
     * Whether {@code expression} holds a subquery {@link #marked} reads from a mark or a scalar join, outside any
     * subquery of its own: an IN over a subquery, an ANY or ALL, or an EXISTS or scalar subquery that did not run
     * before planning ({@link Constants}).
     *
     * @param expression the expression
     * @return whether it reads a mark or a scalar join
     */
    boolean marks(final Expression expression) {
        final var pending = new ArrayList<Expression>();
        pending.add(expression);
        while (!pending.isEmpty()) {
            final var found = switch (pending.removeLast()) {
                case Expression.In in when in.select() != null -> true;
                case Expression.Quantified _ -> true;
                case Expression.Exists exists -> builder.constant(exists.select()) == null;
                case Expression.Subquery subquery -> builder.constant(subquery.select()) == null;
                case Expression other -> {
                    pending.addAll(children(other));
                    yield false;
                }
            };
            if (found) {
                return true;
            }
        }
        return false;
    }

    /**
     * {@code expression} with each IN over a subquery, each {@code op ANY} and {@code op ALL}, and each EXISTS that is
     * no constant read from a mark column, each scalar subquery that is no constant from its value's column, and
     * {@code plan} with the mark and scalar joins that compute them. A subquery's own subqueries are planned with it.
     * {@code x op ALL (S)} is {@code NOT (x op' ANY (S))}, op' the negation of op.
     *
     * @param plan       the rows the expression is read over
     * @param expression the expression
     * @return the plan and the expression, or an Err as {@link #mark} gives
     */
    Result<Marked, ErrorDetails> marked(final LogicalPlan plan, final Expression expression) {
        final var holder = new Holder(plan);
        return walk(expression, holder).map(rewritten -> new Marked(holder.plan, rewritten));
    }

    private Result<Expression, ErrorDetails> walk(final Expression expression, final Holder holder) {
        return switch (expression) {
            case Expression.In(var operand, var _, var select, var negated) when select != null ->
                    all(probes(operand), part -> walk(part, holder))
                            .then(probes -> mark(holder, select, probes, BinaryOperator.EQUAL, negated));
            case Expression.Quantified(var operand, var operator, var all, var select) -> {
                if (operand instanceof Expression.Row) {
                    yield Result.fail(Kind.INVALID, "ANY and ALL compare one value, not a row value");
                }
                final var compared = Converter.operator(all ? negation(operator) : operator);
                yield walk(operand, holder).then(probe -> mark(holder, select, List.of(probe), compared, all));
            }
            case Expression.Exists(var select, var negated) when builder.constant(select) == null -> {
                final var existence = existence(select);
                yield existence.known() != null ? Result.ok(new Expression.Literal(existence.known() != negated))
                        : mark(holder, existence.select(), null, null, negated);
            }
            case Expression.Subquery(var select) when builder.constant(select) == null -> scalar(holder, select);
            case Expression.Exists _, Expression.Subquery _ -> Result.ok(expression);
            default -> rebuild(expression, part -> walk(part, holder));
        };
    }

    /**
     * The mark of {@code select} joined onto the holder's plan, comparing {@code probes} with {@code operator} when
     * given, read negated for NOT IN, NOT EXISTS and ALL.
     */
    private Result<Expression, ErrorDetails> mark(final Holder holder, final Statement.Select select,
                                                  final List<Expression> probes, final BinaryOperator operator, final boolean negated) {
        return join(holder.plan, select, probes, operator).map(joined -> {
            holder.plan = joined;
            final var column = new Expression.Column(LogicalPlan.Mark.SCOPE, ((LogicalPlan.Mark) joined).name(),
                    true);
            return negated ? new Expression.Unary(Expression.Unary.Operator.NOT, column) : column;
        });
    }

    /**
     * {@code left} mark-joined with {@code select}: whether it has a row for a left row, or with {@code probes},
     * whether they compare by {@code operator} with one of its rows, position by position, all of them ANDed.
     * Correlation is split out of the subquery's WHERE as for a semi join ({@link #in}): each
     * {@code inner = outer} equality a key, each other condition relating the two a residual.
     */
    private Result<LogicalPlan, ErrorDetails> join(final LogicalPlan left, final Statement.Select select,
                                                   final List<Expression> probes, final BinaryOperator operator) {
        final var scope = scope(select.from());
        final var split = split(select, scope, false);
        final var mixed = split.mixed();
        final var correlated = !split.correlations().isEmpty() || !mixed.conjuncts().isEmpty();
        if (correlated && !plain(select)) {
            return Result.fail(Kind.UNSUPPORTED, "a correlated subquery is only supported over a plain SELECT (no "
                    + "GROUP BY / DISTINCT / aggregate / set operation / LIMIT / window function / QUALIFY)");
        }
        final var construct = probes == null ? "EXISTS (SELECT …)" : "IN (SELECT …)";
        final var outer = outer(select, split.local(), scope, construct);
        if (!outer.ok()) {
            return outer.cast();
        }
        final var width = probes == null ? 0 : probes.size();
        final var built = correlated
                ? builder.select(rebuilt(select, probes == null ? List.of() : select.items(), split))
                : builder.select(select);
        if (!(built instanceof Ok<LogicalPlan, ErrorDetails>(var subquery))) {
            return built;
        }
        final var values = fields(subquery).size()
                - (correlated ? split.correlations().size() + mixed.columns().size() : 0);
        if (probes != null && values != width) {
            return Result.fail(Kind.INVALID, width == 1 ? "A subquery compared with a value must return exactly one "
                    + "column, got " + values : "A subquery compared with a row of " + width + " values must return "
                    + width + " columns, got " + values);
        }
        final var outers = split.correlations().stream().map(correlation -> (Expression) correlation.outer())
                .toList();
        final var sided = side(subquery, outers, "mark", correlated ? mixed : new Mixed(List.of(), List.of()), width);
        if (!(sided instanceof Ok<Side, ErrorDetails>(var side))) {
            return sided.cast();
        }
        final var name = "__mark" + count++;
        if (probes == null) {
            return Result.ok(new LogicalPlan.Mark(left, side.right(), name, side.condition(), null));
        }
        // A row compares position by position, all of them ANDed.
        LogicalExpression probe = null;
        for (var i = 0; i < probes.size(); i++) {
            final var converted = builder.converter().convert(probes.get(i));
            if (!(converted instanceof Ok<LogicalExpression, ErrorDetails>(var value))) {
                return converted.cast();
            }
            probe = both(probe, new LogicalExpression.Binary(value, operator, side.keys().get(i)));
        }
        return Result.ok(new LogicalPlan.Mark(left, side.right(), name, side.condition(), probe));
    }

    /**
     * A subquery the planner did not read from a mark or a join, as a value: the converter's subquery function. An
     * uncorrelated scalar subquery or EXISTS is its value, run before planning ({@link Constants}); anything else
     * reaches here only where no mark or join can read it, and is refused.
     *
     * @param expression an {@link Expression.Exists}, an {@link Expression.Subquery}, an {@link Expression.In} with
     *                   a subquery or an {@link Expression.Quantified}
     * @return the value, or an Err of kind UNSUPPORTED
     */
    Result<LogicalExpression, ErrorDetails> expression(final Expression expression) {
        return switch (expression) {
            case Expression.Exists(var select, var negated) when builder.constant(select) != null -> Result.ok(
                    new LogicalExpression.Literal((Boolean) ((LogicalExpression.Literal) builder.constant(select))
                            .value() != negated, DataType.BOOLEAN));
            case Expression.Subquery(var select) when builder.constant(select) != null ->
                    Result.ok(builder.constant(select));
            case Expression.Subquery _ ->
                    Result.fail(Kind.UNSUPPORTED, "Unsupported SQL expression: SubqueryExpression");
            case Expression.Exists _, Expression.Quantified _ -> Result.fail(Kind.UNSUPPORTED, PLACED);
            case Expression.In in when in.select() != null -> Result.fail(Kind.UNSUPPORTED, PLACED);
            default -> throw new IllegalArgumentException("Not a subquery: " + expression);
        };
    }

    /**
     * The holder's plan joined with the scalar subquery {@code select}, and the expression of its value. Each
     * {@code inner = outer} equality of its WHERE is a key: the subquery is grouped by its inner columns, its value
     * computed per group (by {@link Functions#SINGLE} when it has no aggregate, so a second row is INVALID), and LEFT
     * joined on the keys. A row no group matches has the value the subquery gives over no rows: NULL, or its expression
     * with COUNT 0 and every other aggregate NULL. With no correlation at all it is one group, joined to every row.
     */
    private Result<Expression, ErrorDetails> scalar(final Holder holder, final Statement.Select select) {
        final var scope = scope(select.from());
        final var split = split(select, scope, false);
        if (!select.groups().isEmpty() || select.having() != null || select.distinct()
                || !select.operations().isEmpty() || select.limit() != null || select.offset() != null
                || windowing(select)) {
            return Result.fail(Kind.UNSUPPORTED, "a correlated scalar subquery is only supported over a plain SELECT "
                    + "(no GROUP BY / HAVING / DISTINCT / set operation / LIMIT / window function / QUALIFY)");
        }
        final var items = select.items();
        if (items.size() != 1 || items.getFirst().expression() instanceof Expression.Star
                || items.getFirst().expression() instanceof Expression.QualifiedStar) {
            return Result.fail(Kind.INVALID, "A scalar subquery must return exactly one column");
        }
        // A condition relating inner and outer columns other than by equality would need the outer row in each group.
        final var local = new ArrayList<>(split.local());
        local.addAll(split.mixed().conjuncts());
        final var outer = outer(select, local, scope, "scalar subquery");
        if (!outer.ok()) {
            return outer.cast();
        }
        final var correlations = split.correlations();
        final var expression = items.getFirst().expression();
        final var aggregate = LogicalPlanBuilder.aggregate(expression);
        final var list = new ArrayList<Statement.Item>();
        for (var i = 0; i < correlations.size(); i++) {
            list.add(new Statement.Item(correlations.get(i).inner(), "__corr" + i));
        }
        list.add(new Statement.Item(aggregate ? expression : new Expression.Call(Functions.SINGLE,
                List.of(expression), false, null), "__value"));
        list.add(new Statement.Item(new Expression.Literal(true), "__found"));
        final var groups = correlations.stream().map(correlation -> (Expression) correlation.inner()).toList();
        final var grouped = builder.select(new Statement.Select(false, list, select.from(), split.local().isEmpty()
                ? null : and(split.local()), groups, null, List.of(), null, null, false, List.of(), select.ctes(),
                Map.of(), null));
        if (!(grouped instanceof Ok<LogicalPlan, ErrorDetails>(var plan))) {
            return grouped.cast();
        }
        final var outers = correlations.stream().map(correlation -> (Expression) correlation.outer()).toList();
        final var sided = side(plan, outers, "scalar", new Mixed(List.of(), List.of()), 0);
        if (!(sided instanceof Ok<Side, ErrorDetails>(var side))) {
            return sided.cast();
        }
        holder.plan = new LogicalPlan.Join(holder.plan, side.right(), correlations.isEmpty()
                ? LogicalPlan.Join.Type.CROSS : LogicalPlan.Join.Type.LEFT, side.condition(), null, null);
        final var value = column(side.keys().get(correlations.size()));
        // One group over no rows is already that value; a missing group is not.
        if (correlations.isEmpty() || !aggregate) {
            return Result.ok(value);
        }
        final var empty = empty(expression);
        if (empty instanceof Expression.Literal(var literal) && literal == null) {
            return Result.ok(value);
        }
        return Result.ok(new Expression.Case(null, List.of(new Expression.Case.When(column(side.keys()
                .get(correlations.size() + 1)), value)), empty));
    }

    /**
     * One {@code inner = outer} equality of a subquery's WHERE.
     */
    private record Correlation(Expression.Column outer, Expression.Column inner) {
    }

    /**
     * The conjuncts of a subquery's WHERE that relate inner and outer columns other than by equality, and the inner
     * columns they read, which the subquery must project.
     */
    private record Mixed(List<Expression> conjuncts, List<Expression.Column> columns) {
    }

    /**
     * A subquery's WHERE split into its correlations, its own conditions, its other outer conditions, and the
     * conditions on the outer row alone a semi join leaves to the outer WHERE.
     */
    private record Split(List<Correlation> correlations, List<Expression> local, Mixed mixed,
                         List<Expression> hoisted) {
    }

    /**
     * Whether EXISTS over a subquery holds whatever its rows (null when its rows decide), and the subquery to run.
     */
    private record Existence(Boolean known, Statement.Select select) {
    }

    /**
     * A semi or anti join, and the conditions its subquery left to the outer WHERE.
     */
    private record Joined(LogicalPlan plan, List<Expression> hoisted) {
    }

    /**
     * A subquery's plan as a join's right side, the condition matching the outer keys to its outputs, and its
     * outputs' columns there.
     */
    private record Side(LogicalPlan right, LogicalExpression condition, List<LogicalExpression.Column> keys) {
    }

    /**
     * A plan with the mark joins an expression reads, and the expression reading them.
     *
     * @param plan       the plan, mark-joined
     * @param expression the expression, each subquery a mark column
     */
    record Marked(LogicalPlan plan, Expression expression) {
    }

    // The plan mark joins accumulate on while an expression is walked.
    private static final class Holder {

        private LogicalPlan plan;

        Holder(final LogicalPlan plan) {
            this.plan = plan;
        }
    }
}

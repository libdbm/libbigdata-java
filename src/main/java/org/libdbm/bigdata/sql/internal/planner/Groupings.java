package org.libdbm.bigdata.sql.internal.planner;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.Ok;
import org.libdbm.bigdata.core.Result;
import org.libdbm.bigdata.sql.internal.expression.Functions;
import org.libdbm.bigdata.sql.parser.Expression;
import org.libdbm.bigdata.sql.parser.Relation;
import org.libdbm.bigdata.sql.parser.Statement;

import java.util.*;
import java.util.function.Function;

/**
 * GROUPING SETS, ROLLUP, CUBE and {@code GROUP BY ()}, as DuckDB binds them. A SELECT grouped by one is planned as an
 * inner SELECT whose one aggregate computes every set in a pass over the input (the sets of a
 * {@code LogicalPlan.Aggregate}), giving every key (NULL in a set that does not group by it), every aggregate call and
 * the set's number under positional names, and an outer SELECT over it that applies HAVING, then DISTINCT, the window
 * functions, QUALIFY, ORDER BY and LIMIT once over the whole result, each key and aggregate read from its column and
 * each {@code GROUPING(k, ...)} (the bitmask of the keys a set does not group by, the first argument's bit highest)
 * from the set's number.
 */
final class Groupings {

    /**
     * The alias of the inner SELECT.
     */
    static final String ALIAS = "__grouping_sets";

    private final LogicalPlanBuilder builder;
    // The sets of each inner SELECT made, by identity, each the indexes of its GROUP BY keys.
    private final Map<Statement.Select, List<List<Integer>>> made = new IdentityHashMap<>();

    /**
     * The grouping sets of {@code builder}'s queries.
     *
     * @param builder the builder that plans a star's FROM
     */
    Groupings(final LogicalPlanBuilder builder) {
        this.builder = builder;
    }

    /**
     * Whether {@code select} groups by GROUPING SETS, ROLLUP, CUBE or {@code ()}.
     *
     * @param select the SELECT
     * @return true when one of its GROUP BY items is an {@link Expression.Grouping}
     */
    static boolean grouping(final Statement.Select select) {
        return select.groups().stream().anyMatch(Expression.Grouping.class::isInstance);
    }

    /**
     * Gather into {@code calls} each aggregate call {@code expression} holds that is not alike one already there.
     */
    private static void collect(final Expression expression, final List<Expression> calls) {
        if (expression instanceof Expression.Call call && call.window() == null) {
            if (call.name().toUpperCase(Locale.ROOT).equals("GROUPING")) {
                return;
            }
            if (Functions.aggregate(call.name())) {
                if (calls.stream().noneMatch(other -> alike(other, call))) {
                    calls.add(call);
                }
                return;
            }
        }
        Subqueries.rebuild(expression, part -> {
            collect(part, calls);
            return Result.ok(part);
        });
    }

    /**
     * The index of the first of {@code keys} alike {@code key}.
     */
    private static int index(final List<Expression> keys, final Expression key, final Names names) {
        for (var i = 0; i < keys.size(); i++) {
            if (names.alike(keys.get(i), key)) {
                return i;
            }
        }
        throw new IllegalStateException("Not a key: " + key);
    }

    /**
     * Whether two expressions are written alike: a column regardless of the case of its names, its qualifier written
     * on both or neither, and calls, operators, casts and literals part by part.
     *
     * @param a one expression
     * @param b the other
     * @return true when they are written alike
     */
    static boolean alike(final Expression a, final Expression b) {
        return alike(a, b, true);
    }

    /**
     * Whether two expressions are written alike, as {@link #alike(Expression, Expression)}; without {@code qualified},
     * a column written with a qualifier is alike one written without ({@code t.a} and {@code a}), as DISTINCT ON
     * matches its ORDER BY to its items.
     *
     * @param a         one expression
     * @param b         the other
     * @param qualified whether a qualifier must be written on both or neither
     * @return true when they are written alike
     */
    static boolean alike(final Expression a, final Expression b, final boolean qualified) {
        if (a == b) {
            return true;
        }
        return switch (a) {
            case Expression.Column x when b instanceof Expression.Column y -> x.name().equalsIgnoreCase(y.name())
                    && (x.table() == null || y.table() == null || x.table().equalsIgnoreCase(y.table()))
                    && (!qualified || (x.table() == null) == (y.table() == null));
            case Expression.Literal x when b instanceof Expression.Literal(
                    Object value
            ) -> Objects.equals(x.value(), value);
            case Expression.Call x when b instanceof Expression.Call y -> x.name().equalsIgnoreCase(y.name())
                    && x.distinct() == y.distinct() && all(x.arguments(), y.arguments(), qualified);
            case Expression.Binary x when b instanceof Expression.Binary(
                    Expression left, Expression.Binary.Operator operator1, Expression right
            ) -> x.operator() == operator1
                    && alike(x.left(), left, qualified) && alike(x.right(), right, qualified);
            case Expression.Unary x when b instanceof Expression.Unary(
                    Expression.Unary.Operator operator, Expression operand1
            ) -> x.operator() == operator
                    && alike(x.operand(), operand1, qualified);
            case Expression.Cast x when b instanceof Expression.Cast(
                    Expression operand, String type, boolean lenient
            ) -> x.type().equalsIgnoreCase(type)
                    && x.lenient() == lenient && alike(x.operand(), operand, qualified);
            default -> false;
        };
    }

    private static boolean all(final List<Expression> a, final List<Expression> b, final boolean qualified) {
        if (a.size() != b.size()) {
            return false;
        }
        for (var i = 0; i < a.size(); i++) {
            if (!alike(a.get(i), b.get(i), qualified)) {
                return false;
            }
        }
        return true;
    }

    /**
     * The grouping sets of {@code select}, an inner SELECT {@link #rewrite} made.
     *
     * @param select the SELECT, before its names are made canonical
     * @return its sets, each the indexes of its GROUP BY keys; null for any other SELECT
     */
    List<List<Integer>> sets(final Statement.Select select) {
        return made.get(select);
    }

    /**
     * {@code node}, grouped by grouping sets, as an outer SELECT over the inner one that computes them.
     *
     * @param node the SELECT
     * @return the outer SELECT, or an Err: UNSUPPORTED with a set operation, LIMIT for more than
     * {@link Expression.Grouping#MOST} sets
     */
    Result<Statement.Select, ErrorDetails> rewrite(final Statement.Select node) {
        if (!node.operations().isEmpty()) {
            return Result.fail(Kind.UNSUPPORTED, "GROUPING SETS with a set operation or DISTINCT ON is not supported");
        }
        // Each item's sets crossed with those of the items before it.
        var sets = List.<List<Expression>>of(List.of());
        for (final var item : node.groups()) {
            final var options = item instanceof Expression.Grouping(List<List<Expression>> sets1) ? sets1
                    : List.of(List.of(item));
            if ((long) sets.size() * options.size() > Expression.Grouping.MOST) {
                return Result.fail(Kind.LIMIT, "GROUP BY makes more than " + Expression.Grouping.MOST
                        + " grouping sets");
            }
            final var crossed = new ArrayList<List<Expression>>(sets.size() * options.size());
            for (final var set : sets) {
                for (final var option : options) {
                    final var joined = new ArrayList<>(set);
                    joined.addAll(option);
                    crossed.add(joined);
                }
            }
            sets = crossed;
        }
        // A column written qualified one way and unqualified the other is one key.
        final var found = names(node);
        if (!(found instanceof Ok<Names, ErrorDetails>(var names))) {
            return found.cast();
        }
        final var keys = new ArrayList<Expression>();
        for (final var set : sets) {
            for (final var key : set) {
                if (keys.stream().noneMatch(other -> names.alike(other, key))) {
                    keys.add(key);
                }
            }
        }
        // A star names the FROM columns, each read as the key it is.
        final var listed = starred(node, keys, names);
        if (!(listed instanceof Ok<List<Statement.Item>, ErrorDetails>(var items))) {
            return listed.cast();
        }
        // Every aggregate call the clauses above the grouping read, by how it is written.
        final var calls = new ArrayList<Expression>();
        final var clauses = new ArrayList<Expression>();
        items.forEach(item -> clauses.add(item.expression()));
        if (node.having() != null) {
            clauses.add(node.having());
        }
        if (node.qualify() != null) {
            clauses.add(node.qualify());
        }
        node.orders().forEach(order -> clauses.add(order.expression()));
        // A named window's expressions, read through a call that carries it.
        node.windows().values().forEach(window -> clauses.add(new Expression.Call("ROW_NUMBER", List.of(), false,
                null, List.of(), window)));
        for (final var clause : clauses) {
            collect(clause, calls);
        }

        final var inner = new ArrayList<Statement.Item>();
        for (var i = 0; i < keys.size(); i++) {
            inner.add(new Statement.Item(keys.get(i), "__g" + i));
        }
        for (var j = 0; j < calls.size(); j++) {
            inner.add(new Statement.Item(calls.get(j), "__a" + j));
        }
        inner.add(new Statement.Item(new Expression.Call(Functions.GROUPING_SET, List.of(), false, null), "__s"));
        final var grouped = new Statement.Select(false, inner, node.from(), node.where(), keys, null, List.of(), null,
                null, false, List.of(), List.of(), Map.of(), null);
        final var numbered = new ArrayList<List<Integer>>(sets.size());
        for (final var set : sets) {
            numbered.add(set.stream().map(key -> index(keys, key, names)).toList());
        }
        made.put(grouped, numbered);

        final var above = new Above(keys, calls, sets, names);
        final var selected = new ArrayList<Statement.Item>(items.size());
        for (final var item : items) {
            final var walked = above.apply(item.expression());
            if (!(walked instanceof Ok<Expression, ErrorDetails>(var value))) {
                return walked.cast();
            }
            selected.add(new Statement.Item(value, item.alias() != null ? item.alias()
                    : LogicalPlanBuilder.name(item.expression())));
        }
        // HAVING filters the groups of every set, before the window functions.
        final var where = node.having() == null ? Result.<Expression, ErrorDetails>ok(null)
                : above.apply(node.having());
        if (!(where instanceof Ok<Expression, ErrorDetails>(var having))) {
            return where.cast();
        }
        final var windows = new HashMap<String, Expression.Window>();
        for (final var entry : node.windows().entrySet()) {
            final var walked = Subqueries.window(entry.getValue(), above);
            if (!(walked instanceof Ok<Expression.Window, ErrorDetails>(var value))) {
                return walked.cast();
            }
            windows.put(entry.getKey(), value);
        }
        final var filtered = node.qualify() == null ? Result.<Expression, ErrorDetails>ok(null)
                : above.apply(node.qualify());
        if (!(filtered instanceof Ok<Expression, ErrorDetails>(var qualify))) {
            return filtered.cast();
        }
        final var orders = new ArrayList<Statement.Order>(node.orders().size());
        for (final var order : node.orders()) {
            final var walked = above.apply(order.expression());
            if (!(walked instanceof Ok<Expression, ErrorDetails>(var value))) {
                return walked.cast();
            }
            orders.add(new Statement.Order(value, order.ascending(), order.nullsFirst()));
        }
        return Result.ok(new Statement.Select(node.distinct(), selected, List.of(new Relation.Derived(grouped, ALIAS,
                List.of(), false)), having, List.of(), null, orders, node.limit(), node.offset(), node.percent(),
                List.of(), node.ctes(), windows, qualify));
    }

    /**
     * The columns of {@code node}'s FROM by name, as a star lists them; none without a FROM.
     */
    private Result<Names, ErrorDetails> names(final Statement.Select node) {
        if (node.from().isEmpty()) {
            return Result.ok(new Names(Map.of()));
        }
        final var star = new Statement.Select(false, List.of(new Statement.Item(new Expression.Star(), null)),
                node.from(), null, List.of(), null, List.of(), null, null, false, List.of(), List.of(), Map.of(), null);
        return builder.listed(star).map(lists -> {
            final var columns = new HashMap<String, Expression.Column>();
            for (final var item : lists.getFirst()) {
                if (item.expression() instanceof Expression.Column column) {
                    // A name two columns share stays as written, so it is refused as ambiguous.
                    final var name = column.name().toLowerCase(Locale.ROOT);
                    columns.put(name, columns.containsKey(name) ? null : column);
                }
            }
            return new Names(columns);
        });
    }

    /**
     * {@code node}'s SELECT list with each star, a star with EXCLUDE or REPLACE and COLUMNS among them, expanded to
     * the columns of its FROM. Each column is the key it is, an unqualified key standing for
     * the star's qualified column of its name, as the plain GROUP BY finds it.
     */
    private Result<List<Statement.Item>, ErrorDetails> starred(final Statement.Select node,
                                                               final List<Expression> keys, final Names names) {
        final var listed = builder.listed(node);
        if (!(listed instanceof Ok<List<List<Statement.Item>>, ErrorDetails>(var lists))) {
            return listed.cast();
        }
        final var out = new ArrayList<Statement.Item>();
        for (var i = 0; i < lists.size(); i++) {
            if (!LogicalPlanBuilder.starred(node.items().get(i))) {
                out.add(node.items().get(i));
                continue;
            }
            for (final var column : lists.get(i)) {
                // A REPLACE expression is an item like any other, its keys read as the clauses read them.
                if (!(column.expression() instanceof Expression.Column)) {
                    out.add(column);
                    continue;
                }
                final var name = LogicalPlanBuilder.name(column.expression());
                if (keys.stream().noneMatch(key -> names.alike(key, column.expression()))) {
                    return Result.fail(Kind.INVALID, "Column \"" + name + "\" must appear in the GROUP BY clause or "
                            + "be used in an aggregate function");
                }
                // The star's name for the column, which an unqualified key may write in another case.
                out.add(new Statement.Item(column.expression(), column.alias() != null ? column.alias() : name));
            }
        }
        return Result.ok(out);
    }

    /**
     * The rewriting of a clause above the grouping: each key, aggregate and GROUPING read from its column of the inner
     * SELECT.
     *
     * @param keys  the GROUP BY keys
     * @param calls the aggregate calls
     * @param sets  the grouping sets, each its keys as written
     * @param names the columns of the FROM, by which a key is found however it is qualified
     */
    private record Above(List<Expression> keys, List<Expression> calls, List<List<Expression>> sets, Names names)
            implements Function<Expression, Result<Expression, ErrorDetails>> {

        private static Expression literal(final long mask) {
            return new Expression.Cast(new Expression.Literal(mask), "BIGINT", false);
        }

        private static Expression slot(final String name) {
            return new Expression.Column(ALIAS, name, true);
        }

        @Override
        public Result<Expression, ErrorDetails> apply(final Expression expression) {
            if (expression instanceof Expression.Call call && call.window() == null) {
                if (call.name().toUpperCase(Locale.ROOT).equals("GROUPING")) {
                    return Result.ok(grouping(call));
                }
                if (Functions.aggregate(call.name())) {
                    for (var j = 0; j < calls.size(); j++) {
                        if (alike(calls.get(j), call)) {
                            return Result.ok(slot("__a" + j));
                        }
                    }
                }
            }
            for (var i = 0; i < keys.size(); i++) {
                if (names.alike(keys.get(i), expression)) {
                    return Result.ok(slot("__g" + i));
                }
            }
            return Subqueries.rebuild(expression, this);
        }

        /**
         * {@code GROUPING(k, ...)} by the set's number: each mask, and the numbers of the sets that give it.
         */
        private Expression grouping(final Expression.Call call) {
            final var masks = new LinkedHashMap<Long, List<Expression>>();
            for (var i = 0; i < sets.size(); i++) {
                final var set = sets.get(i);
                var mask = 0L;
                for (final var argument : call.arguments()) {
                    final var grouped = set.stream().anyMatch(key -> names.alike(key, argument));
                    mask = mask << 1 | (grouped ? 0 : 1);
                }
                masks.computeIfAbsent(mask, unused -> new ArrayList<>()).add(new Expression.Literal((long) i));
            }
            if (masks.size() == 1) {
                return literal(masks.keySet().iterator().next());
            }
            final var whens = new ArrayList<Expression.Case.When>(masks.size());
            masks.forEach((mask, numbers) -> whens.add(new Expression.Case.When(new Expression.In(slot("__s"),
                    numbers, null, false), literal(mask))));
            return new Expression.Case(null, whens, null);
        }
    }

    /**
     * The columns of a FROM, each unqualified name standing for the column of its name, so that a key and a reference
     * to it match whether either is written qualified, as the plain GROUP BY matches them and as DuckDB does.
     *
     * @param columns each column by its name in lower case, written qualified as a star lists it; null for a name
     *                two columns share
     */
    private record Names(Map<String, Expression.Column> columns) {

        /**
         * Whether {@code a} and {@code b} are written alike once each unqualified column is read as its own.
         */
        boolean alike(final Expression a, final Expression b) {
            return Groupings.alike(resolve(a), resolve(b));
        }

        /**
         * {@code expression} with each unqualified column of one table written as that table's column.
         */
        private Expression resolve(final Expression expression) {
            if (expression instanceof Expression.Column(var table, var name, var _) && table == null) {
                final var column = columns.get(name.toLowerCase(Locale.ROOT));
                return column == null ? expression : column;
            }
            return Subqueries.rebuild(expression, part -> Result.ok(resolve(part))).value();
        }
    }
}

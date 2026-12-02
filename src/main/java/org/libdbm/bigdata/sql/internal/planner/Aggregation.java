package org.libdbm.bigdata.sql.internal.planner;

import org.libdbm.bigdata.core.*;
import org.libdbm.bigdata.sql.internal.expression.Functions;
import org.libdbm.bigdata.sql.internal.logical.LogicalExpression;
import org.libdbm.bigdata.sql.internal.logical.LogicalPlan;
import org.libdbm.bigdata.sql.parser.Expression;
import org.libdbm.bigdata.sql.parser.Statement;

import java.util.*;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * The aggregation of one SELECT: its group keys, the aggregates lifted out of its SELECT list and HAVING, the
 * aggregate step, and the clauses over that step's output.
 *
 * <p>The aggregate step emits each group key (a column under its name and qualifier, any other expression as
 * {@code group$i}) and then each aggregate as {@code __agg$i}; the HAVING filter and the SELECT projection above it
 * read those columns. As in standard SQL, HAVING resolves a group key written as an expression; an aggregate nested
 * in another's argument or FILTER is INVALID naming the nesting; and two CASTs to decimals of different scales are
 * different aggregate arguments.
 */
final class Aggregation {

    /**
     * The message for an aggregate in ORDER BY where its column cannot be carried to the sort.
     */
    static final String ORDERED = "Aggregate in ORDER BY is not supported with DISTINCT or a set operation: alias it "
            + "in the SELECT list and order by the alias (SELECT SUM(x) AS s … ORDER BY s)";

    /**
     * The aggregates an ORDER BY inside the call changes.
     */
    private static final Set<String> ORDERED_CALLS = Set.of("STRING_AGG", "GROUP_CONCAT", "LISTAGG", "FIRST",
            "ANY_VALUE");

    private final Converter converter;
    private final Subqueries subqueries;

    /**
     * An aggregation that converts expressions with {@code converter} and reads the subqueries in them from marks
     * through {@code subqueries}.
     *
     * @param converter  the expression converter
     * @param subqueries the subqueries of the statement's builder
     */
    Aggregation(final Converter converter, final Subqueries subqueries) {
        this.converter = Objects.requireNonNull(converter, "converter");
        this.subqueries = Objects.requireNonNull(subqueries, "subqueries");
    }

    /**
     * For {@code SELECT *} under GROUP BY: the index in {@code groups} of the key each column of {@code fields} (the
     * step's input) is, in input order. A column that is no key is INVALID, as any ungrouped selected column is.
     */
    private static Result<List<Integer>, ErrorDetails> starred(final List<Field> fields,
                                                               final List<LogicalExpression> groups) {
        final var out = new ArrayList<Integer>(fields.size());
        for (var position = 0; position < fields.size(); position++) {
            final var field = fields.get(position);
            var found = -1;
            for (var i = 0; i < groups.size() && found < 0; i++) {
                if (groups.get(i) instanceof LogicalExpression.Column(var name, var table, var _, var _)
                        && name.equals(field.name()) && field(fields, name, table) == position) {
                    found = i;
                }
            }
            if (found < 0) {
                return Result.fail(Kind.INVALID, "Column \"" + field.name() + "\" must appear in the GROUP BY clause "
                        + "or be used in an aggregate function");
            }
            out.add(found);
        }
        return Result.ok(out);
    }

    /**
     * The first qualified column of {@code expression} that {@code known} refuses, written {@code table.name}, or
     * null when there is none.
     *
     * @param expression an ORDER BY key
     * @param known      whether a qualified column may be read
     * @return the column, or null
     */
    static String stray(final LogicalExpression expression, final Predicate<LogicalExpression.Column> known) {
        final var found = new ArrayList<String>();
        replace(expression, part -> {
            if (part instanceof LogicalExpression.Column column && column.table() != null && !known.test(column)) {
                found.add(column.table() + "." + column.name());
            }
            return null;
        });
        return found.isEmpty() ? null : found.getFirst();
    }

    /**
     * {@code aggregates} and the names of {@code plan}'s marks: the columns a sort may read of the groups.
     */
    private static List<String> marked(final LogicalPlan plan, final List<String> aggregates) {
        final var out = new ArrayList<>(aggregates);
        LogicalPlanBuilder.fields(plan).stream().filter(field -> LogicalPlan.internal(field.qualifier()))
                .forEach(field -> out.add(field.name()));
        return out;
    }

    private static List<LogicalExpression> carry(final Statement.Select node, final List<LogicalExpression> sorts,
                                                 final List<LogicalExpression> groups, final List<String> aggregates, final List<String> have) {
        if (node.orders().isEmpty() || node.distinct() || !node.operations().isEmpty()) {
            return List.of();
        }
        final var emitted = new HashSet<>(aggregates);
        for (var i = 0; i < groups.size(); i++) {
            emitted.add(key(groups.get(i), i));
        }
        final var present = new HashSet<>(have);
        final var extras = new ArrayList<LogicalExpression>();
        for (final var sort : sorts) {
            replace(sort, part -> {
                if (part instanceof LogicalExpression.Column column && emitted.contains(column.name())
                        && present.add(column.name())) {
                    extras.add(new LogicalExpression.Column(column.name(), null, DataType.STRING, true));
                }
                return null;
            });
        }
        return extras;
    }

    /**
     * What a GROUP BY item groups on. A SELECT alias that no input column shadows names its expression (an input column
     * wins, as in DuckDB), an aggregate's included, so the caller reports that GROUP BY cannot contain one; anything
     * else stands as written. A bare integer is refused rather than read as a position.
     */
    private static Result<Expression, ErrorDetails> target(final Expression expression,
                                                           final List<Statement.Item> items, final LogicalPlan input) {
        if (expression instanceof Expression.Literal(var value) && value instanceof Long position) {
            return Result.fail(Kind.INVALID, "GROUP BY position " + position + " is not supported: group by a "
                    + "column name or expression");
        }
        if (!(expression instanceof Expression.Column(var table, var column, var _)) || table != null) {
            return Result.ok(expression);
        }
        // The input's names are read without building its schema, which would fail with `Duplicate field name: id`
        // when two sides of a join share a name. Binding reports a shared name as ambiguous.
        if (LogicalPlanBuilder.fields(input).stream().anyMatch(field -> field.name().equals(column))) {
            return Result.ok(expression);
        }
        for (final var item : items) {
            if (column.equals(item.alias())) {
                return Result.ok(item.expression());
            }
        }
        return Result.ok(expression);
    }

    /**
     * The columns of the aggregate step (a group key or an aggregate) that the ORDER BY keys read and the output
     * ({@code have}) lacks, to carry through the projection to the sort, which trims them.
     * It carries only columns the step emits, so it cannot invent a reference. None under DISTINCT or a set
     * operation, where ORDER BY must name an output column. It looks inside IN, as the group-key rewrite
     * does.
     */

    /**
     * The output name the aggregate step gives group key {@code key} at {@code index}, which must
     * match {@code PhysicalAggregate.name}.
     */
    private static String key(final LogicalExpression key, final int index) {
        return key instanceof LogicalExpression.Column column ? column.name() : "group" + index;
    }

    /**
     * {@code expression} with each part that is a GROUP BY target with a subquery read as its key.
     */
    private static Result<Expression, ErrorDetails> keyed(final Expression expression,
                                                          final Map<Expression, Expression> written) {
        if (written.isEmpty()) {
            return Result.ok(expression);
        }
        final var key = written.get(expression);
        if (key != null) {
            return Result.ok(key);
        }
        return Subqueries.rebuild(expression, part -> keyed(part, written));
    }

    /**
     * The aggregate step. A single DISTINCT over one expression is rewritten into two stacked aggregates
     * ({@link #distinct}), and the other DISTINCT shapes into lanes ({@link #lanes}), so their distinct values are
     * deduplicated by grouped aggregates, which spill; otherwise one aggregate, whose DISTINCT accumulators hold their
     * values in memory, bounded by the aggregate's DISTINCT budget.
     */
    private static LogicalPlan build(final LogicalPlan input, final List<LogicalExpression> groups,
                                     final List<LogicalExpression.Aggregate> aggregates, final List<String> aliases) {
        final var rewritten = distinct(input, groups, aggregates, aliases);
        if (rewritten != null) {
            return rewritten;
        }
        final var laned = lanes(input, groups, aggregates, aliases);
        return laned != null ? laned : new LogicalPlan.Aggregate(input, groups, aggregates, aliases);
    }

    /**
     * The DISTINCT shapes {@link #distinct} leaves (DISTINCT over several expressions, or beside plain aggregates) as a
     * UNION ALL of lanes under one {@code GROUP BY k}. Each DISTINCT aggregate has a lane of the distinct
     * {@code (k, e)} pairs, deduplicated by a grouped aggregate, and one raw lane carries every plain aggregate's
     * argument ({@code COUNT(*)} as a literal 1). Each lane fills only its own slot and leaves the others NULL, which
     * every aggregate ignores, and the outer aggregate reads each aggregate from its slot. A NULL slot takes the type
     * of the lane that fills it, so a decimal keeps its scale.
     *
     * <p>A group key that is not a column is computed in the raw lane and read from the inner aggregate's positional
     * {@code group$i} column in a DISTINCT lane, and is named {@code group$i}, as {@link #key} names it.
     *
     * <p>Null unless an aggregate is DISTINCT. The lanes' columns carry one qualifier, the column keys', so the
     * outer keys read as the query wrote them ({@code t.cat}). Where the lanes would fail, with
     * {@code Duplicate field name}, or have no lane to give, the one aggregate is left: group keys of different tables,
     * or of one name, over a join, and an aggregate with a FILTER, whose lane would need the condition, or with extras
     * (a second argument) or an ORDER BY. FIRST is left too: it would read the NULL of a slot another lane fills, so
     * {@code FIRST(s), COUNT(DISTINCT x)} would be NULL where DuckDB gives the first {@code s}.
     */
    private static LogicalPlan lanes(final LogicalPlan input, final List<LogicalExpression> groups,
                                     final List<LogicalExpression.Aggregate> aggregates, final List<String> aliases) {
        if (aggregates.stream().noneMatch(LogicalExpression.Aggregate::distinct)
                || aggregates.stream().anyMatch(aggregate -> aggregate.filter() != null
                || !aggregate.extras().isEmpty() || !aggregate.order().isEmpty()
                || aggregate.function().name().equals("FIRST"))) {
            return null;
        }
        // As in distinct: a DISTINCT over a group key stays in the one aggregate.
        if (aggregates.stream().anyMatch(aggregate -> aggregate.distinct() && (aggregate.argument() == null
                || groups.stream().anyMatch(group -> same(group, aggregate.argument()))))) {
            return null;
        }
        final var names = new ArrayList<String>(groups.size());
        final var tables = new HashSet<String>();
        // The keys over an inner `GROUP BY k, d`, and the outer aggregate's: a column by itself, any other key by its
        // positional column.
        final var references = new ArrayList<LogicalExpression>(groups.size());
        for (var i = 0; i < groups.size(); i++) {
            final var group = groups.get(i);
            names.add(key(group, i));
            references.add(reference(group, i));
            if (group instanceof LogicalExpression.Column column) {
                tables.add(column.table());
            }
        }
        if (new HashSet<>(names).size() != names.size() || tables.size() > 1) {
            return null;
        }
        final var slots = new ArrayList<String>(aggregates.size());
        for (var i = 0; i < aggregates.size(); i++) {
            slots.add("__d$" + i);
        }
        final var columns = new ArrayList<>(names);
        columns.addAll(slots);
        final var lanes = new ArrayList<LogicalPlan>();
        for (var i = 0; i < aggregates.size(); i++) {
            if (!aggregates.get(i).distinct()) {
                continue;
            }
            final var keys = new ArrayList<>(groups);
            keys.add(aggregates.get(i).argument());
            final var inner = new LogicalPlan.Aggregate(input, keys, List.of(), List.of());
            final var expressions = new ArrayList<>(references);
            for (var slot = 0; slot < aggregates.size(); slot++) {
                expressions.add(slot == i ? reference(aggregates.get(i).argument(), groups.size()) : empty());
            }
            lanes.add(new LogicalPlan.Projection(inner, expressions, columns));
        }
        if (aggregates.stream().anyMatch(aggregate -> !aggregate.distinct())) {
            final var expressions = new ArrayList<>(groups);
            for (final var aggregate : aggregates) {
                expressions.add(aggregate.distinct() ? empty() : aggregate.argument() != null ? aggregate.argument()
                        : new LogicalExpression.Literal(1L, DataType.INT64));
            }
            lanes.add(new LogicalPlan.Projection(input, expressions, columns));
        }
        final var outers = new ArrayList<LogicalExpression.Aggregate>(aggregates.size());
        for (var i = 0; i < aggregates.size(); i++) {
            final var argument = aggregates.get(i).argument();
            outers.add(new LogicalExpression.Aggregate(aggregates.get(i).function(), new LogicalExpression.Column(
                    slots.get(i), null, argument == null ? DataType.INT64 : argument.type(), true), false, null));
        }
        final var union = new LogicalPlan.Union(lanes);
        final var table = tables.isEmpty() ? null : tables.iterator().next();
        return new LogicalPlan.Aggregate(table == null ? union : new LogicalPlan.Alias(table, union), references,
                outers, aliases);
    }

    /**
     * {@code expression} with every aggregate call replaced by a reference to the column the aggregate step emits
     * for it, each registered in {@code into} on first sight. An aggregate may stand anywhere
     * in an expression ({@code SUM(x) + 1}, {@code ROUND(AVG(x), 2)}, {@code CASE WHEN SUM(x) > 5 ...}). It returns
     * a parsed expression, so what surrounds the aggregate is converted as any expression is. The shapes walked
     * here are the ones {@link LogicalPlanBuilder#aggregate} searches.
     */

    /**
     * The NULL of a slot a lane does not fill.
     */
    private static LogicalExpression empty() {
        return new LogicalExpression.Literal(null, DataType.NULL);
    }

    /**
     * {@code agg(DISTINCT e) ... GROUP BY k} as an inner {@code GROUP BY k, e}, which deduplicates the pairs, under an
     * outer {@code GROUP BY k} with the plain {@code agg(e)}. It applies when every aggregate is DISTINCT over the same
     * expression and none is a group key; null otherwise. An aggregate with a FILTER is left to the one aggregate,
     * since the inner step would deduplicate rows the filter drops.
     */
    private static LogicalPlan distinct(final LogicalPlan input, final List<LogicalExpression> groups,
                                        final List<LogicalExpression.Aggregate> aggregates, final List<String> aliases) {
        // The rewrite rebuilds each aggregate from its argument alone, so one with extras stays as it is.
        if (aggregates.isEmpty() || !aggregates.stream().allMatch(aggregate -> aggregate.distinct()
                && aggregate.filter() == null && aggregate.extras().isEmpty() && aggregate.order().isEmpty())) {
            return null;
        }
        final var first = aggregates.getFirst().argument();
        if (first == null) {
            return null; // COUNT(DISTINCT *) has no argument
        }
        if (!aggregates.stream().allMatch(aggregate -> aggregate.argument() != null
                && same(aggregate.argument(), first))) {
            return null;
        }
        // A DISTINCT over a group key has one value per group, so the one aggregate is already bounded.
        if (groups.stream().anyMatch(group -> same(group, first))) {
            return null;
        }
        final var keys = new ArrayList<>(groups);
        keys.add(first);
        final var inner = new LogicalPlan.Aggregate(input, keys, List.of(), List.of());
        // The outer reads the inner's output: a column key keeps its name, any other is `group$i` there.
        final var argument = reference(first, groups.size());
        final var outers = new ArrayList<LogicalExpression.Aggregate>(aggregates.size());
        for (final var aggregate : aggregates) {
            outers.add(new LogicalExpression.Aggregate(aggregate.function(), argument, false, null));
        }
        final var references = new ArrayList<LogicalExpression>(groups.size());
        for (var i = 0; i < groups.size(); i++) {
            references.add(reference(groups.get(i), i));
        }
        return new LogicalPlan.Aggregate(inner, references, outers, aliases);
    }

    private static LogicalExpression reference(final LogicalExpression expression, final int index) {
        return expression instanceof LogicalExpression.Column ? expression
                : new LogicalExpression.Column("group" + index, null, expression.type(), true);
    }

    /**
     * {@code expression} with each part that is a group key read from that key's output column. After the aggregate
     * step only the keys and aggregates remain, so {@code SELECT k % 2} over {@code GROUP BY k % 2} reads
     * {@code group0}. A bare column matches the one key column of its name ({@code SELECT a ... GROUP BY t.a}); a
     * qualified one matches a bare key only when it names the same column of {@code scope}, the step's input
     * ({@code SELECT t.a ... GROUP BY a}), so an unknown qualifier ({@code zz.a}) is left to binding, which refuses it.
     */
    private static LogicalExpression rewrite(final LogicalExpression expression, final List<LogicalExpression> groups,
                                             final List<Field> scope) {
        return replace(expression, part -> {
            for (var i = 0; i < groups.size(); i++) {
                if (same(part, groups.get(i))) {
                    return key(groups, i);
                }
            }
            if (part instanceof LogicalExpression.Column column) {
                var found = -1;
                var named = 0;
                for (var i = 0; i < groups.size(); i++) {
                    if (groups.get(i) instanceof LogicalExpression.Column(var name, var table, var _, var _)
                            && name.equals(column.name()) && (column.table() == null || table == null
                            && field(scope, name, column.table()) >= 0
                            && field(scope, name, column.table()) == field(scope, name, null))) {
                        found = i;
                        named++;
                    }
                }
                if (named == 1) {
                    return key(groups, found);
                }
            }
            return null;
        });
    }

    /**
     * Whether group keys {@code a} and {@code b} are one key: structurally equal, or columns naming the same field of
     * {@code scope} ({@code t.dept} and {@code dept}).
     */
    private static boolean alike(final LogicalExpression a, final LogicalExpression b, final List<Field> scope) {
        if (same(a, b)) {
            return true;
        }
        if (!(a instanceof LogicalExpression.Column first) || !(b instanceof LogicalExpression.Column second)) {
            return false;
        }
        final var index = field(scope, first.name(), first.table());
        return index >= 0 && index == field(scope, second.name(), second.table());
    }

    /**
     * The index of the one column of {@code scope} named {@code name} with qualifier {@code qualifier} (any, when
     * null), or -1 when there is none or more than one.
     */
    private static int field(final List<Field> scope, final String name, final String qualifier) {
        var found = -1;
        for (var i = 0; i < scope.size(); i++) {
            final var field = scope.get(i);
            if (field.name().equals(name) && (qualifier == null || qualifier.equals(field.qualifier()))) {
                if (found >= 0) {
                    return -1;
                }
                found = i;
            }
        }
        return found;
    }

    // The column group key `index` is emitted as, keeping a key column's qualifier so `t.id` and `u.id` stay apart.
    private static LogicalExpression key(final List<LogicalExpression> groups, final int index) {
        final var group = groups.get(index);
        return new LogicalExpression.Column(key(group, index),
                group instanceof LogicalExpression.Column column ? column.table() : null, group.type(), true);
    }

    /**
     * Ok when every column {@code expression} reads is a group key or an aggregate ({@code aggregates} are their
     * column names), which have one value per group.
     */
    private static Result<Void, ErrorDetails> grouped(final LogicalExpression expression,
                                                      final List<LogicalExpression> groups, final List<String> aggregates) {
        final var keys = new HashSet<String>();
        for (var i = 0; i < groups.size(); i++) {
            keys.add(key(groups.get(i), i));
        }
        final var columns = new ArrayList<LogicalExpression.Column>();
        replace(expression, part -> {
            if (part instanceof LogicalExpression.Column column) {
                columns.add(column);
            }
            return null;
        });
        for (final var column : columns) {
            if (!LogicalPlan.internal(column.table()) && !keys.contains(column.name())
                    && !aggregates.contains(column.name())) {
                final var name = column.table() == null ? column.name() : column.table() + "." + column.name();
                return Result.fail(Kind.INVALID, "Column \"" + name + "\" must appear in the GROUP BY clause or be "
                        + "used in an aggregate function");
            }
        }
        return Result.ok(null);
    }

    /**
     * {@code expression} with each part {@code swap} gives a replacement for replaced, outermost first.
     * It walks into IN as well (a group key inside IN is found).
     *
     * @param expression the expression
     * @param swap       the replacement of a part, or null to keep it and walk into it
     * @return the expression with its parts replaced
     */
    static LogicalExpression replace(final LogicalExpression expression,
                                     final Function<LogicalExpression, LogicalExpression> swap) {
        final var swapped = swap.apply(expression);
        if (swapped != null) {
            return swapped;
        }
        return switch (expression) {
            case LogicalExpression.Binary(var left, var operator, var right) ->
                    new LogicalExpression.Binary(replace(left, swap), operator, replace(right, swap));
            case LogicalExpression.Cast(var operand, var type, var precision, var scale, var lenient) ->
                    new LogicalExpression.Cast(replace(operand, swap), type, precision, scale, lenient);
            case LogicalExpression.Call(var name, var arguments, var type) ->
                    new LogicalExpression.Call(name, arguments.stream().map(argument -> replace(argument, swap)).toList(),
                            type);
            case LogicalExpression.Case(var whens, var otherwise) -> new LogicalExpression.Case(whens.stream()
                    .map(when -> new LogicalExpression.Case.When(replace(when.condition(), swap),
                            replace(when.result(), swap))).toList(),
                    otherwise == null ? null : replace(otherwise, swap));
            case LogicalExpression.In(var value, var list, var negated) -> new LogicalExpression.In(
                    replace(value, swap), list.stream().map(element -> replace(element, swap)).toList(), negated);
            default -> expression; // a column, literal or aggregate
        };
    }

    /**
     * Structural equality of two optional expressions: both absent, or {@link #same}.
     */
    private static boolean same(final LogicalExpression a, final LogicalExpression b) {
        if (a == null || b == null) {
            return a == b;
        }
        return equal(a, b);
    }

    /**
     * Structural equality of logical expressions. Shapes it does not know compare unequal,
     * so a query with them falls back to the plain aggregate. A CAST compares its decimal precision and scale too.
     *
     * @param a an expression
     * @param b another
     * @return whether the two are alike
     */
    static boolean equal(final LogicalExpression a, final LogicalExpression b) {
        if (a == b) {
            return true;
        }
        return switch (a) {
            case LogicalExpression.Column(var name, var table, var _, var _)
                    when b instanceof LogicalExpression.Column column ->
                    name.equals(column.name()) && Objects.equals(table, column.table());
            case LogicalExpression.Literal(var value, var type) when b instanceof LogicalExpression.Literal(
                    Object value2, DataType type2
            ) -> Objects.equals(value, value2) && type == type2;
            case LogicalExpression.Binary(var left, var operator, var right)
                    when b instanceof LogicalExpression.Binary(
                    LogicalExpression left1, org.libdbm.bigdata.sql.internal.BinaryOperator operator1,
                    LogicalExpression right1
            ) -> operator == operator1 && equal(left, left1) && equal(right, right1);
            case LogicalExpression.Cast(var operand, var type, var precision, var scale, var lenient)
                    when b instanceof LogicalExpression.Cast(
                    LogicalExpression expression, DataType type1, Integer precision1, Integer scale1, boolean lenient1
            ) -> type == type1 && Objects.equals(precision, precision1)
                    && Objects.equals(scale, scale1) && lenient == lenient1
                    && equal(operand, expression);
            case LogicalExpression.Call(var name, var arguments, var _) when b instanceof LogicalExpression.Call call ->
                // SQL function names are case-insensitive: `UPPER(x)` is `upper(x)`.
                    name.equalsIgnoreCase(call.name()) && arguments.size() == call.arguments().size()
                            && all(arguments, call.arguments());
            case LogicalExpression.Case(var whens, var otherwise) when b instanceof LogicalExpression.Case(
                    List<LogicalExpression.Case.When> whens1, LogicalExpression otherwise1
            ) -> whens.size() == whens1.size() && branches(whens, whens1)
                    && same(otherwise, otherwise1);
            case LogicalExpression.In(var value, var list, var negated) when b instanceof LogicalExpression.In(
                    LogicalExpression value1, List<LogicalExpression> list1, boolean negated1
            ) -> negated == negated1 && list.size() == list1.size() && equal(value, value1)
                    && all(list, list1);
            default -> false;
        };
    }

    /**
     * Whether two ORDER BY lists inside calls are alike: their keys {@link #equal} and their directions the same.
     */
    private static boolean ordered(final List<LogicalPlan.Order> a, final List<LogicalPlan.Order> b) {
        if (a.size() != b.size()) {
            return false;
        }
        for (var i = 0; i < a.size(); i++) {
            if (a.get(i).ascending() != b.get(i).ascending() || a.get(i).nullsFirst() != b.get(i).nullsFirst()
                    || !equal(a.get(i).expression(), b.get(i).expression())) {
                return false;
            }
        }
        return true;
    }

    private static boolean all(final List<LogicalExpression> a, final List<LogicalExpression> b) {
        for (var i = 0; i < a.size(); i++) {
            if (!equal(a.get(i), b.get(i))) {
                return false;
            }
        }
        return true;
    }

    private static boolean branches(final List<LogicalExpression.Case.When> a,
                                    final List<LogicalExpression.Case.When> b) {
        for (var i = 0; i < a.size(); i++) {
            if (!equal(a.get(i).condition(), b.get(i).condition()) || !equal(a.get(i).result(), b.get(i).result())) {
                return false;
            }
        }
        return true;
    }

    /**
     * The aggregate step over {@code input} with the statement's HAVING and SELECT list above it.
     *
     * @param node  the SELECT
     * @param input the plan of its FROM and WHERE
     * @param sets  under grouping sets, each set as the indexes of the GROUP BY items it groups by; null for a plain
     *              GROUP BY
     * @return the plan with the ORDER BY keys over its output and the columns to trim after the sort, or an Err:
     * INVALID for a GROUP BY position, a wrong number of aggregate arguments, a column neither grouped nor
     * aggregated, or a nested aggregate; UNSUPPORTED for an aggregate in ORDER BY under DISTINCT or a set
     * operation, and for {@code SELECT *} with a global aggregate
     */
    Result<LogicalPlanBuilder.Shaped, ErrorDetails> plan(final Statement.Select node, final LogicalPlan input,
                                                         final List<List<Integer>> sets) {
        // The step's input columns, each with its qualifier, against which a qualified reference to a key is checked.
        final var scope = LogicalPlanBuilder.qualified(input);
        // Group keys as logical expressions (empty for a global aggregate); a repeated key is one key.
        final var groups = new ArrayList<LogicalExpression>(node.groups().size());
        // A subquery in GROUP BY is a mark over the input rows; the same expression written in the SELECT list, HAVING
        // or ORDER BY reads that key.
        final var source = new LogicalPlan[]{input};
        final var written = new HashMap<Expression, Expression>();
        // Each GROUP BY item's key among the groups, so a set reads the key its items stand for.
        final var positions = new ArrayList<Integer>(node.groups().size());
        for (final var group : node.groups()) {
            final var converted = target(group, node.items(), input).then(target -> LogicalPlanBuilder.aggregate(
                            target) ? Result.fail(Kind.INVALID, "GROUP BY cannot contain an aggregate: group by a column or "
                            + "expression of the input") : keyed(target, source, written))
                    .then(converter::convert);
            if (!(converted instanceof Ok<LogicalExpression, ErrorDetails>(var value))) {
                return converted.cast();
            }
            var position = -1;
            for (var i = 0; i < groups.size() && position < 0; i++) {
                if (alike(groups.get(i), value, scope)) {
                    position = i;
                }
            }
            if (position < 0) {
                position = groups.size();
                groups.add(value);
            }
            positions.add(position);
        }
        // Each set as the indexes of its keys among the groups, each once.
        final var keyed = sets == null ? null : sets.stream().map(set -> set.stream().map(positions::get).distinct()
                .toList()).toList();
        // Under DISTINCT or a set operation an ORDER BY aggregate's column cannot be carried to the sort, so ORDER
        // BY must name an output column, as SQL requires anyway.
        if ((node.distinct() || !node.operations().isEmpty())
                && node.orders().stream().anyMatch(order -> LogicalPlanBuilder.aggregate(order.expression()))) {
            return Result.fail(Kind.UNSUPPORTED, ORDERED);
        }
        final var star = LogicalPlanBuilder.star(node.items());
        // `SELECT *` under GROUP BY lists every input column, each of which must be grouped.
        final var listed = star && !groups.isEmpty() ? starred(scope, groups)
                : Result.<List<Integer>, ErrorDetails>ok(List.of());
        if (!(listed instanceof Ok<List<Integer>, ErrorDetails>(var columns))) {
            return listed.cast();
        }
        final var expanded = star ? Result.<List<Statement.Item>, ErrorDetails>ok(node.items())
                : LogicalPlanBuilder.expand(input, node.items());
        if (!(expanded instanceof Ok<List<Statement.Item>, ErrorDetails>(var items))) {
            return expanded.cast();
        }

        // Lift the aggregates out of the SELECT list, HAVING and ORDER BY before building the step, which must
        // compute every aggregate the statement names, wherever it is written. A subquery in an aggregate's argument
        // is a mark over the input rows.
        final var lifted = new Lifted();
        final var selections = new ArrayList<Expression>(items.size());
        for (final var item : items) {
            final var hoisted = keyed(item.expression(), written).then(value -> inputs(value, source))
                    .then(value -> hoist(value, lifted));
            if (!(hoisted instanceof Ok<Expression, ErrorDetails>(var value))) {
                return hoisted.cast();
            }
            selections.add(value);
        }
        Expression having = null;
        if (node.having() != null) {
            final var hoisted = keyed(node.having(), written).then(value -> inputs(value, source))
                    .then(value -> hoist(value, lifted));
            if (!(hoisted instanceof Ok<Expression, ErrorDetails>(var value))) {
                return hoisted.cast();
            }
            having = value;
        }
        Expression qualify = null;
        if (node.qualify() != null) {
            final var hoisted = keyed(node.qualify(), written).then(value -> inputs(value, source))
                    .then(value -> hoist(value, lifted));
            if (!(hoisted instanceof Ok<Expression, ErrorDetails>(var value))) {
                return hoisted.cast();
            }
            qualify = value;
        }
        // ORDER BY last, so `__agg$i` numbering follows the SELECT list, and an aggregate written there too binds to
        // the same column.
        final var orderings = new ArrayList<Expression>(node.orders().size());
        for (final var order : node.orders()) {
            final var hoisted = keyed(order.expression(), written).then(value -> inputs(value, source))
                    .then(value -> hoist(value, lifted));
            if (!(hoisted instanceof Ok<Expression, ErrorDetails>(var value))) {
                return hoisted.cast();
            }
            orderings.add(value);
        }
        // Under grouping sets the aggregate is one node over every set, its DISTINCT calls held per group: a
        // two-level rewrite would group the lower level by every key, not by each set's.
        LogicalPlan plan = keyed != null ? new LogicalPlan.Aggregate(source[0], groups, lifted.expressions,
                lifted.aliases, keyed) : build(source[0], groups, lifted.expressions, lifted.aliases);

        // HAVING filters the step's output, where the aggregates are column references. A group key written as an
        // expression is read from its column too, as the step's input is gone. Any other column is ungrouped, as in the
        // SELECT list.
        if (having != null) {
            // A subquery in HAVING is a mark over the groups.
            if (subqueries.marks(having)) {
                final var marked = subqueries.marked(plan, having);
                if (!(marked instanceof Ok<Subqueries.Marked, ErrorDetails>(var value))) {
                    return marked.cast();
                }
                plan = value.plan();
                having = value.expression();
            }
            final var converted = converter.convert(having);
            if (!(converted instanceof Ok<LogicalExpression, ErrorDetails>(var value))) {
                return converted.cast();
            }
            final var condition = rewrite(value, groups, scope);
            final var grouped = grouped(condition, groups, lifted.aliases);
            if (!grouped.ok()) {
                return grouped.cast();
            }
            plan = new LogicalPlan.Filter(plan, condition);
        }

        // Window calls, after HAVING and before the projection: each becomes a column of a Window node, its arguments
        // and keys read over the step's output.
        final var windows = new ArrayList<Windows.Lifted>();
        for (var i = 0; i < selections.size(); i++) {
            final var walked = Windows.lift(selections.get(i), windows, node.windows());
            if (!(walked instanceof Ok<Expression, ErrorDetails>(var value))) {
                return walked.cast();
            }
            selections.set(i, value);
        }
        for (var i = 0; i < orderings.size(); i++) {
            final var walked = Windows.lift(orderings.get(i), windows, node.windows());
            if (!(walked instanceof Ok<Expression, ErrorDetails>(var value))) {
                return walked.cast();
            }
            orderings.set(i, value);
        }
        // QUALIFY filters the windowed rows; a SELECT alias in it means its item, as in HAVING.
        if (qualify != null) {
            final var named = new ArrayList<Statement.Item>(items.size());
            for (var i = 0; i < items.size(); i++) {
                named.add(new Statement.Item(selections.get(i), items.get(i).alias()));
            }
            final var walked = Windows.lift(LogicalPlanBuilder.aliased(qualify, named, node.groups(),
                    LogicalPlanBuilder.qualified(input)), windows, node.windows());
            if (!(walked instanceof Ok<Expression, ErrorDetails>(var value))) {
                return walked.cast();
            }
            qualify = value;
        }
        final Function<Expression, Result<LogicalExpression, ErrorDetails>> over = expression -> converter
                .convert(expression).then(value -> {
                    final var converted = rewrite(value, groups, scope);
                    return grouped(converted, groups, lifted.aliases).map(valid -> converted);
                });
        if (!windows.isEmpty()) {
            final var windowed = Windows.plan(plan, windows, over);
            if (!(windowed instanceof Ok<LogicalPlan, ErrorDetails>(var value))) {
                return windowed.cast();
            }
            plan = value;
        }
        if (qualify != null) {
            final var condition = over.apply(qualify);
            if (!(condition instanceof Ok<LogicalExpression, ErrorDetails>(var value))) {
                return condition.cast();
            }
            plan = new LogicalPlan.Filter(plan, value);
        }

        if (!star) {
            final var expressions = new ArrayList<LogicalExpression>(items.size());
            final var aliases = new ArrayList<String>(items.size());
            for (var i = 0; i < items.size(); i++) {
                // A subquery in the SELECT list is a mark over the groups.
                var selection = selections.get(i);
                if (subqueries.marks(selection)) {
                    final var marked = subqueries.marked(plan, selection);
                    if (!(marked instanceof Ok<Subqueries.Marked, ErrorDetails>(var value))) {
                        return marked.cast();
                    }
                    plan = value.plan();
                    selection = value.expression();
                }
                final var converted = converter.convert(selection);
                if (!(converted instanceof Ok<LogicalExpression, ErrorDetails>(var value))) {
                    return converted.cast();
                }
                // What is left besides the aggregates is group keys, each read from its own emitted column.
                final var expression = rewrite(value, groups, scope);
                final var grouped = grouped(expression, groups, lifted.aliases);
                if (!grouped.ok()) {
                    return grouped.cast();
                }
                expressions.add(expression);
                final var item = items.get(i);
                aliases.add(item.alias() != null ? item.alias() : LogicalPlanBuilder.name(item.expression()));
            }
            // Two unaliased items of one name (`COUNT(*), COUNT(x)`) must not repeat it.
            LogicalPlanBuilder.number(aliases, items);
            LogicalPlanBuilder.unique(aliases, items);
            final var ordered = order(plan, node, orderings);
            if (!(ordered instanceof Ok<LogicalPlan, ErrorDetails>(var value))) {
                return ordered.cast();
            }
            plan = value;
            final var sorts = sorts(orderings, groups, scope, LogicalPlanBuilder.written(node, items, aliases));
            if (!(sorts instanceof Ok<List<LogicalExpression>, ErrorDetails>(var keys))) {
                return sorts.cast();
            }
            final var extras = carry(node, keys, groups, marked(plan, lifted.aliases), aliases);
            expressions.addAll(extras);
            final var outputs = new ArrayList<>(aliases);
            extras.forEach(extra -> outputs.add(((LogicalExpression.Column) extra).name()));
            return Result.ok(new LogicalPlanBuilder.Shaped(new LogicalPlan.Projection(plan, expressions, outputs),
                    keys, extras.isEmpty() ? null : List.copyOf(aliases)));
        }
        // `SELECT *` with a global aggregate has no columns to give.
        if (groups.isEmpty()) {
            return Result.fail(Kind.UNSUPPORTED, "SELECT * with a global aggregate has no grouping columns; list the "
                    + "grouped columns explicitly or add a GROUP BY");
        }
        final var marks = order(plan, node, orderings);
        if (!(marks instanceof Ok<LogicalPlan, ErrorDetails>(var marked))) {
            return marks.cast();
        }
        final var grouped = marked != plan;
        plan = marked;
        final var sorts = sorts(orderings, groups, scope, Map.of());
        if (!(sorts instanceof Ok<List<LogicalExpression>, ErrorDetails>(var keys))) {
            return sorts.cast();
        }
        // `SELECT *` under GROUP BY lists the input columns, in input order, each read from its key. When the keys
        // are those columns in that order and no aggregate column needs dropping, the step's output is the answer.
        // Otherwise drop the columns of the aggregates HAVING needed, but carry those ORDER BY needs to the sort.
        var ordered = columns.size() == groups.size();
        for (var i = 0; i < columns.size(); i++) {
            ordered &= columns.get(i) == i;
        }
        if (ordered && lifted.expressions.isEmpty() && !grouped) {
            return Result.ok(new LogicalPlanBuilder.Shaped(plan, keys, null));
        }
        final var names = new ArrayList<String>(columns.size());
        for (final var index : columns) {
            names.add(key(groups.get(index), index));
        }
        final var expressions = new ArrayList<LogicalExpression>(columns.size());
        final var aliases = new ArrayList<String>(columns.size());
        // A name two keys share is numbered (`id`, `id_1`), as the SELECT list numbers it.
        final var numbered = Schema.numbered(names);
        for (var i = 0; i < columns.size(); i++) {
            expressions.add(rewrite(groups.get(columns.get(i)), groups, scope));
            aliases.add(numbered.get(i));
        }
        final var extras = carry(node, keys, groups, marked(plan, lifted.aliases), aliases);
        expressions.addAll(extras);
        final var outputs = new ArrayList<>(aliases);
        extras.forEach(extra -> outputs.add(((LogicalExpression.Column) extra).name()));
        return Result.ok(new LogicalPlanBuilder.Shaped(new LogicalPlan.Projection(plan, expressions, outputs), keys,
                extras.isEmpty() ? null : List.copyOf(aliases)));
    }

    /**
     * The ORDER BY keys over the aggregate step's output: each hoisted ordering converted, with its group keys read
     * from their emitted columns; a qualified column the SELECT list outputs is read from its output name
     * ({@link LogicalPlanBuilder#written(LogicalExpression, Map)}).
     */
    private Result<List<LogicalExpression>, ErrorDetails> sorts(final List<Expression> orderings,
                                                                final List<LogicalExpression> groups, final List<Field> scope, final Map<String, String> outputs) {
        final var out = new ArrayList<LogicalExpression>(orderings.size());
        for (final var ordering : orderings) {
            final var converted = converter.convert(ordering);
            if (!(converted instanceof Ok<LogicalExpression, ErrorDetails>(var value))) {
                return converted.cast();
            }
            final var key = rewrite(LogicalPlanBuilder.written(value, outputs), groups, scope);
            // A qualified column left reads no key: an unknown qualifier (`zz.dept`) or an ungrouped column, which
            // the sort would otherwise read by its bare name.
            final var stray = stray(key, column -> {
                if (LogicalPlan.internal(column.table())) {
                    return true;
                }
                for (var i = 0; i < groups.size(); i++) {
                    final var reference = (LogicalExpression.Column) key(groups, i);
                    if (reference.name().equals(column.name()) && Objects.equals(reference.table(), column.table())) {
                        return true;
                    }
                }
                return false;
            });
            if (stray != null) {
                return Result.fail(Kind.INVALID, "Unknown column: " + stray);
            }
            // A mark is carried through the projection under its name, which the sort reads.
            out.add(replace(key, part -> part instanceof LogicalExpression.Column(
                    var name, var table, var type,
                    var nullable
            ) && LogicalPlan.internal(table)
                    ? new LogicalExpression.Column(name, null, type, nullable) : null));
        }
        return Result.ok(out);
    }

    /**
     * The GROUP BY target {@code target}, a subquery in it read from a mark joined onto {@code source}'s plan, and
     * recorded in {@code written} by what it was, so the same expression elsewhere reads the key.
     */
    private Result<Expression, ErrorDetails> keyed(final Expression target, final LogicalPlan[] source,
                                                   final Map<Expression, Expression> written) {
        if (!subqueries.marks(target)) {
            return Result.ok(target);
        }
        return subqueries.marked(source[0], target).map(marked -> {
            source[0] = marked.plan();
            written.put(target, marked.expression());
            return marked.expression();
        });
    }

    /**
     * {@code plan}, the groups, with the mark of each subquery left in {@code orderings} (which then read it) joined
     * on: a subquery in ORDER BY is a mark over the groups. Under DISTINCT or a set operation the caller marks the
     * output instead.
     */
    private Result<LogicalPlan, ErrorDetails> order(final LogicalPlan plan, final Statement.Select node,
                                                    final List<Expression> orderings) {
        var out = plan;
        if (node.distinct() || !node.operations().isEmpty()) {
            return Result.ok(out);
        }
        for (var i = 0; i < orderings.size(); i++) {
            if (!subqueries.marks(orderings.get(i))) {
                continue;
            }
            final var marked = subqueries.marked(out, orderings.get(i));
            if (!(marked instanceof Ok<Subqueries.Marked, ErrorDetails>(var value))) {
                return marked.cast();
            }
            out = value.plan();
            orderings.set(i, value.expression());
        }
        return Result.ok(out);
    }

    /**
     * {@code expression} with each aggregate call that holds a subquery read from a mark over the input rows, which
     * {@code source} holds and gains the mark joins.
     */
    private Result<Expression, ErrorDetails> inputs(final Expression expression, final LogicalPlan[] source) {
        if (!(expression instanceof Expression.Call call) || !Functions.aggregate(call.name())) {
            return Subqueries.rebuild(expression, part -> inputs(part, source));
        }
        if (!subqueries.marks(expression)) {
            return Result.ok(expression);
        }
        return subqueries.marked(source[0], expression).map(marked -> {
            source[0] = marked.plan();
            return marked.expression();
        });
    }

    private Result<Expression, ErrorDetails> hoist(final Expression expression, final Lifted into) {
        if (!LogicalPlanBuilder.aggregate(expression)) {
            return Result.ok(expression);
        }
        return switch (expression) {
            case Expression.Call call when Functions.aggregate(call.name()) && call.window() == null ->
                    lift(call).map(aggregate -> new Expression.Column(null, into.bind(aggregate), true));
            // A windowed aggregate is a window call: its arguments and its window may hold aggregates.
            case Expression.Call call -> hoist(call.arguments(), into).then(arguments -> Subqueries.window(
                    call.window(), part -> hoist(part, into)).map(window -> new Expression.Call(call.name(),
                    arguments, call.distinct(), call.filter(), call.orders(), window)));
            case Expression.Binary(var left, var operator, var right) -> hoist(left, into)
                    .then(first -> hoist(right, into).map(second -> new Expression.Binary(first, operator, second)));
            case Expression.Unary(var operator, var operand) ->
                    hoist(operand, into).map(value -> new Expression.Unary(operator, value));
            case Expression.Cast(var operand, var type, var lenient) ->
                    hoist(operand, into).map(value -> new Expression.Cast(value, type, lenient));
            case Expression.In(var operand, var values, var select, var negated) -> hoist(operand, into)
                    .then(value -> hoist(values, into).map(list -> new Expression.In(value, list, select, negated)));
            case Expression.Quantified(var operand, var operator, var all, var select) -> hoist(operand, into)
                    .map(value -> new Expression.Quantified(value, operator, all, select));
            case Expression.Row(var values) -> hoist(values, into).map(Expression.Row::new);
            case Expression.Case(var operand, var whens, var otherwise) -> {
                Expression subject = null;
                if (operand != null) {
                    final var hoisted = hoist(operand, into);
                    if (!(hoisted instanceof Ok<Expression, ErrorDetails>(var value))) {
                        yield hoisted;
                    }
                    subject = value;
                }
                final var branches = new ArrayList<Expression.Case.When>(whens.size());
                for (final var when : whens) {
                    final var condition = hoist(when.condition(), into);
                    if (!(condition instanceof Ok<Expression, ErrorDetails>(var test))) {
                        yield condition;
                    }
                    final var result = hoist(when.result(), into);
                    if (!(result instanceof Ok<Expression, ErrorDetails>(var value))) {
                        yield result;
                    }
                    branches.add(new Expression.Case.When(test, value));
                }
                Expression fallback = null;
                if (otherwise != null) {
                    final var hoisted = hoist(otherwise, into);
                    if (!(hoisted instanceof Ok<Expression, ErrorDetails>(var value))) {
                        yield hoisted;
                    }
                    fallback = value;
                }
                yield Result.ok(new Expression.Case(subject, branches, fallback));
            }
            default -> Result.ok(expression);
        };
    }

    private Result<List<Expression>, ErrorDetails> hoist(final List<Expression> expressions, final Lifted into) {
        final var out = new ArrayList<Expression>(expressions.size());
        for (final var expression : expressions) {
            final var hoisted = hoist(expression, into);
            if (!(hoisted instanceof Ok<Expression, ErrorDetails>(var value))) {
                return hoisted.cast();
            }
            out.add(value);
        }
        return Result.ok(out);
    }

    /**
     * An aggregate call as a logical aggregate. COUNT takes {@code *} (no argument) or one; every other aggregate takes
     * the registry's arity ({@code COUNT takes 0 or 1 argument, not 2},
     * {@code QUANTILE_CONT takes 2 arguments, not 1}). The arguments after the first are its extras. Its result type is
     * a placeholder the physical builder refines.
     */
    private Result<LogicalExpression.Aggregate, ErrorDetails> lift(final Expression.Call call) {
        final var name = call.name().toUpperCase(Locale.ROOT);
        final var function = Functions.find(name).orElseThrow();
        final var count = call.arguments().size();
        if (count < function.least() || count > function.most()) {
            final var range = function.least() == function.most() ? String.valueOf(function.least())
                    : function.least() + " or " + function.most();
            return Result.fail(Kind.INVALID, name + " takes " + range + " argument" + (function.most() == 1 ? ""
                    : "s") + ", not " + count);
        }
        // Standard SQL allows no aggregate in an aggregate's argument or FILTER (PostgreSQL and DuckDB refuse it).
        if (call.arguments().stream().anyMatch(LogicalPlanBuilder::aggregate)
                || call.orders().stream().anyMatch(order -> LogicalPlanBuilder.aggregate(order.expression()))) {
            return Result.fail(Kind.INVALID, "An aggregate cannot be nested inside another (" + name + ")");
        }
        if (call.filter() != null && LogicalPlanBuilder.aggregate(call.filter())) {
            return Result.fail(Kind.INVALID, "An aggregate function is not allowed in FILTER: " + name);
        }
        // Standard SQL has no COUNT(DISTINCT *), and PostgreSQL and DuckDB refuse it.
        if (count == 0 && call.distinct()) {
            return Result.fail(Kind.INVALID, name + "(DISTINCT *) is not allowed: name the columns, as in " + name
                    + "(DISTINCT a)");
        }
        LogicalExpression argument = null;
        if (count > 0) {
            final var converted = converter.convert(call.arguments().getFirst());
            if (!(converted instanceof Ok<LogicalExpression, ErrorDetails>(var value))) {
                return converted.cast();
            }
            argument = value;
        }
        final var extras = new ArrayList<LogicalExpression>();
        for (final var extra : call.arguments().subList(Math.min(1, count), count)) {
            final var converted = converter.convert(extra);
            if (!(converted instanceof Ok<LogicalExpression, ErrorDetails>(var value))) {
                return converted.cast();
            }
            extras.add(value);
        }
        // ORDER BY changes only the aggregates that depend on the order; any other reads it as none.
        final var order = new ArrayList<LogicalPlan.Order>();
        for (final var item : ORDERED_CALLS.contains(name) ? call.orders() : List.<Statement.Order>of()) {
            final var converted = converter.convert(item.expression());
            if (!(converted instanceof Ok<LogicalExpression, ErrorDetails>(var value))) {
                return converted.cast();
            }
            order.add(new LogicalPlan.Order(value, item.ascending(), item.nullsFirst()));
        }
        LogicalExpression filter = null;
        if (call.filter() != null) {
            final var converted = converter.convert(call.filter());
            if (!(converted instanceof Ok<LogicalExpression, ErrorDetails>(var value))) {
                return converted.cast();
            }
            filter = value;
        }
        return Result.ok(new LogicalExpression.Aggregate(new LogicalExpression.Aggregate.Function(name,
                DataType.FLOAT64), argument, call.distinct(), filter, extras, order));
    }

    /**
     * The aggregates one statement computes, in the order first written, and the column each is emitted as. Held
     * per statement, never on the builder, which a subquery re-enters.
     */
    private static final class Lifted {

        private final List<LogicalExpression.Aggregate> expressions = new ArrayList<>();
        private final List<String> aliases = new ArrayList<>();

        /**
         * The column {@code aggregate} is emitted as, reusing one structurally equal (same function, DISTINCT,
         * argument and FILTER) so an aggregate written twice is computed once.
         */
        String bind(final LogicalExpression.Aggregate aggregate) {
            for (var i = 0; i < expressions.size(); i++) {
                final var other = expressions.get(i);
                if (other.function().name().equals(aggregate.function().name())
                        && other.distinct() == aggregate.distinct()
                        && same(other.argument(), aggregate.argument()) && same(other.filter(), aggregate.filter())
                        && other.extras().size() == aggregate.extras().size()
                        && all(other.extras(), aggregate.extras()) && ordered(other.order(), aggregate.order())) {
                    return aliases.get(i);
                }
            }
            expressions.add(aggregate);
            aliases.add("__agg$" + aliases.size());
            return aliases.getLast();
        }
    }
}

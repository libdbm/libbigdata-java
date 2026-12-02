package org.libdbm.bigdata.sql.internal.planner;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.Ok;
import org.libdbm.bigdata.core.Result;
import org.libdbm.bigdata.sql.internal.BinaryOperator;
import org.libdbm.bigdata.sql.internal.logical.LogicalExpression;
import org.libdbm.bigdata.sql.internal.logical.LogicalPlan;
import org.libdbm.bigdata.sql.parser.Expression;

import java.util.*;
import java.util.function.Function;

/**
 * Window function planning: each call in the SELECT list or ORDER BY becomes a column {@code __win$i} of a
 * {@link LogicalPlan.Window} node between HAVING and the projection, one node per distinct PARTITION BY, ORDER BY and
 * frame, stacked.
 */
final class Windows {

    private Windows() {
    }

    /**
     * {@code expression} with each window call read from the column it becomes, the calls added to {@code into}.
     * A window call inside another's arguments or window is INVALID, as in DuckDB.
     *
     * @param expression the expression
     * @param into       the calls lifted so far, in order
     * @param windows    the WINDOW clause's windows, by upper-case name
     * @return the expression, or an Err of kind INVALID for a nested window or a named window {@link #resolved}
     * refuses
     */
    static Result<Expression, ErrorDetails> lift(final Expression expression, final List<Lifted> into,
                                                 final Map<String, Expression.Window> windows) {
        if (expression instanceof Expression.Call call && call.window() != null) {
            if (Subqueries.children(call).stream().anyMatch(LogicalPlanBuilder::windowed)) {
                return Result.fail(Kind.INVALID, "A window function cannot be nested inside another");
            }
            final var window = resolved(call.window(), windows, Set.of());
            if (!(window instanceof Ok<Expression.Window, ErrorDetails>(var value))) {
                return window.cast();
            }
            final var name = "__win$" + into.size();
            into.add(new Lifted(new Expression.Call(call.name(), call.arguments(), call.distinct(), call.filter(),
                    call.orders(), value), name));
            return Result.ok(new Expression.Column(LogicalPlan.Window.SCOPE, name, true));
        }
        if (!LogicalPlanBuilder.windowed(expression)) {
            return Result.ok(expression);
        }
        return Subqueries.rebuild(expression, part -> lift(part, into, windows));
    }

    /**
     * {@code window} with the named window it starts with expanded, as the SQL standard has it.
     * The reference may add an ORDER BY or a frame the named one lacks, never a PARTITION BY.
     * {@code seen} holds the names being expanded, so a cycle is refused. An unknown name, a cycle, or what the
     * reference may not add is INVALID.
     */
    private static Result<Expression.Window, ErrorDetails> resolved(final Expression.Window window,
                                                                    final Map<String, Expression.Window> windows, final Set<String> seen) {
        final var name = window.name();
        if (name == null) {
            return Result.ok(window);
        }
        final var upper = name.toUpperCase(Locale.ROOT);
        final var named = windows.get(upper);
        if (named == null) {
            return Result.fail(Kind.INVALID, "Unknown window " + name);
        }
        if (seen.contains(upper)) {
            return Result.fail(Kind.INVALID, "Window " + name + " is defined through itself");
        }
        final var expanded = new HashSet<>(seen);
        expanded.add(upper);
        final var resolved = resolved(named, windows, expanded);
        if (!(resolved instanceof Ok<Expression.Window, ErrorDetails>(var base))) {
            return resolved;
        }
        if (!window.partitions().isEmpty()) {
            return Result.fail(Kind.INVALID, "A window naming " + name + " cannot add a PARTITION BY");
        }
        if (!window.orders().isEmpty() && !base.orders().isEmpty()) {
            return Result.fail(Kind.INVALID, "Window " + name + " already has an ORDER BY");
        }
        if (window.frame() != null && base.frame() != null) {
            return Result.fail(Kind.INVALID, "Window " + name + " already has a frame");
        }
        return Result.ok(new Expression.Window(null, base.partitions(),
                window.orders().isEmpty() ? base.orders() : window.orders(),
                window.frame() != null ? window.frame() : base.frame()));
    }

    /**
     * {@code plan} with a window node per distinct window of {@code calls}, stacked so that two with the same
     * partition keys are adjacent, the longer ORDER BY below.
     *
     * @param plan  the rows, after HAVING
     * @param calls the lifted calls
     * @param over  converts an expression over {@code plan}
     * @return the plan, or an Err: UNSUPPORTED for DISTINCT or FILTER in a window call, INVALID for a frame that
     * starts after it ends, or the conversion's Err
     */
    static Result<LogicalPlan, ErrorDetails> plan(final LogicalPlan plan, final List<Lifted> calls,
                                                  final Function<Expression, Result<LogicalExpression, ErrorDetails>> over) {
        final var groups = new ArrayList<Group>();
        for (final var lifted : calls) {
            final var call = lifted.call();
            if (call.distinct()) {
                return Result.fail(Kind.UNSUPPORTED, "DISTINCT in a window function is not supported ("
                        + call.name() + ")");
            }
            if (call.filter() != null) {
                return Result.fail(Kind.UNSUPPORTED, "FILTER in a window function is not supported (" + call.name()
                        + ")");
            }
            final var group = groups.stream().filter(other -> same(other.window(), call.window())).findFirst();
            if (group.isPresent()) {
                group.get().members().add(lifted);
            } else {
                final var members = new ArrayList<Lifted>();
                members.add(lifted);
                groups.add(new Group(call.window(), members));
            }
        }
        // A stable sort: by the partition keys, then the longer ORDER BY first.
        groups.sort(Comparator.comparing((Group group) -> partition(group.window()))
                .thenComparing(group -> -group.window().orders().size()));
        var result = plan;
        for (final var group : groups) {
            final var window = group.window();
            final var frame = frame(window, over);
            if (!(frame instanceof Ok<LogicalPlan.Window.Frame, ErrorDetails>(var bounds))) {
                return frame.cast();
            }
            final var partitions = new ArrayList<LogicalExpression>(window.partitions().size());
            for (final var key : window.partitions()) {
                final var converted = over.apply(key);
                if (!(converted instanceof Ok<LogicalExpression, ErrorDetails>(var value))) {
                    return converted.cast();
                }
                partitions.add(value);
            }
            final var orders = new ArrayList<LogicalPlan.Order>(window.orders().size());
            for (final var order : window.orders()) {
                final var converted = over.apply(order.expression());
                if (!(converted instanceof Ok<LogicalExpression, ErrorDetails>(var value))) {
                    return converted.cast();
                }
                orders.add(new LogicalPlan.Order(value, order.ascending(), order.nullsFirst()));
            }
            final var members = new ArrayList<LogicalPlan.Window.Call>(group.members().size());
            for (final var member : group.members()) {
                final var arguments = new ArrayList<LogicalExpression>(member.call().arguments().size());
                for (final var argument : member.call().arguments()) {
                    final var converted = over.apply(argument);
                    if (!(converted instanceof Ok<LogicalExpression, ErrorDetails>(var value))) {
                        return converted.cast();
                    }
                    arguments.add(value);
                }
                members.add(new LogicalPlan.Window.Call(member.call().name().toUpperCase(Locale.ROOT), arguments,
                        bounds, member.name()));
            }
            result = new LogicalPlan.Window(result, partitions, orders, members);
        }
        return Result.ok(result);
    }

    /**
     * The partition keys of {@code window} as the nodes are ordered by them: each column's name, else {@code ?}.
     */
    private static String partition(final Expression.Window window) {
        final var out = new ArrayList<String>();
        for (final var key : window.partitions()) {
            out.add(key instanceof Expression.Column column ? column.name().toLowerCase(Locale.ROOT) : "?");
        }
        return String.join(",", out);
    }

    /**
     * Whether {@code a} and {@code b} partition and order alike, with the same frame and no offset in either.
     * The names are canonical, so two keys are alike when they are equal.
     */
    private static boolean same(final Expression.Window a, final Expression.Window b) {
        if (!a.partitions().equals(b.partitions()) || !a.orders().equals(b.orders())) {
            return false;
        }
        if (a.frame() == null || b.frame() == null) {
            return a.frame() == null && b.frame() == null;
        }
        return a.frame().rows() == b.frame().rows() && a.frame().start().kind() == b.frame().start().kind()
                && a.frame().end().kind() == b.frame().end().kind() && a.frame().start().offset() == null
                && a.frame().end().offset() == null && b.frame().start().offset() == null
                && b.frame().end().offset() == null;
    }

    /**
     * {@code window}'s frame. Without one, the running frame with an ORDER BY and the whole
     * partition without, as in DuckDB. Each offset is carried as written, for the physical builder to read as a
     * constant; a RANGE offset over one order key is also the frame's bound, the key minus or plus the offset.
     */
    private static Result<LogicalPlan.Window.Frame, ErrorDetails> frame(final Expression.Window window,
                                                                        final Function<Expression, Result<LogicalExpression, ErrorDetails>> over) {
        final var frame = window.frame();
        if (frame == null) {
            return Result.ok(window.orders().isEmpty() ? LogicalPlan.Window.Frame.WHOLE
                    : LogicalPlan.Window.Frame.RUNNING);
        }
        final var start = bound(frame.start().kind());
        final var end = bound(frame.end().kind());
        if (start == LogicalPlan.Window.Bound.UNBOUNDED_FOLLOWING || end == LogicalPlan.Window.Bound.UNBOUNDED_PRECEDING
                || start.ordinal() > end.ordinal()) {
            return Result.fail(Kind.INVALID, "A window frame cannot start after it ends");
        }
        final var before = offset(frame.start(), over);
        if (!(before instanceof Ok<LogicalExpression, ErrorDetails>(var low))) {
            return before.cast();
        }
        final var after = offset(frame.end(), over);
        if (!(after instanceof Ok<LogicalExpression, ErrorDetails>(var high))) {
            return after.cast();
        }
        final var lower = range(window, frame, frame.start(), start, low, over);
        if (!(lower instanceof Ok<LogicalPlan.Window.Range, ErrorDetails>(var first))) {
            return lower.cast();
        }
        final var upper = range(window, frame, frame.end(), end, high, over);
        if (!(upper instanceof Ok<LogicalPlan.Window.Range, ErrorDetails>(var last))) {
            return upper.cast();
        }
        return Result.ok(new LogicalPlan.Window.Frame(frame.rows(), start, low, end, high, first, last));
    }

    /**
     * {@code bound}'s offset converted, or null for none.
     */
    private static Result<LogicalExpression, ErrorDetails> offset(final Expression.Bound bound,
                                                                  final Function<Expression, Result<LogicalExpression, ErrorDetails>> over) {
        return bound.offset() == null ? Result.ok(null) : over.apply(bound.offset());
    }

    /**
     * A RANGE bound with an offset over the one order key: the key and its bound value. A PRECEDING bound is before
     * the key in the sort's direction, below it ascending and above it descending. Null for a ROWS frame, a bound
     * without an offset, or more than one order key, which the physical builder refuses.
     */
    private static Result<LogicalPlan.Window.Range, ErrorDetails> range(final Expression.Window window,
                                                                        final Expression.Frame frame, final Expression.Bound bound, final LogicalPlan.Window.Bound kind,
                                                                        final LogicalExpression offset, final Function<Expression, Result<LogicalExpression, ErrorDetails>> over) {
        if (frame.rows() || bound.offset() == null || window.orders().size() != 1) {
            return Result.ok(null);
        }
        final var sort = window.orders().getFirst();
        final var before = kind == LogicalPlan.Window.Bound.PRECEDING;
        return over.apply(sort.expression()).map(key -> new LogicalPlan.Window.Range(key,
                new LogicalExpression.Binary(key, before == sort.ascending() ? BinaryOperator.MINUS
                        : BinaryOperator.PLUS, Objects.requireNonNull(offset))));
    }

    /**
     * The logical bound of the parsed {@code kind}.
     */
    private static LogicalPlan.Window.Bound bound(final Expression.Bound.Kind kind) {
        return switch (kind) {
            case UNBOUNDED_PRECEDING -> LogicalPlan.Window.Bound.UNBOUNDED_PRECEDING;
            case PRECEDING -> LogicalPlan.Window.Bound.PRECEDING;
            case CURRENT -> LogicalPlan.Window.Bound.CURRENT;
            case FOLLOWING -> LogicalPlan.Window.Bound.FOLLOWING;
            case UNBOUNDED_FOLLOWING -> LogicalPlan.Window.Bound.UNBOUNDED_FOLLOWING;
        };
    }

    /**
     * A window call lifted out of an expression, and the column it became.
     *
     * @param call the call, its window resolved
     * @param name the column's name
     */
    record Lifted(Expression.Call call, String name) {
    }

    /**
     * The calls of one window node and the window they share.
     */
    private record Group(Expression.Window window, List<Lifted> members) {
    }
}

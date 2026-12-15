package com.libdbm.bigdata.sql.internal.planner;

import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.sql.internal.BinaryOperator;
import com.libdbm.bigdata.sql.internal.logical.LogicalExpression;
import com.libdbm.bigdata.sql.internal.logical.LogicalPlan;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The optimizer rules: filter and projection pushdown into the table scans. The plan is immutable, so each
 * rule gives a copy with the scans it changes replaced, each scan known by identity (two scans of one file are two
 * relations).
 */
public final class Pushdown {

    private Pushdown() {
    }

    /**
     * Push WHERE conjuncts down to the table scans they provably belong to, as a pruning {@link RowFilter}. A
     * pruning filter only keeps more rows than a predicate that rejects NULL removes anyway.
     * Below the NULL-padded side of an outer join that is not enough: a pruned match becomes a NULL-padded row, which
     * {@code x IS NULL} then keeps. So a predicate that can be TRUE for NULL is never pushed to such a scan.
     *
     * <p>A conjunct that compares columns with constants, and so cannot fail on a row the join would have dropped,
     * is also applied exactly at its scan, below any join, as a filter directly above the scan, and is not
     * tested again above, unless an outer join pads the scan, whose NULL-padded rows the filter above has to test.
     * One written over a derived table's alias reads columns that reach the scan unchanged, so it is the same test of
     * the scan's own columns, under the scan's alias.
     *
     * <p>Only the scans beneath a filter can own its columns. A scan in another set-operation branch, or in an
     * enclosing query, is a different relation even when it reads the same file, so it never receives the filter. A
     * filter does not reach through a limit or a sample (pruning would change the rows they keep), or a set
     * operation (its branches match by position, not name). Through a projection it reaches only the columns the
     * projection passes on as an input column under its own name, through an aggregate only its column group keys
     * (under grouping sets, those every set groups by), and through a window only its column partition keys, so it
     * keeps or drops whole partitions. It reaches into a derived table (a subquery, CTE or view,
     * {@link LogicalPlan.Alias}) and a registered frame, as DuckDB's filter pushdown does, so a query's WHERE prunes
     * the scans of the relation it reads.
     *
     * @param plan    the logical plan
     * @param builder the builder whose conversion folds a constant a conjunct compares with ({@link Pruning})
     * @return the plan with the pushed filters on its scans and the exact conjuncts above them
     */
    public static LogicalPlan filter(final LogicalPlan plan, final PhysicalPlanBuilder builder) {
        final var pushed = new IdentityHashMap<LogicalPlan.Scan, RowFilter>();
        final var exact = new IdentityHashMap<LogicalPlan.Scan, List<LogicalExpression>>();
        final var kept = new IdentityHashMap<LogicalPlan.Filter, LogicalExpression>();
        push(plan, pushed, exact, kept, builder);
        if (pushed.isEmpty() && exact.isEmpty()) {
            return plan;
        }
        final var replaced = new IdentityHashMap<LogicalPlan.Scan, LogicalPlan>();
        final var scans = Collections.<LogicalPlan.Scan>newSetFromMap(new IdentityHashMap<>());
        scans.addAll(pushed.keySet());
        scans.addAll(exact.keySet());
        for (final var scan : scans) {
            final var filter = pushed.get(scan);
            final LogicalPlan narrowed = filter == null ? scan : new LogicalPlan.Scan(scan.table(), scan.alias(),
                    scan.source(), scan.projection(), scan.filter() == null ? filter
                            : RowFilter.and(List.of(scan.filter(), filter)));
            final var tests = exact.get(scan);
            replaced.put(scan, tests == null ? narrowed : new LogicalPlan.Filter(narrowed, and(tests)));
        }
        return replace(plan, replaced, kept);
    }

    private static void push(final LogicalPlan node, final Map<LogicalPlan.Scan, RowFilter> pushed,
            final Map<LogicalPlan.Scan, List<LogicalExpression>> exact,
            final Map<LogicalPlan.Filter, LogicalExpression> kept, final PhysicalPlanBuilder builder) {
        if (node instanceof LogicalPlan.Filter filter) {
            final var reach = new ArrayList<Reach>();
            final Set<LogicalPlan.Scan> padded = Collections.newSetFromMap(new IdentityHashMap<>());
            final var hidden = new HashMap<String, Set<LogicalPlan.Scan>>();
            collect(filter.input(), reach, padded, hidden, null, Map.of(), Set.of(), false);
            // How many scans below hold each column: a conjunct is pushed only when each of its columns is held by
            // one scan, so a predicate across the sides of a join stays above it. A scan a bare USING key does not
            // read is not counted for that name.
            final var counts = new HashMap<String, Integer>();
            for (final var entry : reach) {
                for (final var field : entry.scan().source().fields()) {
                    if (!hidden.getOrDefault(field.name(), Set.of()).contains(entry.scan())) {
                        counts.merge(field.name(), 1, Integer::sum);
                    }
                }
            }
            final var conjuncts = LogicalExpression.conjuncts(filter.predicate());
            final var remaining = new ArrayList<LogicalExpression>(conjuncts.size());
            for (final var conjunct : conjuncts) {
                final var target = target(conjunct, reach, counts, hidden);
                if (target == null || (padded.contains(target) && !rejects(conjunct))) {
                    remaining.add(conjunct);
                    continue;
                }
                final var pruning = Pruning.of(conjunct, builder);
                if (pruning.isPresent()) {
                    final var before = pushed.get(target);
                    pushed.put(target, before == null ? pruning.get()
                            : RowFilter.and(List.of(before, pruning.get())));
                }
                if (!safe(conjunct)) {
                    remaining.add(conjunct);
                    continue;
                }
                final var qualifier = qualifier(conjunct);
                exact.computeIfAbsent(target, _ -> new ArrayList<>()).add(qualifier == null
                        || qualifier.equals(target.alias()) ? conjunct : requalified(conjunct, target.alias()));
                if (padded.contains(target)) {
                    remaining.add(conjunct);
                }
            }
            if (remaining.size() < conjuncts.size()) {
                kept.put(filter, remaining.isEmpty() ? null : and(remaining));
            }
        }
        for (final var child : node.children()) {
            push(child, pushed, exact, kept, builder);
        }
    }

    /**
     * The scan {@code conjunct} belongs to, or null: every column qualified by its alias, or each held by no other
     * scan ({@code counts}) and read there ({@code hidden}).
     */
    private static LogicalPlan.Scan target(final LogicalExpression conjunct, final List<Reach> reach,
            final Map<String, Integer> counts, final Map<String, Set<LogicalPlan.Scan>> hidden) {
        final var columns = new LinkedHashSet<String>();
        if (!columns(conjunct, columns) || columns.isEmpty()) {
            return null;
        }
        final var qualifier = qualifier(conjunct);
        if (qualifier != null) {
            final var owners = reach.stream().filter(entry -> qualifier.equals(entry.scan().alias())
                    || entry.scopes().contains(qualifier)).toList();
            return owners.size() == 1 ? owner(columns, owners, Map.of()) : null;
        }
        if (!columns.stream().allMatch(column -> counts.getOrDefault(column, 0) == 1)) {
            return null;
        }
        return owner(columns, reach, hidden);
    }

    /**
     * The conjunction of {@code parts}, in order.
     */
    private static LogicalExpression and(final List<LogicalExpression> parts) {
        var out = parts.getFirst();
        for (final var part : parts.subList(1, parts.size())) {
            out = new LogicalExpression.Binary(out, BinaryOperator.AND, part);
        }
        return out;
    }

    /**
     * {@code conjunct} with each column read by its name under {@code alias}, the scan's.
     */
    private static LogicalExpression requalified(final LogicalExpression conjunct, final String alias) {
        return Aggregation.replace(conjunct,
                part -> part instanceof LogicalExpression.Column(var name, var _, var type, var nullable)
                        ? new LogicalExpression.Column(name, alias, type, nullable) : null);
    }

    /**
     * Whether {@code expression} only compares columns with constants (a comparison, LIKE, IN, IS NULL, AND, OR), so
     * evaluating it on any row cannot fail. Arithmetic can (a division by zero, an overflow). A
     * part that reads no column is a constant (a CAST of a literal, {@code DATE '...'}, {@code 2.00}), which the plan
     * folds.
     */
    private static boolean safe(final LogicalExpression expression) {
        return switch (expression) {
            case LogicalExpression.Column _,LogicalExpression.Literal _ -> true;
            case LogicalExpression.In in -> safe(in.value()) && in.list().stream().noneMatch(Pushdown::reads);
            case LogicalExpression.Binary(var left, var operator, var right) -> switch (operator) {
                case PLUS, MINUS, TIMES, DIVIDE, MODULO -> false;
                default -> safe(left) && safe(right);
            };
            default -> !reads(expression);
        };
    }

    /**
     * Whether {@code expression} reads a column or aggregates anything.
     */
    private static boolean reads(final LogicalExpression expression) {
        final var found = new ArrayList<LogicalExpression>();
        Aggregation.replace(expression, part -> {
            if (part instanceof LogicalExpression.Column || part instanceof LogicalExpression.Aggregate) {
                found.add(part);
            }
            return null;
        });
        return !found.isEmpty();
    }

    /**
     * Gather into {@code out} each scan under {@code node} that a filter above it may prune, with the names that
     * reach it unchanged through every projection and aggregate between the two ({@code names}, null when nothing
     * narrows them). A scan on the NULL-padded side of an outer join on the way down ({@code nullable}) also goes
     * into {@code padded}. Each scan answers to its own alias and to {@code scopes}, those of the derived tables
     * above it. A USING join's bare key reads one side's key: the left under an inner or left
     * join, the right under a right join, neither under a full join (the merged key is both sides' COALESCE). The
     * scans of a side it does not read go into {@code hidden} under the key's name.
     *
     * <p>A name a projection passes on from a qualified column ({@code v.y}) is {@code bound} to that qualifier: it
     * reaches only a scan of that alias, or the scans under a derived table of that alias, so a filter on a column
     * selected from a VALUES list or another derived table is never pushed to a joined scan that merely holds a
     * column of the same name.
     */
    private static void collect(final LogicalPlan node, final List<Reach> out, final Set<LogicalPlan.Scan> padded,
            final Map<String, Set<LogicalPlan.Scan>> hidden, final Set<String> names, final Map<String, String> bound,
            final Set<String> scopes, final boolean nullable) {
        switch (node) {
            case LogicalPlan.Limit _,LogicalPlan.Sample _,LogicalPlan.Union _,LogicalPlan.Operation _,LogicalPlan.Recursive _ -> {
                // Pruning under a limit or sample changes the rows they keep; set operations match their branches
                // by position, and a recursive CTE's step reads what its iterations give.
            }
            case LogicalPlan.Window window -> {
                // A filter on the partition keys alone keeps or drops whole partitions, so it may run below; any
                // other would change what the window sees.
                final var keys = new ArrayList<LogicalExpression.Column>();
                for (final var key : window.partitions()) {
                    if (key instanceof LogicalExpression.Column column) {
                        keys.add(column);
                    }
                }
                final var qualified = new HashMap<String, String>();
                collect(window.input(), out, padded, hidden, keyed(names, bound, keys, qualified), qualified, scopes,
                        nullable);
            }
            case LogicalPlan.Scan scan -> {
                // A name bound to another alias does not reach this scan.
                final var reached = names == null ? null : new LinkedHashSet<String>();
                if (names != null) {
                    for (final var name : names) {
                        final var qualifier = bound.get(name);
                        if (qualifier == null || qualifier.equals(scan.alias())) {
                            reached.add(name);
                        }
                    }
                }
                out.add(new Reach(scan, reached, scopes));
                if (nullable) {
                    padded.add(scan);
                }
            }
            case LogicalPlan.Alias alias -> {
                final var inner = new LinkedHashSet<>(scopes);
                inner.add(alias.alias());
                // A name bound to this alias is its column; one bound to another is no column under it.
                var within = names;
                if (names != null && !bound.isEmpty()) {
                    within = new LinkedHashSet<>();
                    for (final var name : names) {
                        final var qualifier = bound.get(name);
                        if (qualifier == null || qualifier.equals(alias.alias())) {
                            within.add(name);
                        }
                    }
                }
                collect(alias.input(), out, padded, hidden, within, Map.of(), inner, nullable);
            }
            case LogicalPlan.Join join -> {
                final var type = join.type();
                final var start = out.size();
                collect(join.left(), out, padded, hidden, names, bound, scopes, nullable
                        || type == LogicalPlan.Join.Type.RIGHT || type == LogicalPlan.Join.Type.FULL);
                final var middle = out.size();
                // A semi or anti join outputs its left side alone: a filter above it reads no column of the right,
                // and one naming such a column is left for binding to refuse.
                if (!type.semi()) {
                    collect(join.right(), out, padded, hidden, names, bound, scopes, nullable
                            || type == LogicalPlan.Join.Type.LEFT || type == LogicalPlan.Join.Type.FULL);
                }
                if (join.using() != null && !type.semi()) {
                    final var unread = switch (type) {
                        case RIGHT -> out.subList(start, middle);
                        case FULL -> out.subList(start, out.size());
                        default -> out.subList(middle, out.size());
                    };
                    for (final var name : join.using()) {
                        final var scans = hidden.computeIfAbsent(name, _ -> Collections.newSetFromMap(
                                new IdentityHashMap<>()));
                        unread.forEach(entry -> scans.add(entry.scan()));
                    }
                }
            }
            // A mark join outputs its left side and the mark: a filter above it reads no column of the subquery.
            case LogicalPlan.Mark mark -> collect(mark.left(), out, padded, hidden, names, bound, scopes, nullable);
            case LogicalPlan.Projection projection -> {
                // Only the outputs that are an input column under its own name reach the scans below, each bound to
                // the column's qualifier.
                final var kept = new ArrayList<String>();
                final var qualified = new HashMap<String, String>();
                for (var i = 0; i < projection.expressions().size(); i++) {
                    if (projection.expressions().get(i) instanceof LogicalExpression.Column column
                            && column.name().equals(projection.aliases().get(i))) {
                        kept.add(column.name());
                        if (column.table() != null) {
                            qualified.put(column.name(), column.table());
                        }
                    }
                }
                collect(projection.input(), out, padded, hidden, narrow(names, bound, kept), qualified, scopes,
                        nullable);
            }
            case LogicalPlan.Aggregate aggregate -> {
                // Under grouping sets, only a key every set groups by is never NULL-filled.
                final var keys = new ArrayList<LogicalExpression.Column>();
                for (var k = 0; k < aggregate.groups().size(); k++) {
                    final var index = k;
                    if (aggregate.groups().get(k) instanceof LogicalExpression.Column column
                            && (aggregate.sets() == null || aggregate.sets().stream().allMatch(set -> set
                                    .contains(index)))) {
                        keys.add(column);
                    }
                }
                final var qualified = new HashMap<String, String>();
                collect(aggregate.input(), out, padded, hidden, keyed(names, bound, keys, qualified), qualified,
                        scopes, nullable);
            }
            default -> {
                for (final var child : node.children()) {
                    collect(child, out, padded, hidden, names, bound, scopes, nullable);
                }
            }
        }
    }

    /**
     * {@code names} narrowed to the column {@code keys} of an aggregate or window, which pass on their input columns
     * under their own names: a name reaches below when its key is the column it was bound to above (or either has
     * no qualifier), and is bound below to the key's qualifier, put in {@code qualified}.
     */
    private static Set<String> keyed(final Set<String> names, final Map<String, String> bound,
            final List<LogicalExpression.Column> keys, final Map<String, String> qualified) {
        final var out = new LinkedHashSet<String>();
        for (final var key : keys) {
            final var name = key.name();
            final var above = bound.get(name);
            if (names != null && !names.contains(name)
                    || above != null && key.table() != null && !above.equals(key.table())) {
                continue;
            }
            out.add(name);
            final var below = key.table() != null ? key.table() : above;
            if (below != null) {
                qualified.put(name, below);
            }
        }
        return out;
    }

    /**
     * {@code names} narrowed to {@code kept}: all of {@code kept} when {@code names} is null. A name still
     * {@code bound} to an alias is no output of the node below, which no alias was passed to reach.
     */
    private static Set<String> narrow(final Set<String> names, final Map<String, String> bound,
            final List<String> kept) {
        final var out = new LinkedHashSet<String>();
        for (final var name : kept) {
            if (names == null || names.contains(name) && bound.get(name) == null) {
                out.add(name);
            }
        }
        return out;
    }

    /**
     * The first scan whose schema holds every one of {@code columns}, each a name the filter reaches it on and reads
     * there ({@code hidden}).
     */
    private static LogicalPlan.Scan owner(final Set<String> columns, final List<Reach> reach,
            final Map<String, Set<LogicalPlan.Scan>> hidden) {
        for (final var entry : reach) {
            final var names = entry.scan().source().names();
            if (columns.stream().allMatch(column -> names.contains(column)
                    && (entry.names() == null || entry.names().contains(column))
                    && !hidden.getOrDefault(column, Set.of()).contains(entry.scan()))) {
                return entry.scan();
            }
        }
        return null;
    }

    /**
     * The qualifier every column of {@code expression} carries, or null when one has none or they differ.
     */
    private static String qualifier(final LogicalExpression expression) {
        final var seen = new LinkedHashSet<String>();
        qualifiers(expression, seen);
        return seen.size() == 1 ? seen.iterator().next() : null;
    }

    // A null qualifier is kept as a member of the set.
    private static void qualifiers(final LogicalExpression expression, final Set<String> seen) {
        switch (expression) {
            case LogicalExpression.Column column -> seen.add(column.table());
            case LogicalExpression.Binary binary -> {
                qualifiers(binary.left(), seen);
                qualifiers(binary.right(), seen);
            }
            case LogicalExpression.In in -> qualifiers(in.value(), seen);
            default -> {
            }
        }
    }

    /**
     * Whether {@code expression} is never TRUE when a column it reads is NULL, so pruning a NULL-padded scan by it
     * is safe: a comparison, IN or IS NOT NULL over the column, an AND with such a part, or an OR of such parts. IS
     * NULL is TRUE exactly when it is NULL.
     */
    private static boolean rejects(final LogicalExpression expression) {
        if (expression instanceof LogicalExpression.In in) {
            return in.value() instanceof LogicalExpression.Column;
        }
        if (!(expression instanceof LogicalExpression.Binary(var left, var operator, var right))) {
            return false;
        }
        // A NULL column makes the test NULL or FALSE only when the column is its operand: `(x IS NOT NULL) = false`
        // is TRUE for a NULL x.
        return switch (operator) {
            case AND -> rejects(left) || rejects(right);
            case OR -> rejects(left) && rejects(right);
            case NOTNULL -> left instanceof LogicalExpression.Column;
            case EQUAL, UNEQUAL, LESS, LESSEQUAL, GREATER, GREATEREQUAL, LIKE,
                    UNLIKE -> left instanceof LogicalExpression.Column || right instanceof LogicalExpression.Column;
            default -> false;
        };
    }

    /**
     * Gather the column names {@code expression} reads; false when it is not a tree of columns, constants and binary
     * operators or a column IN a list of constants, so it is left where it is. A constant is
     * a subtree that reads no column ({@code DATE '...'}, {@code 2.00}, date arithmetic), which the plan folds and
     * {@link Pruning} prunes by.
     */
    private static boolean columns(final LogicalExpression expression, final Set<String> out) {
        return switch (expression) {
            case LogicalExpression.Column column -> {
                out.add(column.name());
                yield true;
            }
            case LogicalExpression.Literal _ -> true;
            case LogicalExpression.In in -> in.value() instanceof LogicalExpression.Column
                    && in.list().stream().noneMatch(Pushdown::reads) && columns(in.value(), out);
            case LogicalExpression.Binary binary -> columns(binary.left(), out) && columns(binary.right(), out);
            default -> !reads(expression);
        };
    }

    /**
     * Restrict each table scan to the columns the plan above it reads, so a lazy scan decodes, and an in-memory scan
     * slices, fewer columns. One top-down pass: each node is given the fields its parent reads from it, by qualifier
     * and name as its columns name them (null: every field), and gives each child the fields it reads from that child,
     * those it passes through and those its own expressions read. A projection or aggregate reads only its expressions'
     * columns, IN included; a derived table (a subquery, CTE or view) or registered frame maps its fields to its
     * input's; a set operation or DISTINCT reads every field. So a scan reads only the columns used of its own table: a
     * join reads {@code id} from one side when only that side's is used. A column naming no qualifier, or a scan with
     * no alias, matches by name alone, which at most reads a column more. An expression that cannot be analyzed (a
     * subquery) leaves every scan whole.
     *
     * @param plan the logical plan
     * @return the plan with its scans narrowed
     */
    public static LogicalPlan projection(final LogicalPlan plan) {
        final var narrowing = new Narrowing();
        if (!narrowing.push(plan, null)) {
            return plan;
        }
        final var replaced = new IdentityHashMap<LogicalPlan.Scan, LogicalPlan.Scan>();
        narrowing.scans.forEach((scan, needed) -> {
            if (needed != null) {
                replaced.put(scan, narrowed(scan, needed));
            }
        });
        return replace(plan, replaced);
    }

    /**
     * {@code fields} as a join side named {@code side} qualifies them: each with no qualifier takes the side's.
     */
    private static List<Field> sided(final List<Field> fields, final String side) {
        return side == null ? fields : fields.stream()
                .map(field -> field.qualifier() == null ? field.withQualifier(side) : field).toList();
    }

    /**
     * Add to {@code out} the fields a RANGE bound reads, if there is one; false when it holds a subquery.
     */
    private static boolean range(final LogicalPlan.Window.Range range, final Set<Member> out) {
        return range == null || read(range.key(), out) && read(range.value(), out);
    }

    /**
     * A copy of {@code needed} for a node to add its own reads to; null (every field) stays null.
     */
    private static Set<Member> copy(final Set<Member> needed) {
        return needed == null ? null : new HashSet<>(needed);
    }

    /**
     * {@code needed} as a join side named {@code side} sees it: a field the join qualified by {@code side} carries no
     * qualifier below it. The two sides share the set, which at most makes a side read a column more.
     */
    private static Set<Member> side(final Set<Member> needed, final String side) {
        if (needed == null || side == null) {
            return needed;
        }
        final var out = new HashSet<>(needed);
        for (final var member : needed) {
            if (side.equals(member.qualifier())) {
                out.add(new Member(null, member.name()));
            }
        }
        return out;
    }

    /**
     * {@code scan} narrowed to the fields of {@code needed} that are its own.
     */
    private static LogicalPlan.Scan narrowed(final LogicalPlan.Scan scan, final Set<Member> needed) {
        final var columns = new ArrayList<String>();
        for (final Field field : scan.source().fields()) {
            if (needed.stream().anyMatch(member -> member.name().equals(field.name()) && (member.qualifier() == null
                    || scan.alias() == null || member.qualifier().equalsIgnoreCase(scan.alias())))) {
                columns.add(field.name());
            }
        }
        // No column read here (COUNT(*)): keep one, so the reader still reports how many rows there are.
        if (columns.isEmpty() && scan.source().size() > 0) {
            columns.add(scan.source().fields().getFirst().name());
        }
        return new LogicalPlan.Scan(scan.table(), scan.alias(), scan.source(), columns, scan.filter());
    }

    private static boolean all(final List<? extends LogicalExpression> expressions, final Set<Member> out) {
        for (final var expression : expressions) {
            if (!read(expression, out)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Add to {@code out} (when not null) the fields {@code expression} reads; false when it holds a subquery, whose
     * columns are not analyzed.
     */
    private static boolean read(final LogicalExpression expression, final Set<Member> out) {
        return switch (expression) {
            case LogicalExpression.Column column -> {
                if (out != null) {
                    out.add(new Member(column.table(), column.name()));
                }
                yield true;
            }
            case LogicalExpression.Literal _ -> true;
            case LogicalExpression.In in -> read(in.value(), out) && all(in.list(), out);
            case LogicalExpression.Binary binary -> read(binary.left(), out) && read(binary.right(), out);
            // The columns of FILTER (WHERE ...) are read too.
            case LogicalExpression.Aggregate aggregate -> (aggregate.argument() == null
                    || read(aggregate.argument(), out))
                    && (aggregate.filter() == null || read(aggregate.filter(), out))
                    && all(aggregate.extras(), out)
                    && aggregate.order().stream().allMatch(order -> read(order.expression(), out));
            case LogicalExpression.Call call -> all(call.arguments(), out);
            case LogicalExpression.Case node -> node.whens().stream()
                    .allMatch(when -> read(when.condition(), out) && read(when.result(), out))
                    && (node.otherwise() == null || read(node.otherwise(), out));
            case LogicalExpression.Cast cast -> read(cast.expression(), out);
            default -> false;
        };
    }

    /**
     * {@code plan} with each scan in {@code replaced} replaced; a node whose inputs are unchanged is kept.
     */
    private static LogicalPlan replace(final LogicalPlan plan,
            final Map<LogicalPlan.Scan, ? extends LogicalPlan> replaced) {
        return replace(plan, replaced, Map.of());
    }

    /**
     * {@code plan} with each scan in {@code replaced} replaced, and each filter in {@code kept} testing the predicate
     * it gives, or dropped for null; a node whose inputs are unchanged is kept.
     */
    private static LogicalPlan replace(final LogicalPlan plan,
            final Map<LogicalPlan.Scan, ? extends LogicalPlan> replaced,
            final Map<LogicalPlan.Filter, LogicalExpression> kept) {
        return switch (plan) {
            case LogicalPlan.Scan scan -> replaced.containsKey(scan) ? replaced.get(scan) : scan;
            case LogicalPlan.Values values -> values;
            case LogicalPlan.Input input -> input;
            case LogicalPlan.Working working -> working;
            case LogicalPlan.Recursive node -> {
                final var anchor = replace(node.anchor(), replaced, kept);
                final var step = replace(node.step(), replaced, kept);
                yield anchor == node.anchor() && step == node.step() ? node
                        : new LogicalPlan.Recursive(anchor, step, node.key(), node.distinct(), node.schema());
            }
            case LogicalPlan.Projection node -> {
                final var input = replace(node.input(), replaced, kept);
                yield input == node.input() ? node
                        : new LogicalPlan.Projection(input, node.expressions(), node.aliases());
            }
            case LogicalPlan.Filter node -> {
                final var input = replace(node.input(), replaced, kept);
                if (kept.containsKey(node)) {
                    final var predicate = kept.get(node);
                    yield predicate == null ? input : new LogicalPlan.Filter(input, predicate);
                }
                yield input == node.input() ? node : new LogicalPlan.Filter(input, node.predicate());
            }
            case LogicalPlan.Join node -> {
                final var left = replace(node.left(), replaced, kept);
                final var right = replace(node.right(), replaced, kept);
                yield left == node.left() && right == node.right() ? node
                        : new LogicalPlan.Join(left, right, node.type(), node.condition(), node.using(), node.sides());
            }
            case LogicalPlan.Mark node -> {
                final var left = replace(node.left(), replaced, kept);
                final var right = replace(node.right(), replaced, kept);
                yield left == node.left() && right == node.right() ? node
                        : new LogicalPlan.Mark(left, right, node.name(), node.condition(), node.probe());
            }
            case LogicalPlan.Aggregate node -> {
                final var input = replace(node.input(), replaced, kept);
                yield input == node.input() ? node
                        : new LogicalPlan.Aggregate(input, node.groups(), node.aggregates(), node.aliases(),
                                node.sets());
            }
            case LogicalPlan.Sort node -> {
                final var input = replace(node.input(), replaced, kept);
                yield input == node.input() ? node : new LogicalPlan.Sort(input, node.orders());
            }
            case LogicalPlan.Window node -> {
                final var input = replace(node.input(), replaced, kept);
                yield input == node.input() ? node
                        : new LogicalPlan.Window(input, node.partitions(), node.orders(), node.calls());
            }
            case LogicalPlan.Limit node -> {
                final var input = replace(node.input(), replaced, kept);
                yield input == node.input() ? node : new LogicalPlan.Limit(input, node.limit(), node.offset(),
                        node.percent());
            }
            case LogicalPlan.Operation node -> {
                final var left = replace(node.left(), replaced, kept);
                final var right = replace(node.right(), replaced, kept);
                yield left == node.left() && right == node.right() ? node
                        : new LogicalPlan.Operation(left, right, node.type(), node.all());
            }
            case LogicalPlan.Union node -> {
                final var inputs = node.inputs().stream().map(input -> replace(input, replaced, kept)).toList();
                var same = true;
                for (var i = 0; i < inputs.size(); i++) {
                    same &= inputs.get(i) == node.inputs().get(i);
                }
                yield same ? node : new LogicalPlan.Union(inputs);
            }
            case LogicalPlan.Distinct node -> {
                final var input = replace(node.input(), replaced, kept);
                yield input == node.input() ? node : new LogicalPlan.Distinct(input);
            }
            case LogicalPlan.Sample node -> {
                final var input = replace(node.input(), replaced, kept);
                yield input == node.input() ? node : new LogicalPlan.Sample(input, node.fraction(), node.seed());
            }
            case LogicalPlan.Alias node -> {
                final var input = replace(node.input(), replaced, kept);
                yield input == node.input() ? node : new LogicalPlan.Alias(node.alias(), input);
            }
            case LogicalPlan.Series node -> {
                final var input = replace(node.input(), replaced, kept);
                yield input == node.input() ? node
                        : new LogicalPlan.Series(input, node.arguments(), node.inclusive(), node.field());
            }
            case LogicalPlan.Unnest node -> {
                final var input = replace(node.input(), replaced, kept);
                yield input == node.input() ? node : new LogicalPlan.Unnest(input, node.lists(), node.fields());
            }
            case LogicalPlan.Frame node -> {
                final var input = replace(node.input(), replaced, kept);
                yield input == node.input() ? node : new LogicalPlan.Frame(node.alias(), input, node.catalog());
            }
        };
    }

    /**
     * A scan a filter may prune, with the names it may prune on (null when nothing narrows them) and the aliases of
     * the derived tables between the two, which a column bound over one is qualified by.
     */
    private record Reach(LogicalPlan.Scan scan, Set<String> names, Set<String> scopes) {
    }

    /**
     * A field a node reads of its input: its qualifier (null when the reference names none) and its name.
     */
    private record Member(String qualifier, String name) {
    }

    /**
     * One pass of {@link #projection}: the fields each scan is read for.
     */
    private static final class Narrowing {

        // The fields each scan is read for, null for every field. A plan may hold one subtree in several places (the
        // lanes of a DISTINCT aggregate read one input), so a scan reads what all its readers need.
        private final Map<LogicalPlan.Scan, Set<Member>> scans = new IdentityHashMap<>();
        // The fields of each plan a derived table above it reads, computed once.
        private final Map<LogicalPlan, List<Field>> fields = new IdentityHashMap<>();

        /**
         * Give {@code node} the fields its parent reads ({@code needed}); false when an expression is a subquery.
         */
        boolean push(final LogicalPlan node, final Set<Member> needed) {
            return switch (node) {
                case LogicalPlan.Scan scan -> {
                    final var before = scans.get(scan);
                    if (needed == null || scans.containsKey(scan) && before == null) {
                        scans.put(scan, null);
                    } else {
                        final var union = new HashSet<Member>(needed);
                        if (before != null) {
                            union.addAll(before);
                        }
                        scans.put(scan, union);
                    }
                    yield true;
                }
                case LogicalPlan.Projection projection -> {
                    final var reads = new HashSet<Member>();
                    yield all(projection.expressions(), reads) && push(projection.input(), reads);
                }
                case LogicalPlan.Aggregate aggregate -> {
                    final var reads = new HashSet<Member>();
                    yield all(aggregate.groups(), reads) && all(aggregate.aggregates(), reads)
                            && push(aggregate.input(), reads);
                }
                case LogicalPlan.Filter filter -> {
                    final var reads = copy(needed);
                    yield read(filter.predicate(), reads) && push(filter.input(), reads);
                }
                case LogicalPlan.Sort sort -> {
                    final var reads = copy(needed);
                    yield sort.orders().stream().allMatch(order -> read(order.expression(), reads))
                            && push(sort.input(), reads);
                }
                case LogicalPlan.Limit limit -> push(limit.input(), needed);
                case LogicalPlan.Sample sample -> push(sample.input(), needed);
                // A window passes on what it reads (its keys, arguments and RANGE bounds) with what the nodes above
                // read of its input.
                case LogicalPlan.Window window -> {
                    final var reads = copy(needed);
                    if (reads != null) {
                        reads.removeIf(member -> LogicalPlan.Window.SCOPE.equals(member.qualifier()));
                    }
                    var known = all(window.partitions(), reads)
                            && window.orders().stream().allMatch(order -> read(order.expression(), reads));
                    for (final var call : window.calls()) {
                        known = known && all(call.arguments(), reads) && range(call.frame().low(), reads)
                                && range(call.frame().high(), reads);
                    }
                    yield known && push(window.input(), reads);
                }
                case LogicalPlan.Join join -> {
                    final var reads = copy(needed);
                    if (join.condition() != null && !read(join.condition(), reads)) {
                        yield false;
                    }
                    if (reads != null && join.using() != null) {
                        join.using().forEach(name -> reads.add(new Member(null, name)));
                        join.right(of(join.right())).forEach(name -> reads.add(new Member(null, name)));
                    }
                    final var sides = join.sides();
                    yield push(join.left(), side(reads, sides == null ? null : sides.left()))
                            && push(join.right(), side(reads, sides == null ? null : sides.right()));
                }
                // The mark is the join's own column; the subquery side passes on only what the join reads of it.
                case LogicalPlan.Mark mark -> {
                    final var reads = copy(needed);
                    if (mark.condition() != null && !read(mark.condition(), reads)
                            || mark.probe() != null && !read(mark.probe(), reads)) {
                        yield false;
                    }
                    yield push(mark.left(), reads) && push(mark.right(), reads);
                }
                case LogicalPlan.Alias alias -> push(alias.input(), inner(needed, alias.alias(), alias.input()));
                case LogicalPlan.Frame frame -> push(frame.input(), inner(needed, frame.alias(), frame.input()));
                case LogicalPlan.Values values -> values.rows().stream().allMatch(row -> all(row, null));
                // DISTINCT and the set operations compare whole rows.
                default -> node.children().stream().allMatch(child -> push(child, null));
            };
        }

        /**
         * The fields of {@code input} that {@code needed}, read over a derived table or frame named {@code alias},
         * selects: those it names under the alias or under no qualifier, as {@code input} names them. A derived table
         * that numbers a repeated name ({@code id_1}) reads every field: the numbering depends on all the names, so a
         * narrower input would number it again.
         */
        private Set<Member> inner(final Set<Member> needed, final String alias, final LogicalPlan input) {
            if (needed == null) {
                return null;
            }
            final var fields = of(input);
            final var outer = Schema.scope(fields, alias);
            for (var i = 0; i < fields.size(); i++) {
                if (!outer.get(i).name().equals(fields.get(i).name())) {
                    return null;
                }
            }
            final var out = new HashSet<Member>();
            for (final var field : fields) {
                if (needed.stream().anyMatch(member -> member.name().equals(field.name())
                        && (member.qualifier() == null || member.qualifier().equalsIgnoreCase(alias)))) {
                    out.add(new Member(field.qualifier(), field.name()));
                }
            }
            return out;
        }

        /**
         * The fields {@code node} outputs, each with its qualifier, computed once per pass.
         */
        private List<Field> of(final LogicalPlan node) {
            final var known = fields.get(node);
            if (known != null) {
                return known;
            }
            final List<Field> out = switch (node) {
                case LogicalPlan.Filter filter -> of(filter.input());
                case LogicalPlan.Sort sort -> of(sort.input());
                case LogicalPlan.Limit limit -> of(limit.input());
                case LogicalPlan.Sample sample -> of(sample.input());
                case LogicalPlan.Distinct distinct -> of(distinct.input());
                case LogicalPlan.Union union -> of(union.inputs().getFirst());
                case LogicalPlan.Operation operation -> of(operation.left());
                case LogicalPlan.Alias alias -> Schema.scope(of(alias.input()), alias.alias());
                case LogicalPlan.Frame frame -> Schema.scope(of(frame.input()), frame.alias());
                case LogicalPlan.Scan scan -> scan.alias() == null ? scan.schema().fields()
                        : scan.schema().qualify(scan.alias()).fields();
                case LogicalPlan.Join join when join.type().semi() -> of(join.left());
                case LogicalPlan.Join join -> {
                    final var sides = join.sides();
                    final var joined = LogicalPlan.Join.using(sided(of(join.left()),
                            sides == null ? null : sides.left()), join.using());
                    final var right = sided(of(join.right()), sides == null ? null : sides.right());
                    final var keys = join.right(right);
                    for (final var field : right) {
                        if (!keys.contains(field.name())) {
                            joined.add(field);
                        }
                    }
                    yield joined;
                }
                case LogicalPlan.Mark mark -> {
                    final var marked = new ArrayList<>(of(mark.left()));
                    marked.add(mark.mark());
                    yield marked;
                }
                case LogicalPlan.Projection projection -> projection.fields();
                case LogicalPlan.Window window -> {
                    final var windowed = new ArrayList<>(of(window.input()));
                    windowed.addAll(window.schema().fields().subList(window.input().schema().size(),
                            window.schema().size()));
                    yield windowed;
                }
                default -> node.schema().fields();
            };
            fields.put(node, out);
            return out;
        }
    }
}

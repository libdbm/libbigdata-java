package com.libdbm.bigdata.sql.internal.planner;

import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Interval;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Calendar;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.BinaryOperator;
import com.libdbm.bigdata.sql.internal.Calls;
import com.libdbm.bigdata.sql.internal.Catalog;
import com.libdbm.bigdata.sql.internal.Kernels;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;
import com.libdbm.bigdata.sql.internal.Runner.Scope;
import com.libdbm.bigdata.sql.internal.Started;
import com.libdbm.bigdata.sql.internal.expression.Builtin;
import com.libdbm.bigdata.sql.internal.expression.Composites;
import com.libdbm.bigdata.sql.internal.expression.Functions;
import com.libdbm.bigdata.sql.internal.expression.Indexes;
import com.libdbm.bigdata.sql.internal.expression.PhysicalAggregateExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalBinaryExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalCaseExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalCastExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalColumnExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalFunctionExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalInExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalLiteralExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalMarkedExpression;
import com.libdbm.bigdata.sql.internal.expression.Shapes;
import com.libdbm.bigdata.sql.internal.expression.Times;
import com.libdbm.bigdata.sql.internal.logical.LogicalExpression;
import com.libdbm.bigdata.sql.internal.logical.LogicalPlan;
import com.libdbm.bigdata.sql.internal.physical.Choice;
import com.libdbm.bigdata.sql.internal.physical.PhysicalAggregate;
import com.libdbm.bigdata.sql.internal.physical.PhysicalAlias;
import com.libdbm.bigdata.sql.internal.physical.PhysicalArrange;
import com.libdbm.bigdata.sql.internal.physical.PhysicalCount;
import com.libdbm.bigdata.sql.internal.physical.PhysicalFileScan;
import com.libdbm.bigdata.sql.internal.physical.PhysicalFilter;
import com.libdbm.bigdata.sql.internal.physical.PhysicalHashJoin;
import com.libdbm.bigdata.sql.internal.physical.PhysicalLimit;
import com.libdbm.bigdata.sql.internal.physical.PhysicalMarkJoin;
import com.libdbm.bigdata.sql.internal.physical.PhysicalProjection;
import com.libdbm.bigdata.sql.internal.physical.PhysicalRecursive;
import com.libdbm.bigdata.sql.internal.physical.PhysicalSample;
import com.libdbm.bigdata.sql.internal.physical.PhysicalSeries;
import com.libdbm.bigdata.sql.internal.physical.PhysicalSort;
import com.libdbm.bigdata.sql.internal.physical.PhysicalTableScan;
import com.libdbm.bigdata.sql.internal.physical.PhysicalTopN;
import com.libdbm.bigdata.sql.internal.physical.PhysicalUnion;
import com.libdbm.bigdata.sql.internal.physical.PhysicalUnnest;
import com.libdbm.bigdata.sql.internal.physical.PhysicalValues;
import com.libdbm.bigdata.sql.internal.physical.PhysicalWindow;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Builds the physical plan of a logical plan. Types are resolved here, against each node's input schema, so the errors
 * of a query arise while it is planned.
 */
public final class PhysicalPlanBuilder {

    /**
     * The largest LIMIT plus OFFSET a sort is replaced by a top-N for.
     */
    static final long TOP = 10_000;
    private static final Logger LOGGER = LoggerFactory.getLogger(PhysicalPlanBuilder.class);
    /**
     * The name of the column numbering a row's copies in an ALL set operation.
     */
    private static final String COPY = "#copy";
    private final Catalog catalog;
    private final EngineOptions options;
    /**
     * The statement's start, which the current-time functions give; outside a statement, when this was built.
     */
    private final Instant now;
    // The working table of each recursive CTE being built, by its key.
    private final Map<String, PhysicalRecursive.Scan> workings = new HashMap<>();
    // The inner joins of runs kept in their written order, so a join within one is not ordered again.
    private final Set<LogicalPlan> written = Collections.newSetFromMap(new IdentityHashMap<>());
    // The leaf of the plan of the marked expression being built, which the plan's Input reads; null elsewhere.
    private PhysicalMarkedExpression.Input input;

    /**
     * A builder over {@code catalog}.
     *
     * @param catalog the tables the plan's scans name
     * @param options the engine's settings
     */
    public PhysicalPlanBuilder(final Catalog catalog, final EngineOptions options) {
        this(catalog, options, Started.current().orElseGet(Instant::now));
    }

    private PhysicalPlanBuilder(final Catalog catalog, final EngineOptions options, final Instant now) {
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.options = Objects.requireNonNull(options, "options");
        this.now = now;
    }

    /**
     * {@code plan} with the columns that carry no qualifier qualified by {@code name}; {@code plan} for null.
     */
    private static PhysicalPlan side(final PhysicalPlan plan, final String name) {
        return name == null ? plan : new PhysicalAlias(plan, name, true);
    }

    /**
     * The bytes a row of {@code schema} is estimated to hold: 9 a fixed-width value (with its null flag), 33 a text or
     * binary one, 65 a nested one.
     */
    private static long bytes(final Schema schema) {
        var total = 0L;
        for (final var field : schema.fields()) {
            total += field.type().nested() ? 65 : field.type() == DataType.STRING || field.type() == DataType.BINARY
                    ? 33 : 9;
        }
        return Math.max(1, total);
    }

    /**
     * Whether {@code plan} is an inner join on a condition, one a run of inner joins may reorder.
     */
    private static boolean inner(final LogicalPlan plan) {
        return plan instanceof LogicalPlan.Join join && join.type() == LogicalPlan.Join.Type.INNER
                && join.using() == null && join.sides() == null && join.condition() != null;
    }

    /**
     * The written tree of the run of inner joins under {@code plan}, gathering its leaves left to right, its
     * conditions' conjuncts and its joins.
     */
    private static Orders.Tree run(final LogicalPlan plan, final List<LogicalPlan> leaves,
            final List<LogicalExpression> conjuncts, final List<LogicalPlan> joins) {
        if (inner(plan)) {
            final var join = (LogicalPlan.Join) plan;
            joins.add(join);
            conjuncts.addAll(LogicalExpression.conjuncts(join.condition()));
            final var left = run(join.left(), leaves, conjuncts, joins);
            return new Orders.Pair(left, run(join.right(), leaves, conjuncts, joins));
        }
        leaves.add(plan);
        return new Orders.Leaf(leaves.size() - 1);
    }

    /**
     * The leaves of {@code tree}, left to right.
     */
    private static List<Integer> order(final Orders.Tree tree) {
        return switch (tree) {
            case Orders.Leaf leaf -> List.of(leaf.index());
            case Orders.Pair(var left, var right) -> {
                final var out = new ArrayList<>(order(left));
                out.addAll(order(right));
                yield out;
            }
        };
    }

    /**
     * Gathers the columns {@code expression} reads; false when it reads anything but columns and constants.
     */
    private static boolean columns(final LogicalExpression expression, final List<LogicalExpression.Column> out) {
        return switch (expression) {
            case LogicalExpression.Column column -> out.add(column);
            case LogicalExpression.Literal _ -> true;
            case LogicalExpression.Binary(var left, var operator, var right) -> columns(left, out)
                    && columns(right, out);
            case LogicalExpression.In in -> columns(in.value(), out)
                    && in.list().stream().allMatch(item -> columns(item, out));
            default -> false;
        };
    }

    /**
     * The one leaf that owns {@code column}, by its qualifier or else its bare name, or -1.
     */
    private static int owner(final LogicalExpression.Column column, final List<Set<String>> aliases,
            final List<Set<String>> names) {
        var found = -1;
        for (var i = 0; i < aliases.size(); i++) {
            final var owns = column.table() != null ? aliases.get(i).contains(column.table())
                    : names.get(i).contains(column.name());
            if (owns) {
                if (found >= 0) {
                    return -1;
                }
                found = i;
            }
        }
        return found;
    }

    /**
     * The distinct values {@code leaf}'s profile gives {@code column}, or empty.
     */
    private static OptionalLong distinct(final PhysicalPlan leaf, final LogicalExpression.Column column) {
        final var resolved = leaf.schema().resolve(column.name(), column.table(), false);
        return resolved instanceof Ok<Integer, ErrorDetails>(var index) && index >= 0
                ? leaf.profile(index).distinct() : OptionalLong.empty();
    }

    private static Result<Split, ErrorDetails> split(final LogicalExpression condition, final LogicalPlan leftNode,
            final LogicalPlan rightNode, final PhysicalPlan left, final PhysicalPlan right) {
        final var leftAliases = aliases(leftNode);
        final var rightAliases = aliases(rightNode);
        // A merged USING key's qualifier, which a bare key beside a later column of its name reads, is its side's.
        final var prefix = PhysicalHashJoin.merged(null);
        left.schema().fields().stream().map(Field::qualifier)
                .filter(qualifier -> qualifier != null && qualifier.startsWith(prefix))
                .forEach(leftAliases::add);
        right.schema().fields().stream().map(Field::qualifier)
                .filter(qualifier -> qualifier != null && qualifier.startsWith(prefix))
                .forEach(rightAliases::add);
        // The bare names each side exposes, read from its scans and derived relations: the logical join's schema
        // would collide on a shared name.
        final var leftNames = names(leftNode);
        final var rightNames = names(rightNode);
        final var keys = new ArrayList<PhysicalHashJoin.Equality>();
        final var residuals = new ArrayList<LogicalExpression>();
        for (final var conjunct : LogicalExpression.conjuncts(condition)) {
            // `IS NOT DISTINCT FROM` is a key too, one two NULLs match.
            if (!(conjunct instanceof LogicalExpression.Binary(var a, var operator, var b))
                    || operator != BinaryOperator.EQUAL && operator != BinaryOperator.NOTDISTINCT
                    || !(a instanceof LogicalExpression.Column first)
                    || !(b instanceof LogicalExpression.Column second)) {
                residuals.add(conjunct);
                continue;
            }
            final LogicalExpression.Column leftColumn;
            final LogicalExpression.Column rightColumn;
            if (owns(first, leftAliases, leftNames, rightNames) && owns(second, rightAliases, rightNames, leftNames)) {
                leftColumn = first;
                rightColumn = second;
            } else if (owns(second, leftAliases, leftNames, rightNames)
                    && owns(first, rightAliases, rightNames, leftNames)) {
                leftColumn = second;
                rightColumn = first;
            } else if (first.table() != null && !leftAliases.contains(first.table())
                    && !rightAliases.contains(first.table())) {
                return Result.fail(Kind.INVALID, "Unknown column: " + first.table() + "." + first.name());
            } else if (second.table() != null && !leftAliases.contains(second.table())
                    && !rightAliases.contains(second.table())) {
                return Result.fail(Kind.INVALID, "Unknown column: " + second.table() + "." + second.name());
            } else {
                // An equality within one input (or between ambiguous names) is not a key; the residual evaluates
                // it, and binding reports an ambiguity.
                residuals.add(conjunct);
                continue;
            }
            final var leftKey = new PhysicalHashJoin.Reference(own(leftColumn.name(), leftColumn.table(),
                    left.schema()), leftColumn.table());
            final var rightKey = new PhysicalHashJoin.Reference(own(rightColumn.name(), rightColumn.table(),
                    right.schema()), rightColumn.table());
            Malformed.unwrap(key(left.schema(), leftKey, right.schema(), rightKey));
            keys.add(new PhysicalHashJoin.Equality(leftKey, rightKey, operator == BinaryOperator.NOTDISTINCT));
        }
        return Result.ok(new Split(keys, residuals));
    }

    /**
     * The side whose columns {@code expression} reads, 0 for {@code left} and 1 for {@code right}, or -1 when it reads
     * none, both, or one neither side or both sides hold.
     */
    private static int only(final LogicalExpression expression, final Schema left, final Schema right) {
        final var owners = new HashSet<Integer>();
        Aggregation.replace(expression, part -> {
            if (part instanceof LogicalExpression.Column column) {
                final var a = left.resolve(column.name(), column.table(), false);
                final var b = right.resolve(column.name(), column.table(), false);
                final var inLeft = a instanceof Ok<Integer, ErrorDetails>(var i) && i >= 0;
                final var inRight = b instanceof Ok<Integer, ErrorDetails>(var j) && j >= 0;
                owners.add(inLeft == inRight ? -1 : inLeft ? 0 : 1);
            }
            return null;
        });
        return owners.size() == 1 ? owners.iterator().next() : -1;
    }

    /**
     * The name a column {@code table.name} reads in {@code input}: a side's own USING key ({@link
     * PhysicalHashJoin#OWN}) where {@code input} keeps one under {@code table}, so {@code t.id} reads t's own key and
     * not the merged one; otherwise {@code name}.
     */
    private static String own(final String name, final String table, final Schema input) {
        if (table == null) {
            return name;
        }
        final var resolved = input.resolve(name + PhysicalHashJoin.OWN, table, true);
        return resolved instanceof Ok<Integer, ErrorDetails>(var index) && index >= 0
                ? name + PhysicalHashJoin.OWN : name;
    }

    /**
     * The USING key {@code column}'s two sides must have a common type for the merged key. A text or
     * boolean key against a number is refused first ({@link #key}).
     */
    private static Result<Void, ErrorDetails> common(final Schema left, final Schema right, final String column,
            final String other) {
        final var a = left.get(left.resolve(column).value()).type();
        final var b = right.get(right.resolve(other).value()).type();
        if (DataType.common(a, b).isPresent()) {
            return Result.ok(null);
        }
        return Result.fail(Kind.INVALID, "USING key " + column + " has no common type (" + a.label() + " vs "
                + b.label() + "); CAST one side to the other's type");
    }

    // The join type's name, as messages give it.
    private static String name(final LogicalPlan.Join.Type type) {
        return switch (type) {
            case ANTI_NULL_AWARE -> "antiNullAware";
            default -> type.name().toLowerCase(Locale.ROOT);
        };
    }

    /**
     * Whether {@code column} belongs to the side with {@code aliases} and bare {@code names}: by its qualifier when
     * it has one (a qualifier the side lacks is not its own, so an unknown {@code x.a} binds to neither side), else
     * by a name only this side has.
     */
    private static boolean owns(final LogicalExpression.Column column, final Set<String> aliases,
            final Set<String> names, final Set<String> others) {
        return column.table() != null ? aliases.contains(column.table())
                : names.contains(column.name()) && !others.contains(column.name());
    }

    /**
     * {@code reference} must name a column of {@code schema}, a side of a USING join; an unknown one is reported as
     * any unknown column is.
     */
    private static Result<Void, ErrorDetails> present(final Schema schema,
            final PhysicalHashJoin.Reference reference) {
        final var name = reference.name();
        return schema.resolve(name, reference.qualifier(), false).then(index -> index >= 0 ? Result.ok(null)
                : Result.fail(Kind.INVALID, "Unknown column: " + name + " (for the string '" + name
                        + "', use single quotes)"));
    }

    /**
     * A key pairing text with a number, or a boolean with a number, never matches; say so rather than return no
     * rows, for ON and USING keys alike, as standard SQL has no such comparison (as {@link #reject} refuses it in an
     * expression).
     */
    private static Result<Void, ErrorDetails> key(final Schema leftSchema, final PhysicalHashJoin.Reference leftKey,
            final Schema rightSchema, final PhysicalHashJoin.Reference rightKey) {
        final var l = Malformed.unwrap(leftSchema.resolve(leftKey.name(), leftKey.qualifier(), false));
        final var r = Malformed.unwrap(rightSchema.resolve(rightKey.name(), rightKey.qualifier(), false));
        if (l < 0 || r < 0) {
            return Result.ok(null);
        }
        final var a = leftSchema.get(l).type();
        final var b = rightSchema.get(r).type();
        // A subquery's key (`a IN (SELECT s ...)`, an EXISTS correlation) has a synthetic name: the comparison it
        // stands for is refused as an expression's is, naming the types.
        if (synthetic(leftKey) || synthetic(rightKey)) {
            if (a == DataType.STRING && b.numeric() || b == DataType.STRING && a.numeric()) {
                return Result.fail(Kind.INVALID, "A string value cannot be compared or combined with a "
                        + (a.numeric() ? a : b).label() + " value; CAST one side to the other's type");
            }
            if (a != DataType.NULL && b != DataType.NULL && DataType.common(a, b).isEmpty()) {
                return Result.fail(Kind.INVALID, "Cannot compare " + named(a) + " with " + named(b)
                        + "; CAST one side to the other's type");
            }
            return Result.ok(null);
        }
        final var text = a == DataType.STRING && b.numeric() || b == DataType.STRING && a.numeric();
        final var truth = a == DataType.BOOLEAN && b.numeric() || b == DataType.BOOLEAN && a.numeric();
        if (text || truth) {
            return Result.fail(Kind.INVALID, "Join key " + leftKey.name() + " (" + a.label() + ") cannot match "
                    + rightKey.name() + " (" + b.label() + "); CAST one side to the other's type");
        }
        return Result.ok(null);
    }

    /**
     * Whether {@code key} is a subquery's synthetic key, one of the planner's own names ({@link LogicalPlan#own}).
     */
    private static boolean synthetic(final PhysicalHashJoin.Reference key) {
        return key.name().startsWith(LogicalPlan.MARK);
    }

    /**
     * The table aliases a logical subtree exposes; a derived relation contributes its own alias only.
     */
    private static Set<String> aliases(final LogicalPlan plan) {
        final var out = new HashSet<String>();
        walk(plan, node -> {
            switch (node) {
                case LogicalPlan.Alias alias -> {
                    out.add(alias.alias());
                    return false;
                }
                case LogicalPlan.Frame frame -> {
                    out.add(frame.alias());
                    return false;
                }
                case LogicalPlan.Scan scan when scan.alias() != null -> out.add(scan.alias());
                // The pairs of a join: both sides' qualifiers.
                case LogicalPlan.Input input -> input.schema().fields().stream().map(Field::qualifier)
                        .filter(Objects::nonNull).forEach(out::add);
                default -> {
                }
            }
            return true;
        });
        return out;
    }

    /**
     * The bare column names a logical subtree's scans and derived relations expose.
     */
    private static Set<String> names(final LogicalPlan plan) {
        final var out = new HashSet<String>();
        walk(plan, node -> {
            switch (node) {
                case LogicalPlan.Alias alias -> {
                    out.addAll(outputs(alias.input(), alias.alias()));
                    return false;
                }
                case LogicalPlan.Frame frame -> {
                    out.addAll(outputs(frame.input(), frame.alias()));
                    return false;
                }
                case LogicalPlan.Scan scan -> out.addAll(scan.source().names());
                case LogicalPlan.Input input -> input.schema().fields().forEach(field -> out.add(field.name()));
                default -> {
                }
            }
            return true;
        });
        return out;
    }

    // The output names of plan read under alias, numbered as Schema.scope numbers them, without building a schema
    // that may repeat one.
    private static List<String> outputs(final LogicalPlan plan, final String alias) {
        return Schema.scope(LogicalPlanBuilder.fields(plan), alias).stream().map(Field::name).toList();
    }

    // Visit plan and, while visit returns true, its children.
    private static void walk(final LogicalPlan plan, final Predicate<LogicalPlan> visit) {
        if (visit.test(plan)) {
            for (final var child : plan.children()) {
                walk(child, visit);
            }
        }
    }

    /**
     * Whether {@code node}'s input is a window over the same partition keys, as a set, whose order keys begin with
     * {@code node}'s, so its output is in the order {@code node} needs. A key is alike another when both are one
     * column; any other expression is alike none.
     */
    private static boolean presorted(final LogicalPlan.Window node) {
        if (!(node.input() instanceof LogicalPlan.Window below)) {
            return false;
        }
        final var mine = new HashSet<Object>();
        node.partitions().forEach(key -> mine.add(column(key)));
        final var theirs = new HashSet<Object>();
        below.partitions().forEach(key -> theirs.add(column(key)));
        if (!mine.equals(theirs) || node.orders().size() > below.orders().size()) {
            return false;
        }
        for (var i = 0; i < node.orders().size(); i++) {
            final var sort = node.orders().get(i);
            final var other = below.orders().get(i);
            if (!column(sort.expression()).equals(column(other.expression())) || sort.ascending() != other.ascending()
                    || sort.nullsFirst() != other.nullsFirst()) {
                return false;
            }
        }
        return true;
    }

    /**
     * A window key as {@link #presorted} compares it: a column by its qualifier and name, anything else itself.
     */
    private static Object column(final LogicalExpression key) {
        return key instanceof LogicalExpression.Column(var name, var table, var _, var _)
                ? (table == null ? "" : table) + "." + name : new Object();
    }

    /**
     * Whether {@code offset} is a number with a fraction.
     */
    private static boolean fractional(final Number offset) {
        return offset != null && offset.doubleValue() % 1 != 0;
    }

    /**
     * The type of the window function {@code name} over {@code arguments}. A ranking function is BIGINT, except
     * PERCENT_RANK and CUME_DIST, which are DOUBLE.
     */
    private static Result<Builtin.Signature, ErrorDetails> windowed(final String name,
            final List<PhysicalExpression> arguments) {
        switch (name) {
            case "ROW_NUMBER", "RANK", "DENSE_RANK" -> {
                return count(name, arguments, 0, 0).map(valid -> Builtin.Signature.of(DataType.INT64));
            }
            case "PERCENT_RANK", "CUME_DIST" -> {
                return count(name, arguments, 0, 0).map(valid -> Builtin.Signature.of(DataType.FLOAT64));
            }
            case "LAG", "LEAD" -> {
                Malformed.unwrap(count(name, arguments, 1, 3));
                if (arguments.size() > 1 && !arguments.get(1).type().integer()
                        && arguments.get(1).type() != DataType.NULL) {
                    return Result.fail(Kind.INVALID, name + " takes an integer offset, not "
                            + arguments.get(1).type().label());
                }
                // The value and the default unify, as COALESCE's arguments do.
                if (arguments.size() == 3 && arguments.get(2).type() != DataType.NULL) {
                    return Functions.find("COALESCE").orElseThrow().check(name, List.of(arguments.getFirst(),
                            arguments.get(2)));
                }
                final var value = arguments.getFirst();
                return Result.ok(new Builtin.Signature(value.type(), value.precision(), value.scale()));
            }
            case "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE" -> {
                final var nth = name.equals("NTH_VALUE");
                Malformed.unwrap(nth ? count(name, arguments, 2, 2) : count(name, arguments, 1, 1));
                if (nth && !arguments.get(1).type().integer()) {
                    return Result.fail(Kind.INVALID, "NTH_VALUE takes an integer position, not "
                            + arguments.get(1).type().label());
                }
                final var value = arguments.getFirst();
                return Result.ok(new Builtin.Signature(value.type(), value.precision(), value.scale()));
            }
            case "NTILE" -> {
                Malformed.unwrap(count(name, arguments, 1, 1));
                final var type = arguments.getFirst().type();
                if (!type.integer()) {
                    return Result.fail(Kind.INVALID, "NTILE takes an integer, not " + type.label());
                }
                return Result.ok(Builtin.Signature.of(DataType.INT64));
            }
            default -> {
                // An aggregate over a window takes its type from the aggregate registry, as GROUP BY's does.
                final var function = Functions.find(name).filter(found -> Functions.aggregate(found.name()));
                if (function.isEmpty()) {
                    return Result.fail(Kind.INVALID, "Unknown function: " + name);
                }
                return function.get().check(name, arguments);
            }
        }
    }

    /**
     * Whether {@code arguments} number {@code least} to {@code most}, INVALID when not.
     */
    private static Result<Void, ErrorDetails> count(final String name, final List<PhysicalExpression> arguments,
            final int least, final int most) {
        if (arguments.size() < least || arguments.size() > most) {
            final var range = least == most ? String.valueOf(least) : least + " to " + most;
            return Result.fail(Kind.INVALID, name + " takes " + range + " argument" + (most == 1 ? "" : "s")
                    + ", not " + arguments.size());
        }
        return Result.ok(null);
    }

    /**
     * The text of {@code value} in a count's message: {@link Kernels#interpolated}.
     */
    private static String text(final Object value) {
        return Kernels.interpolated(value);
    }

    /**
     * {@code predicate} as a condition (WHERE, HAVING, ON, CASE WHEN, FILTER). It must be
     * boolean or NULL, which is stricter than DuckDB, where a nonzero number keeps the row; {@code label} names
     * the condition in the message.
     */
    private static Result<PhysicalExpression, ErrorDetails> condition(final PhysicalExpression predicate,
            final String label) {
        if (predicate.type() == DataType.BOOLEAN || predicate.type() == DataType.NULL) {
            return Result.ok(predicate);
        }
        return Result.fail(Kind.INVALID, label + " must be boolean, not " + predicate.type().label()
                + "; compare it (for example x <> 0)");
    }

    /**
     * Whether {@code call} is a plain {@code COUNT(*)}: no DISTINCT, FILTER, extra argument or ORDER BY.
     */
    private static boolean star(final LogicalExpression.Aggregate call) {
        return call.function().name().equalsIgnoreCase("COUNT") && call.argument() == null && !call.distinct()
                && call.filter() == null && call.extras().isEmpty() && call.order().isEmpty();
    }

    /**
     * {@code plan} under any aliases and projections of bare columns, which keep its rows one for one.
     */
    private static LogicalPlan bare(final LogicalPlan plan) {
        return switch (plan) {
            case LogicalPlan.Alias alias -> bare(alias.input());
            case LogicalPlan.Projection projection when projection.expressions().stream()
                    .allMatch(LogicalExpression.Column.class::isInstance) -> bare(projection.input());
            default -> plan;
        };
    }

    /**
     * {@code fields} under positional names ({@code #0}, {@code #1} ...) and no qualifier.
     */
    private static Schema slots(final List<Field> fields) {
        final var out = new ArrayList<Field>(fields.size());
        for (var i = 0; i < fields.size(); i++) {
            final var field = fields.get(i);
            out.add(field.withName("#" + i).withQualifier(null));
        }
        return new Schema(out);
    }

    /**
     * The output fields of a set operation over inputs with {@code left} and {@code right} fields, on their real types.
     * Each position takes the common type and the left name, and is nullable when either side is. A decimal takes the
     * wider scale, so neither side loses digits, and a precision of the wider integer part plus that scale; an integer
     * side counts as scale 0 with its type's digits. A side of NULL literals gives nothing to the type, scale or
     * precision, so {@code SELECT NULL UNION ALL SELECT 1.5} reads 1.5.
     *
     * @param left  the left input's fields
     * @param right the right input's fields
     * @return one field per position, or an Err of kind SCHEMA for different column counts, or INVALID for a
     * position with no common type
     */
    static Result<List<Field>, ErrorDetails> reconcile(final List<Field> left, final List<Field> right) {
        if (left.size() != right.size()) {
            return Result.fail(Kind.SCHEMA, "Set operation branches have different column counts (" + left.size()
                    + " vs " + right.size() + ")");
        }
        final var fields = new ArrayList<Field>(left.size());
        for (var i = 0; i < left.size(); i++) {
            final var a = left.get(i);
            final var b = right.get(i);
            final var common = DataType.common(a.type(), b.type());
            if (common.isEmpty()) {
                // INVALID: the columns have no common type.
                return Result.fail(Kind.INVALID, "Set operation column " + (i + 1) + " has no common type ("
                        + a.type().label() + " vs " + b.type().label() + "); CAST one branch to the other's type");
            }
            final var type = common.get();
            if (type.nested()) {
                final var shape = Shapes.common(a, b);
                if (shape == null) {
                    return Result.fail(Kind.INVALID, "Set operation column " + (i + 1) + " has no common type ("
                            + Shapes.label(a) + " vs " + Shapes.label(b) + "); CAST one branch to the other's type");
                }
                fields.add(shape.withName(a.name()).withNullable(a.nullable() || b.nullable()).withQualifier(a
                        .qualifier()));
                continue;
            }
            final var children = !a.children().isEmpty() ? a.children() : b.children();
            final var field = Field.of(a.name(), type, a.nullable() || b.nullable()).withQualifier(a.qualifier())
                    .withChildren(children);
            if (type != DataType.DECIMAL) {
                fields.add(field);
            } else if (a.type() == DataType.NULL || b.type() == DataType.NULL) {
                final var typed = a.type() == DataType.NULL ? b : a;
                fields.add(field.withDecimal(typed.precision(), typed.scale()));
            } else {
                final var scale = widest(scale(a), scale(b));
                fields.add(field.withDecimal(precision(a, b, scale), scale));
            }
        }
        return Result.ok(fields);
    }

    // The wider scale: null when a side is neither a decimal nor an integer.
    private static Integer widest(final Integer a, final Integer b) {
        return a == null || b == null ? null : Math.max(a, b);
    }

    // The scale of a side: a decimal's own, 0 for an integer, else null.
    private static Integer scale(final Field field) {
        return field.type() == DataType.DECIMAL ? field.scale() : field.type().integer() ? 0 : null;
    }

    // The reconciled precision: the wider integer part plus the result scale.
    private static Integer precision(final Field a, final Field b, final Integer scale) {
        if (scale == null) {
            return null;
        }
        final var left = digits(a);
        final var right = digits(b);
        return left == null || right == null ? null : Math.max(left, right) + scale;
    }

    // The integer digits of a side, or null when unknown.
    private static Integer digits(final Field field) {
        if (field.type() == DataType.DECIMAL) {
            return field.precision() == null || field.scale() == null ? null : field.precision() - field.scale();
        }
        return switch (field.type()) {
            case INT8 -> 3;
            case INT16 -> 5;
            case INT32 -> 10;
            case INT64 -> 19;
            default -> null;
        };
    }

    /**
     * {@code field}, VALUES column {@code index}, typed by the common type of its {@code cells}, a NULL literal giving
     * nothing to it, and as a decimal by {@link #widest}. An all-NULL column keeps the field's type. Cells with no
     * common type are INVALID, as for a set operation.
     */
    private static Result<Field, ErrorDetails> typed(final List<PhysicalExpression> cells, final Field field,
            final int index) {
        DataType type = null;
        for (final var cell : cells) {
            if (cell instanceof PhysicalLiteralExpression(var value, var _, var _, var _) && value == null) {
                continue;
            }
            final var unified = type == null ? Optional.of(cell.type()) : DataType.common(type, cell.type());
            if (unified.isEmpty()) {
                return Result.fail(Kind.INVALID, "VALUES column " + (index + 1) + " has no common type ("
                        + type.label() + " vs " + cell.type().label() + "); CAST one value to the other's type");
            }
            type = unified.get();
        }
        final var typed = type == null ? field : Field.of(field.name(), type, field.nullable());
        return Result.ok(type == DataType.DECIMAL ? widest(cells, typed) : typed);
    }

    /**
     * {@code field} with the precision and scale a decimal VALUES column needs to hold {@code cells}: the widest
     * scale of its typed cells, computed ones included, and the widest integer part beside it.
     * A decimal cell declares its own precision and scale (38 and 0 when it does not), an integer its type's digits
     * at scale 0 (a TINYINT 3, an INTEGER 10), and any other cell 38. A NULL literal has none, so it takes no part.
     */
    private static Field widest(final List<PhysicalExpression> cells, final Field field) {
        var scale = 0;
        var whole = 1;
        for (final var cell : cells) {
            if (cell instanceof PhysicalLiteralExpression(var value, var _, var _, var _) && value == null) {
                continue;
            }
            final int precision;
            final int places;
            if (cell.type() == DataType.DECIMAL) {
                precision = cell.precision() == null ? 38 : cell.precision();
                places = cell.scale() == null ? 0 : cell.scale();
            } else {
                precision = cell.type().integer() ? digits(Field.of("cell", cell.type())) : 38;
                places = 0;
            }
            scale = Math.max(scale, places);
            whole = Math.max(whole, precision - places);
        }
        return field.withDecimal(Math.min(38, whole + scale), scale);
    }

    private static Result<PhysicalExpression, ErrorDetails> unsupported(final String node) {
        return Result.fail(Kind.UNSUPPORTED, "Unsupported expression in physical plan: " + node);
    }

    /**
     * {@code s.k} as the member k of a column s, where no column is {@code s.k} and the bare column s is a STRUCT or
     * MAP: in an UPDATE's or DELETE's expressions, which name the table's columns bare. A query's are rewritten as
     * its names are made canonical ({@code LogicalPlanBuilder}). Null for anything else.
     */
    private static LogicalExpression.Call member(final LogicalExpression.Column column, final Schema input) {
        if (column.table() == null || input == null || !(input.resolve(own(column.name(), column.table(), input),
                column.table(), false) instanceof Ok<Integer, ErrorDetails>(var index)) || index >= 0) {
            return null;
        }
        return input.fields().stream().filter(field -> field.qualifier() == null && field.name().equalsIgnoreCase(
                column.table()) && (field.type() == DataType.STRUCT || field.type() == DataType.MAP)).findFirst().map(
                        field -> new LogicalExpression.Call(Indexes.MEMBER, List.of(new LogicalExpression.Column(field
                                .name(), null, field.type(), true), new LogicalExpression.Literal(column.name(),
                                        DataType.STRING)),
                                DataType.STRING))
                .orElse(null);
    }

    private static Result<PhysicalExpression, ErrorDetails> column(final LogicalExpression.Column column,
            final Schema input) {
        if (input == null || input.fields().isEmpty()) {
            return Result.ok(new PhysicalColumnExpression(column.name(), column.type(), column.table()));
        }
        final var name = own(column.name(), column.table(), input);
        return input.resolve(name, column.table(), false).map(index -> {
            if (index < 0) {
                return new PhysicalColumnExpression(name, column.type(), column.table());
            }
            // The decimal scale for scaled arithmetic, and the nested shape for spilling.
            final Field field = input.get(index);
            return new PhysicalColumnExpression(name, field.type(), column.table(), field.precision(),
                    field.scale(), field.children());
        });
    }

    /**
     * {@code side} of a comparison, with a string literal read as a date, timestamp, time, interval, UUID or boolean
     * when the other side's {@code type} is one. {@code ts > '2024-06-01'} compares instants, as
     * {@code ts > TIMESTAMP '2024-06-01'} does, and {@code flag = 'yes'} booleans, as a CAST to BOOLEAN reads the
     * text; text that is not one is INVALID, never a comparison that silently matches nothing.
     */
    private static Result<PhysicalExpression, ErrorDetails> read(final BinaryOperator operator,
            final PhysicalExpression side, final DataType type) {
        if (!operator.comparison() || !(side instanceof PhysicalLiteralExpression(var value, var _, var _, var _))
                || !(value instanceof String text)) {
            return Result.ok(side);
        }
        if (type == DataType.BOOLEAN) {
            return PhysicalCastExpression.flag(text)
                    .<Result<PhysicalExpression, ErrorDetails>>map(
                            flag -> Result.ok(new PhysicalLiteralExpression(flag, type)))
                    .orElseGet(() -> Result.fail(Kind.INVALID, "Cannot compare a boolean with '" + text + "'"));
        }
        if (type == DataType.TIME) {
            return Calendar.clock(text)
                    .<Result<PhysicalExpression, ErrorDetails>>map(
                            at -> Result.ok(new PhysicalLiteralExpression(at, type)))
                    .orElseGet(() -> Result.fail(Kind.INVALID, "Cannot compare a time with '" + text + "'"));
        }
        if (type == DataType.UUID) {
            return Conversions.uuid(text)
                    .<Result<PhysicalExpression, ErrorDetails>>map(
                            uuid -> Result.ok(new PhysicalLiteralExpression(uuid, type)))
                    .orElseGet(() -> Result.fail(Kind.INVALID, "Cannot compare a uuid with '" + text + "'"));
        }
        if (type == DataType.INTERVAL) {
            return Calendar.interval(text)
                    .<Result<PhysicalExpression, ErrorDetails>>map(
                            span -> Result.ok(new PhysicalLiteralExpression(span, type)))
                    .orElseGet(() -> Result.fail(Kind.INVALID, "Cannot compare an interval with '" + text + "'"));
        }
        if (type != DataType.DATE && type != DataType.TIMESTAMP) {
            return Result.ok(side);
        }
        return Conversions.parse(text).<Result<PhysicalExpression, ErrorDetails>>map(
                at -> Result.ok(new PhysicalLiteralExpression(type == DataType.DATE ? Conversions.day(at) : at, type)))
                .orElseGet(() -> Result.fail(Kind.INVALID, "Cannot compare a " + type.label() + " with '" + text
                        + "'"));
    }

    /**
     * {@code x + INTERVAL ...}, {@code INTERVAL ... + x} and {@code x - INTERVAL ...} with {@code x} a date, timestamp
     * or time, {@code left} and {@code right} the operands converted: a shift by the literal itself; null for any other
     * expression.
     */
    private static Result<PhysicalExpression, ErrorDetails> shift(final LogicalExpression.Binary expression,
            final PhysicalExpression left, final PhysicalExpression right) {
        final var leading = interval(expression.left());
        final var trailing = interval(expression.right());
        final var operator = expression.operator();
        final var subtract = operator == BinaryOperator.MINUS;
        if (!(operator == BinaryOperator.PLUS && leading != trailing || subtract && trailing && !leading)
                || !timed((leading ? right : left).type())) {
            return null;
        }
        return shift(subtract ? "DATE_SUB" : "DATE_ADD", leading ? right : left, leading ? left : right);
    }

    /**
     * {@code operand} shifted by {@code interval}: the registry's DATE_ADD or DATE_SUB.
     */
    private static Result<PhysicalExpression, ErrorDetails> shift(final String name, final PhysicalExpression operand,
            final PhysicalExpression interval) {
        final var function = Functions.find(name).orElseThrow();
        final var arguments = List.of(operand, interval);
        return function.check(name, arguments)
                .map(signature -> new PhysicalFunctionExpression(name, function, arguments, signature));
    }

    private static boolean interval(final LogicalExpression expression) {
        return expression instanceof LogicalExpression.Literal(var value, var _)
                && value instanceof Interval;
    }

    private static boolean timed(final DataType type) {
        return type == DataType.DATE || type == DataType.TIMESTAMP || type == DataType.TIME;
    }

    // A type date arithmetic takes: a date, timestamp, time or interval.
    private static boolean lapsed(final DataType type) {
        return timed(type) || type == DataType.INTERVAL;
    }

    /**
     * Refuse {@code side} as an operand of AND or OR ({@code operator}) when it is a number, as NOT of a number is
     * refused: the standard's AND and OR take booleans (ISO 9075-2).
     */
    private static Result<Void, ErrorDetails> logical(final BinaryOperator operator,
            final PhysicalExpression side) {
        if (nothing(side) || !side.type().numeric()) {
            return Result.ok(null);
        }
        return Result.fail(Kind.INVALID, "An operand of " + operator.text() + " must be boolean, not "
                + side.type().label() + "; compare it (for example x <> 0)");
    }

    /**
     * Refuse {@code side} as an operand of LIKE or NOT LIKE unless it is text or the NULL literal: a
     * number or a date is not matched by its text.
     */
    private static Result<Void, ErrorDetails> text(final BinaryOperator operator, final PhysicalExpression side) {
        if (nothing(side) || side.type() == DataType.STRING) {
            return Result.ok(null);
        }
        return Result.fail(Kind.INVALID, operator.text() + " takes text, not " + side.type().label()
                + "; CAST it to VARCHAR");
    }

    /**
     * Refuse comparing {@code left} with {@code right} when their types have no common type.
     * A boolean against a number, or a string against a date, would otherwise compare as FALSE on
     * every row. The NULL literal compares with anything.
     */
    private static Result<Void, ErrorDetails> comparable(final PhysicalExpression left,
            final PhysicalExpression right) {
        if (nothing(left) || nothing(right) || DataType.common(left.type(), right.type()).isPresent()) {
            return Result.ok(null);
        }
        return Result.fail(Kind.INVALID, "Cannot compare " + named(left.type()) + " with " + named(right.type())
                + "; CAST one side to the other's type");
    }

    /**
     * The common shape of nested {@code values} compared with one another, or INVALID naming two with none, as DuckDB
     * words it.
     */
    private static Result<Field, ErrorDetails> shared(final List<PhysicalExpression> values) {
        var shape = Shapes.field("expr", values.getFirst());
        for (final var value : values.subList(1, values.size())) {
            final var next = Shapes.field("expr", value);
            final var common = Shapes.common(shape, next);
            if (common == null) {
                return Result.fail(Kind.INVALID, "Cannot compare " + Shapes.label(shape) + " and " + Shapes.label(
                        next) + ": they have no common type");
            }
            shape = common;
        }
        return Result.ok(shape);
    }

    // A type's name with its article: "an int8", "a date".
    private static String named(final DataType type) {
        final var label = type.label();
        return ("aeiou".indexOf(label.charAt(0)) >= 0 ? "an " : "a ") + label;
    }

    /**
     * Refuse {@code side} when it is a string and {@code other} a number. There is no implicit coercion:
     * {@code n = '1'} would silently match nothing.
     */
    private static Result<Void, ErrorDetails> reject(final PhysicalExpression side, final PhysicalExpression other) {
        if (nothing(side) || nothing(other)) {
            return Result.ok(null);
        }
        if (side.type() != DataType.STRING) {
            return Result.ok(null);
        }
        final var type = other.type();
        if (!type.numeric()) {
            return Result.ok(null);
        }
        final var target = type.integer() ? "BIGINT" : type == DataType.DECIMAL ? "DECIMAL" : "DOUBLE";
        if (side instanceof PhysicalLiteralExpression(var value, var _, var _, var _)) {
            return Result.fail(Kind.INVALID, "A string literal '" + value + "' cannot be compared or combined with a "
                    + type.label() + " value; write a number, or CAST('" + value + "' AS " + target + ")");
        }
        // A string column never equals a number, so the comparison would match nothing without a word.
        return Result.fail(Kind.INVALID, "A string value cannot be compared or combined with a " + type.label()
                + " value; CAST one side to the other's type");
    }

    // The NULL literal, which compares with anything.
    private static boolean nothing(final PhysicalExpression expression) {
        return expression instanceof PhysicalLiteralExpression(var value, var _, var _, var _) && value == null;
    }

    /**
     * The physical plan of {@code plan}.
     *
     * @param plan the logical plan
     * @return the physical plan, or an Err: MISSING for an unknown table, INVALID for an unknown or ambiguous column
     * or a type error, UNSUPPORTED for what the engine does not implement
     */
    public Result<PhysicalPlan, ErrorDetails> build(final LogicalPlan plan) {
        return switch (plan) {
            case LogicalPlan.Scan scan -> scan(scan);
            // A registered frame's scans name entries in the frame's own catalog.
            case LogicalPlan.Frame frame -> new PhysicalPlanBuilder(frame.catalog(), options, now).build(frame.input())
                    .map(input -> new PhysicalAlias(input, frame.alias(), false));
            case LogicalPlan.Alias alias -> build(alias.input())
                    .map(input -> new PhysicalAlias(input, alias.alias(), false));
            case LogicalPlan.Projection projection -> build(projection.input())
                    .then(input -> projection(projection, input));
            case LogicalPlan.Filter filter -> filter(filter);
            case LogicalPlan.Values values -> values(values);
            case LogicalPlan.Series series -> series(series);
            case LogicalPlan.Unnest unnest -> unnest(unnest);
            case LogicalPlan.Join join -> join(join);
            case LogicalPlan.Mark mark -> mark(mark);
            case LogicalPlan.Input _ -> input == null
                    ? Result.fail(Kind.UNSUPPORTED, "Unsupported plan node outside a join condition: Input")
                    : Result.ok(input);
            case LogicalPlan.Aggregate aggregate -> aggregate(aggregate);
            case LogicalPlan.Sort sort -> sort(sort, 0);
            case LogicalPlan.Window window -> window(window);
            case LogicalPlan.Limit limit -> limit(limit);
            case LogicalPlan.Operation operation -> operation(operation);
            case LogicalPlan.Union union -> union(union);
            case LogicalPlan.Recursive recursive -> recursive(recursive);
            case LogicalPlan.Working working -> workings.containsKey(working.key())
                    ? Result.ok(workings.get(working.key()))
                    : Result.fail(Kind.UNSUPPORTED, "Unsupported plan node outside a recursive CTE: Working");
            case LogicalPlan.Distinct distinct -> distinct(distinct);
            // A sample's input is held whole, under the options' byte cap on a materialized result, else the
            // library default.
            case LogicalPlan.Sample sample -> build(sample.input()).then(input -> PhysicalSample.of(input,
                    sample.fraction(), sample.seed(), options.maxMaterializedBytes() == null ? Limits.BYTES
                            : options.maxMaterializedBytes(),
                    options));
        };
    }

    /**
     * A series over its input's rows. Its arguments are bound to the input here, where their types are known: for a
     * BIGINT series each an integer or NULL, the start 0 and the step 1 when not given; for a TIMESTAMP series a
     * DATE or TIMESTAMP start and stop and an INTERVAL step, each of them NULL or not.
     */
    private Result<PhysicalPlan, ErrorDetails> series(final LogicalPlan.Series node) {
        return build(node.input()).then(input -> {
            final var arguments = new ArrayList<PhysicalExpression>();
            for (final var argument : node.arguments()) {
                arguments.add(Malformed.unwrap(convert(argument, input.schema())));
            }
            final var types = arguments.stream().map(PhysicalExpression::type).toList();
            final var times = node.field().type() == DataType.TIMESTAMP;
            final var taken = times
                    ? Set.of(DataType.NULL, DataType.DATE, DataType.TIMESTAMP).containsAll(types.subList(0, 2))
                            && (types.get(2) == DataType.NULL || types.get(2) == DataType.INTERVAL)
                    : types.stream().allMatch(type -> type == DataType.NULL || type.integer());
            if (!taken) {
                return Result.fail(Kind.INVALID, Calls.unmatched(node.field().name(), types));
            }
            final var zero = new PhysicalLiteralExpression(0L, DataType.INT64);
            final var one = new PhysicalLiteralExpression(1L, DataType.INT64);
            final var start = arguments.size() == 1 ? zero : arguments.getFirst();
            final var stop = arguments.size() == 1 ? arguments.getFirst() : arguments.get(1);
            final var step = arguments.size() == 3 ? arguments.get(2) : one;
            // The input's fields as bound, which a VALUES types only here, then the series'.
            final var fields = new ArrayList<>(input.schema().fields());
            fields.add(node.field());
            return Result.ok(new PhysicalSeries(input, start, stop, step, node.inclusive(), new Schema(fields),
                    options.maxOutputRows()));
        });
    }

    /**
     * The elements of each list over its input's rows. Each list is bound to the input here, where its type is known:
     * a LIST, whose element's field is the column's; a STRUCT or MAP is UNSUPPORTED, and any other INVALID.
     */
    private Result<PhysicalPlan, ErrorDetails> unnest(final LogicalPlan.Unnest node) {
        return build(node.input()).then(input -> {
            final var lists = new ArrayList<PhysicalExpression>();
            final var fields = new ArrayList<>(input.schema().fields());
            for (var i = 0; i < node.lists().size(); i++) {
                final var list = Malformed.unwrap(convert(node.lists().get(i), input.schema()));
                if (list.type() == DataType.STRUCT || list.type() == DataType.MAP) {
                    return Result.fail(Kind.UNSUPPORTED, "unnest of a " + list.type().name() + " is not supported; it "
                            + "takes a LIST");
                }
                if (list.type() != DataType.LIST) {
                    return Result.fail(Kind.INVALID, Calls.SINGLE);
                }
                final var field = node.fields().get(i);
                final var element = list.children().getFirst().withName(field.name());
                fields.add(element.withNullable(true).withQualifier(field.qualifier()));
                lists.add(list);
            }
            return Result.ok(new PhysicalUnnest(input, lists, new Schema(fields), options.maxOutputRows()));
        });
    }

    /**
     * A join. USING joins on the named columns of both sides, kept once. An ON condition splits into its ANDed
     * {@code column = column} and {@code column IS NOT DISTINCT FROM column} equalities (the latter a key two NULLs
     * match) that relate the two inputs, the hash keys, each assigned to the side that owns it whatever the written
     * order, and every other conjunct, which together are the residual a key-matched pair must meet. With no key the
     * join compares every pair (a nested loop); with no condition it is a cross join.
     */
    private Result<PhysicalPlan, ErrorDetails> join(final LogicalPlan.Join node) {
        if (inner(node)) {
            final var reordered = ordered(node);
            if (reordered.isPresent()) {
                return reordered.get();
            }
        }
        final var sides = node.sides();
        final var leftPlan = Malformed.unwrap(build(node.left()));
        final var rightPlan = Malformed.unwrap(build(node.right()));
        final var left = side(leftPlan, sides == null ? null : sides.left());
        final var right = side(rightPlan, sides == null ? null : sides.right());
        final var type = node.type();

        if (node.using() != null) {
            final var keys = new ArrayList<PhysicalHashJoin.Equality>(node.using().size());
            // The right side's key keeps its stored name, which may differ in case (`v.Id` for USING (id)).
            final var names = node.right(right.schema().fields());
            for (var i = 0; i < node.using().size(); i++) {
                final var column = node.using().get(i);
                final var reference = new PhysicalHashJoin.Reference(column, null);
                final var other = new PhysicalHashJoin.Reference(names.get(i), null);
                // A missing USING column is reported here, by side, before execution.
                Malformed.unwrap(present(left.schema(), reference)
                        .then(ignored -> present(right.schema(), other))
                        .then(ignored -> key(left.schema(), reference, right.schema(), other))
                        .then(ignored -> common(left.schema(), right.schema(), column, other.name())));
                keys.add(new PhysicalHashJoin.Equality(reference, other));
            }
            // A SQL USING join keeps each side's own key for a qualified reference (a DataFrame join names sides).
            return joined(left, right, keys, type, null, sides == null);
        }

        // A semi or anti join filters the left side, so it must never become the cross product below. An
        // unconditional one (an uncorrelated EXISTS) is a row-count test with no operator yet.
        if (type.semi() && node.condition() == null) {
            return Result.fail(Kind.UNSUPPORTED, "An unconditional " + name(type) + " join is not supported");
        }
        if (type == LogicalPlan.Join.Type.CROSS || node.condition() == null) {
            return joined(left, right, List.of(), LogicalPlan.Join.Type.CROSS, null, false);
        }

        final var made = on(node.left(), node.right(), left, right, type, node.condition());
        if (!(made instanceof Ok<PhysicalPlan, ErrorDetails>(var plan)) || !flips(plan)) {
            return made;
        }
        // The larger side builds: the inputs swapped, the columns put back as written.
        final var flipped = switch (type) {
            case LEFT -> LogicalPlan.Join.Type.RIGHT;
            case RIGHT -> LogicalPlan.Join.Type.LEFT;
            default -> type;
        };
        return on(node.right(), node.left(), right, left, flipped, node.condition()).map(swapped -> {
            Choice.note("build", true, "the smaller side builds");
            final var leftWidth = left.schema().size();
            final var rightWidth = right.schema().size();
            final var columns = new ArrayList<Integer>(leftWidth + rightWidth);
            for (var i = 0; i < leftWidth; i++) {
                columns.add(rightWidth + i);
            }
            for (var i = 0; i < rightWidth; i++) {
                columns.add(i);
            }
            return new PhysicalArrange(swapped, columns);
        });
    }

    /**
     * Whether {@code plan}, a join just built, should swap its inputs so its smaller side builds: a keyed outer join,
     * or an inner one with a residual (an inner one without builds on its smaller side when it runs), whose keys are
     * none kept once (its columns are its left's then its right's), whose right side is estimated larger than its
     * left and, with spilling on, at least half the spill threshold in bytes ({@link #bytes}). A build well under the
     * threshold stays on the right: hashing the larger side is cheaper than probing with it, and only one that could
     * spill gains by building on the smaller.
     */
    private boolean flips(final PhysicalPlan plan) {
        if (!(plan instanceof PhysicalHashJoin join) || join.keys().isEmpty()
                || join.keys().stream().anyMatch(PhysicalHashJoin.Equality::shared)) {
            return false;
        }
        final var outer = join.type() == LogicalPlan.Join.Type.LEFT || join.type() == LogicalPlan.Join.Type.RIGHT
                || join.type() == LogicalPlan.Join.Type.FULL;
        final var inner = join.type() == LogicalPlan.Join.Type.INNER && join.residual() != null;
        final var left = join.left().estimate();
        final var right = join.right().estimate();
        return (outer || inner) && options.spills() && left.isPresent() && right.isPresent()
                && right.getAsLong() > left.getAsLong()
                && right.getAsLong() * bytes(join.right().schema()) >= options.threshold() / 2;
    }

    /**
     * The join of {@code left} and {@code right}, built from {@code leftNode} and {@code rightNode}, on
     * {@code condition}: its key equalities hashed, every other conjunct the residual ({@link #join}).
     */
    private Result<PhysicalPlan, ErrorDetails> on(final LogicalPlan leftNode, final LogicalPlan rightNode,
            final PhysicalPlan left, final PhysicalPlan right, final LogicalPlan.Join.Type type,
            final LogicalExpression condition) {
        final var parts = Malformed.unwrap(split(condition, leftNode, rightNode, left, right));
        final var keys = parts.keys();
        final var residuals = parts.residuals();
        PhysicalExpression residual = null;
        if (!residuals.isEmpty()) {
            if (type == LogicalPlan.Join.Type.ANTI_NULL_AWARE) {
                // NOT IN's NULL rule would depend on which right rows pass the residual for each left row.
                return Result.fail(Kind.UNSUPPORTED, "NOT IN with a condition beyond its equality is not supported");
            }
            final var pairs = Malformed.unwrap(distinct(PhysicalHashJoin.pairs(left.schema(), right.schema())));
            var predicate = residuals.getFirst();
            for (final var conjunct : residuals.subList(1, residuals.size())) {
                predicate = new LogicalExpression.Binary(predicate, BinaryOperator.AND, conjunct);
            }
            residual = Malformed.unwrap(bound(predicate, pairs).then(value -> condition(value, "A condition")));
        }
        if (keys.isEmpty()) {
            // No equality relates the inputs (`ON a.ts BETWEEN b.start AND b.end`), so no hash can find a row's
            // partners: every pair is compared.
            final var columns = residual.references().map(references -> references.stream()
                    .map(reference -> reference.qualifier() == null ? reference.name()
                            : reference.qualifier() + "." + reference.name())
                    .sorted().toList()).orElse(List.of());
            LOGGER.warn("Nested-loop join on {}: compares every pair of rows (left rows x right rows), however "
                    + "selective the condition. Add an equality between the two inputs to the ON clause if one "
                    + "exists.", String.join(", ", columns));
        }
        return joined(left, right, keys, type, residual, false);
    }

    /**
     * The run of inner joins under {@code node} in the order {@link Orders} chooses, its columns
     * arranged as written; empty to build it as written: a run of fewer than three leaves, a conjunct reading
     * something other than columns and constants or a column no one leaf owns, an equality between unqualified
     * columns (a key the join would keep once), a leaf without an estimate, leaves no equality connects, or the
     * written order chosen.
     */
    private Optional<Result<PhysicalPlan, ErrorDetails>> ordered(final LogicalPlan.Join node) {
        if (written.contains(node)) {
            return Optional.empty();
        }
        final var leaves = new ArrayList<LogicalPlan>();
        final var conjuncts = new ArrayList<LogicalExpression>();
        final var joins = new ArrayList<LogicalPlan>();
        final var tree = run(node, leaves, conjuncts, joins);
        if (leaves.size() < 3) {
            return Optional.empty();
        }
        written.addAll(joins);
        final var built = new ArrayList<PhysicalPlan>(leaves.size());
        final var rows = new long[leaves.size()];
        for (var i = 0; i < leaves.size(); i++) {
            final var leaf = build(leaves.get(i));
            if (!(leaf instanceof Ok<PhysicalPlan, ErrorDetails>(var plan))) {
                return Optional.of(leaf);
            }
            final var estimate = plan.estimate();
            if (estimate.isEmpty()) {
                return Optional.empty();
            }
            built.add(plan);
            rows[i] = estimate.getAsLong();
        }
        final var aliases = leaves.stream().map(PhysicalPlanBuilder::aliases).toList();
        final var names = leaves.stream().map(PhysicalPlanBuilder::names).toList();
        final var masks = new int[conjuncts.size()];
        final var edges = new ArrayList<Orders.Edge>();
        for (var k = 0; k < conjuncts.size(); k++) {
            final var conjunct = conjuncts.get(k);
            final var read = new ArrayList<LogicalExpression.Column>();
            if (!columns(conjunct, read)) {
                return Optional.empty();
            }
            for (final var column : read) {
                final var owner = owner(column, aliases, names);
                if (owner < 0) {
                    return Optional.empty();
                }
                masks[k] |= 1 << owner;
            }
            if (conjunct instanceof LogicalExpression.Binary(var a, var operator, var b)
                    && operator == BinaryOperator.EQUAL && a instanceof LogicalExpression.Column first
                    && b instanceof LogicalExpression.Column second && Integer.bitCount(masks[k]) == 2) {
                if (first.table() == null || second.table() == null) {
                    return Optional.empty();
                }
                final var x = owner(first, aliases, names);
                final var y = owner(second, aliases, names);
                edges.add(new Orders.Edge(x, y, distinct(built.get(x), first), distinct(built.get(y), second)));
            }
        }
        final var chosen = Orders.choose(rows, edges);
        if (chosen == null || Orders.same(chosen, tree)) {
            return Optional.empty();
        }
        final var made = assemble(chosen, leaves, built, conjuncts, masks, new boolean[conjuncts.size()]);
        if (!(made instanceof Ok<Built, ErrorDetails>(var whole))) {
            return Optional.of(made.cast());
        }
        Choice.note("order", true, "inner joins reordered by estimated cost");
        // The columns as written: each leaf's, in the leaves' written order.
        final var offsets = new int[leaves.size()];
        var at = 0;
        for (final var index : order(chosen)) {
            offsets[index] = at;
            at += built.get(index).schema().size();
        }
        final var columns = new ArrayList<Integer>(at);
        for (var i = 0; i < leaves.size(); i++) {
            for (var j = 0; j < built.get(i).schema().size(); j++) {
                columns.add(offsets[i] + j);
            }
        }
        return Optional.of(Result.ok(new PhysicalArrange(whole.physical(), columns)));
    }

    /**
     * {@code tree} built: each join on the conjuncts not yet used whose leaves it holds, the first that holds them.
     */
    private Result<Built, ErrorDetails> assemble(final Orders.Tree tree, final List<LogicalPlan> leaves,
            final List<PhysicalPlan> built, final List<LogicalExpression> conjuncts, final int[] masks,
            final boolean[] used) {
        if (tree instanceof Orders.Leaf(var index)) {
            return Result.ok(new Built(leaves.get(index), built.get(index)));
        }
        final var pair = (Orders.Pair) tree;
        final var a = Malformed.unwrap(assemble(pair.left(), leaves, built, conjuncts, masks, used));
        final var b = Malformed.unwrap(assemble(pair.right(), leaves, built, conjuncts, masks, used));
        final var mask = pair.mask();
        LogicalExpression condition = null;
        for (var k = 0; k < conjuncts.size(); k++) {
            if (!used[k] && (masks[k] & ~mask) == 0) {
                used[k] = true;
                condition = condition == null ? conjuncts.get(k)
                        : new LogicalExpression.Binary(condition, BinaryOperator.AND, conjuncts.get(k));
            }
        }
        final var logical = new LogicalPlan.Join(a.logical(), b.logical(), LogicalPlan.Join.Type.INNER, condition,
                null, null);
        final var on = condition;
        return on(a.logical(), b.logical(), a.physical(), b.physical(), LogicalPlan.Join.Type.INNER, on)
                .map(physical -> new Built(logical, physical));
    }

    /**
     * A mark join. Its condition splits into key equalities and a residual as a join's does, both over the pair of the
     * two sides; the probe is bound over the pair too, and when it is an equality whose operands each read one side
     * alone, each operand is bound to its side as well, so a row's equal values are found by hash.
     */
    private Result<PhysicalPlan, ErrorDetails> mark(final LogicalPlan.Mark node) {
        final var left = Malformed.unwrap(build(node.left()));
        final var right = Malformed.unwrap(build(node.right()));
        var keys = List.<PhysicalHashJoin.Equality>of();
        var residuals = List.<LogicalExpression>of();
        if (node.condition() != null) {
            final var parts = Malformed.unwrap(split(node.condition(), node.left(), node.right(), left, right));
            keys = parts.keys();
            residuals = parts.residuals();
        }
        final var pairs = Malformed.unwrap(distinct(PhysicalHashJoin.pairs(left.schema(), right.schema())));
        PhysicalExpression residual = null;
        if (!residuals.isEmpty()) {
            var predicate = residuals.getFirst();
            for (final var conjunct : residuals.subList(1, residuals.size())) {
                predicate = new LogicalExpression.Binary(predicate, BinaryOperator.AND, conjunct);
            }
            residual = Malformed.unwrap(bound(predicate, pairs).then(value -> condition(value, "A condition")));
        }
        PhysicalExpression probe = null;
        PhysicalMarkJoin.Equal equal = null;
        if (node.probe() != null) {
            final var value = Malformed.unwrap(bound(node.probe(), pairs));
            probe = value;
            if (node.probe() instanceof LogicalExpression.Binary(var a, var operator, var b)
                    && operator == BinaryOperator.EQUAL && only(a, left.schema(), right.schema()) == 0
                    && only(b, left.schema(), right.schema()) == 1) {
                final var x = Malformed.unwrap(bound(a, left.schema()));
                final var y = Malformed.unwrap(bound(b, right.schema()));
                equal = new PhysicalMarkJoin.Equal(x, y);
            }
        }
        return Result.ok(new PhysicalMarkJoin(left, right, keys, residual, probe, equal, node.mark(), options));
    }

    /**
     * The join, once its output fields are known to be distinct by qualifier and name.
     */
    private Result<PhysicalPlan, ErrorDetails> joined(final PhysicalPlan left, final PhysicalPlan right,
            final List<PhysicalHashJoin.Equality> keys, final LogicalPlan.Join.Type type,
            final PhysicalExpression residual, final boolean own) {
        final var fields = distinct(PhysicalHashJoin.fields(left.schema(), right.schema(), keys, type, own));
        if (!fields.ok()) {
            return fields.cast();
        }
        return Result.ok(new PhysicalHashJoin(left, right, keys, type, residual, own, options, fields.value()));
    }

    /**
     * The schema of a join's {@code output}, or an Err: two sides read under one alias that both hold a column of
     * one name ({@code FROM t, t}) are refused as DuckDB refuses them, and any other duplicate as {@link Schema#of}
     * does, among them two derived tables without an alias, which DuckDB keeps apart.
     */
    private static Result<Schema, ErrorDetails> distinct(final List<Field> output) {
        final var fields = Schema.of(output);
        if (!fields.ok()) {
            final var seen = new HashSet<String>();
            for (final var field : output) {
                final var alias = field.qualifier();
                if (alias != null && !alias.equals("unnamed_subquery") && !seen.add(alias + "\0" + field.name())) {
                    return Result.fail(Kind.INVALID,
                            "Ambiguous reference to table \"" + alias + "\" (duplicate alias \""
                                    + alias + "\", explicitly alias one of the tables using \"AS my_alias\")");
                }
            }
        }
        return fields;
    }

    private Result<PhysicalPlan, ErrorDetails> scan(final LogicalPlan.Scan node) {
        // A lazy file source streams from its storage instead of a table held in memory, with the scan's pushed
        // filter.
        final var source = catalog.source(node.table());
        if (source.isPresent()) {
            return Result.ok(new PhysicalFileScan(source.get(), node.filter(), node.projection(), node.alias(),
                    PhysicalTableScan.SIZE));
        }
        final var table = catalog.table(node.table());
        if (table.isEmpty()) {
            return Result.fail(Kind.MISSING, "Table not found: " + node.table());
        }
        return Result.ok(new PhysicalTableScan(node.table(), table.get(), node.projection(), node.alias(),
                PhysicalTableScan.SIZE));
    }

    private Result<PhysicalPlan, ErrorDetails> projection(final LogicalPlan.Projection node,
            final PhysicalPlan input) {
        final var schema = input.schema();
        final var expressions = new ArrayList<PhysicalExpression>(node.expressions().size());
        for (final var expression : node.expressions()) {
            final var value = Malformed.unwrap(expression(expression, schema));
            expressions.add(value);
        }
        for (final var expression : expressions) {
            Malformed.unwrap(validate(expression, schema));
        }
        // Two equal aliases (`SELECT a AS x, c AS x`) are reported once the columns are known to exist.
        Malformed.unwrap(Schema.of(PhysicalProjection.fields(expressions, node.aliases())));
        // A filter under the projection passes its selection, of which the projection gathers only the columns its
        // expressions read.
        final var below = input instanceof PhysicalFilter filter ? filter.selecting() : input;
        return Result.ok(new PhysicalProjection(below, expressions, node.aliases()));
    }

    /**
     * ORDER BY. With a {@code count} the sort is a top-N of that many rows, which a LIMIT
     * above it asked for ({@link #limit}); with 0 it is a full sort. Each key is bound to the input and checked, so
     * an unknown qualifier is refused, as standard SQL refuses it, rather than falling back to a bare column of the
     * name ({@code SELECT * FROM t ORDER BY u.v} is no sort by {@code t.v}).
     */
    private Result<PhysicalPlan, ErrorDetails> sort(final LogicalPlan.Sort node, final long count) {
        final var input = Malformed.unwrap(build(node.input()));
        final var schema = input.schema();
        // A projection's output carries no qualifier, so a qualified key over one (`SELECT t.v ... ORDER BY t.v`)
        // reads its bare name.
        final var bare = schema.fields().stream().allMatch(field -> field.qualifier() == null);
        final var keys = new ArrayList<PhysicalSort.Key>(node.orders().size());
        for (final var order : node.orders()) {
            final var logical = bare ? Aggregation.replace(order.expression(),
                    part -> part instanceof LogicalExpression.Column(var name, var table, var type, var nullable)
                            && table != null ? new LogicalExpression.Column(name, null, type, nullable) : null)
                    : order.expression();
            final var expression = Malformed.unwrap(bound(logical, schema));
            keys.add(new PhysicalSort.Key(expression, order.ascending(), order.nullsFirst()));
        }
        return Result.ok(count > 0 ? new PhysicalTopN(input, keys, (int) count)
                : new PhysicalSort(input, keys, options));
    }

    /**
     * Window functions. The input is sorted by the partition keys, then the order keys, by the spilling sort; with
     * neither it is one partition in its arrival order. Each call is typed here.
     */
    private Result<PhysicalPlan, ErrorDetails> window(final LogicalPlan.Window node) {
        final var input = Malformed.unwrap(build(node.input()));
        final var schema = input.schema();
        final var partitions = new ArrayList<PhysicalExpression>(node.partitions().size());
        for (final var key : node.partitions()) {
            final var value = Malformed.unwrap(bound(key, schema));
            partitions.add(value);
        }
        final var orders = new ArrayList<PhysicalSort.Key>(node.orders().size());
        for (final var order : node.orders()) {
            final var value = Malformed.unwrap(bound(order.expression(), schema));
            orders.add(new PhysicalSort.Key(value, order.ascending(), order.nullsFirst()));
        }
        final var calls = new ArrayList<PhysicalWindow.Call>(node.calls().size());
        for (final var call : node.calls()) {
            final var arguments = new ArrayList<PhysicalExpression>(call.arguments().size());
            for (final var argument : call.arguments()) {
                final var value = Malformed.unwrap(bound(argument, schema));
                arguments.add(value);
            }
            final var signature = Malformed.unwrap(windowed(call.function(), arguments));
            // An aggregate's accumulators are GROUP BY's, from the registry's signature.
            final var aggregate = Functions.aggregate(call.function()) ? new PhysicalAggregateExpression(
                    call.function(), arguments.isEmpty() ? null : arguments.getFirst(), false, null, signature,
                    arguments.isEmpty() ? List.of() : arguments.subList(1, arguments.size()), List.of()) : null;
            final var bounds = Malformed.unwrap(frame(call.frame(), node.orders().size()));
            final var start = Malformed.unwrap(range(call.frame().low(), schema));
            final var end = Malformed.unwrap(range(call.frame().high(), schema));
            calls.add(new PhysicalWindow.Call(call.function(), arguments, bounds, call.name(), signature, aggregate,
                    start, end));
        }
        var sorted = input;
        // The window below may already have sorted the rows as this one needs them.
        if (!presorted(node) && (!partitions.isEmpty() || !orders.isEmpty())) {
            final var keys = new ArrayList<PhysicalSort.Key>();
            partitions.forEach(key -> keys.add(new PhysicalSort.Key(key, true, false)));
            keys.addAll(orders);
            sorted = new PhysicalSort(input, keys, options);
        }
        return Result.ok(new PhysicalWindow(sorted, partitions, orders, calls, options));
    }

    /**
     * {@code frame} with its offsets read, each a constant number that is not negative, nor NULL.
     * A ROWS offset is a whole number; a RANGE offset takes exactly one order key ({@code keys}).
     */
    private Result<PhysicalWindow.Frame, ErrorDetails> frame(final LogicalPlan.Window.Frame frame, final int keys) {
        final var start = Malformed.unwrap(offset(frame.before(), frame.rows()));
        final var end = Malformed.unwrap(offset(frame.after(), frame.rows()));
        if (!frame.rows() && (frame.before() != null || frame.after() != null) && keys != 1) {
            return Result.fail(Kind.INVALID, "A RANGE frame with an offset takes exactly one ORDER BY key");
        }
        if (frame.rows() && (fractional(start) || fractional(end))) {
            return Result.fail(Kind.INVALID, "A ROWS frame offset is a whole number");
        }
        return Result.ok(new PhysicalWindow.Frame(frame.rows(), frame.start(), start, frame.end(), end));
    }

    /**
     * A RANGE bound with an offset bound to {@code schema}: each row's bound value in the engine's arithmetic
     * ({@code key - offset} not binding is the error DuckDB gives), and the order key in the value's type, cast to it
     * when it has another (a DATE key under a TIMESTAMP bound, a DECIMAL(5,1) key under a scale 2 one), so the two
     * compare as values of one type. The key orders by a number, a date or a time.
     */
    private Result<PhysicalWindow.Range, ErrorDetails> range(final LogicalPlan.Window.Range range,
            final Schema schema) {
        if (range == null) {
            return Result.ok(null);
        }
        final var order = Malformed.unwrap(bound(range.key(), schema));
        final var type = order.type();
        if (!type.numeric() && !type.temporal() && type != DataType.TIME && type != DataType.NULL) {
            return Result.fail(Kind.INVALID, "A RANGE frame with an offset orders by a number, a date or a time, not "
                    + type.label());
        }
        final var value = Malformed.unwrap(bound(range.value(), schema));
        if (value.type() == type && Objects.equals(value.precision(), order.precision())
                && Objects.equals(value.scale(), order.scale())) {
            return Result.ok(new PhysicalWindow.Range(order, value));
        }
        return bound(new LogicalExpression.Cast(range.key(), value.type(), value.precision(), value.scale(), false),
                schema).map(cast -> new PhysicalWindow.Range(cast, value));
    }

    /**
     * A frame bound's offset: none for null, else a constant number that is not negative, nor NULL. A RANGE offset may
     * also be an INTERVAL that is not negative, for a date or time key; it is then a bound without a number, null.
     * {@code Explain} writes a logical frame's offsets by it, as the logical plan holds the number.
     *
     * @param offset the offset, or null for none
     * @param rows   true for a ROWS frame
     * @return the number, or null for none or an INTERVAL, or an Err of kind INVALID for an offset that is not a
     * constant number that is not negative
     */
    public Result<Number, ErrorDetails> offset(final LogicalExpression offset, final boolean rows) {
        if (offset == null) {
            return Result.ok(null);
        }
        final var clause = "A window frame offset";
        if (!rows && expression(offset, new Schema(List.of())) instanceof Ok<PhysicalExpression, ErrorDetails>(var span)
                && span.type() == DataType.INTERVAL) {
            final var value = Malformed.unwrap(span.evaluate(new Batch(List.of(), new Schema(List.of()), 1), 0));
            if (value instanceof Interval interval && interval.compareTo(Interval.ZERO) < 0) {
                return Result.fail(Kind.INVALID, clause + " must not be negative, got " + interval);
            }
            if (value != null) {
                return Result.ok(null);
            }
        }
        return constant(offset, clause).then(number -> number == null
                ? Result.fail(Kind.INVALID, clause + " cannot be NULL") : Result.ok(number));
    }

    /**
     * LIMIT and OFFSET, each count read by {@link #count}; with neither there is no limit. Over ORDER BY only the first
     * {@code limit + offset} rows of the sort are read, so for at most {@link #TOP} of them the sort is a top-N. A
     * projection between the two (trimming the columns carried for ORDER BY) keeps every row in order, so it may stand
     * between. A percentage is no count, so takes no top-N.
     */
    private Result<PhysicalPlan, ErrorDetails> limit(final LogicalPlan.Limit node) {
        final var number = Malformed.unwrap(count(node.limit(), node.percent() ? "LIMIT %" : "LIMIT"));
        final var skip = Malformed.unwrap(count(node.offset(), "OFFSET"));
        if (number == null && skip == null) {
            return build(node.input());
        }
        final var limit = node.percent() || number == null ? null : number.longValue();
        final var offset = skip == null ? null : skip.longValue();
        final var percent = node.percent() ? (Double) (number == null ? 100.0 : number.doubleValue()) : null;
        final var count = limit == null || limit > TOP ? 0 : limit + (offset == null ? 0 : Math.min(offset, TOP));
        final var top = count > 0 && count <= TOP;
        final var below = node.input();
        final Result<PhysicalPlan, ErrorDetails> built = switch (below) {
            case LogicalPlan.Sort sort when top -> sort(sort, count);
            case LogicalPlan.Projection projection when top
                    && projection.input() instanceof LogicalPlan.Sort sort -> sort(sort, count)
                            .then(input -> projection(projection, input));
            default -> build(below);
        };
        return built.map(input -> new PhysicalLimit(input, limit, offset, percent, options));
    }

    /**
     * The value of a LIMIT or OFFSET count, read once over no input. Null is none; a fraction rounds half up
     * ({@code LIMIT 2.5} is 3), saturating past int64; a percentage is kept as it is, at most 100. Each {@code clause}
     * message is INVALID for a count that reads a column, is no number, is negative or not finite; an error of the
     * count's own evaluation (a scalar subquery of two rows) is its own.
     *
     * @param count  the count; null for none
     * @param clause the clause, {@code LIMIT}, {@code LIMIT %} or {@code OFFSET}, for the messages
     * @return the count, null for none or NULL, or the Err
     */
    Result<Number, ErrorDetails> count(final LogicalExpression count, final String clause) {
        final var read = constant(count, clause);
        if (!(read instanceof Ok<Number, ErrorDetails>(var number)) || number == null) {
            return read;
        }
        final var real = number.doubleValue();
        if (clause.endsWith("%")) {
            return real > 100 ? Result.fail(Kind.INVALID, "LIMIT takes a percentage up to 100, not " + text(number))
                    : Result.ok(real);
        }
        // The conversion saturates past int64.
        return Result.ok(number instanceof Long whole ? whole : (long) Math.floor(real + 0.5));
    }

    /**
     * The value of {@code clause}'s constant {@code count}, not negative: null for none or NULL; one that reads a
     * column is INVALID.
     */
    private Result<Number, ErrorDetails> constant(final LogicalExpression count, final String clause) {
        if (count == null) {
            return Result.ok(null);
        }
        // A count that reads a column is no constant.
        final var columns = new ArrayList<LogicalExpression>();
        Aggregation.replace(count, part -> {
            if (part instanceof LogicalExpression.Column) {
                columns.add(part);
            }
            return null;
        });
        final var constant = clause + " takes a constant number";
        if (!columns.isEmpty()) {
            return Result.fail(Kind.INVALID, constant);
        }
        final var empty = new Schema(List.of());
        final var built = Malformed.caught(() -> expression(count, empty));
        if (!(built instanceof Ok<PhysicalExpression, ErrorDetails>(var compiled))) {
            return built.error().kind() == Kind.INVALID ? Result.fail(Kind.INVALID, constant) : built.cast();
        }
        final var value = Malformed.unwrap(compiled.evaluate(new Batch(List.of(), empty, 1), 0));
        if (value == null) {
            return Result.ok(null);
        }
        final Number number = switch (value) {
            case BigInteger unscaled when compiled.type() == DataType.DECIMAL -> new BigDecimal(unscaled,
                    compiled.scale() == null ? 0 : compiled.scale()).doubleValue();
            case Long whole -> whole;
            case Integer whole -> whole.longValue();
            case Double real -> real;
            default -> null;
        };
        if (number == null) {
            return Result.fail(Kind.INVALID, clause + " takes a number, not " + text(value));
        }
        final var real = number.doubleValue();
        if (real < 0 || !Double.isFinite(real)) {
            return Result.fail(Kind.INVALID, clause + " must not be negative, got " + text(number));
        }
        return Result.ok(number);
    }

    private Result<PhysicalPlan, ErrorDetails> filter(final LogicalPlan.Filter node) {
        final var input = Malformed.unwrap(build(node.input()));
        final var schema = input.schema();
        return expression(node.predicate(), schema)
                .then(predicate -> validate(predicate, schema).then(valid -> condition(predicate, "A condition")))
                .map(predicate -> new PhysicalFilter(input, predicate));
    }

    /**
     * GROUP BY and the aggregates. The keys, arguments and FILTER conditions are bound against the input, and each
     * aggregate is checked against the {@link Functions} registry, which gives its result type.
     */
    private Result<PhysicalPlan, ErrorDetails> aggregate(final LogicalPlan.Aggregate node) {
        final var input = Malformed.unwrap(build(node.input()));
        final var schema = input.schema();
        final var groups = new ArrayList<PhysicalExpression>(node.groups().size());
        for (final var group : node.groups()) {
            final var value = Malformed.unwrap(bound(group, schema));
            groups.add(
                    value instanceof PhysicalColumnExpression(String name, DataType type, String qualifier, Integer precision, Integer scale, List<Field> children)
                            && qualifier == null
                            && schema.resolve(name, null, true) instanceof Ok<Integer, ErrorDetails>(var index)
                            && index >= 0 && schema.get(index).qualifier() != null
                                    ? new PhysicalColumnExpression(name, type, schema.get(index).qualifier(),
                                            precision, scale, children)
                                    : value);
        }
        final var aggregates = new ArrayList<PhysicalAggregateExpression>(node.aggregates().size());
        for (final var aggregate : node.aggregates()) {
            final var value = Malformed.unwrap(aggregate(aggregate, schema));
            aggregates.add(value);
        }
        // Two keys of one name and qualifier (`GROUP BY k, k`) are reported here.
        Malformed.unwrap(Schema.of(PhysicalAggregate.fields(groups, aggregates, node.aliases())));
        // A filter under the aggregate passes its selection, of which the aggregate gathers only the columns it
        // reads.
        final var below = input instanceof PhysicalFilter filter ? filter.selecting() : input;
        final var aggregate = new PhysicalAggregate(below, groups, aggregates, node.aliases(), node.sets(), options);
        // COUNT(*) alone over a file source with no filter: from its metadata, through a view's or derived table's
        // alias and column projections.
        if (node.groups().isEmpty() && node.sets() == null && !node.aggregates().isEmpty()
                && node.aggregates().stream().allMatch(PhysicalPlanBuilder::star)
                && bare(node.input()) instanceof LogicalPlan.Scan scan && scan.filter() == null) {
            final var source = catalog.source(scan.table());
            if (source.isPresent()) {
                return Result.ok(new PhysicalCount(source.get(), aggregate));
            }
        }
        return Result.ok(aggregate);
    }

    /**
     * {@code expression} bound to {@code schema}, with every column it references checked to exist.
     */
    private Result<PhysicalExpression, ErrorDetails> bound(final LogicalExpression expression, final Schema schema) {
        return expression(expression, schema).then(value -> validate(value, schema).map(valid -> value));
    }

    /**
     * One aggregate. Its argument, its extras and its FILTER condition are bound to the input; the condition must be
     * boolean, as a WHERE condition must.
     */
    private Result<PhysicalAggregateExpression, ErrorDetails> aggregate(final LogicalExpression.Aggregate aggregate,
            final Schema schema) {
        final var name = aggregate.function().name().toUpperCase(Locale.ROOT);
        PhysicalExpression argument = null;
        if (aggregate.argument() != null) {
            final var value = Malformed.unwrap(bound(aggregate.argument(), schema));
            argument = value;
        }
        PhysicalExpression filter = null;
        if (aggregate.filter() != null) {
            filter = Malformed.unwrap(bound(aggregate.filter(), schema)
                    .then(value -> condition(value, "A FILTER condition")));
        }
        final var function = Functions.find(name).filter(found -> Functions.aggregate(found.name()));
        if (function.isEmpty()) {
            return Result.fail(Kind.INVALID, "Unknown function: " + name);
        }
        final var extras = new ArrayList<PhysicalExpression>(aggregate.extras().size());
        for (final var extra : aggregate.extras()) {
            final var value = Malformed.unwrap(bound(extra, schema));
            extras.add(value);
        }
        final var order = new ArrayList<PhysicalSort.Key>(aggregate.order().size());
        for (final var item : aggregate.order()) {
            final var value = Malformed.unwrap(bound(item.expression(), schema));
            order.add(new PhysicalSort.Key(value, item.ascending(), item.nullsFirst()));
        }
        final var value = argument;
        final var condition = filter;
        final var arguments = new ArrayList<PhysicalExpression>(extras.size() + 1);
        if (value != null) {
            arguments.add(value);
        }
        arguments.addAll(extras);
        return function.get().check(name, arguments)
                .map(signature -> new PhysicalAggregateExpression(name, value, aggregate.distinct(), condition,
                        signature, extras,
                        order));
    }

    /**
     * DISTINCT, as a GROUP BY of every input column with no aggregates. The keys are typed by the physical input, so
     * they hold its real types, precision and scale. A DISTINCT over a UNION is the union's own deduplication
     * ({@link #distinct(LogicalPlan.Union)}).
     */
    private Result<PhysicalPlan, ErrorDetails> distinct(final LogicalPlan.Distinct node) {
        if (node.input() instanceof LogicalPlan.Union union) {
            return distinct(union);
        }
        return build(node.input()).map(this::grouped);
    }

    /**
     * INTERSECT or EXCEPT, as DuckDB plans it. The distinct forms are the left branch made distinct by a hash aggregate
     * over every column, then a semi (INTERSECT) or anti (EXCEPT) join with the right branch on every column, NULL
     * equal to NULL; each branch is aligned to the reconciled types under positional names first ({@link #slots}), so
     * no key resolves to another column of the same name, and the result takes the reconciled names. The ALL forms
     * number each row's copies with ROW_NUMBER over every column ({@link #numbered}) and join on the columns and the
     * number, with no aggregate, so they spill as the sort, the window and the join do.
     */
    private Result<PhysicalPlan, ErrorDetails> operation(final LogicalPlan.Operation node) {
        final var left = Malformed.unwrap(build(node.left()));
        final var right = Malformed.unwrap(build(node.right()));
        return reconcile(left.schema().fields(), right.schema().fields()).map(fields -> {
            final var schema = new Schema(fields);
            final var slots = slots(fields);
            final var keys = new ArrayList<PhysicalHashJoin.Equality>(fields.size() + 1);
            for (final var field : slots.fields()) {
                final var reference = new PhysicalHashJoin.Reference(field.name(), null);
                keys.add(new PhysicalHashJoin.Equality(reference, reference, true));
            }
            if (node.all()) {
                final var reference = new PhysicalHashJoin.Reference(COPY, LogicalPlan.Window.SCOPE);
                keys.add(new PhysicalHashJoin.Equality(reference, reference, true));
            }
            final var type = node.type() == LogicalPlan.Operation.Type.INTERSECT ? LogicalPlan.Join.Type.SEMI
                    : LogicalPlan.Join.Type.ANTI;
            final PhysicalPlan first = new PhysicalUnion(List.of(left), slots);
            final PhysicalPlan second = new PhysicalUnion(List.of(right), slots);
            // A distinct form's left rows are made distinct before the join: the join then probes each once, and its
            // result is distinct.
            final var join = new PhysicalHashJoin(node.all() ? numbered(first) : grouped(first),
                    node.all() ? numbered(second) : second, keys, type, null, false, options);
            return new PhysicalUnion(List.of(join), schema);
        });
    }

    /**
     * {@code input} with each row's copy number among the rows equal to it: ROW_NUMBER over the rows sorted and
     * partitioned by every column.
     */
    private PhysicalPlan numbered(final PhysicalPlan input) {
        final var columns = new ArrayList<PhysicalExpression>();
        final var keys = new ArrayList<PhysicalSort.Key>();
        for (final var field : input.schema().fields()) {
            final var column = new PhysicalColumnExpression(field.name(), field.type(), field.qualifier(),
                    field.precision(), field.scale(), field.children());
            columns.add(column);
            keys.add(new PhysicalSort.Key(column, true, false));
        }
        final var frame = new PhysicalWindow.Frame(false, LogicalPlan.Window.Bound.UNBOUNDED_PRECEDING, null,
                LogicalPlan.Window.Bound.CURRENT, null);
        final var call = new PhysicalWindow.Call("ROW_NUMBER", List.of(), frame, COPY,
                Builtin.Signature.of(DataType.INT64), null, null, null);
        return new PhysicalWindow(new PhysicalSort(input, keys, options), columns, List.of(), List.of(call), options);
    }

    /**
     * The distinct rows of {@code input}: a hash aggregate over every column.
     */
    private PhysicalPlan grouped(final PhysicalPlan input) {
        final var groups = new ArrayList<PhysicalExpression>();
        for (final var field : input.schema().fields()) {
            groups.add(new PhysicalColumnExpression(field.name(), field.type(), field.qualifier(), field.precision(),
                    field.scale(), field.children()));
        }
        return new PhysicalAggregate(input, groups, List.of(), List.of(), options);
    }

    /**
     * A recursive CTE. The anchor is built first and gives the schema its types, under the CTE's names, every field
     * nullable; the step, which reads the rows of the iteration before as the working table of that schema, is cast to
     * those types, as DuckDB casts it.
     */
    private Result<PhysicalPlan, ErrorDetails> recursive(final LogicalPlan.Recursive node) {
        final var anchor = Malformed.unwrap(build(node.anchor()));
        final var names = node.schema().names();
        final var fields = new ArrayList<Field>(names.size());
        for (var i = 0; i < names.size(); i++) {
            final var field = anchor.schema().fields().get(i);
            fields.add(Field.of(names.get(i), field.type(), true).withDecimal(field.precision(), field.scale())
                    .withChildren(field.children()));
        }
        final var restated = Malformed.unwrap(Schema.of(fields));
        final var working = new PhysicalRecursive.Working();
        workings.put(node.key(), new PhysicalRecursive.Scan(working, restated));
        final var step = Malformed.unwrap(build(node.step()));
        final var expressions = new ArrayList<LogicalExpression>(fields.size());
        for (var i = 0; i < fields.size(); i++) {
            final var field = step.schema().fields().get(i);
            final var target = fields.get(i);
            final LogicalExpression column = new LogicalExpression.Column(field.name(), field.qualifier(),
                    field.type(), field.nullable());
            final var same = field.type() == target.type() && Objects.equals(field.precision(), target.precision())
                    && Objects.equals(field.scale(), target.scale());
            final var decimal = target.type() == DataType.DECIMAL;
            expressions.add(same ? column : new LogicalExpression.Cast(column, target.type(),
                    decimal ? target.precision() : null, decimal ? target.scale() : null, false));
        }
        return projection(new LogicalPlan.Projection(node.step(), expressions, names), step)
                .map(cast -> new PhysicalRecursive(anchor, cast, working, node.distinct(), restated, options));
    }

    /**
     * UNION ALL of every input.
     */
    private Result<PhysicalPlan, ErrorDetails> union(final LogicalPlan.Union node) {
        return inputs(node).then(this::union);
    }

    private Result<List<PhysicalPlan>, ErrorDetails> inputs(final LogicalPlan.Union node) {
        final var inputs = new ArrayList<PhysicalPlan>(node.inputs().size());
        for (final var input : node.inputs()) {
            final var value = Malformed.unwrap(build(input));
            inputs.add(value);
        }
        return Result.ok(inputs);
    }

    /**
     * {@code inputs} as one UNION ALL. The pairwise rule folded left to right gives the schema
     * a chain of two-input unions would have.
     */
    private Result<PhysicalPlan, ErrorDetails> union(final List<PhysicalPlan> inputs) {
        var fields = inputs.getFirst().schema().fields();
        for (final var input : inputs.subList(1, inputs.size())) {
            final var value = Malformed.unwrap(reconcile(fields, input.schema().fields()));
            fields = value;
        }
        return Result.ok(new PhysicalUnion(inputs, new Schema(fields)));
    }

    /**
     * A distinct UNION: one UNION ALL of every input under positional names ({@link #slots}), a hash aggregate over
     * every column, and the result under the reconciled names, as DuckDB plans UNION; the plan stays three levels deep
     * however many inputs there are.
     */
    private Result<PhysicalPlan, ErrorDetails> distinct(final LogicalPlan.Union node) {
        final var inputs = Malformed.unwrap(inputs(node));
        return union(inputs).map(all -> new PhysicalUnion(List.of(grouped(new PhysicalUnion(inputs,
                slots(all.schema().fields())))), all.schema()));
    }

    private Result<PhysicalPlan, ErrorDetails> values(final LogicalPlan.Values node) {
        final var rows = new ArrayList<List<PhysicalExpression>>(node.rows().size());
        for (final var row : node.rows()) {
            final var cells = new ArrayList<PhysicalExpression>(row.size());
            for (final var cell : row) {
                final var value = Malformed.unwrap(convert(cell, node.schema()));
                cells.add(value);
            }
            rows.add(cells);
        }
        final var fields = new ArrayList<Field>(node.schema().fields());
        for (var i = 0; i < fields.size(); i++) {
            final var column = i;
            final var cells = rows.stream().map(row -> row.get(column)).toList();
            final var field = Malformed.unwrap(typed(cells, fields.get(i), i));
            if (field.type().nested()) {
                final var shape = Malformed.unwrap(Shapes.common(field.name(), cells, "VALUES column " + (i + 1)
                        + "'s values")).withNullable(field.nullable());
                for (final var row : rows) {
                    row.set(i, Shapes.conform(row.get(i), shape));
                }
                fields.set(i, shape);
                continue;
            }
            fields.set(i, field);
        }
        // Typed as written, then folded: a folded NULL would otherwise give its column no type.
        final var folded = rows.stream().map(row -> row.stream().map(Folding::fold).toList()).toList();
        return Result.ok(new PhysicalValues(folded, new Schema(fields)));
    }

    /**
     * The bind step: every column {@code expression} references must exist in {@code input}, so a mistyped column
     * fails at plan time instead of becoming a null. An input with no fields (a lazy scan
     * whose schema is read at execution) is not checked.
     *
     * @param expression the expression
     * @param input      the schema it is evaluated over
     * @return Ok, or an Err of kind INVALID for an unknown or ambiguous column
     */
    public Result<Void, ErrorDetails> validate(final PhysicalExpression expression, final Schema input) {
        if (input.fields().isEmpty()) {
            return Result.ok(null);
        }
        return switch (expression) {
            case PhysicalColumnExpression column -> input.resolve(column.name(), column.qualifier(), true)
                    .then(index -> {
                        if (index >= 0) {
                            return Result.ok(null);
                        }
                        final var name = column.name();
                        if (column.qualifier() != null) {
                            return Result.fail(Kind.INVALID, "Unknown column: " + column.qualifier() + "." + name);
                        }
                        // "..." quotes an identifier, so a string written in double quotes lands here.
                        return Result.fail(Kind.INVALID,
                                "Unknown column: " + name + " (for the string '" + name + "', use single quotes)");
                    });
            case PhysicalBinaryExpression binary -> validate(binary.left(), input)
                    .then(valid -> validate(binary.right(), input));
            case PhysicalFunctionExpression call -> validate(call.arguments(), input);
            case PhysicalCaseExpression choice -> {
                final var parts = new ArrayList<PhysicalExpression>();
                for (final var when : choice.whens()) {
                    parts.add(when.condition());
                    parts.add(when.result());
                }
                if (choice.otherwise() != null) {
                    parts.add(choice.otherwise());
                }
                yield validate(parts, input);
            }
            case PhysicalCastExpression cast -> validate(cast.expression(), input);
            case PhysicalInExpression in -> validate(in.value(), input).then(valid -> validate(in.list(), input));
            case PhysicalLiteralExpression _ -> Result.ok(null);
            // Its plan is bound to its leaf, which has every field of this input.
            case PhysicalMarkedExpression _ -> Result.ok(null);
        };
    }

    private Result<Void, ErrorDetails> validate(final List<PhysicalExpression> expressions, final Schema input) {
        for (final var expression : expressions) {
            Malformed.unwrap(validate(expression, input));
        }
        return Result.ok(null);
    }

    /**
     * {@code expression} as a physical expression, its columns typed by {@code input}. A column {@code input} does not
     * have keeps its placeholder type, for {@link #validate} to report. Each subtree that reads no column is then
     * folded into a literal ({@link Folding}), once.
     *
     * @param expression the logical expression
     * @param input      the schema it is evaluated over, or null for none
     * @return the physical expression, or an Err: INVALID for an ambiguous column or a type error, UNSUPPORTED for
     * what the engine does not implement
     */
    public Result<PhysicalExpression, ErrorDetails> expression(final LogicalExpression expression,
            final Schema input) {
        return convert(expression, input).map(Folding::fold);
    }

    /**
     * {@code expression} converted and checked, as {@link #expression} gives it before folding.
     */
    private Result<PhysicalExpression, ErrorDetails> convert(final LogicalExpression expression, final Schema input) {
        return switch (expression) {
            case LogicalExpression.Column column when member(column, input) != null -> call(member(column, input),
                    input);
            case LogicalExpression.Column column -> column(column, input);
            case LogicalExpression.Literal literal -> Result.ok(new PhysicalLiteralExpression(literal.value(),
                    literal.type()));
            case LogicalExpression.Binary binary -> binary(binary, input);
            // Fail closed rather than degrade an unsupported expression to NULL: the message names the node.
            case LogicalExpression.In in -> in(in, input);
            case LogicalExpression.Call call -> call(call, input);
            case LogicalExpression.Case choice -> choice(choice, input);
            case LogicalExpression.Cast cast -> convert(cast.expression(), input)
                    .then(operand -> PhysicalCastExpression.of(operand, cast.type(), cast.precision(), cast.scale(),
                            cast.lenient(), cast.children()));
            case LogicalExpression.Aggregate _ -> unsupported("AggregateExpression");
            case LogicalExpression.Marked marked -> marked(marked, input);
        };
    }

    /**
     * An expression over the rows of {@code input} once its plan has added the marks and scalar subquery values it
     * reads: its plan built over a leaf of {@code input}'s fields, and the expression bound to the plan's rows.
     */
    private Result<PhysicalExpression, ErrorDetails> marked(final LogicalExpression.Marked node, final Schema input) {
        if (input == null) {
            return unsupported("MarkedExpression");
        }
        final var leaf = PhysicalMarkedExpression.Input.of(input.fields());
        final var outer = this.input;
        this.input = leaf;
        final Result<PhysicalPlan, ErrorDetails> built;
        try {
            built = build(node.plan());
        } finally {
            this.input = outer;
        }
        if (!(built instanceof Ok<PhysicalPlan, ErrorDetails>(var plan))) {
            return built.cast();
        }
        return bound(node.expression(), plan.schema())
                .map(expression -> new PhysicalMarkedExpression(plan, leaf, expression, Scope.current()));
    }

    private Result<List<PhysicalExpression>, ErrorDetails> all(final List<LogicalExpression> expressions,
            final Schema input) {
        final var out = new ArrayList<PhysicalExpression>(expressions.size());
        for (final var expression : expressions) {
            final var value = Malformed.unwrap(convert(expression, input));
            out.add(value);
        }
        return Result.ok(out);
    }

    /**
     * A function call, checked against the {@link Functions} registry: an unknown name is INVALID with
     * {@code Unknown function: X}, as is a wrong number or type of arguments. Its arguments' columns
     * are checked first, so an unknown column is reported as unknown rather than as an argument of the wrong type.
     */
    private Result<PhysicalExpression, ErrorDetails> call(final LogicalExpression.Call call, final Schema input) {
        final var upper = call.name().toUpperCase(Locale.ROOT);
        if (upper.equals("DATE_ADD") || upper.equals("DATE_SUB")) {
            final var listed = call.arguments();
            if (listed.size() != 2) {
                return Result.fail(Kind.INVALID, upper + " takes 2 arguments, not " + listed.size());
            }
            if (!interval(listed.getLast())) {
                return Result.fail(Kind.INVALID, upper + " takes a DATE, TIMESTAMP or TIME and an INTERVAL literal");
            }
            return shift(upper, listed.getFirst(), (LogicalExpression.Literal) listed.getLast(), input);
        }
        final var rewrite = Converter.SHARED.get(upper);
        if (rewrite != null) {
            return shared(call, upper, rewrite, input);
        }
        final var arguments = Malformed.unwrap(all(call.arguments(), input));
        if (input != null) {
            Malformed.unwrap(validate(arguments, input));
        }
        final var function = Functions.find(upper);
        if (function.isEmpty()) {
            return Result.fail(Kind.INVALID, "Unknown function: " + upper);
        }
        // The planner computes every aggregate it may in an aggregate step, so one reaching here stands where SQL
        // allows none.
        if (Functions.aggregate(upper)) {
            return Result.fail(Kind.INVALID, "An aggregate function is not allowed in a row expression: " + upper);
        }
        final var checked = function.get().check(upper, arguments)
                .map(signature -> new PhysicalFunctionExpression(call.name(), function.get(), Indexes.conform(upper,
                        Composites.conform(upper, arguments, signature)), signature));
        if (!(checked instanceof Ok<PhysicalFunctionExpression, ErrorDetails>(var built)) || !Times.current(upper)) {
            return checked.map(PhysicalExpression.class::cast);
        }
        // The statement's start, read once: a literal, so every row and every batch agree.
        return Started.run(now, () -> built.column(new Batch(List.of(), new Schema(List.of()), 1)))
                .map(column -> new PhysicalLiteralExpression(column.value(0), built.type()));
    }

    /**
     * A {@link Converter#SHARED} form planned as one call: each argument that is not a literal is evaluated once,
     * into a column added to the batch, and the form's rewrite is planned over those columns, its literals inline
     * (so a string literal is still read as the other side's type), and run over the batch with them added. The
     * rewrite's types and errors are the form's.
     */
    private Result<PhysicalExpression, ErrorDetails> shared(final LogicalExpression.Call call, final String name,
            final Function<List<LogicalExpression>, LogicalExpression> rewrite, final Schema input) {
        final var count = name.endsWith("BETWEEN") ? 3 : name.equals("NULLIF") ? 2 : 1;
        if (call.arguments().size() != count) {
            return Result.fail(Kind.INVALID, name + " takes " + count + " argument" + (count == 1 ? "" : "s")
                    + ", not " + call.arguments().size());
        }
        final var arguments = Malformed.unwrap(all(call.arguments(), input));
        if (input != null) {
            Malformed.unwrap(validate(arguments, input));
        }
        final var fields = new ArrayList<Field>(input == null ? List.of() : input.fields());
        final var held = new ArrayList<Field>();
        final var operands = new ArrayList<LogicalExpression>(count);
        for (var i = 0; i < count; i++) {
            final var operand = call.arguments().get(i);
            if (operand instanceof LogicalExpression.Literal) {
                operands.add(operand);
                held.add(null);
                continue;
            }
            // A name no query can write, so it is never a column of the input.
            final var argument = arguments.get(i);
            final var field = new Field("\0" + i, argument.type(), true, Map.of(), null, argument.children(),
                    argument.precision(), argument.scale(), null);
            fields.add(field);
            held.add(field);
            operands.add(new LogicalExpression.Column(field.name(), null, argument.type(), true));
        }
        final var body = Malformed.unwrap(convert(rewrite.apply(operands), new Schema(fields)));
        final var function = new Builtin(name, List.of(), count, count,
                (written, typed) -> Result.ok(new Builtin.Signature(body.type(), body.precision(), body.scale())),
                (self, batch) -> {
                    final var columns = new ArrayList<>(batch.columns());
                    final var extended = new ArrayList<>(batch.schema().fields());
                    for (var i = 0; i < count; i++) {
                        if (held.get(i) != null) {
                            columns.add(Malformed.unwrap(self.arguments().get(i).column(batch)));
                            extended.add(held.get(i));
                        }
                    }
                    return body.column(new Batch(columns, new Schema(extended), batch.rows()));
                });
        return function.check(name, arguments)
                .map(signature -> new PhysicalFunctionExpression(call.name(), function, arguments, signature));
    }

    /**
     * CASE, typed as the common type of its results (folded from the first): results with
     * none, a number beside a string among them, are INVALID while planning; each condition must be boolean.
     */
    private Result<PhysicalExpression, ErrorDetails> choice(final LogicalExpression.Case node, final Schema input) {
        final var whens = new ArrayList<PhysicalCaseExpression.When>(node.whens().size());
        for (final var when : node.whens()) {
            final var test = Malformed.unwrap(convert(when.condition(), input)
                    .then(value -> condition(value, "A CASE WHEN condition")));
            final var value = Malformed.unwrap(convert(when.result(), input));
            whens.add(new PhysicalCaseExpression.When(test, value));
        }
        PhysicalExpression otherwise = null;
        if (node.otherwise() != null) {
            final var value = Malformed.unwrap(convert(node.otherwise(), input));
            otherwise = value;
        }
        final var results = new ArrayList<PhysicalExpression>();
        for (final var when : whens) {
            results.add(when.result());
        }
        if (otherwise != null) {
            results.add(otherwise);
        }
        var type = results.getFirst().type();
        for (final var result : results.subList(1, results.size())) {
            final var common = DataType.common(type, result.type());
            if (common.isEmpty()) {
                return Result.fail(Kind.INVALID, "CASE has no common type for " + type.label() + " and "
                        + result.type().label() + " branches; CAST one to the other's type");
            }
            type = common.get();
        }
        if (type.nested()) {
            final var shape = Malformed.unwrap(Shapes.common("expr", results, "CASE branches"));
            final var conformed = new ArrayList<PhysicalCaseExpression.When>(whens.size());
            for (final var when : whens) {
                conformed.add(new PhysicalCaseExpression.When(when.condition(), Shapes.conform(when.result(),
                        shape)));
            }
            return Result.ok(new PhysicalCaseExpression(conformed, otherwise == null ? null : Shapes.conform(
                    otherwise, shape), type));
        }
        return Result.ok(new PhysicalCaseExpression(whens, otherwise, type));
    }

    /**
     * {@code value [NOT] IN (list)}: each element is a comparison with the value, so an unknown column is reported
     * first, and an element with no common type with the value is refused as it is for {@code =}.
     */
    private Result<PhysicalExpression, ErrorDetails> in(final LogicalExpression.In node, final Schema input) {
        final var value = Malformed.unwrap(convert(node.value(), input));
        final var list = Malformed.unwrap(all(node.list(), input));
        // An unknown column first: its placeholder type would otherwise be reported as a string and number mismatch.
        if (input != null) {
            Malformed.unwrap(validate(value, input).then(ignored -> validate(list, input)));
        }
        final var elements = new ArrayList<PhysicalExpression>(list.size());
        for (final var element : list) {
            Malformed.unwrap(reject(element, value).then(ignored -> reject(value, element)));
            // Each element is a comparison with the value, so a date or boolean string converts as it does for `=`.
            final var typed = Malformed.unwrap(read(BinaryOperator.EQUAL, element, value.type()));
            Malformed.unwrap(comparable(value, typed));
            elements.add(typed);
        }
        if (value.type().nested() && elements.stream().allMatch(element -> element.type().nested())) {
            final var all = new ArrayList<PhysicalExpression>(elements.size() + 1);
            all.add(value);
            all.addAll(elements);
            final var shape = Malformed.unwrap(shared(all));
            return Result.ok(new PhysicalInExpression(Shapes.compared(value, shape), elements.stream().map(
                    element -> Shapes.compared(element, shape)).toList(), node.negated()));
        }
        return Result.ok(new PhysicalInExpression(value, elements, node.negated()));
    }

    private Result<PhysicalExpression, ErrorDetails> binary(final LogicalExpression.Binary expression,
            final Schema input) {
        final var first = Malformed.unwrap(convert(expression.left(), input));
        final var other = convert(expression.right(), input);
        if (!(other instanceof Ok<PhysicalExpression, ErrorDetails>(var second))) {
            return other;
        }
        // An unknown column is reported as unknown, not as the type mismatch its placeholder type would give.
        if (input != null) {
            Malformed.unwrap(validate(first, input).then(value -> validate(second, input)));
        }
        final var operator = expression.operator();
        final var shifted = shift(expression, first, second);
        if (shifted != null) {
            return shifted;
        }
        if (operator.arithmetic() && (lapsed(first.type()) || lapsed(second.type()))) {
            return Times.arithmetic(operator, first, second);
        }
        // A boolean has no arithmetic, whatever the other side, as in DuckDB.
        if (operator.arithmetic() && (first.type() == DataType.BOOLEAN || second.type() == DataType.BOOLEAN)) {
            return Result.fail(Kind.INVALID, "Cannot apply " + operator.text() + " to " + first.type().label()
                    + " and " + second.type().label() + "; CAST the boolean to a number");
        }
        // DuckDB has no arithmetic on a list, struct or map.
        if (operator.arithmetic() && (first.type().nested() || second.type().nested())) {
            return Result.fail(Kind.INVALID, "Cannot apply " + operator.text() + " to " + first.type().label()
                    + " and " + second.type().label());
        }
        if (operator.arithmetic() && (first.type() == DataType.STRING || second.type() == DataType.STRING)) {
            return Result.fail(Kind.INVALID, "Cannot apply " + operator.text() + " to " + first.type().label()
                    + " and " + second.type().label() + "; CAST the string to a number");
        }
        if (operator == BinaryOperator.AND || operator == BinaryOperator.OR) {
            Malformed.unwrap(logical(operator, first).then(value -> logical(operator, second)));
        }
        if (operator == BinaryOperator.LIKE || operator == BinaryOperator.UNLIKE) {
            Malformed.unwrap(text(operator, first).then(value -> text(operator, second)));
        }
        // IS [NOT] DISTINCT FROM is typed as a comparison, but reads no string literal as a date, time or boolean:
        // only the comparisons do.
        if (operator.arithmetic() || operator.comparison() || operator.distinct()) {
            Malformed.unwrap(reject(first, second).then(value -> reject(second, first)));
        }
        final var read = read(operator, first, second.type());
        if (!(read instanceof Ok<PhysicalExpression, ErrorDetails>(var left))) {
            return read;
        }
        final var right = Malformed.unwrap(read(operator, second, first.type()));
        if (operator.comparison() || operator.distinct()) {
            Malformed.unwrap(comparable(left, right));
        }
        if ((operator.comparison() || operator.distinct()) && left.type().nested() && right.type().nested()) {
            final var shape = Malformed.unwrap(shared(List.of(left, right)));
            final var a = Shapes.compared(left, shape);
            final var b = Shapes.compared(right, shape);
            return Result.ok(new PhysicalBinaryExpression(a, operator, b, PhysicalBinaryExpression.type(operator, a,
                    b)));
        }
        return Result.ok(new PhysicalBinaryExpression(left, operator, right,
                PhysicalBinaryExpression.type(operator, left, right)));
    }

    /**
     * {@code operand} shifted by {@code interval}, converted and checked against {@code input}: DATE_ADD's form.
     */
    private Result<PhysicalExpression, ErrorDetails> shift(final String name, final LogicalExpression operand,
            final LogicalExpression.Literal interval, final Schema input) {
        final var value = Malformed.unwrap(convert(operand, input));
        if (input != null) {
            Malformed.unwrap(validate(value, input));
        }
        return shift(name, value, new PhysicalLiteralExpression(interval.value(), interval.type()));
    }

    /**
     * A join tree built: its logical node, which names its columns, and its physical plan.
     */
    private record Built(LogicalPlan logical, PhysicalPlan physical) {
    }

    /**
     * The key equalities and the other conjuncts of {@code condition}, a join's or a mark's, between the plans
     * {@code left} and {@code right} built from {@code leftNode} and {@code rightNode}. An ANDed {@code column =
     * column} or {@code column IS NOT DISTINCT FROM column} (a key two NULLs match) relating the two inputs is a key,
     * assigned to the side that owns it whatever the written order; every other conjunct is a residual.
     */
    private record Split(List<PhysicalHashJoin.Equality> keys, List<LogicalExpression> residuals) {
    }
}

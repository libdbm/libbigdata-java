package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.sql.internal.expression.Composites;
import com.libdbm.bigdata.sql.internal.expression.Functions;
import com.libdbm.bigdata.sql.internal.expression.PhysicalAggregateExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalBinaryExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalCaseExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalCastExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalColumnExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalFunctionExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalInExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalLiteralExpression;
import com.libdbm.bigdata.sql.internal.expression.Shapes;
import com.libdbm.bigdata.sql.internal.logical.LogicalExpression;
import com.libdbm.bigdata.sql.internal.logical.LogicalPlan;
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

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.BiFunction;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * The rows {@code EXPLAIN} answers: the logical plan after the optimizer rules, then the physical plan, a node per
 * row, each child indented two spaces under its parent, a physical node with an estimate followed by
 * {@code (estimated n rows)}. A node with no label of its own takes its class name. The plans are read from outside:
 * no node describes itself.
 */
public final class Explain {

    private Explain() {
    }

    /**
     * The {@code (plan, step)} table of {@code logical} and {@code physical}.
     *
     * @param logical  the optimized logical plan
     * @param physical its physical plan
     * @param offsets  the number a logical frame offset reads, given whether the frame is ROWS, as the physical builder
     *                 reads it; null for an INTERVAL
     * @return the table, its two columns strings
     */
    public static Result<Table, ErrorDetails> table(final LogicalPlan logical, final PhysicalPlan physical,
            final BiFunction<LogicalExpression, Boolean, Number> offsets) {
        final var rows = new ArrayList<Map<String, Object>>();
        final var steps = new ArrayList<String>();
        logical(logical, 0, steps, offsets);
        steps.forEach(step -> rows.add(row("logical", step)));
        steps.clear();
        physical(physical, 0, steps);
        steps.forEach(step -> rows.add(row("physical", step)));
        return Table.rows("explain", rows);
    }

    // A step shows the planner's own names readable, their mark written `__`.
    private static Map<String, Object> row(final String plan, final String step) {
        final var row = new LinkedHashMap<String, Object>();
        row.put("plan", plan);
        row.put("step", LogicalPlan.readable(step));
        return row;
    }

    /**
     * A logical node and its output columns, then its children.
     */
    private static void logical(final LogicalPlan node, final int depth, final List<String> out,
            final BiFunction<LogicalExpression, Boolean, Number> offsets) {
        final var columns = fields(node).map(Field::name).collect(Collectors.joining(", "));
        final var label = switch (node) {
            case LogicalPlan.Scan scan -> "TableScan " + scan.table() + (scan.filter() == null ? ""
                    : " filter " + text(scan.filter()));
            case LogicalPlan.Join join -> "Join " + camel(join.type());
            case LogicalPlan.Mark mark -> "MarkJoin " + mark.name();
            case LogicalPlan.Window window -> "Window partition " + window.partitions().size() + " order "
                    + window.orders().size() + " " + window.calls().stream().map(call -> call.function() + " "
                            + frame(call.frame().rows(), call.frame().start(),
                                    offset(offsets.apply(call.frame().before(),
                                            call.frame().rows())),
                                    call.frame().end(), offset(offsets.apply(call.frame().after(),
                                            call.frame().rows()))))
                            .collect(Collectors.joining(", "));
            case LogicalPlan.Aggregate aggregate -> "Aggregate " + aggregate.groups().size() + " keys"
                    + (aggregate.sets() == null ? "" : " in " + aggregate.sets().size() + " grouping sets");
            case LogicalPlan.Limit limit -> "Limit " + (limit.limit() == null ? "all"
                    : count(limit.limit(), limit.percent()) + (limit.percent() ? "%" : ""))
                    + (limit.offset() == null ? "" : " offset " + count(limit.offset(), false));
            case LogicalPlan.Operation operation -> "SetOperation " + camel(operation.type())
                    + (operation.all() ? " all" : "");
            case LogicalPlan.Alias alias -> "Alias " + alias.alias();
            case LogicalPlan.Frame frame -> "Alias " + frame.alias();
            case LogicalPlan.Values values -> "Values " + values.rows().size() + " rows";
            case LogicalPlan.Series series -> "Series " + (series.inclusive() ? "generate_series" : "range");
            case LogicalPlan.Unnest _ -> "Unnest";
            case LogicalPlan.Working _ -> "WorkingTable";
            default -> node.getClass().getSimpleName();
        };
        out.add("  ".repeat(depth) + label + " [" + columns + "]");
        node.children().forEach(child -> logical(child, depth + 1, out, offsets));
    }

    /**
     * The fields a logical node lists: a join both sides' (the left alone for a semi or anti join), so a USING key is
     * listed once for each side, where the join itself keeps it once; a filter, sort, limit, sample or DISTINCT its
     * input's.
     */
    private static Stream<Field> fields(final LogicalPlan node) {
        return switch (node) {
            case LogicalPlan.Join join when !join.type().semi() -> Stream.concat(fields(join.left()),
                    fields(join.right()));
            case LogicalPlan.Filter filter -> fields(filter.input());
            case LogicalPlan.Sort sort -> fields(sort.input());
            case LogicalPlan.Limit limit -> fields(limit.input());
            case LogicalPlan.Sample sample -> fields(sample.input());
            case LogicalPlan.Distinct distinct -> fields(distinct.input());
            default -> node.schema().fields().stream();
        };
    }

    /**
     * A LIMIT or OFFSET count as the logical plan holds it: an integer, or a double for a percentage. The count
     * is a constant the physical builder reads; one that is not a literal is written as it is.
     */
    private static String count(final LogicalExpression count, final boolean percent) {
        if (!(count instanceof LogicalExpression.Literal(var value, var _) && value instanceof Number number)) {
            return count.toString();
        }
        if (percent) {
            return Kernels.text(number.doubleValue());
        }
        return number instanceof Long whole ? whole.toString()
                : Long.toString((long) Math.floor(number.doubleValue() + 0.5));
    }

    /**
     * A window frame's offset as a number's text, or null for none.
     */
    private static String offset(final Number offset) {
        return offset == null ? null : Kernels.interpolated(offset);
    }

    /**
     * A window frame in its plan text, {@code ROWS preceding2 current}: each bound by its name and then its offset, if
     * any.
     */
    private static String frame(final boolean rows, final LogicalPlan.Window.Bound start, final String before,
            final LogicalPlan.Window.Bound end, final String after) {
        return (rows ? "ROWS" : "RANGE") + " " + camel(start) + (before == null ? "" : before) + " " + camel(end)
                + (after == null ? "" : after);
    }

    /**
     * A physical node, with its estimate, then its inputs.
     */
    private static void physical(final PhysicalPlan node, final int depth, final List<String> out) {
        final List<PhysicalPlan> inputs;
        final String label;
        switch (node) {
            case PhysicalTableScan scan -> {
                label = "TableScan " + scan.name() + columns(scan.projection());
                inputs = List.of();
            }
            case PhysicalFileScan scan -> {
                label = "FileScan '" + scan.source().path() + "'" + columns(scan.projection())
                        + (scan.filter() == null ? "" : " filter " + text(scan.filter()));
                inputs = List.of();
            }
            case PhysicalCount count -> {
                label = "Count '" + count.source().path() + "' from metadata";
                inputs = List.of();
            }
            case PhysicalValues values -> {
                label = "Values " + values.rows().size() + " rows";
                inputs = List.of();
            }
            case PhysicalAlias alias -> {
                label = "Alias " + alias.alias();
                inputs = List.of(alias.input());
            }
            case PhysicalArrange arrange -> {
                label = "Arrange " + arrange.columns();
                inputs = List.of(arrange.input());
            }
            case PhysicalFilter filter -> {
                label = "Filter " + text(filter.predicate(), scope(filter.input()));
                inputs = List.of(filter.input());
            }
            case PhysicalProjection projection -> {
                final var named = new ArrayList<String>();
                for (var i = 0; i < projection.aliases().size(); i++) {
                    named.add(named(text(projection.expressions().get(i), scope(projection.input())),
                            projection.aliases().get(i)));
                }
                label = "Projection " + String.join(", ", named);
                inputs = List.of(projection.input());
            }
            case PhysicalHashJoin join -> {
                label = "HashJoin " + camel(join.type()) + " build " + (join.swapped() ? "left" : "right")
                        + (join.keys().isEmpty() ? "" : " on " + join.keys().stream().map(key -> qualified(key.left(),
                                scope(join.left())) + (key.safe() ? " IS NOT DISTINCT FROM " : " = ")
                                + qualified(key.right(), scope(join.right()))).collect(Collectors.joining(" AND ")))
                        + (join.residual() == null ? "" : " residual " + text(join.residual(), pairs(join.left(),
                                join.right())));
                inputs = List.of(join.left(), join.right());
            }
            case PhysicalMarkJoin join -> {
                final var pairs = pairs(join.left(), join.right());
                label = "MarkJoin " + join.mark().name()
                        + (join.keys().isEmpty() ? "" : " on " + join.keys().stream().map(key -> qualified(key.left(),
                                scope(join.left())) + " = " + qualified(key.right(), scope(join.right())))
                                .collect(Collectors.joining(" AND ")))
                        + (join.residual() == null ? "" : " residual " + text(join.residual(), pairs))
                        + (join.probe() == null ? "" : " probe " + text(join.probe(), pairs)
                                + (join.equal() == null ? "" : " hashed"));
                inputs = List.of(join.left(), join.right());
            }
            case PhysicalWindow window -> {
                final var scope = scope(window.input());
                label = "Window by [" + window.partitions().stream().map(partition -> text(partition, scope))
                        .collect(Collectors.joining(", ")) + "] order " + order(window.orders(), scope) + " "
                        + window.calls().stream().map(call -> call.function() + "(" + call.arguments().stream()
                                .map(argument -> text(argument, scope)).collect(Collectors.joining(", ")) + ") "
                                + frame(call.frame().rows(), call.frame().start(), offset(call.frame().before()),
                                        call.frame().end(), offset(call.frame().after())))
                                .collect(Collectors.joining(", "));
                inputs = List.of(window.input());
            }
            case PhysicalAggregate aggregate -> {
                final var named = new ArrayList<String>();
                for (var i = 0; i < aggregate.aggregates().size(); i++) {
                    named.add(named(text(aggregate.aggregates().get(i), scope(aggregate.input())),
                            aggregate.aliases().get(i)));
                }
                label = "Aggregate by [" + aggregate.groups().stream().map(group -> text(group,
                        scope(aggregate.input()))).collect(Collectors.joining(", ")) + "] "
                        + (aggregate.sets() == null ? "" : "in sets " + aggregate.sets().stream()
                                .map(set -> set.stream().map(String::valueOf)
                                        .collect(Collectors.joining(", ", "(", ")")))
                                .collect(Collectors.joining(", ")) + " ")
                        + String.join(", ", named);
                inputs = List.of(aggregate.input());
            }
            case PhysicalSort sort -> {
                label = "Sort " + order(sort.keys(), scope(sort.input()));
                inputs = List.of(sort.input());
            }
            case PhysicalTopN top -> {
                label = "TopN " + top.count() + " " + order(top.keys(), scope(top.input()));
                inputs = List.of(top.input());
            }
            case PhysicalLimit limit -> {
                label = "Limit " + (limit.limit() == null ? "all" : limit.limit())
                        + (limit.offset() == null ? "" : " offset " + limit.offset());
                inputs = List.of(limit.input());
            }
            case PhysicalUnion union -> {
                label = "Union all";
                inputs = union.inputs();
            }
            case PhysicalRecursive recursive -> {
                label = "Recursive " + (recursive.distinct() ? "union" : "union all");
                inputs = List.of(recursive.anchor(), recursive.step());
            }
            case PhysicalRecursive.Scan _ -> {
                label = "WorkingTable";
                inputs = List.of();
            }
            case PhysicalSample sample -> {
                label = "Sample " + Kernels.text(sample.fraction());
                inputs = List.of(sample.input());
            }
            case PhysicalSeries series -> {
                label = "Series " + (series.inclusive() ? "generate_series" : "range");
                inputs = List.of(series.input());
            }
            case PhysicalUnnest unnest -> {
                label = "Unnest";
                inputs = List.of(unnest.input());
            }
            default -> {
                label = node.getClass().getSimpleName();
                inputs = List.of();
            }
        }
        final var rows = node.estimate();
        out.add("  ".repeat(depth) + label + (rows.isPresent() ? " (estimated " + rows.getAsLong() + " rows)" : ""));
        inputs.forEach(input -> physical(input, depth + 1, out));
    }

    /**
     * A constant's name in camel case: {@code ANTI_NULL_AWARE} is {@code antiNullAware}.
     */
    private static String camel(final Enum<?> constant) {
        final var words = constant.name().toLowerCase(Locale.ROOT).split("_");
        final var out = new StringBuilder(words[0]);
        for (var i = 1; i < words.length; i++) {
            out.append(Character.toUpperCase(words[i].charAt(0))).append(words[i].substring(1));
        }
        return out.toString();
    }

    private static String columns(final List<String> projection) {
        return projection == null ? "" : " [" + String.join(", ", projection) + "]";
    }

    private static String qualified(final PhysicalHashJoin.Reference reference, final Scope scope) {
        return qualified(reference.name(), reference.qualifier(), scope);
    }

    /**
     * A column read over {@code scope}, qualified by the qualifier of the field it resolves to, else the one written.
     * The plans keep the qualifier written and resolve the field when they run, so the field's qualifier is read
     * here. A merged USING key is written as the column read there ({@link #merged}), and a
     * side's own key ({@link PhysicalHashJoin#OWN}) as that side's column.
     */
    private static String qualified(final String name, final String qualifier, final Scope scope) {
        var bound = qualifier;
        if (scope.schema() != null
                && scope.schema().resolve(name, qualifier, true) instanceof Ok<Integer, ErrorDetails>(var index)
                && index >= 0
                && scope.schema().get(index).qualifier() != null) {
            bound = scope.schema().get(index).qualifier();
            final var written = scope.merged().get(bound + "." + name);
            if (written != null) {
                return written;
            }
        }
        final var shown = name.endsWith(PhysicalHashJoin.OWN)
                ? name.substring(0, name.length() - PhysicalHashJoin.OWN.length()) : name;
        return bound == null ? shown : bound + "." + shown;
    }

    /**
     * The rows {@code plan} gives, as an expression over it reads them.
     */
    private static Scope scope(final PhysicalPlan plan) {
        return new Scope(plan.schema(), merged(plan));
    }

    /**
     * The text of each merged USING key {@code plan} gives, written as the column read there: the left key under an
     * inner, left, semi or anti join, the right key under a right join, {@code COALESCE(left, right)} under a full
     * join, though the join gives the merged key as a column of its own. A filter, sort, limit or sample passes its
     * input's keys on; any other node gives none.
     */
    private static Map<String, String> merged(final PhysicalPlan plan) {
        return switch (plan) {
            case PhysicalFilter filter -> merged(filter.input());
            case PhysicalSort sort -> merged(sort.input());
            case PhysicalTopN top -> merged(top.input());
            case PhysicalLimit limit -> merged(limit.input());
            case PhysicalSample sample -> merged(sample.input());
            case PhysicalHashJoin join -> merged(join);
            default -> Map.of();
        };
    }

    private static Map<String, String> merged(final PhysicalHashJoin join) {
        final var out = new HashMap<>(merged(join.right()));
        out.putAll(merged(join.left()));
        if (!join.own()) {
            return out;
        }
        final var left = scope(join.left());
        final var right = scope(join.right());
        for (final var key : join.keys()) {
            if (!key.shared() || !(left.schema().resolve(key.left().name(), key.left().qualifier(),
                    true) instanceof Ok<Integer, ErrorDetails>(var index)) || index < 0) {
                continue;
            }
            final var field = left.schema().get(index);
            final var first = qualified(key.left(), left);
            final var second = qualified(key.right(), right);
            out.put(PhysicalHashJoin.merged(field.qualifier()) + "." + field.name(), switch (join.type()) {
                case RIGHT -> second;
                case FULL -> "COALESCE(" + first + ", " + second + ")";
                default -> first;
            });
        }
        return out;
    }

    /**
     * The rows a join's residual reads: {@link PhysicalHashJoin#pairs}.
     */
    private static Scope pairs(final PhysicalPlan left, final PhysicalPlan right) {
        final var merged = new HashMap<>(merged(right));
        merged.putAll(merged(left));
        return new Scope(new Schema(PhysicalHashJoin.pairs(left.schema(), right.schema())), merged);
    }

    private static String named(final String written, final String alias) {
        return written.equals(alias) ? alias : written + " AS " + alias;
    }

    private static String order(final List<PhysicalSort.Key> keys, final Scope scope) {
        return keys.stream().map(key -> text(key.expression(), scope) + " " + (key.ascending() ? "ASC" : "DESC")
                + " NULLS " + (key.nullsFirst() ? "FIRST" : "LAST")).collect(Collectors.joining(", "));
    }

    /**
     * {@code expression} in SQL form, for a plan's text, each column qualified as
     * {@link #qualified(String, String, Scope)} qualifies it.
     *
     * @param expression the expression
     * @param scope      the schema of the rows it reads, or null for none
     * @return its text, such as {@code (t.id > 5)}
     */
    public static String text(final PhysicalExpression expression, final Schema scope) {
        return text(expression, new Scope(scope, Map.of()));
    }

    private static String text(final PhysicalExpression expression, final Scope scope) {
        return switch (expression) {
            case PhysicalColumnExpression column -> qualified(column.name(), column.qualifier(), scope);
            // A folded decimal is unscaled: written at its scale.
            case PhysicalLiteralExpression literal -> literal.value() instanceof BigInteger unscaled
                    && literal.scale() != null ? Conversions.format(unscaled, literal.scale()) : value(literal.value());
            case PhysicalBinaryExpression binary -> switch (binary.operator()) {
                case ISNULL -> "(" + text(binary.left(), scope) + " IS NULL)";
                case NOTNULL -> "(" + text(binary.left(), scope) + " IS NOT NULL)";
                default -> "(" + text(binary.left(), scope) + " " + binary.operator().text() + " "
                        + text(binary.right(), scope) + ")";
            };
            case PhysicalInExpression in -> "(" + text(in.value(), scope) + (in.negated() ? " NOT" : "") + " IN ("
                    + in.list().stream().map(element -> text(element, scope)).collect(Collectors.joining(", "))
                    + "))";
            case PhysicalFunctionExpression call when call.name().equals(Composites.LIST) -> call.arguments()
                    .stream().map(argument -> text(argument, scope)).collect(Collectors.joining(", ", "[", "]"));
            case PhysicalFunctionExpression call when call.name().equals(Composites.STRUCT) -> pairs(call, scope,
                    "{", "}");
            case PhysicalFunctionExpression call when call.name().equals(Composites.MAP) -> pairs(call, scope,
                    "MAP {", "}");
            case PhysicalFunctionExpression call -> call.name() + "(" + call.arguments().stream()
                    .map(argument -> text(argument, scope)).collect(Collectors.joining(", ")) + ")";
            case PhysicalCaseExpression branches -> "CASE" + branches.whens().stream().map(when -> " WHEN "
                    + text(when.condition(), scope) + " THEN " + text(when.result(), scope))
                    .collect(Collectors.joining())
                    + (branches.otherwise() == null ? "" : " ELSE " + text(branches.otherwise(), scope)) + " END";
            case PhysicalCastExpression cast -> (cast.lenient() ? "TRY_CAST(" : "CAST(") + text(cast.expression(),
                    scope) + " AS "
                    + (cast.type()
                            .nested() ? Functions.sql(Shapes.field("expr", cast)) : cast.type().label())
                    + ")";
            default -> expression.getClass().getSimpleName();
        };
    }

    /**
     * A STRUCT or MAP literal's arguments, each key and value in turn, as {@code key: value} pairs between
     * {@code open} and {@code close}.
     */
    private static String pairs(final PhysicalFunctionExpression call, final Scope scope, final String open,
            final String close) {
        final var out = new ArrayList<String>();
        for (var i = 0; i < call.arguments().size(); i += 2) {
            out.add(text(call.arguments().get(i), scope) + ": " + text(call.arguments().get(i + 1), scope));
        }
        return open + String.join(", ", out) + close;
    }

    private static String text(final PhysicalAggregateExpression aggregate, final Scope scope) {
        return aggregate.function() + "(" + (aggregate.distinct() ? "DISTINCT " : "")
                + (aggregate.argument() == null ? "*" : text(aggregate.argument(), scope)) + ")";
    }

    /**
     * A literal's value in plan text, a string quoted, NULL for none.
     */
    private static String value(final Object value) {
        return switch (value) {
            case null -> "NULL";
            case String string -> "'" + string.replace("'", "''") + "'";
            default -> Kernels.interpolated(value);
        };
    }

    /**
     * A pushed filter in SQL form.
     */
    private static String text(final RowFilter filter) {
        return switch (filter) {
            case RowFilter.Compare compare -> compare.column() + " " + symbol(compare.operation()) + " "
                    + (compare.value() instanceof String string ? "'" + string + "'"
                            : Kernels.interpolated(compare.value()));
            case RowFilter.Nulls nulls -> nulls.column() + " IS " + (nulls.present() ? "" : "NOT ") + "NULL";
            case RowFilter.And and -> and.parts().stream().map(Explain::text)
                    .collect(Collectors.joining(" AND ", "(", ")"));
            case RowFilter.Or or -> or.parts().stream().map(Explain::text)
                    .collect(Collectors.joining(" OR ", "(", ")"));
        };
    }

    private static String symbol(final FilterOp operation) {
        return switch (operation) {
            case EQ -> "=";
            case NE -> "<>";
            case LT -> "<";
            case LE -> "<=";
            case GT -> ">";
            case GE -> ">=";
        };
    }

    /**
     * The rows an expression reads: their schema, and the text of each merged USING key among them, by its qualifier
     * and name.
     *
     * @param schema the rows' schema, or null for none
     * @param merged the merged keys' text
     */
    private record Scope(Schema schema, Map<String, String> merged) {
    }
}

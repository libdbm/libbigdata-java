package com.libdbm.bigdata.sql.parser;

import com.libdbm.bigdata.core.Interval;
import com.libdbm.bigdata.core.internal.Doubles;
import com.libdbm.bigdata.util.JSON;

import java.util.List;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * A tree as an S-expression, in the form the harness over the reference parser prints its trees in the test
 * resources, so the two parsers' trees compare as text. A node is {@code (tag component ...)} with its components in
 * record order; null is {@code _}, a string is JSON text, a list is {@code [a b]}, an integer literal {@code int:5}
 * and a double literal {@code double:} with the reference text of the double. An operator is its text in the
 * reference tree, and an enum its upper-case name.
 */
final class Trees {

    private Trees() {
    }

    /**
     * {@code select}'s tree; its DISTINCT ON keys add {@code distinctOn=[...]} at the end, as the harness does.
     */
    private static String select(final Statement.Select select, final String text) {
        return select.distinctOn().isEmpty() ? text : text.substring(0, text.length() - 1) + " distinctOn="
                + list(select.distinctOn(), Trees::text) + ")";
    }

    /**
     * {@code text} with {@code name=value} added at the end, unless {@code value} is null.
     */
    private static String extra(final String text, final String name, final String value) {
        return value == null ? text : text.substring(0, text.length() - 1) + " " + name + "=" + value + ")";
    }

    /**
     * {@code text} with {@code registered} added at the end when {@code registered}.
     */
    private static String registered(final boolean registered, final String text) {
        return registered ? text.substring(0, text.length() - 1) + " registered)" : text;
    }

    static String text(final Statement statement) {
        return switch (statement) {
            case Statement.Query query -> node("query", list(query.ctes(), Trees::cte), text(query.select()));
            // A nested query's own WITH, which the harness does not print, adds its tables at the end.
            case Statement.Select select when !select.ctes().isEmpty() -> select(select, node("select",
                    select.distinct(), list(select.items(), Trees::item), list(select.from(), Trees::text),
                    optional(select.where()), list(select.groups(), Trees::text), optional(select.having()),
                    list(select.orders(), Trees::order), count(select.limit()), count(select.offset()),
                    list(select.operations(), Trees::operation), list(select.ctes(), Trees::cte)));
            case Statement.Select select -> select(select, node("select", select.distinct(),
                    list(select.items(), Trees::item), list(select.from(), Trees::text), optional(select.where()),
                    list(select.groups(), Trees::text), optional(select.having()), list(select.orders(), Trees::order),
                    count(select.limit()), count(select.offset()), list(select.operations(), Trees::operation)));
            // A target that names a registered table adds "registered" at the end, as the harness does.
            // An INSERT's query adds "query=" at the end, as the harness does.
            case Statement.Insert insert -> registered(insert.registered(), insert.query() == null
                    ? node("insert", string(insert.target()), list(insert.columns(), Trees::string),
                            list(insert.rows(), row -> list(row, Trees::text)))
                    : node("insert", string(insert.target()), list(insert.columns(), Trees::string),
                            list(insert.rows(), row -> list(row, Trees::text)), "query=" + text(insert.query())));
            // An alias and FROM sources add "alias=" and "from=" at the end, when present.
            case Statement.Update update -> registered(update.registered(), extra(extra(node("update",
                    string(update.target()), list(update.assignments(), Trees::assignment), optional(update.where())),
                    "alias", update.alias() == null ? null : string(update.alias())), "from",
                    update.from().isEmpty() ? null : list(update.from(), Trees::text)));
            case Statement.Delete delete -> registered(delete.registered(), node("delete", string(delete.target()),
                    optional(delete.where())));
            // A matched condition and INSERT columns and values add "condition=", "columns=" and "values=" at the
            // end, when present.
            case Statement.Merge merge -> registered(merge.registered(), extra(extra(extra(node("merge",
                    string(merge.target()), string(merge.source()), merge.query() == null ? "_" : text(merge.query()),
                    list(merge.keys(), Trees::string), list(merge.sourceKeys(), Trees::string), merge.updateAll(),
                    merge.delete(), merge.insert(), list(merge.assignments(), Trees::assignment),
                    string(merge.targetName()), string(merge.sourceName())), "condition",
                    merge.condition() == null ? null : text(merge.condition())), "columns",
                    merge.columns().isEmpty() ? null : list(merge.columns(), Trees::string)), "values",
                    merge.values() == null ? null : list(merge.values(), Trees::text)));
            // A view's WITH, which the reference tree does not hold, is printed after its columns only when present.
            case Statement.CreateView view -> view.ctes().isEmpty()
                    ? node("create", string(view.name()), list(view.columns(), Trees::string), text(view.select()),
                            view.orReplace(), view.ifNotExists())
                    : node("create", string(view.name()), list(view.columns(), Trees::string),
                            list(view.ctes(), Trees::cte), text(view.select()), view.orReplace(),
                            view.ifNotExists());
            case Statement.DropView view -> node("drop", string(view.name()), view.ifExists());
            case Statement.CreateTable table -> node("createTable", string(table.name()),
                    table.query() == null ? "_" : text(table.query()), list(table.columns(), column -> node(
                            "definition", string(column.name()), string(column.type()), column.nullable())),
                    table.orReplace(), table.ifNotExists());
            case Statement.DropTable table -> node("dropTable", string(table.name()), table.ifExists());
            case Statement.Begin _ -> "(begin)";
            case Statement.Commit _ -> "(commit)";
            case Statement.Rollback _ -> "(rollback)";
            case Statement.Explain explain -> node("explain", text(explain.query()));
            case Statement.CopyFrom copy -> node("copyFrom", string(copy.target()), string(copy.file()));
            case Statement.CopyTo copy -> node("copyTo",
                    copy.query() == null ? string(copy.source()) : text(copy.query()), string(copy.file()));
            case Statement.AlterTable alter -> registered(alter.registered(), node("alterTable", string(alter
                    .target()), alter.action().toString()));
        };
    }

    static String text(final Expression expression) {
        return switch (expression) {
            case Expression.Column column -> node("column", string(column.table()), string(column.name()));
            case Expression.Literal literal -> node("literal", value(literal.value()));
            // A form of this printer's own: the harness prints no node for a parameter.
            case Expression.Parameter parameter -> node("parameter", parameter.number() == null ? "_"
                    : parameter.number().toString(), parameter.position());
            case Expression.Binary binary -> node("binary", string(binary.operator().text()), text(binary.left()),
                    text(binary.right()));
            case Expression.Unary unary -> node("unary", string(unary.operator().text()), text(unary.operand()));
            // An ORDER BY inside the call, which the harness does not print, adds its orders at the end.
            case Expression.Call call when !call.orders().isEmpty() -> node("call", string(call.name()),
                    list(call.arguments(), Trees::text), call.distinct(), optional(call.filter()),
                    list(call.orders(), Trees::order));
            case Expression.Call call -> node("call", string(call.name()), list(call.arguments(), Trees::text),
                    call.distinct(), optional(call.filter()));
            case Expression.Case branches -> node("case", optional(branches.operand()),
                    list(branches.whens(), when -> node("when", text(when.condition()), text(when.result()))),
                    optional(branches.otherwise()));
            case Expression.In in -> node("in", text(in.operand()), list(in.values(), Trees::text),
                    in.select() == null ? "_" : text(in.select()), in.negated());
            case Expression.Exists exists -> node("exists", text(exists.select()), exists.negated());
            case Expression.Subquery subquery -> node("subquery", text(subquery.select()));
            // Forms of this printer's own: the harness prints no node for them, as none is in its resources.
            case Expression.Quantified quantified -> node("quantified", text(quantified.operand()),
                    string(quantified.operator().text()), quantified.all(), text(quantified.select()));
            case Expression.Row row -> node("row", list(row.values(), Trees::text));
            case Expression.Star star -> "(star)";
            case Expression.All all -> "(all)";
            case Expression.QualifiedStar star -> node("qstar", string(star.table()));
            case Expression.Cast cast -> node(cast.lenient() ? "try_cast" : "cast", text(cast.operand()),
                    string(cast.type()));
            // Forms of this printer's own: the harness prints neither node, as none is in its resources.
            case Expression.Grouping grouping -> node("grouping", list(grouping.sets(), set -> list(set, Trees::text)));
            case Expression.Columns columns -> node("columns", string(columns.table()), string(columns.pattern()),
                    list(columns.exclude(), Trees::string), list(columns.replace(),
                            each -> node("replace", text(each.expression()), string(each.name()))));
        };
    }

    static String text(final Relation relation) {
        return switch (relation) {
            // The reference tree, as the harness prints it, holds no schema: its place is always `_`.
            case Relation.Named named -> node("named", "_", string(named.table()),
                    string(named.alias()), named.file(), list(named.columns(), Trees::string));
            case Relation.Joined joined -> node("joined", text(joined.left()), list(joined.joins(), Trees::join));
            // The harness prints no sample, as none is in its resources; this form is this printer's own.
            case Relation.Sampled sampled -> node("sampled", text(sampled.table()), Doubles.text(sampled.percent()));
            // LATERAL, which the harness does not print, adds true at the end when written.
            case Relation.Derived derived when derived.lateral() -> node("derived", text(derived.select()),
                    string(derived.alias()), list(derived.columns(), Trees::string), true);
            case Relation.Derived derived -> node("derived", text(derived.select()), string(derived.alias()),
                    list(derived.columns(), Trees::string));
            case Relation.Values values -> node("values", list(values.rows(), row -> list(row, Trees::text)),
                    string(values.alias()), list(values.columns(), Trees::string));
            // The harness prints no call, as none is in its resources; this form is this printer's own.
            case Relation.Call call -> node("call", string(call.name()), list(call.arguments(), Trees::text),
                    list(List.copyOf(call.options().entrySet()),
                            option -> node("option", string(option.getKey()), text(option.getValue()))),
                    string(call.alias()), list(call.columns(), Trees::string));
        };
    }

    static String text(final Condition condition) {
        return switch (condition) {
            case Condition.On on -> node("on", text(on.expression()));
            case Condition.Using using -> node("using", list(using.columns(), Trees::string));
        };
    }

    /**
     * A join; a natural one, which the reference tree does not hold, adds {@code natural} at the end.
     */
    private static String join(final Relation.Join join) {
        final var text = node("join", join.type().name(), text(join.right()),
                join.condition() == null ? "_" : text(join.condition()));
        return join.natural() ? text.substring(0, text.length() - 1) + " natural)" : text;
    }

    private static String cte(final Statement.CTE cte) {
        return node("cte", string(cte.name()), list(cte.columns(), Trees::string), text(cte.select()),
                cte.recursive());
    }

    private static String item(final Statement.Item item) {
        return node("item", text(item.expression()), string(item.alias()));
    }

    private static String order(final Statement.Order order) {
        return node("order", text(order.expression()), order.ascending(), order.nullsFirst());
    }

    private static String operation(final Statement.Operation operation) {
        // BY NAME, which the harness does not print, marks its operation.
        return node("operation", operation.type().name() + (operation.byName() ? " BY_NAME" : ""),
                text(operation.select()));
    }

    private static String assignment(final Statement.Assignment assignment) {
        return node("set", string(assignment.column()), text(assignment.value()));
    }

    private static String value(final Object value) {
        return switch (value) {
            case null -> "_";
            case Boolean flag -> flag.toString();
            case Long integer -> "int:" + integer;
            case Double real -> "double:" + Doubles.text(real);
            case String text -> JSON.write(text);
            case Interval interval -> node("interval", interval.months(), interval.days(),
                    interval.micros());
            default -> throw new IllegalArgumentException("A literal of " + value.getClass());
        };
    }

    private static String optional(final Expression expression) {
        return expression == null ? "_" : text(expression);
    }

    /**
     * A LIMIT or OFFSET: an integer literal as its bare value, as the reference harness prints it; else the tree.
     */
    private static String count(final Expression value) {
        return value instanceof Expression.Literal(Long number) ? number.toString() : optional(value);
    }

    private static String string(final String value) {
        return value == null ? "_" : JSON.write(value);
    }

    private static <T> String list(final List<T> items, final Function<T, String> writer) {
        return items.stream().map(writer).collect(Collectors.joining(" ", "[", "]"));
    }

    private static String node(final String tag, final Object... components) {
        final var out = new StringBuilder("(").append(tag);
        for (final var component : components) {
            out.append(' ').append(component);
        }
        return out.append(')').toString();
    }
}

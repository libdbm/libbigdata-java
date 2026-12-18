package com.libdbm.bigdata.sql.internal.planner;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.internal.BinaryOperator;
import com.libdbm.bigdata.sql.internal.Calls;
import com.libdbm.bigdata.sql.internal.Catalog;
import com.libdbm.bigdata.sql.internal.Deadline;
import com.libdbm.bigdata.sql.internal.Regex;
import com.libdbm.bigdata.sql.internal.expression.Functions;
import com.libdbm.bigdata.sql.internal.logical.LogicalExpression;
import com.libdbm.bigdata.sql.internal.logical.LogicalPlan;
import com.libdbm.bigdata.sql.internal.physical.PhysicalHashJoin;
import com.libdbm.bigdata.sql.parser.Condition;
import com.libdbm.bigdata.sql.parser.Expression;
import com.libdbm.bigdata.sql.parser.Relation;
import com.libdbm.bigdata.sql.parser.Statement;
import com.libdbm.bigdata.storage.Location;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

/**
 * Builds the logical plan of a parsed SELECT. The steps run in order (FROM, WHERE, aggregation, the SELECT list,
 * DISTINCT, set operations, ORDER BY, LIMIT), so each feature takes its place in that sequence; a feature the engine
 * does not implement is an Err of kind UNSUPPORTED.
 */
public final class LogicalPlanBuilder {

    // The internal functions an index is a call of.
    private static final Set<String> INDEXING = Set.of(Expression.ELEMENT, Expression.SLICE, Expression.ENCLOSED);
    // The operators an index's name writes.
    private static final Set<Expression.Binary.Operator> ARITHMETIC = Set.of(Expression.Binary.Operator.PLUS,
            Expression.Binary.Operator.MINUS, Expression.Binary.Operator.TIMES, Expression.Binary.Operator.DIVIDE,
            Expression.Binary.Operator.MODULO);
    // The names DuckDB 1.5.5's grammar reads as keywords, whose calls it writes in another form.
    private static final Set<String> KEYWORDS = Set.of("between", "bigint", "bit", "boolean", "char", "character",
            "coalesce", "columns", "dec", "decimal", "exists", "extract", "float", "generated", "grouping",
            "grouping_id", "inout", "int", "integer", "interval", "map", "national", "nchar", "none", "nullif",
            "numeric", "out", "overlay", "position", "precision", "real", "row", "setof", "smallint", "substring",
            "struct", "time", "timestamp", "treat", "trim", "try_cast", "values", "varchar", "asof", "authorization",
            "binary", "collation", "concurrently", "cross", "freeze", "full", "glob", "ilike", "inner", "is",
            "isnull", "join", "left", "like", "natural", "notnull", "outer", "overlaps", "positional", "right",
            "similar", "tablesample", "verbose");

    // The metadata key marking a USING join's right key stored in another case than its left key ({@link #reachable}).
    private static final String KEY = "using.right";
    private final Catalog catalog;
    // The views whose bodies are being planned, by lower-case name: one met again among them is a reference cycle.
    private final Set<String> views = new HashSet<>();
    // The CTEs and views (their definitions, by identity) whose results the catalog holds, each under the table name
    // it maps to: a reference scans that table instead of planning the body again.
    private final Map<Object, String> shared;
    // The value of each uncorrelated scalar subquery and EXISTS, run before planning.
    private final Constants constants;
    private final Subqueries subqueries = new Subqueries(this);
    private final Sets sets = new Sets(this);
    private final Recursion recursion = new Recursion(this);
    private final Laterals laterals = new Laterals(this);
    private final Groupings groupings = new Groupings(this);
    // The plans a table name of the planner's own stands for, each built afresh at every read: a LATERAL's D.
    private final Map<String, Supplier<Result<LogicalPlan, ErrorDetails>>> injected = new HashMap<>();
    // The working table a recursive CTE's step reads, by the CTE's name in lower case, while the step is planned.
    private final Map<String, Recursion.Table> working = new HashMap<>();
    private final Converter converter = new Converter(expression -> subqueries.expression(expression));
    // The CTEs a table name may refer to here, in order: a CTE's body sees those before it, a view's body its own.
    private List<Statement.CTE> ctes = List.of();

    /**
     * A builder over {@code catalog}.
     *
     * @param catalog the tables, sources and frames a query can name
     */
    public LogicalPlanBuilder(final Catalog catalog) {
        this(catalog, Map.of());
    }

    /**
     * A builder over {@code catalog} that reads each CTE or view in {@code shared} from the table it names.
     *
     * @param catalog the tables, sources and frames a query can name
     * @param shared  the CTEs and views (their definitions, by identity) whose results {@code catalog} holds, each
     *                under the table name it maps to; read as it stands each time a reference is planned
     */
    public LogicalPlanBuilder(final Catalog catalog, final Map<Object, String> shared) {
        this(catalog, shared, Constants.NONE);
    }

    /**
     * A builder over {@code catalog} that reads each CTE or view in {@code shared} from the table it names, and each
     * uncorrelated scalar subquery and EXISTS of {@code constants} as its value.
     *
     * @param catalog   the tables, sources and frames a query can name
     * @param shared    the CTEs and views (their definitions, by identity) whose results {@code catalog} holds, each
     *                  under the table name it maps to; read as it stands each time a reference is planned
     * @param constants the values of the statement's uncorrelated subqueries, run before it is planned
     */
    public LogicalPlanBuilder(final Catalog catalog, final Map<Object, String> shared, final Constants constants) {
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.shared = Objects.requireNonNull(shared, "shared");
        this.constants = Objects.requireNonNull(constants, "constants");
    }

    /**
     * Whether {@code ctes} may be planned: no two share a name.
     *
     * @param ctes the CTEs of one WITH
     * @return Ok, or an Err: INVALID {@code Duplicate CTE name: x}
     */
    public static Result<Void, ErrorDetails> checked(final List<Statement.CTE> ctes) {
        final var names = new HashSet<String>();
        for (final var cte : ctes) {
            if (!names.add(cte.name().toLowerCase(Locale.ROOT))) {
                return Result.fail(Kind.INVALID, "Duplicate CTE name: " + cte.name());
            }
        }
        return Result.ok(null);
    }

    /**
     * The output column of the select item {@code expression} is written as, or null when it is none, for an ORDER BY
     * expression under DISTINCT.
     */
    private static LogicalExpression selected(final LogicalExpression expression,
            final List<LogicalExpression> expressions, final List<String> aliases) {
        for (var i = 0; i < expressions.size(); i++) {
            if (Aggregation.equal(expression, expressions.get(i))) {
                return new LogicalExpression.Column(aliases.get(i), null, expressions.get(i).type(), true);
            }
        }
        return null;
    }

    /**
     * Whether {@code name} is the alias of an item other than the bare column {@code name} and names exactly one
     * column of {@code input}: inside an ORDER BY expression it then means that input column. An ambiguous input
     * name is left to binding.
     */
    private static boolean shadows(final LogicalPlan input, final List<Statement.Item> items,
            final List<String> aliases, final String name) {
        final var index = aliases.indexOf(name);
        if (index < 0 || items.get(index).expression() instanceof Expression.Column(var table, var column, var _)
                && table == null && column.equals(name)) {
            return false;
        }
        return fields(input).stream().filter(field -> field.name().equals(name)).count() == 1;
    }

    /**
     * The output name of each qualified column the SELECT list outputs, by {@code table.column}, where that name is the
     * only output of its name, so ORDER BY {@code t.id} reads the column the list wrote as {@code t.id} (two outputs
     * share {@code id}) or as its alias, as standard SQL and DuckDB sort by {@code t.id}. None after a set operation,
     * whose ORDER BY reads the operation's output.
     *
     * @param node    the SELECT
     * @param items   the SELECT list, expanded
     * @param aliases the output name of each item
     * @return the output names, by qualified column
     */
    static Map<String, String> written(final Statement.Select node, final List<Statement.Item> items,
            final List<String> aliases) {
        final var outputs = new HashMap<String, String>();
        if (!node.operations().isEmpty()) {
            return outputs;
        }
        final var counts = new HashMap<String, Integer>();
        for (final var alias : aliases) {
            counts.merge(alias, 1, Integer::sum);
        }
        for (var i = 0; i < items.size(); i++) {
            if (items.get(i).expression() instanceof Expression.Column(var table, var column, var _) && table != null
                    && counts.get(aliases.get(i)) == 1) {
                outputs.putIfAbsent(table + "." + column, aliases.get(i));
            }
        }
        return outputs;
    }

    /**
     * {@code sort} with each qualified column {@code outputs} names read from its output name instead.
     *
     * @param sort    an ORDER BY key
     * @param outputs the output names, by qualified column, from {@link #written(Statement.Select, List, List)}
     * @return the key
     */
    static LogicalExpression written(final LogicalExpression sort, final Map<String, String> outputs) {
        if (outputs.isEmpty()) {
            return sort;
        }
        return Aggregation.replace(sort,
                part -> part instanceof LogicalExpression.Column(var name, var table, var type, var nullable)
                        && table != null
                        && outputs.containsKey(table + "." + name)
                                ? new LogicalExpression.Column(outputs.get(table + "." + name), null, type, nullable)
                                : null);
    }

    /**
     * {@code items} with each {@code *} replaced by the columns {@code SELECT *} lists, each {@code t.*} by the columns
     * of {@code t}, the table or alias, in order, its own USING key included, and each star with EXCLUDE or REPLACE and
     * each COLUMNS by the columns it stands for ({@link #columns}), where each stands. A lone {@code *} is left to the
     * caller. A {@code t} that names no table in FROM is INVALID {@code Unknown table: t}.
     *
     * @param input the plan the items are over
     * @param items the SELECT list
     * @return the expanded list, or an Err of kind INVALID for a {@code t} that names no table in FROM or a star
     * whose modifiers name no column of it
     */
    static Result<List<Statement.Item>, ErrorDetails> expand(final LogicalPlan input,
            final List<Statement.Item> items) {
        if (items.stream().noneMatch(LogicalPlanBuilder::starred)) {
            return Result.ok(items);
        }
        final var out = new ArrayList<Statement.Item>();
        for (final var item : items) {
            if (!starred(item)) {
                out.add(item);
                continue;
            }
            final var table = switch (item.expression()) {
                case Expression.QualifiedStar(var name) -> name;
                case Expression.Columns columns -> columns.table();
                default -> null;
            };
            final var listed = table == null ? Result.<List<Statement.Item>, ErrorDetails>ok(every(input))
                    : side(input, table);
            out.addAll(Malformed.unwrap(item.expression() instanceof Expression.Columns star
                    ? listed.then(columns -> columns(star, columns)) : listed));
        }
        return Result.ok(out);
    }

    /**
     * The columns {@code *} lists over {@code input}, a USING key once.
     */
    private static List<Statement.Item> every(final LogicalPlan input) {
        return using(input) ? visible(input) : qualified(input).stream().filter(field -> !Laterals.hidden(field))
                .map(field -> new Statement.Item(new Expression.Column(field.qualifier(), field.name(), true), null))
                .toList();
    }

    /**
     * The columns {@code table.*} lists over {@code input}, or INVALID {@code Unknown table: table}.
     */
    private static Result<List<Statement.Item>, ErrorDetails> side(final LogicalPlan input, final String table) {
        // The table in any case, and each side's own USING key in its place.
        final var out = new ArrayList<Statement.Item>();
        for (final var field : reachable(input)) {
            if (field.qualifier() != null && table.equalsIgnoreCase(field.qualifier())) {
                out.add(new Statement.Item(new Expression.Column(field.qualifier(), field.name(), true), null));
            }
        }
        return out.isEmpty() ? Result.fail(Kind.INVALID, "Unknown table: " + table) : Result.ok(out);
    }

    /**
     * The items {@code star} stands for among {@code items}, the columns of its table, as DuckDB expands one: those
     * its pattern finds anywhere in their name (by the sql-functions regex engine, case-sensitive), less those it
     * excludes, with those it replaces computed by their expression under the column's name.
     * A name is found regardless of case, the first column of it; a name the star lacks, or a
     * pattern that finds none, is INVALID.
     */
    private static Result<List<Statement.Item>, ErrorDetails> columns(final Expression.Columns star,
            final List<Statement.Item> items) {
        var chosen = items;
        if (star.pattern() != null) {
            final var regex = Malformed.unwrap(Regex.compile(star.pattern()));
            final var found = Malformed.unwrap(Deadline.bounded(() -> Result.ok(items.stream()
                    .filter(item -> regex.matches(named(item).codePoints().toArray())).toList())));
            chosen = found;
            if (chosen.isEmpty()) {
                return Result.fail(Kind.INVALID, "No matching columns found that match regex \"" + star.pattern()
                        + "\"");
            }
        }
        final var excluded = new HashSet<Integer>();
        for (final var name : star.exclude()) {
            final var index = Malformed.unwrap(find(chosen, name, "EXCLUDE"));
            excluded.add(index);
        }
        final var replaced = new HashMap<Integer, Expression>();
        for (final var each : star.replace()) {
            final var index = Malformed.unwrap(find(chosen, each.name(), "REPLACE"));
            replaced.put(index, each.expression());
        }
        final var out = new ArrayList<Statement.Item>(chosen.size());
        for (var i = 0; i < chosen.size(); i++) {
            if (excluded.contains(i)) {
                continue;
            }
            final var expression = replaced.get(i);
            out.add(expression == null ? chosen.get(i) : new Statement.Item(expression, named(chosen.get(i))));
        }
        return Result.ok(out);
    }

    /**
     * The index of the first of {@code items} named {@code name} regardless of case, or INVALID naming the list.
     */
    private static Result<Integer, ErrorDetails> find(final List<Statement.Item> items, final String name,
            final String list) {
        for (var i = 0; i < items.size(); i++) {
            if (named(items.get(i)).equalsIgnoreCase(name)) {
                return Result.ok(i);
            }
        }
        return Result.fail(Kind.INVALID, "Column \"" + name + "\" in " + list + " list not found in FROM clause");
    }

    /**
     * The name a star's column item takes: its alias, else its column's name.
     */
    private static String named(final Statement.Item item) {
        return item.alias() != null ? item.alias() : name(item.expression());
    }

    /**
     * {@code select} with each star with EXCLUDE or REPLACE and each COLUMNS listed as the columns it stands for
     * over the FROM's {@code entries}, before names are made canonical and the window functions and aggregates are
     * found: a REPLACE expression is then an item like any other.
     */
    private static Result<Statement.Select, ErrorDetails> modifiers(final Statement.Select select,
            final List<LogicalPlan> entries) {
        if (select.items().stream().noneMatch(item -> item.expression() instanceof Expression.Columns)) {
            return Result.ok(select);
        }
        var plan = entries.isEmpty() ? single() : entries.getFirst();
        for (final var entry : entries.subList(Math.min(1, entries.size()), entries.size())) {
            plan = new LogicalPlan.Join(plan, entry, LogicalPlan.Join.Type.CROSS, null, null, null);
        }
        final var items = new ArrayList<Statement.Item>(select.items().size());
        for (final var item : select.items()) {
            if (!(item.expression() instanceof Expression.Columns)) {
                items.add(item);
                continue;
            }
            final var columns = Malformed.unwrap(expand(plan, List.of(item)));
            items.addAll(columns);
        }
        return Result.ok(new Statement.Select(select.distinct(), items, select.from(), select.where(),
                select.groups(), select.having(), select.orders(), select.limit(), select.offset(), select.percent(),
                select.operations(), select.ctes(), select.windows(), select.qualify(), select.distinctOn()));
    }

    /**
     * The one row of a SELECT with no FROM ({@code SELECT 1}): a {@code Values} of {@code column1}.
     */
    private static LogicalPlan single() {
        return new LogicalPlan.Values(List.of(List.of(new LogicalExpression.Literal(1L, DataType.INT32))),
                new Schema(List.of(Field.of("column1", DataType.INT32))));
    }

    /**
     * Whether {@code plan}'s FROM holds a SQL USING (or NATURAL) join, whose physical join keeps each own key.
     */
    private static boolean using(final LogicalPlan plan) {
        return switch (plan) {
            case LogicalPlan.Filter filter -> using(filter.input());
            case LogicalPlan.Mark mark -> using(mark.left());
            case LogicalPlan.Join join when join.type().semi() || LogicalPlan.scalar(join) -> using(join.left());
            case LogicalPlan.Join join -> join.using() != null && join.sides() == null || using(join.left())
                    || using(join.right());
            default -> false;
        };
    }

    /**
     * Whether {@code plan}'s rows carry a mark ({@link LogicalPlan.Mark}) or a scalar subquery's value, which
     * {@code SELECT *} does not list.
     */
    private static boolean marked(final LogicalPlan plan) {
        return fields(plan).stream().anyMatch(Laterals::hidden);
    }

    /**
     * The items {@code SELECT *} lists over {@code plan}, a FROM holding a USING join: each USING key once, as the
     * merged key under its name ({@link PhysicalHashJoin#merged}), then the left side's other columns, then the
     * right's; every other column under its table.
     */
    private static List<Statement.Item> visible(final LogicalPlan plan) {
        return switch (plan) {
            case LogicalPlan.Filter filter -> visible(filter.input());
            case LogicalPlan.Mark mark -> visible(mark.left());
            case LogicalPlan.Join join when join.type().semi() || LogicalPlan.scalar(join) -> visible(join.left());
            case LogicalPlan.Join join -> {
                final var left = visible(join.left());
                final var right = visible(join.right());
                final var keys = join.using() == null ? List.<String>of() : join.using();
                final var out = new ArrayList<Statement.Item>(left.size() + right.size());
                for (final var key : keys) {
                    String table = null;
                    for (final var item : left) {
                        if (item.expression() instanceof Expression.Column(var qualifier, var name, var _)
                                && name.equals(key)) {
                            table = qualifier;
                            break;
                        }
                    }
                    out.add(new Statement.Item(new Expression.Column(PhysicalHashJoin.merged(table), key, true), key));
                }
                for (final var item : left) {
                    if (!(item.expression() instanceof Expression.Column(var _, var name, var _)
                            && keys.contains(name))) {
                        out.add(item);
                    }
                }
                final var others = join.right(fields(join.right()));
                for (final var item : right) {
                    if (!(item.expression() instanceof Expression.Column(var _, var name, var _)
                            && others.contains(name))) {
                        out.add(item);
                    }
                }
                yield out;
            }
            default -> qualified(plan).stream()
                    .map(field -> new Statement.Item(new Expression.Column(field.qualifier(), field.name(), true),
                            null))
                    .toList();
        };
    }

    /**
     * The fields of {@code plan} with each qualified by the table or alias it comes from; over a join, both sides'
     * fields, so {@code t.*} expands {@code t}'s columns there too.
     *
     * @param plan the plan
     * @return its fields, each with its qualifier
     */
    static List<Field> qualified(final LogicalPlan plan) {
        return switch (plan) {
            case LogicalPlan.Scan scan -> scan.schema().qualify(scan.alias()).fields();
            case LogicalPlan.Filter filter -> qualified(filter.input());
            // A mark and a scalar subquery's value are the planner's own columns, which `*` does not list.
            case LogicalPlan.Mark mark -> qualified(mark.left());
            case LogicalPlan.Join join when join.type().semi() || LogicalPlan.scalar(join) -> qualified(join.left());
            case LogicalPlan.Join join -> {
                final var fields = new ArrayList<>(qualified(join.left()));
                final var right = qualified(join.right());
                final var keys = join.right(right);
                for (final var field : right) {
                    if (!keys.contains(field.name())) {
                        fields.add(field);
                    }
                }
                yield fields;
            }
            default -> fields(plan);
        };
    }

    /**
     * The merged key of each USING join in {@code entries} whose name a later column also has, as a field under the
     * merged key's qualifier ({@link PhysicalHashJoin#merged}): a bare name finds it before that column, as in
     * DuckDB, where it would be ambiguous. Only the name and qualifier are read.
     */
    private static List<Field> keys(final List<LogicalPlan> entries) {
        final var counts = new HashMap<String, Integer>();
        entries.forEach(entry -> qualified(entry)
                .forEach(field -> counts.merge(field.name().toLowerCase(Locale.ROOT), 1, Integer::sum)));
        final var out = new ArrayList<Field>();
        for (final var entry : entries) {
            if (!using(entry)) {
                continue;
            }
            for (final var item : visible(entry)) {
                if (item.alias() != null && item.expression() instanceof Expression.Column(var table, var name, var _)
                        && counts.getOrDefault(name.toLowerCase(Locale.ROOT), 0) > 1) {
                    out.add(Field.of(name, DataType.NULL).withQualifier(table));
                }
            }
        }
        return out;
    }

    /**
     * Whether {@code qualifier} is a merged USING key's ({@link PhysicalHashJoin#merged}), which no alias holds.
     */
    private static boolean merged(final String qualifier) {
        return qualifier != null && qualifier.startsWith(PhysicalHashJoin.merged(null));
    }

    /**
     * The fields a name over {@code plan} may match: those of {@link #qualified}, with the right side's own key of
     * each USING join too, which a qualified key reads ({@code v.id}, or {@code v.Id} where the right side stores it
     * so), marked with {@link #KEY} when stored in another case than the left key, which a bare name reads instead.
     */
    private static List<Field> reachable(final LogicalPlan plan) {
        return switch (plan) {
            case LogicalPlan.Filter filter -> reachable(filter.input());
            case LogicalPlan.Join join when join.type().semi() || LogicalPlan.scalar(join) -> reachable(join.left());
            case LogicalPlan.Join join -> {
                final var fields = new ArrayList<>(reachable(join.left()));
                // A right key stored in another case than its left key is marked, so a bare name is the key.
                final var keys = join.right(qualified(join.right()));
                for (final var field : reachable(join.right())) {
                    fields.add(keys.contains(field.name()) && !join.using().contains(field.name())
                            ? field.withMetadata(Map.of(KEY, true)) : field);
                }
                yield fields;
            }
            default -> qualified(plan);
        };
    }

    /**
     * The fields of {@code plan} as its logical schema has them, without the check that no two share a qualifier and
     * name: a join of two tables with a column of the same name repeats it there, unqualified.
     */
    static List<Field> fields(final LogicalPlan plan) {
        return switch (plan) {
            case LogicalPlan.Projection projection -> projection.fields();
            case LogicalPlan.Filter filter -> fields(filter.input());
            case LogicalPlan.Distinct distinct -> fields(distinct.input());
            case LogicalPlan.Sort sort -> fields(sort.input());
            case LogicalPlan.Window window -> {
                final var out = new ArrayList<>(fields(window.input()));
                window.calls().forEach(call -> out.add(Field.of(call.name(), DataType.STRING, true)
                        .withQualifier(LogicalPlan.Window.SCOPE)));
                yield out;
            }
            case LogicalPlan.Limit limit -> fields(limit.input());
            case LogicalPlan.Sample sample -> fields(sample.input());
            case LogicalPlan.Union union -> fields(union.inputs().getFirst());
            case LogicalPlan.Operation operation -> fields(operation.left());
            case LogicalPlan.Alias alias -> Schema.scope(fields(alias.input()), alias.alias());
            case LogicalPlan.Frame frame -> Schema.scope(fields(frame.input()), frame.alias());
            case LogicalPlan.Join join when join.type().semi() -> fields(join.left());
            case LogicalPlan.Join join -> {
                final var out = LogicalPlan.Join.using(fields(join.left()), join.using());
                final var right = fields(join.right());
                final var keys = join.right(right);
                for (final var field : right) {
                    if (!keys.contains(field.name())) {
                        out.add(field);
                    }
                }
                yield out;
            }
            default -> plan.schema().fields();
        };
    }

    /**
     * Whether {@code item} is {@code *}, {@code t.*}, a star with EXCLUDE or REPLACE, or COLUMNS.
     *
     * @param item the SELECT item
     * @return true for a star
     */
    static boolean starred(final Statement.Item item) {
        return item.expression() instanceof Expression.Star || item.expression() instanceof Expression.QualifiedStar
                || item.expression() instanceof Expression.Columns;
    }

    /**
     * {@code node} with GROUP BY ALL read as every SELECT item without an aggregate that reads a column (a constant
     * groups nothing), and a lone ORDER BY ALL as every output column by its name, left to right, as DuckDB does. Each
     * column is ordered by the name the projection gives it, never by the item's expression, which over a set operation
     * is the first branch's and as an integer literal would read as a position.
     *
     * @param node   the SELECT, its names canonical
     * @param source the plan of its FROM, which a star lists
     * @return the SELECT, or the Err of listing a star
     */
    private static Result<Statement.Select, ErrorDetails> all(final Statement.Select node, final LogicalPlan source) {
        final var grouping = node.groups().size() == 1 && node.groups().getFirst() instanceof Expression.All;
        final var ordering = node.orders().size() == 1
                && node.orders().getFirst().expression() instanceof Expression.All;
        if (!grouping && !ordering) {
            return Result.ok(node);
        }
        final var listed = Malformed.unwrap(expand(source, node.items()));
        final var groups = grouping ? listed.stream().map(Statement.Item::expression)
                .filter(expression -> !aggregate(expression) && reads(expression)).toList() : node.groups();
        var orders = node.orders();
        if (ordering) {
            final var all = orders.getFirst();
            final var names = new ArrayList<String>(listed.size());
            listed.forEach(item -> names.add(item.alias() != null ? item.alias() : name(item.expression())));
            number(names, listed);
            unique(names, listed);
            orders = names.stream().map(name -> new Statement.Order(new Expression.Column(null, name, true),
                    all.ascending(), all.nullsFirst())).toList();
        }
        return Result.ok(new Statement.Select(node.distinct(), node.items(), node.from(), node.where(), groups,
                node.having(), orders, node.limit(), node.offset(), node.percent(), node.operations(), node.ctes(),
                node.windows(), node.qualify()));
    }

    /**
     * Whether {@code expression} reads a column, a subquery being its own scope.
     */
    private static boolean reads(final Expression expression) {
        if (expression instanceof Expression.Column || expression instanceof Expression.Star) {
            return true;
        }
        final var found = new ArrayList<Expression>();
        Subqueries.rebuild(expression, part -> {
            if (reads(part)) {
                found.add(part);
            }
            return Result.ok(part);
        });
        return !found.isEmpty();
    }

    /**
     * Number the repeated names of the items with an alias or a bare column from the second on, {@code id},
     * {@code id_1}, as DuckDB numbers a derived table's columns ({@link Schema#numbered}). A
     * bare name then reads the first, and a qualified one its own output ({@link #written(Statement.Select, List,
     * List)}). A computed item's automatic name is left to {@link #unique}.
     *
     * @param aliases the output name of each item, numbered in place
     * @param items   the SELECT list, expanded
     */
    static void number(final List<String> aliases, final List<Statement.Item> items) {
        final var at = new ArrayList<Integer>();
        for (var i = 0; i < items.size(); i++) {
            if (items.get(i).alias() != null || items.get(i).expression() instanceof Expression.Column) {
                at.add(i);
            }
        }
        final var names = Schema.numbered(at.stream().map(aliases::get).toList());
        for (var k = 0; k < at.size(); k++) {
            aliases.set(at.get(k), names.get(k));
        }
    }

    /**
     * Give each auto-aliased column a distinct name: a later duplicate gets its 1-based position.
     *
     * @param aliases the output names, one per item, changed in place
     * @param items   the SELECT list, whose explicit aliases are kept as written
     */
    static void unique(final List<String> aliases, final List<Statement.Item> items) {
        final var used = new HashSet<String>();
        for (var i = 0; i < aliases.size(); i++) {
            if (items.get(i).alias() != null) {
                used.add(aliases.get(i)); // an explicit alias is kept as written
                continue;
            }
            if (used.add(aliases.get(i))) {
                continue; // the first use of this name
            }
            var candidate = aliases.get(i) + "_" + (i + 1);
            while (!used.add(candidate)) {
                candidate = candidate + "_";
            }
            aliases.set(i, candidate);
        }
    }

    /**
     * The name of the kind of {@code statement}, as messages name a statement.
     *
     * @param statement the statement
     * @return the name, such as {@code SelectStatement} or {@code UpdateStatement}
     */
    public static String name(final Statement statement) {
        return switch (statement) {
            case Statement.Select _ -> "SelectStatement";
            case Statement.Query _ -> "QueryStatement";
            case Statement.Insert _ -> "InsertStatement";
            case Statement.Update _ -> "UpdateStatement";
            case Statement.Delete _ -> "DeleteStatement";
            case Statement.Merge _ -> "MergeStatement";
            case Statement.CreateView _ -> "CreateViewStatement";
            case Statement.DropView _ -> "DropViewStatement";
            case Statement.CreateTable _ -> "CreateTableStatement";
            case Statement.DropTable _ -> "DropTableStatement";
            case Statement.Explain _ -> "ExplainStatement";
            case Statement.CopyTo _,Statement.CopyFrom _ -> "CopyStatement";
            case Statement.AlterTable _ -> "AlterTableStatement";
            case Statement.Begin _ -> "BeginStatement";
            case Statement.Commit _ -> "CommitStatement";
            case Statement.Rollback _ -> "RollbackStatement";
        };
    }

    /**
     * The name an unaliased SELECT item takes.
     *
     * @param expression the item's expression
     * @return a column's name, a function's name, or {@code expr}
     */
    static String name(final Expression expression) {
        return switch (expression) {
            case Expression.Column column -> column.name();
            // `s.k` is named k, as in DuckDB; any other index as DuckDB writes it.
            case Expression.Call call when call.name().equals(Expression.MEMBER) -> dotted(call) ? member(call)
                    : Objects.requireNonNullElse(written(call), member(call));
            case Expression.Call call when INDEXING.contains(call.name()) -> Objects.requireNonNullElse(
                    written(call), call.name());
            case Expression.Call call -> call.name();
            default -> "expr";
        };
    }

    // The name a member index `x.k` takes.
    private static String member(final Expression.Call call) {
        return (String) ((Expression.Literal) call.arguments().get(1)).value();
    }

    // Whether `expression` is a column, or a member of one, written with no parentheses (`s.k.j`).
    private static boolean dotted(final Expression expression) {
        return switch (expression) {
            case Expression.Column _ -> true;
            case Expression.Call call when call.name().equals(Expression.MEMBER) -> dotted(call.arguments()
                    .getFirst());
            default -> false;
        };
    }

    /**
     * {@code expression} as DuckDB 1.5.5 writes an index's column name ({@code l[1]}, {@code l[2:]}, {@code m['k']},
     * {@code (l[1]).a}, {@code upper(v)[1]}, {@code main.list_value(1, 2)[1]}), or null when a part of it is one this
     * does not write.
     */
    private static String written(final Expression expression) {
        return switch (expression) {
            case Expression.Column column -> column.table() == null ? quoted(column.name())
                    : quoted(column.table()) + "." + quoted(column.name());
            case Expression.Literal(var value) when value == null -> "NULL";
            case Expression.Literal(var value) when value instanceof Long whole -> whole.toString();
            case Expression.Literal(var value) when value instanceof String text -> "'" + text.replace("'", "''")
                    + "'";
            case Expression.Literal(var value) when value instanceof Boolean flag -> "CAST('" + (flag ? "t" : "f")
                    + "' AS BOOLEAN)";
            case Expression.Unary(var operator, var operand) when operator == Expression.Unary.Operator.MINUS
                    && operand instanceof Expression.Literal(var value) && value instanceof Long whole -> "-" + whole;
            case Expression.Unary(var operator, var operand) when operator != Expression.Unary.Operator.COMPLEMENT
                    && written(operand) != null -> operator.text() + "(" + written(operand) + ")";
            case Expression.Binary(var left, var operator, var right) when ARITHMETIC.contains(operator)
                    && written(left) != null && written(right) != null -> "(" + written(left) + " " + operator.text()
                            + " " + written(right) + ")";
            case Expression.Call call when call.name().equals(Expression.MEMBER) || call.name().equals(
                    Expression.ENCLOSED) -> membered(call);
            case Expression.Call call when call.name().equals(Expression.ELEMENT) -> element(call);
            case Expression.Call call when call.name().equals(Expression.SLICE) -> sliced(call);
            case Expression.Call call when call.name().equals("[]") -> Optional.ofNullable(joined(call.arguments(),
                    ", ")).map(items -> "main.list_value(" + items + ")").orElse(null);
            case Expression.Call call when call.filter() == null && call.window() == null && call.orders().isEmpty()
                    && call.name().matches("[A-Za-z_][A-Za-z0-9_]*") && !KEYWORDS.contains(call.name().toLowerCase(
                            Locale.ROOT)) -> Optional.ofNullable(joined(call.arguments(), ", ")).map(
                                    items -> call
                                            .name().toLowerCase(Locale.ROOT) + "("
                                            + (call.distinct() ? "DISTINCT " : "")
                                            + items + ")")
                                    .orElse(null);
            default -> null;
        };
    }

    // A member as DuckDB writes it: `s.k` after a column or a member of one, else `(x).k`.
    private static String membered(final Expression.Call call) {
        final var base = written(call.arguments().getFirst());
        if (base == null) {
            return null;
        }
        return call.name().equals(Expression.MEMBER) && dotted(call) ? base + "." + member(call)
                : "(" + base + ")." + member(call);
    }

    // An element as DuckDB writes it: `x[i]`.
    private static String element(final Expression.Call call) {
        final var base = written(call.arguments().getFirst());
        final var at = written(call.arguments().get(1));
        return base == null || at == null ? null : base + "[" + at + "]";
    }

    // A slice as DuckDB writes it: an omitted bound empty, and with a step an omitted end `-` (`l[2:-:2]`).
    private static String sliced(final Expression.Call call) {
        final var arguments = call.arguments();
        final var stepped = arguments.size() == 6;
        final var first = Boolean.TRUE.equals(((Expression.Literal) arguments.get(stepped ? 4 : 3)).value());
        final var last = Boolean.TRUE.equals(((Expression.Literal) arguments.get(stepped ? 5 : 4)).value());
        final var base = written(arguments.getFirst());
        final var from = first ? "" : written(arguments.get(1));
        final var to = last ? stepped ? "-" : "" : written(arguments.get(2));
        final var by = stepped ? written(arguments.get(3)) : "";
        if (base == null || from == null || to == null || by == null) {
            return null;
        }
        return base + "[" + from + ":" + to + (stepped ? ":" + by : "") + "]";
    }

    // `expressions` each written and joined by `separator`, or null when one is not written.
    private static String joined(final List<Expression> expressions, final String separator) {
        final var out = new ArrayList<String>(expressions.size());
        for (final var expression : expressions) {
            final var text = written(expression);
            if (text == null) {
                return null;
            }
            out.add(text);
        }
        return String.join(separator, out);
    }

    // `name` as DuckDB writes an identifier: quoted when it is not a plain word.
    private static String quoted(final String name) {
        return name.matches("[A-Za-z_][A-Za-z0-9_]*") ? name : "\"" + name.replace("\"", "\"\"") + "\"";
    }

    /**
     * Whether the SELECT list is a lone {@code *}.
     *
     * @param items the SELECT list
     * @return true for {@code SELECT *}
     */
    static boolean star(final List<Statement.Item> items) {
        return items.size() == 1 && items.getFirst().expression() instanceof Expression.Star;
    }

    /**
     * The ANDed conjuncts of {@code expression}.
     *
     * @param expression the expression
     * @return its conjuncts, in order; the expression itself when it is not an AND
     */
    static List<Expression> conjuncts(final Expression expression) {
        if (expression instanceof Expression.Binary(var left, var operator, var right)
                && operator == Expression.Binary.Operator.AND) {
            final var out = new ArrayList<>(conjuncts(left));
            out.addAll(conjuncts(right));
            return out;
        }
        return List.of(expression);
    }

    /**
     * Whether {@code expression} holds a window call outside its subqueries. Iterative, as
     * an expression may be as deep as the parser's limit.
     *
     * @param expression the expression
     * @return true when a window function is called in it
     */
    static boolean windowed(final Expression expression) {
        final var pending = new ArrayDeque<Expression>();
        pending.push(expression);
        while (!pending.isEmpty()) {
            final var part = pending.pop();
            if (part instanceof Expression.Call call && call.window() != null) {
                return true;
            }
            Subqueries.children(part).forEach(pending::push);
        }
        return false;
    }

    /**
     * Whether {@code expression} holds an aggregate call. Subqueries are their own scope and are not searched.
     *
     * @param expression the expression
     * @return true when an aggregate function is called in it
     */
    static boolean aggregate(final Expression expression) {
        return switch (expression) {
            // A windowed aggregate is a window call; its arguments and its window may hold one.
            case Expression.Call call -> Functions.aggregate(call.name()) && call.window() == null
                    || call.arguments().stream().anyMatch(LogicalPlanBuilder::aggregate)
                    || call.window() != null && call.window().expressions().stream()
                            .anyMatch(LogicalPlanBuilder::aggregate);
            case Expression.Binary binary -> aggregate(binary.left()) || aggregate(binary.right());
            case Expression.Unary unary -> aggregate(unary.operand());
            case Expression.Cast cast -> aggregate(cast.operand());
            case Expression.In in -> aggregate(in.operand())
                    || in.values().stream().anyMatch(LogicalPlanBuilder::aggregate);
            case Expression.Quantified quantified -> aggregate(quantified.operand());
            case Expression.Row(var values) -> values.stream().anyMatch(LogicalPlanBuilder::aggregate);
            case Expression.Case node -> node.operand() != null && aggregate(node.operand())
                    || node.otherwise() != null && aggregate(node.otherwise())
                    || node.whens().stream().anyMatch(when -> aggregate(when.condition()) || aggregate(when.result()));
            default -> false;
        };
    }

    /**
     * {@code having} with each bare name that is the alias of a SELECT item, and not a column of {@code keys}, read
     * as that item's expression, as DuckDB binds an alias in HAVING (it wins over an ungrouped input column). A
     * key that names a SELECT alias ({@code GROUP BY d} for {@code dept AS d}) groups by that
     * item's expression, so a HAVING reference to it reads the expression. An aggregate's argument reads the input
     * rows, and a subquery its own scope, so both are left as written.
     *
     * @param having the condition
     * @param items  the SELECT list
     * @param keys   the GROUP BY keys as written
     * @param scope  the fields of the FROM
     * @return the condition with its aliases read
     */
    static Expression aliased(final Expression having, final List<Statement.Item> items,
            final List<Expression> keys, final List<Field> scope) {
        final var grouped = new ArrayList<String>();
        for (final var key : keys) {
            if (key instanceof Expression.Column(var table, var column, var _) && table == null
                    && scope.stream().anyMatch(field -> field.name().equalsIgnoreCase(column))) {
                grouped.add(column);
            }
        }
        return aliased(having, items, grouped);
    }

    /**
     * As {@link #aliased(Expression, List, List, List)}, given the keys that are input columns.
     */
    private static Expression aliased(final Expression expression, final List<Statement.Item> items,
            final List<String> grouped) {
        return switch (expression) {
            case Expression.Call call when Functions.aggregate(call.name()) && call.window() == null -> call;
            case Expression.Column column when column.table() == null -> {
                if (grouped.stream().anyMatch(name -> names(column, name))) {
                    yield column;
                }
                for (final var item : items) {
                    if (item.alias() != null && names(column, item.alias())) {
                        yield item.expression();
                    }
                }
                yield column;
            }
            case Expression.Call(var name, var arguments, var distinct, var filter, var orders, var window) -> new Expression.Call(
                    name, arguments.stream().map(argument -> aliased(argument, items, grouped))
                            .toList(),
                    distinct, filter == null ? null : aliased(filter, items, grouped), orders,
                    Subqueries.window(window, part -> Result.ok(aliased(part, items, grouped))).value());
            case Expression.Binary(var left, var operator, var right) -> new Expression.Binary(
                    aliased(left, items, grouped), operator, aliased(right, items, grouped));
            case Expression.Unary(var operator, var operand) -> new Expression.Unary(operator,
                    aliased(operand, items, grouped));
            case Expression.Cast(var operand, var type, var lenient) -> new Expression.Cast(
                    aliased(operand, items, grouped), type, lenient);
            case Expression.In(var operand, var values, var select, var negated) -> new Expression.In(
                    aliased(operand, items, grouped),
                    values.stream().map(value -> aliased(value, items, grouped)).toList(), select, negated);
            case Expression.Quantified(var operand, var operator, var all, var select) -> new Expression.Quantified(
                    aliased(operand, items, grouped), operator, all, select);
            case Expression.Row(var values) -> new Expression.Row(
                    values.stream().map(value -> aliased(value, items, grouped)).toList());
            case Expression.Case(var operand, var whens, var otherwise) -> new Expression.Case(
                    operand == null ? null : aliased(operand, items, grouped),
                    whens.stream().map(when -> new Expression.Case.When(aliased(when.condition(), items, grouped),
                            aliased(when.result(), items, grouped))).toList(),
                    otherwise == null ? null : aliased(otherwise, items, grouped));
            default -> expression;
        };
    }

    /**
     * Whether {@code column} names {@code name}: exactly when quoted, in any case otherwise.
     */
    private static boolean names(final Expression.Column column, final String name) {
        return column.quoted() ? column.name().equals(name) : column.name().equalsIgnoreCase(name);
    }

    /**
     * The bare {@code column} bound to the one field of {@code scope} with its name (exactly when quoted, in any case
     * otherwise), under that field's qualifier and stored name; {@code column} itself when no field, or more than
     * one, has the name.
     */
    private static Expression bound(final Expression.Column column, final List<Field> scope) {
        final var found = scope.stream().filter(field -> names(column, field.name())).toList();
        if (found.size() != 1 || found.getFirst().qualifier() == null) {
            return column;
        }
        return new Expression.Column(found.getFirst().qualifier(), found.getFirst().name(), true);
    }

    /**
     * The quoted {@code column} with its qualifier written as the fields of {@code scope} of its exact name store it,
     * where they store it one way regardless of case; {@code column} itself otherwise.
     */
    private static Expression qualifier(final Expression.Column column, final List<Field> scope) {
        final var found = scope.stream().filter(field -> field.name().equals(column.name())
                && field.qualifier() != null && field.qualifier().equalsIgnoreCase(column.table()))
                .map(Field::qualifier).distinct().toList();
        return found.size() == 1 ? new Expression.Column(found.getFirst(), column.name(), true) : column;
    }

    /**
     * The field of {@code scope} an unquoted {@code column} names regardless of case, its table too. Else a bare name
     * may be a SELECT alias of {@code aliases}, by its name in lower case. Left as written when neither is, or a
     * qualifier no field has; written with the stored name, unqualified, when several fields of that one name do.
     */
    private static Result<Expression, ErrorDetails> named(final Expression.Column column, final List<Field> scope,
            final Map<String, String> aliases) {
        final var name = column.name().toLowerCase(Locale.ROOT);
        final var table = column.table() == null ? null : column.table().toLowerCase(Locale.ROOT);
        final var found = new ArrayList<Field>();
        for (final var field : scope) {
            if ((table == null || field.qualifier() != null && field.qualifier().toLowerCase(Locale.ROOT).equals(table))
                    && field.name().toLowerCase(Locale.ROOT).equals(name)) {
                found.add(field);
            }
        }
        if (found.isEmpty()) {
            return Result.ok(table == null && aliases.containsKey(name)
                    ? new Expression.Column(null, aliases.get(name), true) : column);
        }
        // A bare USING key beside a later column of its name is the merged key ({@link #keys}).
        for (final var field : found) {
            if (table == null && merged(field.qualifier())) {
                return Result.ok(new Expression.Column(field.qualifier(), field.name(), true));
            }
        }
        // A bare name reads a USING key under its left side's name, not the right side's own key in another case.
        final var candidates = table == null ? found.stream().filter(field -> !field.metadata().containsKey(KEY))
                .toList() : found;
        final var names = candidates.stream().map(Field::name).distinct().toList();
        if (names.size() > 1) {
            return Result.fail(Kind.INVALID, "Ambiguous column \"" + column.name() + "\": " + String.join(", ", names)
                    + " differ only in case; quote it to choose one, e.g. \"" + names.getFirst() + "\"");
        }
        final var field = candidates.getFirst();
        final var qualifier = table == null || found.size() > 1 ? column.table()
                : field.qualifier() != null ? field.qualifier() : column.table();
        return Result.ok(new Expression.Column(qualifier, field.name(), true));
    }

    /**
     * The USING {@code columns} of {@code left} in any case, each under the left side's stored name; the right side
     * keeps its own key's stored name ({@link LogicalPlan.Join#right}), as DuckDB keeps it. A name a side holds in two
     * cases is left as written, to match exactly.
     */
    private static List<String> keyed(final LogicalPlan left, final List<String> columns) {
        final var keys = new ArrayList<String>(columns.size());
        for (final var column : columns) {
            keys.add(stored(fields(left), column));
        }
        return keys;
    }

    /**
     * The one name of {@code fields} that {@code name} names regardless of case, else {@code name} as written.
     */
    private static String stored(final List<Field> fields, final String name) {
        final var found = fields.stream().map(Field::name).filter(name::equalsIgnoreCase).distinct().toList();
        return found.size() == 1 ? found.getFirst() : name;
    }

    /**
     * The column names both {@code left} and {@code right} output, in any case, under the left's names and in its
     * order: a NATURAL join's keys.
     */
    private static List<String> shared(final LogicalPlan left, final LogicalPlan right) {
        final var names = new HashSet<String>();
        for (final var field : fields(right)) {
            names.add(field.name().toLowerCase(Locale.ROOT));
        }
        final var out = new ArrayList<String>();
        for (final var field : fields(left)) {
            if (names.contains(field.name().toLowerCase(Locale.ROOT)) && !out.contains(field.name())) {
                out.add(field.name());
            }
        }
        return out;
    }

    /**
     * The ORed branches of {@code expression}, in order.
     */
    private static List<Expression> branches(final Expression expression) {
        if (expression instanceof Expression.Binary(var left, var operator, var right)
                && operator == Expression.Binary.Operator.OR) {
            final var out = new ArrayList<>(branches(left));
            out.addAll(branches(right));
            return out;
        }
        return List.of(expression);
    }

    /**
     * Whether a conjunct not yet {@code used} joins the folded left side to the entry of these names.
     */
    private static boolean connected(final List<Expression> conjuncts, final boolean[] used,
            final Set<String> leftNames, final Set<String> leftQualifiers, final Set<String> rightNames,
            final String rightQualifier) {
        for (var c = 0; c < conjuncts.size(); c++) {
            if (!used[c] && sides(conjuncts.get(c), leftNames, leftQualifiers, rightNames, rightQualifier)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether {@code conjunct} is a {@code column = column} equality whose sides land on opposite sides of this fold
     * step. A qualified column resolves by its qualifier; an unqualified one must appear in exactly one side's names.
     */
    private static boolean sides(final Expression conjunct, final Set<String> leftNames,
            final Set<String> leftQualifiers, final Set<String> rightNames, final String rightQualifier) {
        if (!(conjunct instanceof Expression.Binary(var l, var operator, var r))
                || operator != Expression.Binary.Operator.EQUAL || !(l instanceof Expression.Column a)
                || !(r instanceof Expression.Column b)) {
            return false;
        }
        final var first = side(a, leftNames, leftQualifiers, rightNames, rightQualifier);
        final var second = side(b, leftNames, leftQualifiers, rightNames, rightQualifier);
        return first != 0 && second != 0 && first != second;
    }

    // -1 for the folded left side, 1 for the entry being joined, 0 when unknown or ambiguous.
    private static int side(final Expression.Column column, final Set<String> leftNames,
            final Set<String> leftQualifiers, final Set<String> rightNames, final String rightQualifier) {
        if (column.table() != null) {
            if (column.table().equals(rightQualifier)) {
                return 1;
            }
            return leftQualifiers.contains(column.table()) ? -1 : 0; // an unknown qualifier is left to binding
        }
        final var inLeft = leftNames.contains(column.name());
        final var inRight = rightNames.contains(column.name());
        if (inLeft == inRight) {
            return 0; // absent, or on both sides
        }
        return inLeft ? -1 : 1;
    }

    /**
     * The qualifier a FROM entry's columns carry: a sample's table's; none for a join.
     */
    private static String qualifier(final Relation relation) {
        return switch (relation) {
            case Relation.Named named -> qualifier(named);
            case Relation.Derived derived -> derived.alias();
            case Relation.Values values -> values.alias();
            case Relation.Call call -> call.alias() != null ? call.alias() : call.name();
            case Relation.Sampled sampled -> qualifier(sampled.table());
            case Relation.Joined _ -> null;
        };
    }

    /**
     * The qualifier of a named table's columns. It is the alias, else the table's name, else for a file the default
     * table name of the file the path names ({@link Location#stem}), or the path itself when it is not a location.
     *
     * @param node the named table
     * @return the qualifier
     */
    static String qualifier(final Relation.Named node) {
        if (node.alias() != null) {
            return node.alias();
        }
        if (!node.file()) {
            return node.table();
        }
        return Location.parse(node.table()) instanceof Ok<Location, ErrorDetails>(var location) ? location.stem()
                : node.table();
    }

    /**
     * {@code plan} with its leading columns renamed to {@code names} and qualified by {@code alias}, for a column
     * alias list ({@code FROM t x(p, q)}). A list longer than the columns is an error.
     *
     * @param plan  the plan
     * @param names the new names of its leading columns, empty for none
     * @param alias the qualifier
     * @return the renamed plan, or INVALID for a list longer than the columns
     */
    static Result<LogicalPlan, ErrorDetails> renamed(final LogicalPlan plan, final List<String> names,
            final String alias) {
        if (names.isEmpty()) {
            return Result.ok(plan);
        }
        final var value = Malformed.unwrap(schema(plan));
        final var fields = value.fields();
        if (names.size() > fields.size()) {
            return Result.fail(Kind.INVALID, "Table " + alias + " has " + fields.size() + " columns but "
                    + names.size() + " column aliases were given");
        }
        final var expressions = new ArrayList<LogicalExpression>(fields.size());
        final var aliases = new ArrayList<String>(fields.size());
        for (var i = 0; i < fields.size(); i++) {
            final var field = fields.get(i);
            expressions.add(new LogicalExpression.Column(field.name(), field.qualifier(), field.type(),
                    field.nullable()));
            aliases.add(i < names.size() ? names.get(i) : field.name());
        }
        return Result.ok(new LogicalPlan.Alias(alias, new LogicalPlan.Projection(plan, expressions, aliases)));
    }

    /**
     * The schema of {@code plan}, or an Err of kind INVALID where a SELECT list repeats an alias: the one schema a
     * query can make invalid, reported when it is read.
     *
     * @param plan the plan
     * @return its schema, or an Err of kind INVALID for a repeated alias
     */
    static Result<Schema, ErrorDetails> schema(final LogicalPlan plan) {
        return switch (plan) {
            case LogicalPlan.Projection projection -> Schema.of(projection.fields());
            // A join below repeats a name unqualified, which the alias numbers.
            case LogicalPlan.Alias alias when !(alias.input() instanceof LogicalPlan.Projection) -> Result
                    .ok(new Schema(Schema.scope(fields(alias.input()), alias.alias())));
            case LogicalPlan.Alias alias -> schema(alias.input()).map(value -> value.scope(alias.alias()));
            default -> Result.ok(plan.schema());
        };
    }

    /**
     * The value of the uncorrelated subquery {@code select} as it was run before planning, or null when it was not
     * (it is correlated, or nothing ran).
     *
     * @param select the subquery, as written here
     * @return its value, or null
     */
    LogicalExpression constant(final Statement.Select select) {
        return constants.find(ctes, select);
    }

    /**
     * The plan of the CTE or view {@code name} as a query with {@code ctes} in scope reads it, qualified by
     * {@code name}, for its result to be shared.
     *
     * @param name the CTE's or view's name
     * @param ctes the CTEs in scope where it is read
     * @return the plan, or an Err as reading it gives
     */
    public Result<LogicalPlan, ErrorDetails> read(final String name, final List<Statement.CTE> ctes) {
        return scoped(ctes, () -> named(new Relation.Named(name, null, false, List.of())));
    }

    /**
     * The logical plan of {@code statement}. A query is planned with its CTEs in scope, each planned as a derived table
     * where it is read; the engine runs DML and DDL directly.
     *
     * @param statement the parsed statement
     * @return the plan, or an Err as {@link #select} gives, INVALID {@code Duplicate CTE name: x}, or UNSUPPORTED for
     * any other statement
     */
    public Result<LogicalPlan, ErrorDetails> plan(final Statement statement) {
        return switch (statement) {
            case Statement.Select select -> select(select);
            case Statement.Query query -> scoped(query.ctes(), () -> select(query.select()));
            default -> Result.fail(Kind.UNSUPPORTED,
                    name(statement) + " is executed directly, not planned");
        };
    }

    /**
     * Whether {@code expression} holds an aggregate call. Subqueries are their own scope and are not searched.
     *
     * @param expression the expression
     * @return true when an aggregate function is called in it
     */

    /**
     * The plan of the view {@code name} as a query reads it, for checking a view when it is created: its body
     * planned as a derived table qualified by {@code name}, with its own CTEs in scope.
     *
     * @param name       the view's name
     * @param definition the CREATE VIEW statement
     * @return the plan, or an Err as reading the view gives
     */
    public Result<LogicalPlan, ErrorDetails> view(final String name, final Statement.CreateView definition) {
        return scoped(definition.ctes(), () -> derived(definition.select(), ctes, definition.columns(), name));
    }

    /**
     * {@code plan} run with {@code scope} as the CTEs in scope, once they are {@link #checked}. The CTEs in scope
     * before are restored afterwards.
     */
    private Result<LogicalPlan, ErrorDetails> scoped(final List<Statement.CTE> scope,
            final Supplier<Result<LogicalPlan, ErrorDetails>> plan) {
        Malformed.unwrap(checked(scope));
        final var outer = ctes;
        ctes = scope;
        try {
            return plan.get();
        } finally {
            ctes = outer;
        }
    }

    /**
     * A CTE or view body read as a derived table under {@code alias}. The body is planned
     * with {@code scope} as the CTEs in scope, and its columns renamed by the definition's list: a shorter list
     * renames the first columns, and a longer one is INVALID.
     */
    private Result<LogicalPlan, ErrorDetails> derived(final Statement.Select body, final List<Statement.CTE> scope,
            final List<String> columns, final String alias) {
        final var outer = ctes;
        ctes = scope;
        try {
            final var plan = Malformed.unwrap(select(body));
            // A shorter list renames the first columns, as DuckDB and PostgreSQL do; a longer one fails in
            // renamed().
            return renamed(new LogicalPlan.Alias(alias, plan), columns, alias);
        } finally {
            ctes = outer;
        }
    }

    /**
     * The logical plan of a SELECT, with its own WITH in scope after those around it. A nested WITH's names follow the
     * enclosing ones, so a lookup from the end finds them first.
     *
     * @param select the SELECT
     * @return the plan, or an Err: INVALID {@code Duplicate CTE name: x} for two of its own WITH tables sharing a
     * name, MISSING for an unknown table, INVALID or UNSUPPORTED as conversion gives, and UNSUPPORTED for a
     * feature the engine does not implement
     */
    public Result<LogicalPlan, ErrorDetails> select(final Statement.Select select) {
        final var counted = Bodies.count();
        if (!counted.ok()) {
            return counted.cast();
        }
        // Each body planned checks the deadline, so a plan that runs away stops soon after it.
        final var checked = Deadline.step();
        if (!checked.ok()) {
            return checked.cast();
        }
        return inside(select.ctes(), () -> core(select));
    }

    /**
     * {@code body}'s answer with {@code own}, a query's own WITH, in scope after the CTEs around it.
     *
     * @param <T>  the answer's type
     * @param own  the query's own WITH tables, empty for none
     * @param body what is planned in the scope
     * @return the answer, or INVALID {@code Duplicate CTE name: x} for two of {@code own} sharing a name
     */
    <T> Result<T, ErrorDetails> inside(final List<Statement.CTE> own, final Supplier<Result<T, ErrorDetails>> body) {
        if (own.isEmpty()) {
            return body.get();
        }
        Malformed.unwrap(checked(own));
        final var outer = ctes;
        final var scope = new ArrayList<>(outer);
        scope.addAll(own);
        ctes = List.copyOf(scope);
        try {
            return body.get();
        } finally {
            ctes = outer;
        }
    }

    /**
     * Make {@code name}, a table name no SQL text can write, stand for {@code plan}, built afresh at every read: a
     * LATERAL's D.
     *
     * @param name the name
     * @param plan the plan
     */
    void inject(final String name, final Supplier<Result<LogicalPlan, ErrorDetails>> plan) {
        injected.put(name, plan);
    }

    /**
     * {@code expression} as a logical expression, its subqueries planned: the builder's converter.
     *
     * @param expression the expression, its names canonical
     * @return the logical expression, or the converter's Err
     */
    Result<LogicalExpression, ErrorDetails> convert(final Expression expression) {
        return converter.convert(expression);
    }

    /**
     * The value of {@code clause}'s constant {@code count}, read now as the physical builder reads a LIMIT or OFFSET.
     *
     * @param count  the count; null for none
     * @param clause the clause, {@code LIMIT} or {@code OFFSET}, for the messages
     * @return the count, null for none or NULL, or an Err of kind INVALID as the physical builder gives
     */
    Result<Number, ErrorDetails> count(final Expression count, final String clause) {
        if (count == null) {
            return Result.ok(null);
        }
        return convert(count).then(value -> new PhysicalPlanBuilder(catalog, EngineOptions.defaults()).count(value,
                clause));
    }

    /**
     * The plan of {@code select}, a subquery that the CTEs {@code scope} are visible to, those of the WITH clauses
     * around it, outermost first. The scope is not {@link #checked}, as a nested WITH may shadow an outer name.
     *
     * @param scope  the CTEs in scope where the subquery is written
     * @param select the subquery
     * @return the plan, or an Err as {@link #select} gives
     */
    public Result<LogicalPlan, ErrorDetails> within(final List<Statement.CTE> scope, final Statement.Select select) {
        final var outer = ctes;
        ctes = List.copyOf(scope);
        try {
            return select(select);
        } finally {
            ctes = outer;
        }
    }

    /**
     * The logical plan of a SELECT in the CTEs in scope.
     */
    private Result<LogicalPlan, ErrorDetails> core(final Statement.Select select) {
        if (!select.distinctOn().isEmpty()) {
            return Distincts.rewrite(this, select).then(this::core);
        }
        if (Groupings.grouping(select)) {
            return groupings.rewrite(select).then(this::core);
        }
        // Under grouping sets, the sets an inner SELECT computes, read before its names are made canonical.
        final var grouped = groupings.sets(select);
        // FROM, or a single-row source for a SELECT with no FROM (`SELECT 1`). Several FROM entries fold into joins.
        LogicalPlan plan;
        // With no star in the SELECT list, nothing reads the FROM's column order, so the comma fold may reorder.
        final var reorder = select.items().stream().noneMatch(LogicalPlanBuilder::starred);
        final var found = Malformed.unwrap(entries(select.from(), select.where(), reorder));
        final var entries = found.plans();
        final var listing = Malformed.unwrap(modifiers(select, entries));
        // An unquoted name in any case takes the stored name it matches, so every later match is exact: the SELECT
        // list, WHERE, GROUP BY, HAVING and ORDER BY here, with a subquery's columns of this query; a join's ON and
        // USING where the join is built.
        final var scope = new ArrayList<Field>();
        entries.forEach(entry -> scope.addAll(reachable(entry)));
        scope.addAll(keys(entries));
        final var canonical = Malformed.unwrap(canonical(listing, scope));
        var node = canonical;
        // QUALIFY filters on window functions: one must appear in it or in the SELECT list, as DuckDB requires.
        if (node.qualify() != null && !windowed(node.qualify())
                && node.items().stream().noneMatch(item -> windowed(item.expression()))) {
            return Result.fail(Kind.INVALID, "QUALIFY needs a window function in it or in the SELECT list; use "
                    + "WHERE or HAVING for any other condition");
        }
        var residual = node.where();
        if (node.from().isEmpty()) {
            plan = single();
        } else {
            if (entries.size() == 1 || residual == null) {
                plan = entries.getFirst();
                for (final var entry : entries.subList(1, entries.size())) {
                    plan = new LogicalPlan.Join(plan, entry, LogicalPlan.Join.Type.CROSS, null, null, null);
                }
            } else {
                final var value = Malformed.unwrap(fold(found.qualifiers(), entries, residual, reorder));
                plan = value.plan();
                residual = value.residual();
            }
        }

        // GROUP BY ALL and ORDER BY ALL, read over the FROM's columns, before WHERE adds any mark.
        final var read = Malformed.unwrap(all(node, plan));
        node = read;
        if (residual != null) {
            final var value = Malformed.unwrap(subqueries.where(plan, residual));
            plan = value;
        }

        // Aggregate discovery is statement-wide: an aggregate in the SELECT list, HAVING or ORDER BY makes this an
        // aggregate query, as does a GROUP BY or a HAVING alone.
        final var aggregating = node.items().stream().anyMatch(item -> aggregate(item.expression()))
                || node.having() != null && aggregate(node.having())
                || node.orders().stream().anyMatch(order -> aggregate(order.expression()))
                || !node.groups().isEmpty() || node.having() != null;
        // Under DISTINCT or a set operation ORDER BY reads the output, so a subquery there is a mark over it, joined
        // below the sort; the core is shaped with a constant in its place.
        final var late = new HashMap<Integer, Expression>();
        var core = node;
        if (node.distinct() || !node.operations().isEmpty()) {
            final var orders = new ArrayList<Statement.Order>(node.orders().size());
            for (var i = 0; i < node.orders().size(); i++) {
                final var order = node.orders().get(i);
                if (subqueries.marks(order.expression())) {
                    late.put(i, order.expression());
                    orders.add(new Statement.Order(new Expression.Literal(true), order.ascending(),
                            order.nullsFirst()));
                } else {
                    orders.add(order);
                }
            }
            if (!late.isEmpty()) {
                core = new Statement.Select(node.distinct(), node.items(), node.from(), node.where(), node.groups(),
                        node.having(), orders, node.limit(), node.offset(), node.percent(), node.operations(),
                        node.ctes(), node.windows(), node.qualify());
            }
        }
        // Window calls, after WHERE and before the projection: each becomes a column of a Window node. An aggregating
        // query places its windows after HAVING.
        if (!aggregating) {
            final var value = Malformed.unwrap(windows(plan, core));
            if (value != null) {
                plan = value.plan();
                core = new Statement.Select(core.distinct(), value.items(), core.from(), core.where(), core.groups(),
                        core.having(), value.orders(), core.limit(), core.offset(), core.percent(), core.operations(),
                        core.ctes(), core.windows(), core.qualify());
            }
            // unnest calls, after the windows and QUALIFY: each becomes a column of an Unnest node.
            final var unnested = Malformed.unwrap(unnests(plan, core));
            if (unnested != null) {
                plan = unnested.plan();
                core = new Statement.Select(core.distinct(), unnested.items(), core.from(), core.where(),
                        core.groups(), core.having(), unnested.orders(), core.limit(), core.offset(), core.percent(),
                        core.operations(), core.ctes(), core.windows(), core.qualify());
            }
        }
        // The SELECT list, with the columns ORDER BY needs carried through it, and the sort keys over its output.
        final var shaped = Malformed.unwrap(aggregating ? aggregation(core, plan, grouped) : projection(plan, core));
        plan = shaped.plan();

        // DISTINCT binds to this SELECT core, left of any set operation.
        if (node.distinct()) {
            plan = new LogicalPlan.Distinct(plan);
        }
        // The operations fold onto this core before ORDER BY and LIMIT, so those apply to the whole result.
        if (!node.operations().isEmpty()) {
            final var value = Malformed.unwrap(sets.fold(plan, node.operations()));
            plan = value;
        }

        // ORDER BY takes a name or an expression; a bare integer is refused rather than read as a SELECT-list
        // position. Standard SQL since SQL:1999 has no positions either.
        if (!node.orders().isEmpty()) {
            for (final var order : node.orders()) {
                if (order.expression() instanceof Expression.Literal(var value) && value instanceof Long position) {
                    return Result.fail(Kind.INVALID, "ORDER BY position " + position + " is not supported: sort by "
                            + "a column name or expression");
                }
            }
            final var output = fields(plan).stream().map(Field::name).toList();
            final var orders = new ArrayList<LogicalPlan.Order>(node.orders().size());
            for (var i = 0; i < node.orders().size(); i++) {
                final var order = node.orders().get(i);
                var key = shaped.sorts().get(i);
                if (late.containsKey(i)) {
                    final var value = Malformed.unwrap(subqueries.marked(plan, late.get(i)));
                    final var sort = Malformed.unwrap(converter.convert(value.expression()));
                    plan = value.plan();
                    key = sort;
                }
                orders.add(new LogicalPlan.Order(key, order.ascending(), order.nullsFirst()));
            }
            plan = new LogicalPlan.Sort(plan, orders);
            // The marks were for the sort alone.
            if (!late.isEmpty()) {
                plan = new LogicalPlan.Projection(plan, output.stream().map(
                        name -> (LogicalExpression) new LogicalExpression.Column(name, null, DataType.STRING, true))
                        .toList(), output);
            }
        }

        // Trim the columns carried for ORDER BY alone, so the output is the SELECT list.
        if (shaped.trim() != null) {
            final var expressions = new ArrayList<LogicalExpression>(shaped.trim().size());
            for (final var alias : shaped.trim()) {
                expressions.add(new LogicalExpression.Column(alias, null, DataType.STRING, true));
            }
            plan = new LogicalPlan.Projection(plan, expressions, shaped.trim());
        }

        // LIMIT and OFFSET, each a constant the physical builder reads, a scalar subquery included.
        if (node.limit() != null || node.offset() != null) {
            final var count = Malformed.unwrap(node.limit() == null ? Result.<LogicalExpression, ErrorDetails>ok(null)
                    : converter.convert(node.limit()));
            final var skip = Malformed.unwrap(node.offset() == null ? Result.<LogicalExpression, ErrorDetails>ok(null)
                    : converter.convert(node.offset()));
            plan = new LogicalPlan.Limit(plan, count, skip, node.percent());
        }
        return Result.ok(plan);
    }

    /**
     * A non-aggregating SELECT's window calls lifted out of its SELECT list and ORDER BY, and the window nodes over
     * {@code plan}. A lifted item keeps the name its call gave it.
     *
     * @param plan the plan of the core's FROM and WHERE
     * @param node the core
     * @return the plan and the rewritten clauses, null when the core has no window call, or an Err as
     * {@link Windows#lift} and {@link Windows#plan} give
     */
    private Result<Windowed, ErrorDetails> windows(final LogicalPlan plan, final Statement.Select node) {
        if (node.items().stream().noneMatch(item -> windowed(item.expression()))
                && node.orders().stream().noneMatch(order -> windowed(order.expression())) && node.qualify() == null) {
            return Result.ok(null);
        }
        final var lifted = new ArrayList<Windows.Lifted>();
        final var items = new ArrayList<Statement.Item>(node.items().size());
        for (final var item : node.items()) {
            if (!windowed(item.expression())) {
                items.add(item);
                continue;
            }
            final var value = Malformed.unwrap(Windows.lift(item.expression(), lifted, node.windows()));
            items.add(new Statement.Item(value, item.alias() != null ? item.alias() : name(item.expression())));
        }
        final var orders = new ArrayList<Statement.Order>(node.orders().size());
        for (final var order : node.orders()) {
            if (!windowed(order.expression())) {
                orders.add(order);
                continue;
            }
            final var value = Malformed.unwrap(Windows.lift(order.expression(), lifted, node.windows()));
            orders.add(new Statement.Order(value, order.ascending(), order.nullsFirst()));
        }
        // QUALIFY filters the windowed rows; a SELECT alias in it means its item, as in HAVING.
        Expression qualify = null;
        if (node.qualify() != null) {
            final var value = Malformed
                    .unwrap(Windows.lift(aliased(node.qualify(), items, List.of()), lifted, node.windows()));
            qualify = value;
        }
        final var value = Malformed.unwrap(Windows.plan(plan, lifted, converter::convert));
        if (qualify == null) {
            return Result.ok(new Windowed(value, items, orders));
        }
        return converter.convert(qualify).map(condition -> new Windowed(new LogicalPlan.Filter(value, condition), items,
                orders));
    }

    /**
     * A non-aggregating SELECT's {@code unnest} calls lifted out of its SELECT list and ORDER BY ({@link Unnests}),
     * and the node over {@code plan} they are read from. A lifted item keeps the name its call gave it.
     *
     * @param plan the plan of the core's FROM, WHERE, windows and QUALIFY
     * @param node the core
     * @return the plan and the rewritten clauses, null when the core has no unnest call, or an Err as
     * {@link Unnests#lift} gives
     */
    private Result<Windowed, ErrorDetails> unnests(final LogicalPlan plan, final Statement.Select node) {
        if (node.items().stream().noneMatch(item -> Unnests.holds(item.expression()))
                && node.orders().stream().noneMatch(order -> Unnests.holds(order.expression()))) {
            return Result.ok(null);
        }
        final var lifted = new ArrayList<Unnests.Lifted>();
        final var items = new ArrayList<Statement.Item>(node.items().size());
        for (final var item : node.items()) {
            final var value = Malformed.unwrap(Unnests.lift(item.expression(), lifted));
            items.add(value == item.expression() ? item
                    : new Statement.Item(value, item.alias() != null ? item.alias() : name(item.expression())));
        }
        final var orders = new ArrayList<Statement.Order>(node.orders().size());
        for (final var order : node.orders()) {
            final var value = Malformed.unwrap(Unnests.lift(order.expression(), lifted));
            orders.add(new Statement.Order(value, order.ascending(), order.nullsFirst()));
        }
        return Unnests.plan(plan, lifted, converter::convert).map(value -> new Windowed(value, items, orders));
    }

    /**
     * The aggregate step of an aggregating SELECT, with its HAVING and its SELECT list over the step's output.
     */
    private Result<Shaped, ErrorDetails> aggregation(final Statement.Select node, final LogicalPlan input,
            final List<List<Integer>> sets) {
        return new Aggregation(converter, subqueries).plan(node, input, sets);
    }

    /**
     * The SELECT list as a projection, when not aggregating. An unaliased item is named by its column or function,
     * else {@code expr}; the names of aliased items and bare columns are numbered ({@link #number}), at the top level
     * and in a derived table alike, and any name still repeated is suffixed with its position.
     * ORDER BY runs above the projection, so each column it reads that the list does not output is carried through
     * and trimmed after the sort, except under DISTINCT or a set operation, where ORDER BY must name an output
     * column. A {@code SELECT *} has no projection, and ORDER BY reads the input.
     */
    private Result<Shaped, ErrorDetails> projection(final LogicalPlan source, final Statement.Select query) {
        // A subquery in ORDER BY is a mark over the input, carried through the projection to the sort. Under DISTINCT
        // or a set operation the caller marks the output instead.
        var input = source;
        var node = query;
        if (!node.distinct() && node.operations().isEmpty()
                && node.orders().stream().anyMatch(order -> subqueries.marks(order.expression()))) {
            final var orders = new ArrayList<Statement.Order>(node.orders().size());
            for (final var order : node.orders()) {
                if (!subqueries.marks(order.expression())) {
                    orders.add(order);
                    continue;
                }
                final var value = Malformed.unwrap(subqueries.marked(input, order.expression()));
                input = value.plan();
                orders.add(new Statement.Order(value.expression(), order.ascending(), order.nullsFirst()));
            }
            node = new Statement.Select(node.distinct(), node.items(), node.from(), node.where(), node.groups(),
                    node.having(), orders, node.limit(), node.offset(), node.percent(), node.operations(),
                    node.ctes(), node.windows(), node.qualify());
        }
        return shape(input, node);
    }

    private Result<Shaped, ErrorDetails> shape(final LogicalPlan input, final Statement.Select node) {
        // Over a USING join, `*` lists its columns: the merged keys once, without each side's own key.
        // Over a mark, `*` lists the columns without it.
        final var listed = star(node.items()) && (using(input) || marked(input));
        if (star(node.items()) && !listed) {
            final var sorts = new ArrayList<LogicalExpression>(node.orders().size());
            for (final var order : node.orders()) {
                final var value = Malformed.unwrap(converter.convert(order.expression()));
                sorts.add(value);
            }
            return Result.ok(new Shaped(input, sorts, null));
        }
        final var items = Malformed.unwrap(expand(input, listed && using(input) ? visible(input) : node.items()));
        final var expressions = new ArrayList<LogicalExpression>(items.size());
        final var aliases = new ArrayList<String>(items.size());
        // A subquery in the SELECT list is a mark.
        var plan = input;
        for (final var item : items) {
            var expression = item.expression();
            if (subqueries.marks(expression)) {
                final var value = Malformed.unwrap(subqueries.marked(plan, expression));
                plan = value.plan();
                expression = value.expression();
            }
            final var value = Malformed.unwrap(converter.convert(expression));
            expressions.add(value);
            aliases.add(item.alias() != null ? item.alias() : name(item.expression()));
        }
        // Repeated names (`SELECT a.name, b.name`, `SELECT 1 AS x, 2 AS x`) numbered, as DuckDB numbers them.
        number(aliases, items);
        // Two unaliased computed columns both default to `expr`: suffix the later ones so every name is distinct.
        unique(aliases, items);

        // The columns ORDER BY reads that the list does not output, carried under their names (a qualified one
        // under its full name, which the sort then reads).
        final var extras = new ArrayList<LogicalExpression>();
        final var carry = new ArrayList<String>();
        // The input columns a SELECT alias shadows inside an ORDER BY expression, by the name each is carried under.
        final var shadowed = new HashMap<String, String>();
        if (!node.orders().isEmpty() && !node.distinct() && node.operations().isEmpty()) {
            // A qualified reference counts as present only when the list outputs that same qualified column; its
            // bare name may belong to another table's column (`SELECT t.a ... ORDER BY u.a`).
            final var have = new HashSet<>(aliases);
            for (final var item : items) {
                if (item.expression() instanceof Expression.Column(var table, var column, var _) && table != null) {
                    have.add(table + "." + column);
                }
            }
            final var seen = new HashSet<String>();
            for (final var order : node.orders()) {
                Malformed.unwrap(collect(order.expression(), have, seen, extras, carry));
            }
            // Inside an ORDER BY expression a bare name that is both an input column and the alias of another
            // item means the input column, as in standard SQL, PostgreSQL and DuckDB: `SELECT age AS id ... ORDER
            // BY id + 0` sorts by the input id. A bare key still names the output.
            for (final var order : node.orders()) {
                if (order.expression() instanceof Expression.Column) {
                    continue;
                }
                final var value = Malformed.unwrap(converter.convert(order.expression()));
                Aggregation.replace(value, part -> {
                    if (part instanceof LogicalExpression.Column(var name, var table, var type, var nullable)
                            && table == null && !shadowed.containsKey(name) && shadows(input, items, aliases, name)) {
                        shadowed.put(name, LogicalPlan.own("order$" + shadowed.size()));
                        extras.add(new LogicalExpression.Column(name, null, type, nullable));
                        carry.add(shadowed.get(name));
                    }
                    return null;
                });
            }
        }
        final var carried = new HashSet<String>();
        for (final var name : carry) {
            if (name.contains(".")) {
                carried.add(name);
            }
        }
        final var outputs = written(node, items, aliases);
        final var qualifiers = new HashSet<String>();
        qualified(input).forEach(field -> qualifiers.add(field.qualifier()));
        final var sorts = new ArrayList<LogicalExpression>(node.orders().size());
        for (final var order : node.orders()) {
            final var value = Malformed.unwrap(converter.convert(order.expression()));
            // Under DISTINCT an expression written as a select item sorts by that item's output.
            final var selected = node.distinct() && !(order.expression() instanceof Expression.Column)
                    ? selected(value, expressions, aliases) : null;
            if (selected != null) {
                sorts.add(selected);
                continue;
            }
            final var key = shadowed.isEmpty() || order.expression() instanceof Expression.Column ? value
                    : Aggregation.replace(value,
                            part -> part instanceof LogicalExpression.Column(var name, var table, var type, var nullable)
                                    && table == null && shadowed.containsKey(name)
                                            ? new LogicalExpression.Column(shadowed.get(name), null, type, nullable)
                                            : null);
            // Under DISTINCT no column is carried for the sort, which reads the output by its bare names, so a
            // qualifier no input column carries is refused here.
            final var stray = node.distinct() ? Aggregation.stray(key, column -> qualifiers.contains(column.table())
                    || merged(column.table())) : null;
            if (stray != null) {
                return Result.fail(Kind.INVALID, "Unknown column: " + stray);
            }
            sorts.add(written(carried.isEmpty() ? key : Aggregation.replace(key,
                    part -> part instanceof LogicalExpression.Column(var name, var table, var type, var nullable)
                            && table != null && carried.contains(table + "." + name)
                                    ? new LogicalExpression.Column(table + "." + name, null, type, nullable) : null),
                    outputs));
        }
        expressions.addAll(extras);
        final var names = new ArrayList<>(aliases);
        names.addAll(carry);
        return Result.ok(new Shaped(new LogicalPlan.Projection(plan, expressions, names), sorts,
                extras.isEmpty() ? null : List.copyOf(aliases)));
    }

    /**
     * Add to {@code extras} each column {@code expression} reads that is not an output ({@code have}) and not yet
     * carried ({@code seen}), named in {@code names}. Literals, stars and subqueries read no column here.
     */
    private Result<Void, ErrorDetails> collect(final Expression expression, final Set<String> have,
            final Set<String> seen, final List<LogicalExpression> extras, final List<String> names) {
        final var parts = new ArrayList<Expression>();
        switch (expression) {
            case Expression.Column(var table, var column, var _) -> {
                final var name = table == null ? column : table + "." + column;
                if (!have.contains(name) && seen.add(name)) {
                    final var value = Malformed.unwrap(converter.convert(expression));
                    extras.add(value);
                    names.add(name);
                }
            }
            case Expression.Binary(var left, var _, var right) -> {
                parts.add(left);
                parts.add(right);
            }
            case Expression.Unary(var _, var operand) -> parts.add(operand);
            case Expression.Call call -> parts.addAll(call.arguments());
            case Expression.Cast(var operand, var _, var _) -> parts.add(operand);
            case Expression.Case(var operand, var whens, var otherwise) -> {
                if (operand != null) {
                    parts.add(operand);
                }
                for (final var when : whens) {
                    parts.add(when.condition());
                    parts.add(when.result());
                }
                if (otherwise != null) {
                    parts.add(otherwise);
                }
            }
            case Expression.In(var operand, var values, var _, var _) -> {
                parts.add(operand);
                parts.addAll(values);
            }
            case Expression.Quantified quantified -> parts.add(quantified.operand());
            case Expression.Row(var values) -> parts.addAll(values);
            default -> {
            }
        }
        for (final var part : parts) {
            Malformed.unwrap(collect(part, have, seen, extras, names));
        }
        return Result.ok(null);
    }

    /**
     * Each item of {@code node}'s SELECT list as the items it stands for, a star the columns of the FROM and any other
     * item itself: the kernel the grouping sets and DISTINCT ON rewrites share.
     *
     * @param node the SELECT, its WITH in scope
     * @return one list per item, or the Err of planning the FROM or listing a star
     */
    Result<List<List<Statement.Item>>, ErrorDetails> listed(final Statement.Select node) {
        final var out = new ArrayList<List<Statement.Item>>(node.items().size());
        if (!node.items().stream().anyMatch(LogicalPlanBuilder::starred)) {
            node.items().forEach(item -> out.add(List.of(item)));
            return Result.ok(out);
        }
        final var star = new Statement.Select(false, List.of(new Statement.Item(new Expression.Star(), null)),
                node.from(), null, List.of(), null, List.of(), null, null, false, List.of(), List.of(), Map.of(), null);
        final var plan = Malformed.unwrap(select(star));
        for (final var item : node.items()) {
            if (!starred(item)) {
                out.add(List.of(item));
                continue;
            }
            final var columns = Malformed.unwrap(expand(plan, List.of(item)));
            out.add(columns);
        }
        return Result.ok(out);
    }

    /**
     * The converter of this builder's expressions, which plans the subqueries in them.
     *
     * @return the converter
     */
    Converter converter() {
        return converter;
    }

    /**
     * The plan of a FROM entry.
     *
     * @param relation the entry
     * @return the plan, or an Err of kind MISSING for an unknown table, INVALID for too many column aliases, or
     * UNSUPPORTED for what the engine does not implement
     */
    public Result<LogicalPlan, ErrorDetails> relation(final Relation relation) {
        return switch (relation) {
            case Relation.Named named -> named(named);
            case Relation.Derived derived -> select(derived.select())
                    .then(plan -> renamed(new LogicalPlan.Alias(derived.alias(), plan), derived.columns(),
                            derived.alias()));
            case Relation.Joined joined -> joined(joined);
            case Relation.Values values -> values(values);
            case Relation.Call call -> Calls.known(call).then(_ -> Calls.made(call.name())
                    ? made(call, new LogicalPlan.Values(List.of(List.of()), new Schema(List.of())))
                    : read(call));
            // A sample keeps percent of the table's rows, unseeded.
            case Relation.Sampled sampled -> relation(sampled.table())
                    .map(plan -> new LogicalPlan.Sample(plan, sampled.percent() / 100, null));
        };
    }

    /**
     * The rows {@code call}, a series or {@code unnest}, gives for each row of {@code input}.
     */
    private Result<LogicalPlan, ErrorDetails> made(final Relation.Call call, final LogicalPlan input) {
        return call.name().equals("unnest") ? unnest(call, input) : series(call, input);
    }

    /**
     * The elements {@code unnest} gives of its one LIST for each row of {@code input}. Its one option is
     * {@code recursive}, taken false: true is UNSUPPORTED. The argument's type is checked where it is bound, in the
     * physical builder; here only the count.
     */
    private Result<LogicalPlan, ErrorDetails> unnest(final Relation.Call call, final LogicalPlan input) {
        for (final var option : call.options().entrySet()) {
            if (!option.getKey().equals("recursive")) {
                return Result.fail(Kind.INVALID, call.name() + " has no option " + option.getKey()
                        + "; it takes recursive");
            }
            if (option.getValue() instanceof Expression.Literal(var value) && Boolean.TRUE.equals(value)) {
                return Result.fail(Kind.UNSUPPORTED, call.name() + " does not take recursive := true");
            }
        }
        if (call.arguments().size() != 1) {
            return Result.fail(Kind.INVALID, Calls.SINGLE);
        }
        final var list = Malformed.unwrap(converter.convert(call.arguments().getFirst()));
        final var alias = call.alias() != null ? call.alias() : call.name();
        if (input.schema().fields().isEmpty()) {
            final var field = Field.of(call.name(), DataType.STRING, true).withQualifier(alias);
            return renamed(new LogicalPlan.Alias(alias, new LogicalPlan.Unnest(input, List.of(list),
                    List.of(field))), call.columns(), alias);
        }
        // Over earlier entries, whose columns keep their qualifiers: only the element's column takes the alias and
        // its column name.
        if (call.columns().size() > 1) {
            return Result.fail(Kind.INVALID, "Table " + alias + " has 1 columns but " + call.columns().size()
                    + " column aliases were given");
        }
        final var name = call.columns().isEmpty() ? call.name() : call.columns().getFirst();
        return Result.ok(new LogicalPlan.Unnest(input, List.of(list),
                List.of(Field.of(name, DataType.STRING, true).withQualifier(alias))));
    }

    /**
     * The series {@code call} gives for each row of {@code input}: BIGINT {@code (stop)}, {@code (start, stop)} or
     * {@code (start, stop, step)}, or TIMESTAMP {@code (start, stop, step)} when the step is an INTERVAL. The
     * arguments' types are checked where they are bound, in the physical builder; here only their count.
     */
    private Result<LogicalPlan, ErrorDetails> series(final Relation.Call call, final LogicalPlan input) {
        if (!call.options().isEmpty()) {
            return Result.fail(Kind.INVALID, call.name() + " takes no named options");
        }
        final var arguments = new ArrayList<LogicalExpression>();
        for (final var argument : call.arguments()) {
            arguments.add(Malformed.unwrap(converter.convert(argument)));
        }
        if (arguments.isEmpty() || arguments.size() > 3) {
            return Result.fail(Kind.INVALID, Calls.unmatched(call.name(),
                    arguments.stream().map(LogicalExpression::type).toList()));
        }
        final var type = arguments.size() == 3 && arguments.getLast().type() == DataType.INTERVAL
                ? DataType.TIMESTAMP : DataType.INT64;
        final var alias = call.alias() != null ? call.alias() : call.name();
        final var inclusive = call.name().equals("generate_series");
        if (input.schema().fields().isEmpty()) {
            final var field = Field.of(call.name(), type, false).withQualifier(alias);
            return renamed(new LogicalPlan.Alias(alias, new LogicalPlan.Series(input, arguments, inclusive, field)),
                    call.columns(), alias);
        }
        // Over earlier entries, whose columns keep their qualifiers: only the series' column takes the alias and
        // its column name.
        if (call.columns().size() > 1) {
            return Result.fail(Kind.INVALID, "Table " + alias + " has 1 columns but " + call.columns().size()
                    + " column aliases were given");
        }
        final var name = call.columns().isEmpty() ? call.name() : call.columns().getFirst();
        return Result.ok(new LogicalPlan.Series(input, arguments, inclusive,
                Field.of(name, type, false).withQualifier(alias)));
    }

    /**
     * The scan of the table a {@code read_*} call reads, registered under the call's key before the plan
     * ({@link Calls#register}), under the call's alias or its name.
     */
    private Result<LogicalPlan, ErrorDetails> read(final Relation.Call call) {
        final var table = catalog.table(call.key());
        if (table.isEmpty()) {
            return Result.fail(Kind.MISSING, call.name() + " was not read before the statement was planned");
        }
        final var alias = call.alias() != null ? call.alias() : call.name();
        // read_csv's names rename the leading columns, as a column list does; a written column list comes first.
        final var columns = call.columns().isEmpty() ? Calls.names(call) : call.columns();
        return renamed(new LogicalPlan.Scan(call.key(), alias, table.get().schema()), columns, alias);
    }

    /**
     * Whether {@code relation} is a series or {@code unnest} call whose arguments read a column: it is lateral, made
     * for each row of the entries before it.
     */
    private static boolean lateral(final Relation relation) {
        return relation instanceof Relation.Call call && Calls.made(call.name())
                && call.arguments().stream().anyMatch(LogicalPlanBuilder::reads);
    }

    /**
     * Literal rows in FROM. Each column is typed over every row by the common type of its cells, a NULL cell only
     * making it nullable, in the physical builder, where the cells have their real types. The columns are named
     * {@code column1} and on, or by the alias list, and qualified by the alias.
     *
     * @param node the VALUES
     * @return the plan, or an Err of kind INVALID for rows of different lengths or an alias list of another length
     */
    private Result<LogicalPlan, ErrorDetails> values(final Relation.Values node) {
        if (node.rows().isEmpty()) {
            return Result.fail(Kind.INVALID, "VALUES requires at least one row");
        }
        final var rows = new ArrayList<List<LogicalExpression>>(node.rows().size());
        for (final var row : node.rows()) {
            final var cells = new ArrayList<LogicalExpression>(row.size());
            for (final var cell : row) {
                final var value = Malformed.unwrap(converter.convert(cell));
                cells.add(value);
            }
            rows.add(cells);
        }
        final var arity = rows.getFirst().size();
        for (final var row : rows) {
            if (row.size() != arity) {
                return Result.fail(Kind.INVALID, "VALUES rows have different column counts (" + row.size() + " vs "
                        + arity + ")");
            }
        }
        final var aliases = node.columns();
        if (!aliases.isEmpty() && aliases.size() != arity) {
            return Result.fail(Kind.INVALID, "VALUES has " + arity + " column(s) but " + aliases.size()
                    + " column alias(es) were given");
        }
        final var fields = new ArrayList<Field>(arity);
        for (var i = 0; i < arity; i++) {
            // A placeholder type: the first typed cell's. The physical builder types the column on its cells' real
            // types.
            DataType type = null;
            var nullable = false;
            for (final var row : rows) {
                final var cell = row.get(i);
                // A NULL literal has no type to unify; it only makes the column nullable.
                if (cell instanceof LogicalExpression.Literal(var value, var _) && value == null) {
                    nullable = true;
                    continue;
                }
                nullable |= cell.nullable();
                type = type == null ? cell.type() : type;
            }
            final var name = aliases.isEmpty() ? "column" + (i + 1) : aliases.get(i);
            // An all-NULL column has no type to infer: the first cell's stands in.
            fields.add(Field.of(name, type == null ? rows.getFirst().get(i).type() : type, nullable));
        }
        final var values = new LogicalPlan.Values(rows, new Schema(fields));
        return Result.ok(node.alias() == null ? values : new LogicalPlan.Alias(node.alias(), values));
    }

    /**
     * {@code select} with its SELECT list, WHERE, GROUP BY, HAVING and ORDER BY made
     * {@link #canonical(Expression, List)} over {@code scope}. A bare GROUP BY or ORDER BY name that no field has may
     * name a SELECT alias in any case, and a bare ORDER BY key that is an alias names it before any field.
     */
    private Result<Statement.Select, ErrorDetails> canonical(final Statement.Select select,
            final List<Field> scope) {
        final var items = new ArrayList<Statement.Item>(select.items().size());
        for (final var item : select.items()) {
            final var expression = Malformed.unwrap(canonical(item.expression(), scope));
            items.add(new Statement.Item(expression, item.alias()));
        }
        // Each SELECT alias, by its name in lower case.
        final var aliases = new HashMap<String, String>();
        for (final var item : items) {
            if (item.alias() != null) {
                aliases.put(item.alias().toLowerCase(Locale.ROOT), item.alias());
            }
        }
        Expression where = null;
        if (select.where() != null) {
            final var value = Malformed.unwrap(canonical(select.where(), scope));
            where = value;
        }
        final var groups = new ArrayList<Expression>(select.groups().size());
        for (final var group : select.groups()) {
            final var value = Malformed.unwrap(canonical(group, scope, aliases, null, null));
            groups.add(value);
        }
        Expression having = null;
        if (select.having() != null) {
            final var value = Malformed
                    .unwrap(canonical(aliased(select.having(), select.items(), select.groups(), scope), scope));
            having = value;
        }
        Expression qualify = null;
        if (select.qualify() != null) {
            final var value = Malformed.unwrap(canonical(select.qualify(), scope));
            qualify = value;
        }
        // A named window's keys, as a call's own window's are.
        final var windows = new HashMap<String, Expression.Window>();
        for (final var entry : select.windows().entrySet()) {
            final var value = Malformed.unwrap(Subqueries.window(entry.getValue(), part -> canonical(part, scope)));
            windows.put(entry.getKey(), value);
        }
        final var orders = new ArrayList<Statement.Order>(select.orders().size());
        for (final var order : select.orders()) {
            final var value = Malformed
                    .unwrap(order.expression() instanceof Expression.Column(var table, var name, var quoted)
                            && !quoted && table == null && aliases.containsKey(name.toLowerCase(Locale.ROOT))
                                    ? Result.<Expression, ErrorDetails>ok(new Expression.Column(null,
                                            aliases.get(name.toLowerCase(Locale.ROOT)), true))
                                    : canonical(order.expression(), scope, aliases, null, null));
            orders.add(new Statement.Order(value, order.ascending(), order.nullsFirst()));
        }
        return Result.ok(new Statement.Select(select.distinct(), items, select.from(), where, groups, having, orders,
                select.limit(), select.offset(), select.percent(), select.operations(), select.ctes(), windows,
                qualify));
    }

    /**
     * {@code expression} with each unquoted column that names one field of {@code scope} regardless of case written as
     * that field is stored (and, when qualified, with its stored qualifier), quoted so it matches exactly from here on.
     * Inside a subquery only a column qualified by a table of the enclosing query is, so a correlation matches its
     * outer column in any case, and a bare name in its WHERE that its own FROM lacks; the subquery's own columns are
     * made canonical when it is planned. A name no field has, or one several fields of one name have, is left as
     * written for the binder to report.
     *
     * @param expression the expression
     * @param scope      the fields it may name, each with its qualifier
     * @return the expression, or an Err of kind INVALID for a name that matches fields whose names differ only in
     * case
     */
    public Result<Expression, ErrorDetails> canonical(final Expression expression, final List<Field> scope) {
        return canonical(expression, scope, Map.of(), null, null);
    }

    /**
     * As {@link #canonical(Expression, List)}, where a bare name no field has may be a SELECT alias of
     * {@code aliases} (by its name in lower case), and {@code hidden} is null for the query's own expression or,
     * inside a subquery, the qualifiers in lower case of the FROM of each subquery around it, whose columns are left
     * as written. In a subquery's WHERE, {@code own} holds the names of the columns of its FROM: a bare name it lacks
     * (exactly when quoted, in any case otherwise) binds to the one column of {@code scope} with that name, the
     * nearest scope that has it, as the standard requires. Null elsewhere.
     */
    private Result<Expression, ErrorDetails> canonical(final Expression expression, final List<Field> scope,
            final Map<String, String> aliases, final Set<String> hidden, final Set<String> own) {
        return switch (expression) {
            // `s.k` naming no column is the member k of a column s, as in DuckDB: a table's column comes first.
            case Expression.Column column when column.table() != null && (hidden == null || !hidden.contains(column
                    .table().toLowerCase(Locale.ROOT))) && membered(column, scope) -> canonical(new Expression.Call(
                            Expression.MEMBER, List.of(new Expression.Column(null, column.table(), false),
                                    new Expression.Literal(column.name())),
                            false, null), scope, aliases, hidden,
                            own);
            case Expression.Column column when !column.quoted() && (hidden == null || column.table() != null
                    && !hidden.contains(column.table().toLowerCase(Locale.ROOT))) -> named(column, scope, aliases);
            // A quoted name matches exactly, so only its qualifier is written as stored.
            case Expression.Column column when column.quoted() && column.table() != null && (hidden == null
                    || !hidden.contains(column.table().toLowerCase(Locale.ROOT))) -> Result
                            .ok(qualifier(column, scope));
            // A bare name its own FROM lacks, quoted or not, as the binder matches it.
            case Expression.Column column when own != null && column.table() == null
                    && own.stream().noneMatch(name -> names(column, name)) -> Result.ok(bound(column, scope));
            case Expression.Binary(var left, var operator, var right) -> canonical(left, scope, aliases, hidden, own)
                    .then(first -> canonical(right, scope, aliases, hidden, own)
                            .map(second -> new Expression.Binary(first, operator, second)));
            case Expression.Unary(var operator, var operand) -> canonical(operand, scope, aliases, hidden, own)
                    .map(value -> new Expression.Unary(operator, value));
            case Expression.Cast(var operand, var type, var lenient) -> canonical(operand, scope, aliases, hidden, own)
                    .map(value -> new Expression.Cast(value, type, lenient));
            case Expression.Call call -> canonical(call.arguments(), scope, aliases, hidden, own)
                    .then(arguments -> orders(call.orders(), scope, aliases, hidden, own).then(orders -> Subqueries
                            .window(call.window(),
                                    part -> canonical(part, scope, aliases, hidden, own))
                            .then(window -> call.filter() == null
                                    ? Result.ok(
                                            new Expression.Call(call.name(), arguments, call.distinct(), null, orders,
                                                    window))
                                    : canonical(call.filter(), scope, aliases, hidden, own)
                                            .map(filter -> new Expression.Call(call.name(), arguments, call.distinct(),
                                                    filter, orders, window)))));
            // An IN over a subquery is planned in its own scope, but its operand is in this one, so a bare outer name
            // there binds as anywhere else.
            case Expression.In in -> canonical(in.operand(), scope, aliases, hidden, own)
                    .then(operand -> canonical(in.values(), scope, aliases, hidden, own)
                            .then(values -> in.select() == null
                                    ? Result.ok(new Expression.In(operand, values, null, in.negated()))
                                    : outer(in.select(), scope, hidden).map(select -> new Expression.In(operand, values,
                                            select, in.negated()))));
            case Expression.Exists(var select, var negated) -> outer(select, scope, hidden)
                    .map(value -> new Expression.Exists(value, negated));
            case Expression.Quantified(var operand, var operator, var all, var select) -> canonical(operand, scope,
                    aliases, hidden, own).then(
                            value -> outer(select, scope, hidden)
                                    .map(body -> new Expression.Quantified(value, operator, all, body)));
            case Expression.Row(var values) -> canonical(values, scope, aliases, hidden, own).map(Expression.Row::new);
            case Expression.Subquery(var select) -> outer(select, scope, hidden).map(Expression.Subquery::new);
            case Expression.Case choice -> {
                // The operand and ELSE first, a missing one standing as NULL, then each WHEN's condition and result.
                final var parts = new ArrayList<Expression>();
                parts.add(choice.operand() == null ? new Expression.Literal(null) : choice.operand());
                parts.add(choice.otherwise() == null ? new Expression.Literal(null) : choice.otherwise());
                for (final var when : choice.whens()) {
                    parts.add(when.condition());
                    parts.add(when.result());
                }
                yield canonical(parts, scope, aliases, hidden, own).map(named -> {
                    final var whens = new ArrayList<Expression.Case.When>();
                    for (var i = 2; i < named.size(); i += 2) {
                        whens.add(new Expression.Case.When(named.get(i), named.get(i + 1)));
                    }
                    return new Expression.Case(choice.operand() == null ? null : named.getFirst(), whens,
                            choice.otherwise() == null ? null : named.get(1));
                });
            }
            default -> Result.ok(expression);
        };
    }

    // Whether `column`, `s.k`, names no field of `scope` while a field is named s: the member k of s.
    private static boolean membered(final Expression.Column column, final List<Field> scope) {
        final var table = column.table();
        return scope.stream().noneMatch(field -> table.equalsIgnoreCase(field.qualifier()) && column.name()
                .equalsIgnoreCase(field.name())) && scope.stream().anyMatch(field -> table.equalsIgnoreCase(
                        field
                                .name()));
    }

    private Result<List<Expression>, ErrorDetails> canonical(final List<Expression> expressions,
            final List<Field> scope, final Map<String, String> aliases, final Set<String> hidden,
            final Set<String> own) {
        final var out = new ArrayList<Expression>(expressions.size());
        for (final var expression : expressions) {
            final var value = Malformed.unwrap(canonical(expression, scope, aliases, hidden, own));
            out.add(value);
        }
        return Result.ok(out);
    }

    /**
     * The keys of an ORDER BY inside a call, each made canonical as its call's arguments are.
     */
    private Result<List<Statement.Order>, ErrorDetails> orders(final List<Statement.Order> orders,
            final List<Field> scope, final Map<String, String> aliases, final Set<String> hidden,
            final Set<String> own) {
        final var out = new ArrayList<Statement.Order>(orders.size());
        for (final var order : orders) {
            final var value = Malformed.unwrap(canonical(order.expression(), scope, aliases, hidden, own));
            out.add(new Statement.Order(value, order.ascending(), order.nullsFirst()));
        }
        return Result.ok(out);
    }

    /**
     * The subquery {@code select} with each column it reads of the enclosing query, whose fields are {@code scope},
     * made canonical: its own tables and those of each subquery around it ({@code hidden}, or null for none) are
     * left as written. A bare name in the WHERE of a subquery of this query that its FROM lacks binds here. Its
     * set-operation branches each have a FROM of their own.
     */
    private Result<Statement.Select, ErrorDetails> outer(final Statement.Select select, final List<Field> scope,
            final Set<String> hidden) {
        final var inner = new HashSet<String>();
        if (hidden != null) {
            inner.addAll(hidden);
        }
        inner.addAll(Subqueries.scope(select.from()));
        final var parts = new ArrayList<Expression>();
        select.items().forEach(item -> parts.add(item.expression()));
        parts.addAll(select.groups());
        select.orders().forEach(order -> parts.add(order.expression()));
        parts.add(select.qualify() == null ? new Expression.Literal(null) : select.qualify());
        parts.add(select.having() == null ? new Expression.Literal(null) : select.having());
        final var values = Malformed.unwrap(canonical(parts, scope, Map.of(), inner, null));
        final var condition = Malformed.unwrap(select.where() == null ? Result.<Expression, ErrorDetails>ok(null)
                : canonical(select.where(), scope, Map.of(), inner, hidden == null ? own(select.from()) : null));
        final var operations = new ArrayList<Statement.Operation>(select.operations().size());
        for (final var operation : select.operations()) {
            final var value = Malformed.unwrap(outer(operation.select(), scope, hidden));
            operations.add(new Statement.Operation(operation.type(), value, operation.byName()));
        }
        final var count = select.items().size();
        final var items = new ArrayList<Statement.Item>(count);
        for (var i = 0; i < count; i++) {
            items.add(new Statement.Item(values.get(i), select.items().get(i).alias()));
        }
        final var groups = values.subList(count, count + select.groups().size());
        final var orders = new ArrayList<Statement.Order>(select.orders().size());
        for (var i = 0; i < select.orders().size(); i++) {
            final var order = select.orders().get(i);
            orders.add(new Statement.Order(values.get(count + groups.size() + i), order.ascending(),
                    order.nullsFirst()));
        }
        final var qualify = select.qualify() == null ? null : values.get(values.size() - 2);
        return Result.ok(new Statement.Select(select.distinct(), items, select.from(), condition,
                List.copyOf(groups), select.having() == null ? null : values.getLast(), orders, select.limit(),
                select.offset(), select.percent(), operations, select.ctes(), select.windows(), qualify));
    }

    /**
     * The names of the columns a subquery's {@code from} gives it, or null when it cannot be planned
     * here (its planning reports why).
     */
    private Set<String> own(final List<Relation> from) {
        final var out = new HashSet<String>();
        for (final var relation : from) {
            if (!(relation(relation) instanceof Ok<LogicalPlan, ErrorDetails>(var plan))) {
                return null;
            }
            reachable(plan).forEach(field -> out.add(field.name()));
        }
        return out;
    }

    /**
     * A table followed by its joins, folded left to right. ON converts its condition and USING names its columns.
     * NATURAL joins as USING on the columns both sides share by name; with none shared, an inner NATURAL join is a
     * cross join, as standard SQL says, and an outer one pairs every row (ON TRUE), so an empty side still pads the
     * other.
     */
    private Result<LogicalPlan, ErrorDetails> joined(final Relation.Joined node) {
        final var plan = Malformed.unwrap(relation(node.left()));
        var result = plan;
        for (var index = 0; index < node.joins().size(); index++) {
            final var join = node.joins().get(index);
            // A derived table reading the columns before it joins as a LATERAL.
            if (join.right() instanceof Relation.Derived derived) {
                final var found = Malformed.unwrap(laterals.correlated(derived, qualified(result)));
                if (found.isPresent()) {
                    if (join.natural() || join.condition() instanceof Condition.Using
                            || join.type() == Relation.Join.Type.SEMI || join.type() == Relation.Join.Type.ANTI) {
                        return Result.fail(Kind.UNSUPPORTED, "A LATERAL subquery is joined with ON, by an inner or a "
                                + "LEFT join");
                    }
                    final Relation earlier = index == 0 ? node.left()
                            : new Relation.Joined(node.left(), node.joins().subList(0, index));
                    final var type = switch (join.type()) {
                        case LEFT -> LogicalPlan.Join.Type.LEFT;
                        case RIGHT -> LogicalPlan.Join.Type.RIGHT;
                        case FULL -> LogicalPlan.Join.Type.FULL;
                        default -> LogicalPlan.Join.Type.INNER;
                    };
                    final var value = Malformed
                            .unwrap(laterals.lateral(result, () -> relation(earlier), derived, found.get(), type,
                                    join.condition() instanceof Condition.On(var on) ? on : null));
                    result = value;
                    continue;
                }
            }
            // A series or unnest reading the columns before it is made for each row of them, by an inner or cross join; ON
            // filters its rows.
            if (lateral(join.right())) {
                if (join.natural() || join.condition() instanceof Condition.Using
                        || join.type() != Relation.Join.Type.INNER && join.type() != Relation.Join.Type.CROSS) {
                    return Result.fail(Kind.UNSUPPORTED, "A table function reading the columns before it is joined "
                            + "by a comma, CROSS JOIN or an inner JOIN ... ON");
                }
                var made = Malformed.unwrap(made((Relation.Call) join.right(), result));
                if (join.condition() instanceof Condition.On(var on)) {
                    final var written = Malformed.unwrap(canonical(on, reachable(made)));
                    made = new LogicalPlan.Filter(made, Malformed.unwrap(converter.convert(written)));
                }
                result = made;
                continue;
            }
            final var side = Malformed.unwrap(relation(join.right()));
            var right = side;
            var type = switch (join.type()) {
                case INNER -> LogicalPlan.Join.Type.INNER;
                case LEFT -> LogicalPlan.Join.Type.LEFT;
                case RIGHT -> LogicalPlan.Join.Type.RIGHT;
                case FULL -> LogicalPlan.Join.Type.FULL;
                case CROSS -> LogicalPlan.Join.Type.CROSS;
                // The left rows with a match, or with none (as NOT EXISTS), left columns only, as DuckDB has it.
                case SEMI -> LogicalPlan.Join.Type.SEMI;
                case ANTI -> LogicalPlan.Join.Type.ANTI;
            };
            LogicalExpression condition = null;
            List<String> using = null;
            if (join.natural()) {
                final var shared = shared(result, right);
                if (!shared.isEmpty()) {
                    using = shared;
                } else if (type == LogicalPlan.Join.Type.INNER) {
                    type = LogicalPlan.Join.Type.CROSS;
                } else {
                    condition = new LogicalExpression.Literal(true, DataType.BOOLEAN);
                }
            } else if (join.condition() instanceof Condition.On(var expression)) {
                final var scope = new ArrayList<>(reachable(result));
                scope.addAll(reachable(right));
                scope.addAll(keys(List.of(result, right)));
                final var written = Malformed.unwrap(canonical(expression, scope));
                // A subquery in ON is a mark: joined onto the side it reads, or, for an inner or cross join, onto the
                // join's rows, whose filter then tests it; for an outer, semi or anti join, onto each batch of the
                // pairs the join compares, before it decides which rows match.
                var on = written;
                final var after = new ArrayList<Expression>();
                final var both = new ArrayList<Expression>();
                if (subqueries.marks(on)) {
                    final var kept = new ArrayList<Expression>();
                    for (final var conjunct : conjuncts(on)) {
                        if (!subqueries.marks(conjunct)) {
                            kept.add(conjunct);
                            continue;
                        }
                        final var near = Subqueries.within(conjunct, reachable(result));
                        if (near || Subqueries.within(conjunct, reachable(right))) {
                            final var value = Malformed.unwrap(subqueries.marked(near ? result : right, conjunct));
                            if (near) {
                                result = value.plan();
                            } else {
                                right = value.plan();
                            }
                            kept.add(value.expression());
                        } else if (type == LogicalPlan.Join.Type.INNER || type == LogicalPlan.Join.Type.CROSS) {
                            after.add(conjunct);
                        } else {
                            both.add(conjunct);
                        }
                    }
                    on = kept.isEmpty() ? new Expression.Literal(true)
                            : kept.stream()
                                    .reduce((x, y) -> new Expression.Binary(x, Expression.Binary.Operator.AND, y))
                                    .orElseThrow();
                }
                final var value = Malformed.unwrap(converter.convert(on));
                condition = value;
                if (!both.isEmpty()) {
                    final var pairs = new LogicalPlan.Input(new Schema(qualified(new LogicalPlan.Join(result, right,
                            LogicalPlan.Join.Type.CROSS, null, null, null))));
                    final var paired = Malformed.unwrap(subqueries.marked(pairs,
                            both.stream().reduce((x, y) -> new Expression.Binary(x, Expression.Binary.Operator.AND, y))
                                    .orElseThrow()));
                    final var predicate = Malformed.unwrap(converter.convert(paired.expression()));
                    condition = new LogicalExpression.Binary(condition, BinaryOperator.AND,
                            new LogicalExpression.Marked(paired.plan(), predicate));
                }
                if (!after.isEmpty()) {
                    final LogicalPlan joined = new LogicalPlan.Join(result, right, type, condition, null, null);
                    final var tested = Malformed.unwrap(subqueries.marked(joined,
                            after.stream().reduce((x, y) -> new Expression.Binary(x, Expression.Binary.Operator.AND, y))
                                    .orElseThrow()));
                    final var predicate = Malformed.unwrap(converter.convert(tested.expression()));
                    result = new LogicalPlan.Filter(tested.plan(), predicate);
                    continue;
                }
            } else if (join.condition() instanceof Condition.Using(var columns)) {
                using = keyed(result, columns);
            }
            result = new LogicalPlan.Join(result, right, type, condition, using, null);
        }
        return Result.ok(result);
    }

    /**
     * The entries of {@code from} planned, the query's WHERE being {@code where}, before their fold. A derived table
     * after the first that reads the columns of the entries before it joins them, as folded so far ({@link #prefix}),
     * as a LATERAL ({@link Laterals}), and is then the one entry so far. {@code reorder} is {@link #fold}'s.
     */
    private Result<Entries, ErrorDetails> entries(final List<Relation> from, final Expression where,
            final boolean reorder) {
        final var plans = new ArrayList<LogicalPlan>(from.size());
        final var qualifiers = new ArrayList<String>(from.size());
        for (var index = 0; index < from.size(); index++) {
            final var relation = from.get(index);
            if (index > 0 && relation instanceof Relation.Derived derived) {
                final var left = new ArrayList<Field>();
                plans.forEach(plan -> left.addAll(qualified(plan)));
                final var found = Malformed.unwrap(laterals.correlated(derived, left));
                if (found.isPresent()) {
                    final var earlier = from.subList(0, index);
                    final var before = Malformed.unwrap(prefix(new Entries(plans, qualifiers), where, reorder));
                    final var value = Malformed.unwrap(laterals.lateral(before, () -> entries(earlier, where, reorder)
                            .then(again -> prefix(again, where, reorder)), derived, found.get(),
                            LogicalPlan.Join.Type.INNER, null));
                    plans.clear();
                    qualifiers.clear();
                    plans.add(value);
                    qualifiers.add(null);
                    continue;
                }
            }
            // A series or unnest reading the entries before it is made for each of their rows, folded so far, and is then the
            // one entry so far: no later entry moves across it.
            if (index > 0 && lateral(relation)) {
                final var before = Malformed.unwrap(prefix(new Entries(plans, qualifiers), where, reorder));
                final var value = Malformed.unwrap(made((Relation.Call) relation, before));
                plans.clear();
                qualifiers.clear();
                plans.add(value);
                qualifiers.add(null);
                continue;
            }
            final var value = Malformed.unwrap(relation(relation));
            plans.add(value);
            qualifiers.add(qualifier(relation));
        }
        return Result.ok(new Entries(plans, qualifiers));
    }

    /**
     * {@code entries} folded into one plan, for the LATERAL after them: each conjunct of {@code where} that joins
     * two of them is that step's join condition ({@link #fold}), and every conjunct stays in the query's WHERE,
     * which tests it again over the joined rows. {@code reorder} is {@link #fold}'s.
     */
    private Result<LogicalPlan, ErrorDetails> prefix(final Entries entries, final Expression where,
            final boolean reorder) {
        final var plans = entries.plans();
        Expression known = null;
        if (plans.size() > 1 && where != null) {
            final var scope = new ArrayList<Field>();
            plans.forEach(plan -> scope.addAll(reachable(plan)));
            scope.addAll(keys(plans));
            for (final var conjunct : conjuncts(where)) {
                if (canonical(conjunct, scope) instanceof Ok<Expression, ErrorDetails>(var named)) {
                    known = known == null ? named : new Expression.Binary(known, Expression.Binary.Operator.AND,
                            named);
                }
            }
        }
        if (known == null) {
            var plan = plans.getFirst();
            for (final var entry : plans.subList(1, plans.size())) {
                plan = new LogicalPlan.Join(plan, entry, LogicalPlan.Join.Type.CROSS, null, null, null);
            }
            return Result.ok(plan);
        }
        return fold(entries.qualifiers(), plans, known, reorder).map(Folded::plan);
    }

    /**
     * Fold a comma-separated FROM into joins, taking each WHERE conjunct {@code l = r} whose one column resolves only
     * in the entries already folded and the other only in the entry being joined as that join's condition, so the
     * physical join hashes on it. The conjuncts that do not match stay in the residual WHERE, so anything uncertain
     * (ambiguous names, expressions, other comparisons) keeps the filter over a cross join. A column qualified by a
     * derived table's alias resolves to it, as by a table's. An entry's names are read without building its schema, so
     * an entry that is itself a join of tables sharing a column name folds too.
     *
     * <p>When {@code reorder} (no star reads the column order), the entry joined next is the first in the written
     * order that an equality connects to what is joined so far ({@link #sides}), so there is no cross product while a
     * connected entry remains; with none connected, the next as written.
     */
    private Result<Folded, ErrorDetails> fold(final List<String> aliases, final List<LogicalPlan> entries,
            final Expression where, final boolean reorder) {
        final var qualifiers = new ArrayList<String>(entries.size());
        final var names = new ArrayList<Set<String>>(entries.size());
        for (var i = 0; i < entries.size(); i++) {
            qualifiers.add(aliases.get(i));
            final var set = new HashSet<String>();
            for (final var field : fields(entries.get(i))) {
                set.add(field.name());
            }
            names.add(set);
        }
        final var conjuncts = factored(conjuncts(where));
        final var used = new boolean[conjuncts.size()];
        var plan = entries.getFirst();
        final var leftNames = new HashSet<>(names.getFirst());
        final var leftQualifiers = new HashSet<String>();
        if (qualifiers.getFirst() != null) {
            leftQualifiers.add(qualifiers.getFirst());
        }
        final var remaining = new ArrayList<Integer>();
        for (var i = 1; i < entries.size(); i++) {
            remaining.add(i);
        }
        while (!remaining.isEmpty()) {
            var i = (int) remaining.getFirst();
            if (reorder) {
                for (final var candidate : remaining) {
                    if (connected(conjuncts, used, leftNames, leftQualifiers, names.get(candidate),
                            qualifiers.get(candidate))) {
                        i = candidate;
                        break;
                    }
                }
            }
            remaining.remove(Integer.valueOf(i));
            LogicalExpression condition = null;
            for (var c = 0; c < conjuncts.size(); c++) {
                if (used[c] || !sides(conjuncts.get(c), leftNames, leftQualifiers, names.get(i), qualifiers.get(i))) {
                    continue;
                }
                used[c] = true;
                final var equality = Malformed.unwrap(converter.convert(conjuncts.get(c)));
                condition = condition == null ? equality
                        : new LogicalExpression.Binary(condition, BinaryOperator.AND, equality);
            }
            plan = new LogicalPlan.Join(plan, entries.get(i), condition == null ? LogicalPlan.Join.Type.CROSS
                    : LogicalPlan.Join.Type.INNER, condition, null, null);
            leftNames.addAll(names.get(i));
            if (qualifiers.get(i) != null) {
                leftQualifiers.add(qualifiers.get(i));
            }
        }
        Expression residual = null;
        for (var c = 0; c < conjuncts.size(); c++) {
            if (!used[c]) {
                residual = residual == null ? conjuncts.get(c)
                        : new Expression.Binary(residual, Expression.Binary.Operator.AND, conjuncts.get(c));
            }
        }
        return Result.ok(new Folded(plan, residual));
    }

    /**
     * {@code conjuncts} and, after them, each conjunct every branch of one of their ORs has.
     * {@code (a AND k = j) OR (b AND k = j)} implies {@code k = j}, which can then join the comma list; the OR
     * itself stays.
     */
    private List<Expression> factored(final List<Expression> conjuncts) {
        final var out = new ArrayList<>(conjuncts);
        for (final var conjunct : conjuncts) {
            final var branches = branches(conjunct);
            if (branches.size() < 2) {
                continue;
            }
            final var parts = branches.stream().map(LogicalPlanBuilder::conjuncts).toList();
            for (final var candidate : parts.getFirst()) {
                if (parts.subList(1, parts.size()).stream()
                        .allMatch(part -> part.stream().anyMatch(other -> one(other, candidate)))
                        && out.stream().noneMatch(other -> one(other, candidate))) {
                    out.add(candidate);
                }
            }
        }
        return out;
    }

    /**
     * Whether conjuncts {@code a} and {@code b} are one: their logical expressions structurally equal
     * ({@link Aggregation#equal}), or an equality written either way round. An expression the
     * converter refuses (a subquery) is never alike.
     */
    private boolean one(final Expression a, final Expression b) {
        if (a == b) {
            return true;
        }
        if (!(converter.convert(a) instanceof Ok<LogicalExpression, ErrorDetails>(var x))
                || !(converter.convert(b) instanceof Ok<LogicalExpression, ErrorDetails>(var y))) {
            return false;
        }
        if (Aggregation.equal(x, y)) {
            return true;
        }
        return x instanceof LogicalExpression.Binary(var left, var operator, var right)
                && y instanceof LogicalExpression.Binary(var first, var other, var second)
                && operator == BinaryOperator.EQUAL && other == BinaryOperator.EQUAL && Aggregation.equal(left, second)
                && Aggregation.equal(right, first);
    }

    /**
     * A named table. The alias defaults to the table's name, so a bare {@code FROM t} still qualifies its columns as
     * {@code t}. A name no table has may be a registered frame, planned for this reference alone over a catalog of its
     * own.
     */
    private Result<LogicalPlan, ErrorDetails> named(final Relation.Named node) {
        if (injected.containsKey(node.table())) {
            return injected.get(node.table()).get();
        }
        if (node.file()) {
            // Files are registered under their exact path (Catalog.key), so same-basename files coexist and case
            // matters; the stem only gives the default qualifier.
            final var key = Catalog.key(node.table());
            final var file = catalog.table(key);
            if (file.isEmpty()) {
                return Result.fail(Kind.MISSING, "File not found or could not be loaded: " + node.table());
            }
            final var alias = qualifier(node);
            return renamed(new LogicalPlan.Scan(key, alias, file.get().schema()), node.columns(), alias);
        }
        // A name is a CTE in scope, else a table, else a registered frame, else a view. Each CTE or view reference
        // plans its body afresh.
        final var alias = node.alias() != null ? node.alias() : node.table();
        final var key = node.table().toLowerCase(Locale.ROOT);
        // The last CTE with the name: a nested WITH's shadows those around it.
        for (var i = ctes.size() - 1; i >= 0; i--) {
            final var cte = ctes.get(i);
            if (cte.name().toLowerCase(Locale.ROOT).equals(key)) {
                if (shared.containsKey(cte)) {
                    return scan(shared.get(cte), alias, node.columns());
                }
                if (cte.recursive()) {
                    final var plan = Malformed.unwrap(recursion.plan(cte, ctes.subList(0, i), working));
                    if (plan.isPresent()) {
                        return renamed(new LogicalPlan.Alias(alias, plan.get()), node.columns(), alias);
                    }
                }
                return derived(cte.select(), ctes.subList(0, i), cte.columns(), alias)
                        .then(plan -> renamed(plan, node.columns(), alias));
            }
        }
        // A recursive CTE's own name inside its step: the rows the iteration before gave.
        if (working.containsKey(key)) {
            final var table = working.get(key);
            return renamed(new LogicalPlan.Alias(alias, new LogicalPlan.Working(table.key(), table.schema())),
                    node.columns(), alias);
        }
        final var table = catalog.table(node.table());
        if (table.isEmpty()) {
            final var frame = catalog.frame(node.table());
            if (frame.isPresent()) {
                final var roots = new Catalog();
                return frame.get().plan().apply(roots)
                        .then(plan -> renamed(new LogicalPlan.Frame(alias, plan, roots), node.columns(), alias));
            }
            final var view = catalog.view(node.table());
            if (view.isEmpty()) {
                return Result.fail(Kind.MISSING, "Table not found: " + node.table());
            }
            if (shared.containsKey(view.get())) {
                return scan(shared.get(view.get()), alias, node.columns());
            }
            // A view binds to the catalog and its own CTEs, never to the reading query's.
            if (!views.add(key)) {
                return Result.fail(Kind.INVALID, "Recursive view reference: " + node.table());
            }
            try {
                return view(alias, view.get()).then(plan -> renamed(plan, node.columns(), alias));
            } finally {
                views.remove(key);
            }
        }
        return renamed(new LogicalPlan.Scan(node.table(), alias, table.get().schema()), node.columns(), alias);
    }

    /**
     * A scan of the shared result held as {@code table}, under {@code alias} and its column list. The result's
     * columns carry the qualifier of the reference it was run for; a scan's source is unqualified.
     */
    private Result<LogicalPlan, ErrorDetails> scan(final String table, final String alias,
            final List<String> columns) {
        return renamed(new LogicalPlan.Scan(table, alias, catalog.table(table).orElseThrow().schema().qualify(null)),
                columns, alias);
    }

    /**
     * A core's plan with its window nodes, and its SELECT list and ORDER BY reading their columns.
     *
     * @param plan   the plan with the window nodes
     * @param items  the SELECT list
     * @param orders the ORDER BY items
     */
    private record Windowed(LogicalPlan plan, List<Statement.Item> items, List<Statement.Order> orders) {
    }

    /**
     * The SELECT list of one SELECT core as a plan, and what ORDER BY reads from it.
     *
     * @param plan  the plan of the core, up to its SELECT list
     * @param sorts the ORDER BY keys over {@code plan}'s output, one per ORDER BY item
     * @param trim  the output names to project back to after the sort, or null when no column was carried for ORDER
     *              BY alone
     */
    record Shaped(LogicalPlan plan, List<LogicalExpression> sorts, List<String> trim) {
    }

    /**
     * A comma-separated FROM and its WHERE.
     *
     * @param plan     the joined entries
     * @param residual the WHERE conjuncts not taken as join conditions, ANDed, or null for none
     */
    private record Folded(LogicalPlan plan, Expression residual) {
    }

    /**
     * The plans of a FROM's entries and the qualifier of each (null for a join), as {@link #fold} takes them.
     */
    private record Entries(List<LogicalPlan> plans, List<String> qualifiers) {
    }
}

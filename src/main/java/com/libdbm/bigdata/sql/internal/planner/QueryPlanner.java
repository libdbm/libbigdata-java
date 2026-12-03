package com.libdbm.bigdata.sql.internal.planner;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.internal.Catalog;
import com.libdbm.bigdata.sql.internal.Explain;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;
import com.libdbm.bigdata.sql.internal.expression.PhysicalExpression;
import com.libdbm.bigdata.sql.internal.logical.LogicalExpression;
import com.libdbm.bigdata.sql.internal.logical.LogicalPlan;
import com.libdbm.bigdata.sql.parser.Expression;
import com.libdbm.bigdata.sql.parser.Statement;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;

/**
 * Plans a parsed statement: the logical plan, then the physical plan.
 *
 * @param catalog the tables a query can name
 * @param options the engine's settings
 */
public record QueryPlanner(Catalog catalog, EngineOptions options) {

    /**
     * Checks the components.
     *
     * @param catalog the tables a query can name
     * @param options the engine's settings
     */
    public QueryPlanner {
        Objects.requireNonNull(catalog, "catalog");
        Objects.requireNonNull(options, "options");
    }

    /**
     * {@code plan} after the optimizer rules, its constants folded by {@code builder}, which then builds it.
     */
    private static LogicalPlan optimized(final LogicalPlan plan, final PhysicalPlanBuilder builder) {
        return Pushdown.projection(Pushdown.filter(plan, builder));
    }

    /**
     * {@code whole}, the plan of a held definition, giving only the fields of {@code columns} (all when null). A
     * repeated name, numbered over every name when held, keeps it whole.
     *
     * @param whole   the definition's plan
     * @param columns the names its readers use, or null for all
     * @return the plan
     */
    public static LogicalPlan narrowed(final LogicalPlan whole, final Set<String> columns) {
        if (columns == null) {
            return whole;
        }
        final var names = whole.schema().fields().stream().map(Field::name).toList();
        if (Set.copyOf(names).size() != names.size()) {
            return whole;
        }
        final var plan = narrow(whole, columns);
        final var fields = plan.schema().fields().stream().filter(field -> columns.contains(field.name())).toList();
        if (fields.isEmpty()) {
            return plan;
        }
        return new LogicalPlan.Projection(plan,
                fields.stream()
                        .map(field -> (LogicalExpression) new LogicalExpression.Column(field.name(), field.qualifier(),
                                field.type(), field.nullable()))
                        .toList(),
                fields.stream().map(Field::name).toList());
    }

    /**
     * {@code plan} giving only the fields of {@code names} where it can: through an alias, a sort or a limit to the
     * projection under them, whose other outputs are dropped (a sort keeps those it reads), so the scans below read
     * only what is used. Any other node is kept as it is.
     */
    private static LogicalPlan narrow(final LogicalPlan plan, final Set<String> names) {
        return switch (plan) {
            case LogicalPlan.Alias alias -> new LogicalPlan.Alias(alias.alias(), narrow(alias.input(), names));
            case LogicalPlan.Limit limit -> new LogicalPlan.Limit(narrow(limit.input(), names), limit.limit(),
                    limit.offset(), limit.percent());
            case LogicalPlan.Sort sort -> {
                final var read = new HashSet<>(names);
                sort.orders().forEach(order -> Aggregation.replace(order.expression(), part -> {
                    if (part instanceof LogicalExpression.Column column) {
                        read.add(column.name());
                    }
                    return null;
                }));
                yield new LogicalPlan.Sort(narrow(sort.input(), read), sort.orders());
            }
            case LogicalPlan.Projection projection -> {
                final var kept = new ArrayList<Integer>();
                for (var i = 0; i < projection.aliases().size(); i++) {
                    if (names.contains(projection.aliases().get(i))) {
                        kept.add(i);
                    }
                }
                if (kept.size() == projection.aliases().size()) {
                    yield projection;
                }
                // No output used (a COUNT(*) reader): one kept for the row count.
                final var chosen = kept.isEmpty() && !projection.aliases().isEmpty() ? List.of(0) : kept;
                yield new LogicalPlan.Projection(projection.input(),
                        chosen.stream().map(projection.expressions()::get).toList(),
                        chosen.stream().map(projection.aliases()::get).toList());
            }
            default -> plan;
        };
    }

    /**
     * The physical plan of {@code statement}.
     *
     * @param statement a SELECT, or a query with a WITH
     * @return the plan, or an Err as {@link LogicalPlanBuilder#plan} and {@link #lower} give
     */
    public Result<PhysicalPlan, ErrorDetails> plan(final Statement statement) {
        return new LogicalPlanBuilder(catalog).plan(statement).then(this::lower);
    }

    /**
     * {@code plan} as a physical plan: the optimizer rules, in order, then the physical builder. Every logical plan
     * the engine runs comes through here, whether a statement built it or a caller did. {@link Pushdown#filter}
     * attaches each pushable WHERE conjunct to the scan it reads, then {@link Pushdown#projection} narrows the scans;
     * filters go first, so each scan's whole schema is there to place a column.
     *
     * @param plan the logical plan
     * @return the physical plan, or an Err as {@link PhysicalPlanBuilder#build} gives
     */
    public Result<PhysicalPlan, ErrorDetails> lower(final LogicalPlan plan) {
        final var builder = new PhysicalPlanBuilder(catalog, options);
        return builder.build(optimized(plan, builder));
    }

    /**
     * The rows EXPLAIN gives for {@code plan}: the plan after the optimizer rules and its physical plan, as
     * {@link Explain#table} writes them. Nothing is run.
     *
     * @param plan the logical plan
     * @return the {@code (plan, step)} table, or an Err as {@link PhysicalPlanBuilder#build} gives
     */
    public Result<Table, ErrorDetails> explain(final LogicalPlan plan) {
        final var builder = new PhysicalPlanBuilder(catalog, options);
        final var optimized = optimized(plan, builder);
        return builder.build(optimized).then(physical -> Explain.table(optimized, physical,
                (offset, rows) -> builder.offset(offset, rows) instanceof Ok<Number, ErrorDetails>(var number) ? number
                        : null));
    }

    /**
     * {@code plan} after the optimizer rules, a constant a pushed filter compares with folded as this planner's
     * physical plan folds it.
     *
     * @param plan the logical plan
     * @return the plan with its filters pushed to its scans and each scan narrowed to the columns read
     */
    public LogicalPlan optimized(final LogicalPlan plan) {
        return optimized(plan, new PhysicalPlanBuilder(catalog, options));
    }

    /**
     * {@code expression} compiled to a physical expression bound to {@code input}, through the same conversion a
     * SELECT item takes, so DML SET and WHERE share the engine's three-valued logic and checked arithmetic.
     *
     * @param expression the parsed expression
     * @param input      the schema of the rows it is evaluated over
     * @return the expression, or an Err as conversion gives
     */
    public Result<PhysicalExpression, ErrorDetails> compileScalar(final Expression expression, final Schema input) {
        return compileScalar(expression, input, null);
    }

    /**
     * {@code expression} compiled over {@code input}, as {@link #compileScalar(Expression, Schema)} compiles it, each
     * subquery converted by {@code subqueries}: DML's, whose subqueries ran before the statement. Every column it reads
     * is bound to {@code input} first, so an unknown column is reported before a type its placeholder would give.
     *
     * @param expression the expression
     * @param input      the schema it reads
     * @param subqueries the conversion of a subquery expression, or null to refuse them
     * @return the compiled expression, or the Err of its conversion, binding or planning
     */
    public Result<PhysicalExpression, ErrorDetails> compileScalar(final Expression expression, final Schema input,
            final Function<Expression, Result<LogicalExpression, ErrorDetails>> subqueries) {
        final var builder = new PhysicalPlanBuilder(catalog, options);
        return new Converter(subqueries).convert(expression).then(converted -> builder.expression(converted, input))
                .then(compiled -> builder.validate(compiled, input).map(_ -> compiled));
    }
}

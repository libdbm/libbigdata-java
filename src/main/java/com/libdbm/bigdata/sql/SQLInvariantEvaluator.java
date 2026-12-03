package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.scan.InvariantEvaluator;
import com.libdbm.bigdata.sql.internal.Catalog;
import com.libdbm.bigdata.sql.internal.planner.PhysicalPlanBuilder;
import com.libdbm.bigdata.sql.internal.planner.QueryPlanner;
import com.libdbm.bigdata.sql.parser.Expression;
import com.libdbm.bigdata.sql.parser.SQLParser;

import java.util.Objects;

/**
 * An {@link InvariantEvaluator} backed by the query engine, so a table's invariant is evaluated with the semantics a
 * query gives it: the same parser, the same expressions and the same three-valued logic, rather than a second
 * implementation that could drift. Immutable and safe to share.
 */
public final class SQLInvariantEvaluator implements InvariantEvaluator {

    /**
     * The table name the predicate is evaluated against: invariants name bare columns, so it only must not clash.
     */
    private static final String RELATION = "delta_invariant_target";

    private final SQLParser parser = new SQLParser();

    /**
     * An evaluator.
     */
    public SQLInvariantEvaluator() {
    }

    /**
     * The type of {@code expression} planned over {@code schema}, or the failure to plan it.
     */
    private static Result<DataType, ErrorDetails> typed(final Expression expression, final Schema schema) {
        final var planner = new QueryPlanner(new Catalog(), EngineOptions.defaults());
        return Malformed.caught(() -> planner.compileScalar(expression, schema)
                .then(compiled -> new PhysicalPlanBuilder(new Catalog(), EngineOptions.defaults())
                        .validate(compiled, schema)
                        .map(_ -> compiled.type())));
    }

    private static ErrorDetails invalid(final String predicate, final String reason, final Object cause) {
        return new ErrorDetails(Kind.INVALID, "Delta invariant \"" + predicate + "\" cannot be evaluated: " + reason,
                cause);
    }

    /**
     * Whether {@code expression} reads only the current row: columns, literals, operators, functions, CASE, CAST and
     * value lists. Anything else is refused.
     */
    private static boolean scalar(final Expression expression) {
        return switch (expression) {
            case Expression.Column _,Expression.Literal _ -> true;
            case Expression.Binary(var left, var _, var right) -> scalar(left) && scalar(right);
            case Expression.Unary(var _, var operand) -> scalar(operand);
            case Expression.Call call -> call.window() == null && (call.filter() == null || scalar(call.filter()))
                    && call.arguments().stream().allMatch(SQLInvariantEvaluator::scalar);
            case Expression.Case choice -> (choice.operand() == null || scalar(choice.operand()))
                    && choice.whens().stream().allMatch(when -> scalar(when.condition()) && scalar(when.result()))
                    && (choice.otherwise() == null || scalar(choice.otherwise()));
            case Expression.In in -> in.select() == null && scalar(in.operand())
                    && in.values().stream().allMatch(SQLInvariantEvaluator::scalar);
            case Expression.Cast cast -> scalar(cast.operand());
            case Expression.Row row -> row.values().stream().allMatch(SQLInvariantEvaluator::scalar);
            case Expression.Exists _,Expression.Subquery _,Expression.Quantified _,Expression.Star _,Expression.QualifiedStar _,Expression.Grouping _,Expression.Columns _,Expression.All _,Expression.Parameter _ -> false;
        };
    }

    /**
     * How many rows of {@code table} make {@code predicate} FALSE. The predicate comes from table metadata, so it is
     * untrusted: it must be one complete expression (it cannot close the parenthesis it is placed in) over the row's
     * own columns, with no subquery, the one way an expression reaches another table or a file. It is counted by
     * {@code SELECT COUNT(*) ... WHERE NOT (predicate)} on a read-only engine of its own: NOT NULL is NULL and WHERE
     * drops it, so an unknown result is not a violation, as the SQL CHECK rule has it.
     *
     * @param table     the rows on their way in
     * @param predicate the SQL boolean expression
     * @return the number of violating rows, or an Err of kind INVALID {@code Delta invariant "p" cannot be evaluated:
     * reason}: for a predicate that does not parse, one that reads more than the row (a subquery, EXISTS), one
     * that is not boolean, and whatever the engine refuses (an aggregate, an unknown column)
     */
    @Override
    public Result<Long, ErrorDetails> violations(final Table table, final String predicate) {
        Objects.requireNonNull(table, "table");
        Objects.requireNonNull(predicate, "predicate");
        final var parsed = parser.expression(predicate);
        if (!(parsed instanceof Ok<Expression, ErrorDetails>(var expression))) {
            return Result.err(invalid(predicate, parsed.error().message(), null));
        }
        if (!scalar(expression)) {
            return Result.err(invalid(predicate, "only column predicates are allowed", null));
        }
        // A CHECK constraint must be boolean, as in standard SQL. The type is that of the predicate planned over the
        // table; a predicate that does not plan is left to the query, which reports why.
        final var planned = typed(expression, table.schema().qualify(RELATION));
        if (planned instanceof Ok<DataType, ErrorDetails>(var type) && type != DataType.BOOLEAN
                && type != DataType.NULL) {
            return Result.err(invalid(predicate, "An invariant must be a boolean expression, not " + type, null));
        }
        final var opened = SQLEngine.open(EngineOptions.builder().readOnly(true).build());
        if (!(opened instanceof Ok<SQLEngine, ErrorDetails>(var engine))) {
            return opened.cast();
        }
        try (engine) {
            engine.register(RELATION, table);
            final var result = engine.execute("SELECT COUNT(*) AS n FROM " + RELATION + " WHERE NOT (" + predicate
                    + ")");
            return switch (result) {
                case Ok<Table, ErrorDetails>(var value) -> Result
                        .ok((Long) value.column("n").value().orElseThrow().value(0));
                // Whatever the engine reports, the invariant itself is what is wrong.
                default -> Result.err(invalid(predicate, result.error().message(), result.error()));
            };
        }
    }
}

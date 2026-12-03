package com.libdbm.bigdata.sql.internal.planner;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.internal.logical.LogicalPlan;
import com.libdbm.bigdata.sql.parser.Relation;
import com.libdbm.bigdata.sql.parser.Statement;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/**
 * WITH RECURSIVE as DuckDB plans it. The body of a recursive CTE that reads its own name is
 * ANCHOR UNION [ALL] STEP, the last set operation the recursive one and those before it the anchor; the step reads
 * the rows the iteration before gave under the CTE's name, as a {@link LogicalPlan.Working} table. The physical plan
 * casts the step's rows to the anchor's types, as DuckDB does ({@code PhysicalPlanBuilder}).
 */
final class Recursion {

    private final LogicalPlanBuilder builder;
    // Numbers the working tables, so no two share a key.
    private int count;

    Recursion(final LogicalPlanBuilder builder) {
        this.builder = builder;
    }

    /**
     * Whether {@code select} reads the table {@code name} anywhere, its subqueries, set operands and WITH included.
     */
    static boolean reads(final Statement.Select select, final String name) {
        final var key = name.toLowerCase(Locale.ROOT);
        final var pending = new ArrayList<Object>();
        pending.add(select);
        while (!pending.isEmpty()) {
            final var node = pending.removeLast();
            if (node instanceof Relation.Named named && !named.file()
                    && named.table().toLowerCase(Locale.ROOT).equals(key)) {
                return true;
            }
            if (node instanceof Statement.Select query) {
                query.ctes().forEach(cte -> pending.add(cte.select()));
            }
            pending.addAll(Constants.parts(node));
        }
        return false;
    }

    /**
     * The plan of {@code cte}, a RECURSIVE one, with the CTEs {@code before} it in scope: empty when its body does
     * not read its own name, which makes it a plain CTE.
     *
     * @param cte     the CTE
     * @param before  the CTEs in scope where it is defined
     * @param working the working tables of the steps being planned, by the CTE's name in lower case
     * @return the plan, empty, or an Err: INVALID for a body that is no recursive query, and the Errs of planning its
     * parts
     */
    Result<Optional<LogicalPlan>, ErrorDetails> plan(final Statement.CTE cte, final List<Statement.CTE> before,
            final Map<String, Table> working) {
        final var body = cte.select();
        if (!reads(body, cte.name())) {
            return Result.ok(Optional.empty());
        }
        final var operations = body.operations();
        final var last = operations.isEmpty() ? null : operations.getLast();
        if (last == null || last.type() != Statement.Operation.Type.UNION
                && last.type() != Statement.Operation.Type.UNION_ALL) {
            return Result.fail(Kind.INVALID, "A recursive CTE is a query UNION [ALL] a query that reads "
                    + cte.name());
        }
        if (!body.orders().isEmpty() || body.limit() != null || body.offset() != null) {
            return Result.fail(Kind.INVALID, "ORDER BY, LIMIT or OFFSET in a recursive query is not allowed");
        }
        final var anchor = new Statement.Select(body.distinct(), body.items(), body.from(), body.where(),
                body.groups(), body.having(), List.of(), null, null, false,
                operations.subList(0, operations.size() - 1), body.ctes(), body.windows(), body.qualify(),
                body.distinctOn());
        if (reads(anchor, cte.name())) {
            return Result.fail(Kind.INVALID, "The first query of recursive CTE " + cte.name() + " cannot read it");
        }
        final var key = cte.name().toLowerCase(Locale.ROOT);
        // The step sees the CTEs before this one, less any of its name (an enclosing WITH's): that name is the
        // working table.
        final var scope = before.stream().filter(other -> !other.name().toLowerCase(Locale.ROOT).equals(key))
                .toList();
        final var first = Malformed.unwrap(builder.within(before, anchor));
        final var fields = LogicalPlanBuilder.fields(first);
        if (cte.columns().size() > fields.size()) {
            return Result.fail(Kind.INVALID, "Recursive CTE " + cte.name() + " has " + fields.size()
                    + " columns, not " + cte.columns().size());
        }
        final var renamed = new ArrayList<Field>(fields.size());
        for (var i = 0; i < fields.size(); i++) {
            final var field = fields.get(i);
            renamed.add(Field.of(i < cte.columns().size() ? cte.columns().get(i) : field.name(), field.type(), true)
                    .withDecimal(field.precision(), field.scale()).withChildren(field.children()));
        }
        final var schema = Malformed.unwrap(Schema.of(renamed));
        final var table = "\u0000recursive" + count++;
        working.put(key, new Table(table, schema));
        final Result<LogicalPlan, ErrorDetails> stepped;
        try {
            stepped = builder.within(scope, last.select());
        } finally {
            working.remove(key);
        }
        if (!(stepped instanceof Ok<LogicalPlan, ErrorDetails>(var next))) {
            return stepped.cast();
        }
        if (LogicalPlanBuilder.fields(next).size() != fields.size()) {
            return Result.fail(Kind.INVALID, "Set operations can only apply to expressions with the same number of "
                    + "result columns");
        }
        return Result.ok(Optional.of(new LogicalPlan.Recursive(first, next, table,
                last.type() == Statement.Operation.Type.UNION, schema)));
    }

    /**
     * The working table a step reads under a recursive CTE's name: its key and its fields.
     */
    record Table(String key, Schema schema) {
    }
}

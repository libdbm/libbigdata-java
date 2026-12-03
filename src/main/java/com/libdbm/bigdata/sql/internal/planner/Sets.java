package com.libdbm.bigdata.sql.internal.planner;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.internal.logical.LogicalExpression;
import com.libdbm.bigdata.sql.internal.logical.LogicalPlan;
import com.libdbm.bigdata.sql.parser.Statement;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Set operations: folding a chain of UNION, INTERSECT and EXCEPT and binding each operation's inputs. Types are not
 * reconciled here: a logical column carries a placeholder type, so the physical builder reconciles on the real ones;
 * only the column counts and the left names belong to this step.
 */
final class Sets {

    private final LogicalPlanBuilder builder;

    /**
     * The set operations of {@code builder}'s queries.
     *
     * @param builder the builder that plans each operand
     */
    Sets(final LogicalPlanBuilder builder) {
        this.builder = builder;
    }

    /**
     * {@code left} and {@code right} each projected onto every name either has, the left's first and then the right's
     * others, matched regardless of case, a NULL where an operand lacks one, as DuckDB's {@code UNION BY NAME}
     * aligns them. A name twice in one operand is INVALID.
     */
    private static Result<List<LogicalPlan>, ErrorDetails> named(final LogicalPlan left, final LogicalPlan right) {
        final var first = Malformed.unwrap(fields(left));
        final var second = Malformed.unwrap(fields(right));
        final var names = new LinkedHashMap<String, String>();
        first.forEach((key, field) -> names.put(key, field.name()));
        second.forEach((key, field) -> names.putIfAbsent(key, field.name()));
        return Result.ok(List.of(aligned(left, first, names), aligned(right, second, names)));
    }

    /**
     * The columns of {@code plan} by their names in lower case, or INVALID for a name it has twice.
     */
    private static Result<Map<String, Field>, ErrorDetails> fields(final LogicalPlan plan) {
        final var out = new LinkedHashMap<String, Field>();
        for (final var field : LogicalPlanBuilder.qualified(plan)) {
            if (out.putIfAbsent(field.name().toLowerCase(Locale.ROOT), field) != null) {
                return Result.fail(Kind.INVALID, "UNION BY NAME: the name " + field.name() + " is twice in one "
                        + "branch");
            }
        }
        return Result.ok(out);
    }

    /**
     * {@code plan} projected onto {@code names}, each its column of {@code fields} or NULL where it has none.
     */
    private static LogicalPlan aligned(final LogicalPlan plan, final Map<String, Field> fields,
            final Map<String, String> names) {
        final var expressions = new ArrayList<LogicalExpression>(names.size());
        for (final var key : names.keySet()) {
            final var field = fields.get(key);
            expressions.add(field == null ? new LogicalExpression.Literal(null, DataType.NULL)
                    : new LogicalExpression.Column(field.name(), field.qualifier(), field.type(), field.nullable()));
        }
        return new LogicalPlan.Projection(plan, expressions, List.copyOf(names.values()));
    }

    /**
     * The UNION run {@code branches} as one plan, deduplicated up to index {@code last}.
     */
    private static Result<LogicalPlan, ErrorDetails> collapse(final List<LogicalPlan> branches, final int last) {
        if (branches.size() == 1) {
            return Result.ok(branches.getFirst());
        }
        if (last < 0) {
            return union(branches);
        }
        final var head = union(branches.subList(0, last + 1))
                .map(value -> (LogicalPlan) new LogicalPlan.Distinct(value));
        if (last == branches.size() - 1 || !(head instanceof Ok<LogicalPlan, ErrorDetails>(var value))) {
            return head;
        }
        final var inputs = new ArrayList<LogicalPlan>();
        inputs.add(value);
        inputs.addAll(branches.subList(last + 1, branches.size()));
        return union(inputs);
    }

    /**
     * {@code branches} as one UNION ALL, each after the first named as the first.
     */
    private static Result<LogicalPlan, ErrorDetails> union(final List<LogicalPlan> branches) {
        final var fields = LogicalPlanBuilder.fields(branches.getFirst());
        final var inputs = new ArrayList<LogicalPlan>(branches.size());
        inputs.add(branches.getFirst());
        for (final var branch : branches.subList(1, branches.size())) {
            final var value = Malformed.unwrap(renamed(fields, branch));
            inputs.add(value);
        }
        return Result.ok(new LogicalPlan.Union(inputs));
    }

    /**
     * INTERSECT or EXCEPT of {@code left} and {@code right}, with ALL when {@code all}.
     */
    private static Result<LogicalPlan, ErrorDetails> bind(final LogicalPlan left, final LogicalPlan right,
            final LogicalPlan.Operation.Type type, final boolean all) {
        return renamed(LogicalPlanBuilder.fields(left), right)
                .map(value -> new LogicalPlan.Operation(left, value, type, all));
    }

    /**
     * {@code input} with the column names of {@code first}, as SQL names a set operation's columns after its left
     * input. {@code input} itself when the names already match.
     */
    private static Result<LogicalPlan, ErrorDetails> renamed(final List<Field> first, final LogicalPlan input) {
        final var fields = LogicalPlanBuilder.qualified(input);
        if (first.size() != fields.size()) {
            return Result.fail(Kind.SCHEMA, "Set operation branches have different column counts (" + first.size()
                    + " vs " + fields.size() + ")");
        }
        var same = true;
        for (var i = 0; i < fields.size(); i++) {
            same &= first.get(i).name().equals(fields.get(i).name());
        }
        if (same) {
            return Result.ok(input);
        }
        final var expressions = new ArrayList<LogicalExpression>(fields.size());
        final var names = new ArrayList<String>(fields.size());
        for (var i = 0; i < fields.size(); i++) {
            final var field = fields.get(i);
            expressions.add(new LogicalExpression.Column(field.name(), field.qualifier(), field.type(),
                    field.nullable()));
            names.add(first.get(i).name());
        }
        return Result.ok(new LogicalPlan.Projection(input, expressions, names));
    }

    /**
     * {@code operations} folded onto {@code base}. INTERSECT binds tighter than UNION and EXCEPT, and both are
     * left-associative, so {@code A UNION B INTERSECT C} is {@code A UNION (B INTERSECT C)} and
     * {@code A EXCEPT B EXCEPT C} is {@code (A EXCEPT B) EXCEPT C}. A run of UNION and UNION ALL gathers into one
     * {@link LogicalPlan.Union}, deduplicated once up to its last distinct UNION:
     * {@code a UNION ALL b UNION c UNION ALL d} is {@code Union[Distinct(Union[a, b, c]), d]}. INTERSECT ALL and EXCEPT
     * ALL bind as INTERSECT and EXCEPT do. An operand is planned whole, so a parenthesized one keeps its own
     * operations, ORDER BY and LIMIT. {@code UNION [ALL] BY NAME} folds what is before it first, then unions it with
     * its right operand (and the INTERSECTs that bind to that) by name ({@link #named}).
     *
     * @param base       the plan of the first operand
     * @param operations the operations after it, in order
     * @return the plan, or an Err as planning an operand gives, of kind SCHEMA for operands of different column
     * counts, or INVALID for a name twice in one operand of BY NAME
     */
    Result<LogicalPlan, ErrorDetails> fold(final LogicalPlan base, final List<Statement.Operation> operations) {
        var index = 0;
        while (index < operations.size() && !operations.get(index).byName()) {
            index++;
        }
        if (index < operations.size()) {
            final var left = Malformed.unwrap(fold(base, operations.subList(0, index)));
            final var first = Malformed.unwrap(builder.select(operations.get(index).select()));
            var right = first;
            var end = index + 1;
            while (end < operations.size() && !operations.get(end).byName()
                    && (operations.get(end).type() == Statement.Operation.Type.INTERSECT
                            || operations.get(end).type() == Statement.Operation.Type.INTERSECT_ALL)) {
                final var all = operations.get(end).type() == Statement.Operation.Type.INTERSECT_ALL;
                final var term = right;
                final var value = Malformed
                        .unwrap(builder.select(operations.get(end).select()).then(other -> bind(term, other,
                                LogicalPlan.Operation.Type.INTERSECT, all)));
                right = value;
                end++;
            }
            final var branches = Malformed.unwrap(named(left, right));
            final var union = new LogicalPlan.Union(branches);
            return fold(operations.get(index).type() == Statement.Operation.Type.UNION_ALL ? union
                    : new LogicalPlan.Distinct(union), operations.subList(end, operations.size()));
        }
        var term = base;
        final var terms = new ArrayList<LogicalPlan>();
        final var kinds = new ArrayList<Statement.Operation.Type>();
        for (final var operation : operations) {
            final var right = Malformed.unwrap(builder.select(operation.select()));
            final var type = operation.type();
            if (type == Statement.Operation.Type.INTERSECT || type == Statement.Operation.Type.INTERSECT_ALL) {
                final var value = Malformed.unwrap(bind(term, right, LogicalPlan.Operation.Type.INTERSECT,
                        type == Statement.Operation.Type.INTERSECT_ALL));
                term = value;
            } else {
                terms.add(term);
                kinds.add(type);
                term = right;
            }
        }
        terms.add(term);
        var run = new ArrayList<LogicalPlan>(List.of(terms.getFirst()));
        var last = -1; // the index in run of the last distinct UNION's operand
        for (var i = 0; i < kinds.size(); i++) {
            final var kind = kinds.get(i);
            if (kind == Statement.Operation.Type.UNION || kind == Statement.Operation.Type.UNION_ALL) {
                run.add(terms.get(i + 1));
                if (kind == Statement.Operation.Type.UNION) {
                    last = run.size() - 1;
                }
                continue;
            }
            final var right = terms.get(i + 1);
            final var all = kind == Statement.Operation.Type.EXCEPT_ALL;
            final var value = Malformed.unwrap(collapse(run, last)
                    .then(left -> bind(left, right, LogicalPlan.Operation.Type.EXCEPT, all)));
            run = new ArrayList<>(List.of(value));
            last = -1;
        }
        return collapse(run, last);
    }
}

package com.libdbm.bigdata.dataframe.internal;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.sql.internal.Catalog;
import com.libdbm.bigdata.sql.internal.Kernels;
import com.libdbm.bigdata.sql.internal.logical.LogicalExpression;
import com.libdbm.bigdata.sql.internal.logical.LogicalPlan;
import com.libdbm.bigdata.sql.internal.planner.Converter;
import com.libdbm.bigdata.sql.internal.planner.LogicalPlanBuilder;
import com.libdbm.bigdata.sql.parser.SQLParser;

import java.util.ArrayList;
import java.util.List;

/**
 * How a DataFrame operation names the columns of its input. A name is taken as a result reports it, so after a join
 * {@code name} is the first side's {@code name} and {@code name_1} the next one's.
 */
public final class Columns {

    private Columns() {
    }

    /**
     * A logical reference to {@code field}, under its qualifier when it has one.
     *
     * @param field the field
     * @return the reference
     */
    public static LogicalExpression.Column logical(final Field field) {
        return new LogicalExpression.Column(field.name(), field.qualifier(), field.type(), field.nullable());
    }

    /**
     * The names {@code schema}'s fields are reported under, in a result and in a frame's columns: a name more than
     * one field has is numbered from its second, {@code name_1}.
     *
     * @param schema the schema, its fields still qualified by side
     * @return the names, in field order, or an Err as {@link Kernels#number} gives
     */
    public static Result<List<String>, ErrorDetails> names(final Schema schema) {
        return Kernels.number(Table.empty("names", schema)).map(table -> table.schema().names());
    }

    /**
     * The index of the field of {@code schema} that {@code name} refers to, or -1 when there is none. {@code name} is a
     * name as {@link #names} reports it, so {@code name_1} is the second field named {@code name}, and a field named
     * {@code a.b} is {@code a.b}.
     *
     * @param schema the schema, its fields still qualified by side
     * @param name   the name as reported
     * @return the index or -1, or an Err of kind INVALID for a bare name more than one side has, naming the
     * qualified choices
     */
    public static Result<Integer, ErrorDetails> find(final Schema schema, final String name) {
        return names(schema).then(names -> {
            final var at = names.indexOf(name);
            if (at >= 0) {
                return Result.ok(at);
            }
            final var choices = new ArrayList<String>();
            for (var i = 0; i < names.size(); i++) {
                if (schema.fields().get(i).name().equals(name)) {
                    choices.add(names.get(i));
                }
            }
            if (choices.isEmpty()) {
                return Result.ok(-1);
            }
            final var rest = String.join(", ", choices.subList(0, choices.size() - 1));
            return Result.fail(Kind.INVALID, "Ambiguous column \"" + name + "\": use " + rest + " or "
                    + choices.getLast());
        });
    }

    /**
     * The index of the field of {@code schema} that {@code name} refers to, resolved by {@link #find}; an unknown
     * name is an error, as it is to {@code select}.
     *
     * @param schema the schema, its fields still qualified by side
     * @param name   the name as reported
     * @return the index, or an Err of kind INVALID {@code Unknown column: name}, or as {@link #find} gives
     */
    public static Result<Integer, ErrorDetails> known(final Schema schema, final String name) {
        return find(schema, name).then(at -> at < 0
                ? Result.fail(Kind.INVALID, "Unknown column: " + name)
                : Result.ok(at));
    }

    /**
     * A logical reference to {@code name} in {@code schema}, resolved by {@link #find}; an unresolved reference when
     * there is none, which fails when the plan is lowered.
     *
     * @param schema the schema, its fields still qualified by side
     * @param name   the name as reported
     * @return the reference, or an Err as {@link #find} gives
     */
    public static Result<LogicalExpression, ErrorDetails> named(final Schema schema, final String name) {
        return find(schema, name).map(at -> at < 0
                ? new LogicalExpression.Column(name, null, DataType.STRING, true)
                : logical(schema.fields().get(at)));
    }

    /**
     * {@code text}, a SQL scalar expression over {@code schema}, as a logical expression whose columns are bound when
     * the plan is lowered. An unquoted name matches a field in any case, through the pass SQL takes; a quoted one
     * matches exactly.
     *
     * @param text   the expression's text
     * @param schema the fields the expression may name
     * @return the expression, or an Err as {@link SQLParser#expression} and {@link Converter#convert} give (INVALID
     * for a malformed expression or a name that matches fields differing only in case, UNSUPPORTED for a
     * subquery)
     */
    public static Result<LogicalExpression, ErrorDetails> parse(final String text, final Schema schema) {
        return new SQLParser().expression(text)
                .then(parsed -> new LogicalPlanBuilder(new Catalog()).canonical(parsed, schema.fields()))
                .then(new Converter()::convert);
    }

    /**
     * The schema of {@code plan}. A projection whose aliases repeat a name has none, which
     * {@link LogicalPlan#schema} reports by throwing: here it is an Err, as the physical builder reports it.
     *
     * @param plan the plan
     * @return the schema, or an Err of kind INVALID {@code Duplicate field name: x}
     */
    public static Result<Schema, ErrorDetails> schema(final LogicalPlan plan) {
        try {
            return Result.ok(plan.schema());
        } catch (final IllegalArgumentException duplicate) {
            return Result.fail(Kind.INVALID, duplicate.getMessage());
        }
    }
}

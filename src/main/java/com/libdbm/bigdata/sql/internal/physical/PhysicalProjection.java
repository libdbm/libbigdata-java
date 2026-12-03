package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.core.internal.Profile;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.Deadline;
import com.libdbm.bigdata.sql.internal.Kernels;
import com.libdbm.bigdata.sql.internal.Narrowing;
import com.libdbm.bigdata.sql.internal.Operator;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;
import com.libdbm.bigdata.sql.internal.expression.PhysicalColumnExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalExpression;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * The SELECT list over the input. Every output column is nullable, and carries its expression's decimal precision and
 * scale and nested children.
 *
 * @param input       the rows
 * @param expressions one expression per output column
 * @param aliases     the output names, one per expression, all distinct
 */
public record PhysicalProjection(PhysicalPlan input, List<PhysicalExpression> expressions, List<String> aliases)
        implements
            PhysicalPlan {

    /**
     * Checks the components. Throws {@link IllegalArgumentException} when the lists differ in length or two
     * aliases are equal.
     *
     * @param input       the rows
     * @param expressions the expressions
     * @param aliases     the output names
     */
    public PhysicalProjection {
        Objects.requireNonNull(input, "input");
        expressions = List.copyOf(expressions);
        aliases = List.copyOf(aliases);
        new Schema(fields(expressions, aliases));
    }

    /**
     * The output fields of {@code expressions} under {@code aliases}, for the builder to check before it builds a
     * projection.
     *
     * @param expressions the expressions
     * @param aliases     the output names, one per expression
     * @return one field per expression
     */
    public static List<Field> fields(final List<PhysicalExpression> expressions, final List<String> aliases) {
        if (expressions.size() != aliases.size()) {
            throw new IllegalArgumentException("One alias per expression");
        }
        final var fields = new ArrayList<Field>(expressions.size());
        for (var i = 0; i < expressions.size(); i++) {
            final var expression = expressions.get(i);
            fields.add(Field.of(aliases.get(i), expression.type(), true)
                    .withDecimal(expression.precision(), expression.scale())
                    .withChildren(expression.children()));
        }
        return fields;
    }

    @Override
    public Schema schema() {
        return new Schema(fields(expressions, aliases));
    }

    @Override
    public OptionalLong estimate() {
        return input.estimate();
    }

    @Override
    public Profile profile(final int column) {
        if (!(expressions.get(column) instanceof PhysicalColumnExpression reference)) {
            return Profile.NONE;
        }
        final var resolved = input.schema().resolve(reference.name(), reference.qualifier(), false);
        return resolved instanceof Ok<Integer, ErrorDetails>(var index) && index >= 0 ? input.profile(index)
                : Profile.NONE;
    }

    @Override
    public Operator execute() {
        return new Projector(input.execute(), expressions, aliases, schema());
    }

    /**
     * The projection's iterator: each expression over each batch, renamed to its alias.
     */
    private record Projector(Operator input, List<PhysicalExpression> expressions, List<String> aliases,
            Schema schema) implements Operator {

        @Override
        public boolean narrows(final int column) {
            final var source = source(column);
            return source >= 0 && input.narrows(source);
        }

        @Override
        public boolean narrow(final int column, final Narrowing narrowing) {
            final var source = source(column);
            return source >= 0 && input.narrow(source, narrowing);
        }

        /**
         * The input column output {@code column} reads as it is, or -1 when it is computed.
         */
        private int source(final int column) {
            if (!(expressions.get(column) instanceof PhysicalColumnExpression reference)) {
                return -1;
            }
            final var resolved = input.schema().resolve(reference.name(), reference.qualifier(), false);
            return resolved instanceof Ok<Integer, ErrorDetails>(var index) ? index : -1;
        }

        @Override
        public Result<Optional<Batch>, ErrorDetails> next() {
            final var checked = Deadline.check();
            if (!(checked instanceof Ok<Void, ErrorDetails>)) {
                return checked.cast();
            }
            final var pulled = input.next();
            if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next)) || next.isEmpty()) {
                return pulled;
            }
            // A filter's selection: only the columns the expressions read are gathered, before any is evaluated.
            final var selection = next.get().selection();
            final Result<Batch, ErrorDetails> subset = selection == null ? Result.ok(next.get())
                    : PhysicalExpression.subset(next.get(), selection, expressions);
            if (!(subset instanceof Ok<Batch, ErrorDetails>(var batch))) {
                return subset.cast();
            }
            final var columns = new ArrayList<Column>(expressions.size());
            for (var i = 0; i < expressions.size(); i++) {
                final var column = Malformed.unwrap(expressions.get(i).column(batch));
                columns.add(Kernels.rename(column, aliases.get(i)));
            }
            return Result.ok(Optional.of(new Batch(columns, schema, batch.rows())));
        }

        @Override
        public void close() {
            input.close();
        }
    }
}

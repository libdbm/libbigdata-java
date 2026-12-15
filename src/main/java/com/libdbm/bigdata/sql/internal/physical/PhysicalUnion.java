package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.Deadline;
import com.libdbm.bigdata.sql.internal.Kernels;
import com.libdbm.bigdata.sql.internal.Operator;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;
import com.libdbm.bigdata.sql.internal.Runner.Scope;
import com.libdbm.bigdata.sql.internal.expression.PhysicalCastExpression;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * UNION ALL of any number of inputs, read one after another. Each batch is aligned to the reconciled {@code schema}
 * ({@link #align}) and passed on, so the plan stays one level deep however many branches the query has, and only one
 * input is open at a time.
 *
 * @param inputs the inputs, in order, at least one
 * @param schema the output schema, reconciled from every input's schema
 */
public record PhysicalUnion(List<PhysicalPlan> inputs, Schema schema) implements PhysicalPlan {

    /**
     * Copies the inputs. Throws {@link IllegalArgumentException} for none.
     *
     * @param inputs the inputs
     * @param schema the output schema
     */
    public PhysicalUnion {
        inputs = List.copyOf(inputs);
        if (inputs.isEmpty()) {
            throw new IllegalArgumentException("A union needs an input");
        }
        Objects.requireNonNull(schema, "schema");
    }

    /**
     * {@code batch}, from an input with schema {@code source}, aligned to the reconciled {@code target}: each
     * column cast to the common type, a decimal restated from its source scale to the target's, and the target's
     * names given.
     *
     * @param batch  the input's rows
     * @param source the input's schema, which holds the scales the batch's decimals are at
     * @param target the output schema
     * @return the aligned batch, or an Err of kind INVALID for a value the common type cannot hold exactly
     */
    static Result<Batch, ErrorDetails> align(final Batch batch, final Schema source, final Schema target) {
        final var columns = new ArrayList<Column>(target.size());
        for (var i = 0; i < target.size(); i++) {
            final var column = Malformed.unwrap(align(batch.columns().get(i), source.get(i), target.get(i)));
            columns.add(column);
        }
        return Result.ok(new Batch(columns, target, batch.rows()));
    }

    /**
     * {@code column} as field {@code to}. A nested value converts part by part to the target's shape. A decimal or
     * integer restates to a decimal target at the target's scale, so 5 and 5.00 are one value and 5 and 0.05 two; anything else casts to the target type.
     *
     * @param column the column
     * @param from   its field
     * @param to     the field it becomes
     * @return the column as {@code to}, or an Err of kind INVALID for a value the target cannot hold exactly
     */
    static Result<Column, ErrorDetails> align(final Column column, final Field from, final Field to) {
        // A nested value converts part by part to the reconciled shape.
        if (to.type().nested() && from.type() == to.type() && !from.children().equals(to.children())) {
            final var values = new ArrayList<Object>(column.size());
            for (var i = 0; i < column.size(); i++) {
                final var value = PhysicalCastExpression.convert(column.value(i), from, to);
                if (!value.ok()) {
                    return value.cast();
                }
                values.add(value.value());
            }
            return Column.of(Field.of(to.name(), to.type(), column.nullable()), values);
        }
        if (to.type() == DataType.DECIMAL && to.scale() != null) {
            final Integer scale = from.type() == DataType.DECIMAL ? from.scale() : from.type().integer() ? 0 : null;
            if (scale != null) {
                final var cast = from.type() == DataType.DECIMAL ? Result.<Column, ErrorDetails>ok(column)
                        : column.cast(DataType.DECIMAL);
                return cast.map(value -> Kernels.rename(scale.equals(to.scale()) ? value
                        : value.rescale(scale, to.scale()), to.name()));
            }
        }
        // A decimal beside a float is the float (standard SQL): its unscaled values read at its scale.
        if (from.type() == DataType.DECIMAL && to.type().floating()) {
            final var scale = from.scale() == null ? 0 : from.scale();
            final var values = new ArrayList<Double>(column.size());
            for (var i = 0; i < column.size(); i++) {
                values.add(column.isNull(i) ? null : Kernels.toDouble((BigInteger) column.value(i), scale));
            }
            return FloatColumn.of(to.name(), to.type(), values, column.nullable()).map(Column.class::cast);
        }
        // A date beside a timestamp is the timestamp at its midnight: both hold the instant.
        if (from.type() == DataType.DATE && to.type() == DataType.TIMESTAMP) {
            return Column.of(Field.of(to.name(), to.type(), column.nullable()), column.values());
        }
        return column.cast(to.type()).map(value -> Kernels.rename(value, to.name()));
    }

    @Override
    public OptionalLong estimate() {
        return OptionalLong.empty();
    }

    @Override
    public Operator execute() {
        return new Unioner(this);
    }

    /**
     * The union's iterator: opens each input only once the one before it is exhausted, under the spill session
     * and the memory budget in force when the union was built, as a stream reads its batches outside them.
     */
    private static final class Unioner implements Operator {

        private final PhysicalUnion plan;
        private final Scope scope = Scope.current();
        private Operator current;
        private int index;

        Unioner(final PhysicalUnion plan) {
            this.plan = plan;
        }

        @Override
        public Schema schema() {
            return plan.schema();
        }

        @Override
        public Result<Optional<Batch>, ErrorDetails> next() {
            while (index < plan.inputs().size()) {
                final var checked = Deadline.check();
                if (!(checked instanceof Ok<Void, ErrorDetails>)) {
                    return checked.cast();
                }
                final var input = plan.inputs().get(index);
                if (current == null) {
                    current = scope.run(input::execute);
                }
                final var next = Malformed.unwrap(current.next());
                if (next.isPresent()) {
                    // A union passes on the rows it reads, so the output cap does not hold it.
                    return align(next.get(), input.schema(), plan.schema()).map(Optional::of);
                }
                current.close();
                current = null;
                index++;
            }
            return Result.ok(Optional.empty());
        }

        @Override
        public void close() {
            final var open = current;
            current = null;
            index = plan.inputs().size();
            if (open != null) {
                open.close();
            }
        }
    }
}

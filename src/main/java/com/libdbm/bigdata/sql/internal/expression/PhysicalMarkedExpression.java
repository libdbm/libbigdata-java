package com.libdbm.bigdata.sql.internal.expression;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.BoolMask;
import com.libdbm.bigdata.sql.internal.Kernels;
import com.libdbm.bigdata.sql.internal.Operator;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;
import com.libdbm.bigdata.sql.internal.Runner.Scope;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.LongStream;

/**
 * An expression read over each batch after {@link #plan} has added to its rows the marks and scalar subquery values it
 * reads: the subqueries of an outer, semi or anti join's ON condition that read both sides, decided for each pair
 * before the join decides which rows match. The plan's leaf, {@link #input}, gives it the batch, each row numbered by
 * an {@link #INDEX} column, so the rows the mark and scalar joins give back in their own order (a spilled join
 * partitions them) are read in the batch's. The joins keep their caps, their spill and the deadline, as anywhere else;
 * they run again for each batch, under the spill session and the memory budget in force when the expression was
 * planned, as a stream reads its batches outside them.
 *
 * @param plan       the mark and scalar joins over the batch
 * @param input      the plan's leaf, which reads the batch
 * @param expression the expression, over the plan's rows
 * @param scope      the spill session and memory budget the joins are opened and read under
 */
public record PhysicalMarkedExpression(PhysicalPlan plan, Input input, PhysicalExpression expression, Scope scope)
        implements
            PhysicalExpression {

    /**
     * The name of the column numbering a batch's rows: it starts with a NUL, so no SQL text can write it.
     */
    public static final String INDEX = "\u0000row";

    /**
     * Checks the components.
     *
     * @param plan       the joins over the batch
     * @param input      the plan's leaf
     * @param expression the expression
     * @param scope      the session and budget
     */
    public PhysicalMarkedExpression {
        Objects.requireNonNull(plan, "plan");
        Objects.requireNonNull(input, "input");
        Objects.requireNonNull(expression, "expression");
        Objects.requireNonNull(scope, "scope");
    }

    /**
     * {@code out}'s rows in the order of their {@link #INDEX}, each of the {@code count} rows once, as the mark and
     * scalar joins give every row of their left side once. Throws {@link IllegalStateException} otherwise, a planning
     * bug.
     */
    private static Result<Batch, ErrorDetails> ordered(final Batch out, final int count) {
        final var fields = out.schema().fields();
        var at = -1;
        for (var i = 0; i < fields.size(); i++) {
            if (fields.get(i).name().equals(INDEX)) {
                at = i;
            }
        }
        if (at < 0 || out.rows() != count) {
            throw new IllegalStateException("The joins of a condition gave " + out.rows() + " rows for " + count);
        }
        final var positions = new int[count];
        final var numbers = out.columns().get(at);
        for (var i = 0; i < count; i++) {
            positions[((Number) numbers.value(i)).intValue()] = i;
        }
        final var columns = new ArrayList<Column>(out.columns().size());
        for (final var column : out.columns()) {
            columns.add(Kernels.gather(column, positions));
        }
        return Result.ok(new Batch(columns, out.schema(), count));
    }

    @Override
    public DataType type() {
        return expression.type();
    }

    @Override
    public Integer precision() {
        return expression.precision();
    }

    @Override
    public Integer scale() {
        return expression.scale();
    }

    /**
     * The plan reads the batch's columns by name: which, it cannot say.
     */
    @Override
    public Optional<Set<PhysicalColumnExpression>> references() {
        return Optional.empty();
    }

    @Override
    public Result<Column, ErrorDetails> column(final Batch batch) {
        return rows(batch).then(expression::column);
    }

    @Override
    public Result<BoolMask, ErrorDetails> mask(final Batch batch) {
        return rows(batch).then(expression::mask);
    }

    /**
     * {@code batch}'s rows with what the plan adds, in the batch's order. One evaluation at a time holds the leaf.
     */
    private Result<Batch, ErrorDetails> rows(final Batch batch) {
        final var index = Malformed
                .unwrap(IntegerColumn.of(INDEX, DataType.INT64, LongStream.range(0, batch.rows()).boxed()
                        .toList(), false));
        final var columns = new ArrayList<Column>(batch.columns());
        columns.add(index);
        synchronized (input.batch()) {
            input.batch().set(new Batch(columns, input.schema(), batch.rows()));
            try {
                return scope.run(this::run).then(out -> ordered(out, batch.rows()));
            } finally {
                input.batch().set(null);
            }
        }
    }

    /**
     * The plan's rows as one batch, its operators closed.
     */
    private Result<Batch, ErrorDetails> run() {
        final var batches = new ArrayList<Batch>();
        try (var operator = plan.execute()) {
            while (true) {
                final var next = Malformed.unwrap(operator.next());
                if (next.isEmpty()) {
                    break;
                }
                batches.add(next.get());
            }
        }
        if (batches.isEmpty()) {
            return Result.ok(new Batch(Columns.empty(plan.schema()), plan.schema(), 0));
        }
        return Batch.concat(batches, batches.getFirst().schema());
    }

    /**
     * The leaf of a {@link PhysicalMarkedExpression}'s plan: the batch the expression is evaluated over, set for each
     * evaluation.
     *
     * @param schema the batch's fields, then {@link #INDEX}
     * @param batch  the batch of the evaluation under way, or null between them
     */
    public record Input(Schema schema, AtomicReference<Batch> batch) implements PhysicalPlan {

        /**
         * Checks the components.
         *
         * @param schema the fields
         * @param batch  the batch holder
         */
        public Input {
            Objects.requireNonNull(schema, "schema");
            Objects.requireNonNull(batch, "batch");
        }

        /**
         * A leaf of the fields {@code fields} and {@link #INDEX}, holding no batch yet.
         *
         * @param fields the fields of the rows the expression is evaluated over
         * @return the leaf
         */
        public static Input of(final List<Field> fields) {
            final var all = new ArrayList<>(fields);
            all.add(Field.of(INDEX, DataType.INT64, false));
            return new Input(new Schema(all), new AtomicReference<>());
        }

        @Override
        public Operator execute() {
            final var given = batch.get();
            return new Operator() {
                private boolean done;

                @Override
                public Schema schema() {
                    return schema;
                }

                @Override
                public Result<Optional<Batch>, ErrorDetails> next() {
                    if (done || given == null) {
                        return Result.ok(Optional.empty());
                    }
                    done = true;
                    return Result.ok(Optional.of(given));
                }

                @Override
                public void close() {
                    // The batch belongs to the evaluation.
                }
            };
        }

        @Override
        public OptionalLong estimate() {
            final var given = batch.get();
            return given == null ? OptionalLong.empty() : OptionalLong.of(given.rows());
        }
    }
}

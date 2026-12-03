package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.core.internal.Profile;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.Deadline;
import com.libdbm.bigdata.sql.internal.Narrowing;
import com.libdbm.bigdata.sql.internal.Operator;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;
import com.libdbm.bigdata.sql.internal.Selectivity;
import com.libdbm.bigdata.sql.internal.expression.PhysicalExpression;

import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * The rows of the input for which the predicate is TRUE. A row whose predicate is FALSE or NULL is dropped.
 *
 * @param input     the rows
 * @param predicate the condition, a boolean or NULL expression
 * @param selective whether the parent reads a selection: the rows kept are passed as the input's columns with
 *                  {@link Batch#selection}, not gathered
 */
public record PhysicalFilter(PhysicalPlan input, PhysicalExpression predicate, boolean selective)
        implements
            PhysicalPlan {

    /**
     * Checks the components.
     *
     * @param input     the rows
     * @param predicate the condition
     * @param selective whether the parent reads a selection
     */
    public PhysicalFilter {
        Objects.requireNonNull(input, "input");
        Objects.requireNonNull(predicate, "predicate");
    }

    /**
     * A filter that gathers the rows it keeps.
     *
     * @param input     the rows
     * @param predicate the condition
     */
    public PhysicalFilter(final PhysicalPlan input, final PhysicalExpression predicate) {
        this(input, predicate, false);
    }

    /**
     * This filter passing a selection to its parent, which reads one.
     *
     * @return the selective filter
     */
    public PhysicalFilter selecting() {
        return new PhysicalFilter(input, predicate, true);
    }

    @Override
    public Schema schema() {
        return input.schema();
    }

    /**
     * The input's estimate at an assumed 30% selectivity.
     */
    @Override
    public OptionalLong estimate() {
        final var rows = input.estimate();
        return rows.isPresent() ? OptionalLong.of(Math.round(rows.getAsLong() * Selectivity.of(predicate, input)))
                : OptionalLong.empty();
    }

    @Override
    public Profile profile(final int column) {
        return input.profile(column).within(estimate());
    }

    @Override
    public Operator execute() {
        return new Filterer(input.execute(), predicate, selective);
    }

    /**
     * The filter's iterator: the predicate's mask over each batch, then a gather of the kept rows.
     */
    private record Filterer(Operator input, PhysicalExpression predicate, boolean selective) implements Operator {

        private Filterer(final Operator input, final PhysicalExpression predicate, final boolean selective) {
            this.input = input;
            this.predicate = predicate;
            this.selective = selective;
            Choice.note("filter", selective, selective ? "passes a selection" : "gathers the rows it keeps");
        }

        @Override
        public Schema schema() {
            return input.schema();
        }

        @Override
        public boolean narrows(final int column) {
            return input.narrows(column);
        }

        @Override
        public boolean narrow(final int column, final Narrowing narrowing) {
            return input.narrow(column, narrowing);
        }

        @Override
        public Result<Optional<Batch>, ErrorDetails> next() {
            final var checked = Deadline.check();
            if (!(checked instanceof Ok<Void, ErrorDetails>)) {
                return checked.cast();
            }
            while (true) {
                final var pulled = input.next();
                if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next)) || next.isEmpty()) {
                    return pulled;
                }
                final var batch = next.get();
                final var mask = Malformed.unwrap(predicate.mask(batch));
                final var selected = mask.selected();
                if (selected.length == batch.rows()) {
                    return pulled; // every row passes: no copy
                }
                if (selected.length > 0) {
                    return Result.ok(Optional.of(selective ? new Batch(batch.columns(), batch.schema(), batch.rows(),
                            selected) : batch.gather(selected)));
                }
                // No row passed: read the next batch.
            }
        }

        @Override
        public void close() {
            input.close();
        }
    }
}

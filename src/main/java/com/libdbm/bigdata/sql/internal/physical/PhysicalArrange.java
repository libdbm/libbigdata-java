package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Profile;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.Narrowing;
import com.libdbm.bigdata.sql.internal.Operator;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * Its input's columns in another order, each as it is, qualifier and all: how reordered joins give their columns in the
 * order the query wrote them.
 *
 * @param input   the input
 * @param columns for each output column, the input column it is
 */
public record PhysicalArrange(PhysicalPlan input, List<Integer> columns) implements PhysicalPlan {

    /**
     * Checks the input and copies the columns.
     *
     * @param input   the input
     * @param columns the input column of each output column
     */
    public PhysicalArrange {
        Objects.requireNonNull(input, "input");
        columns = List.copyOf(columns);
    }

    @Override
    public Schema schema() {
        final var fields = input.schema().fields();
        final var out = new ArrayList<Field>(columns.size());
        for (final int column : columns) {
            out.add(fields.get(column));
        }
        return new Schema(out, input.schema().metadata());
    }

    @Override
    public OptionalLong estimate() {
        return input.estimate();
    }

    @Override
    public Profile profile(final int column) {
        return input.profile(columns.get(column));
    }

    @Override
    public Operator execute() {
        return new Arranger(input.execute(), schema(), columns);
    }

    /**
     * Each batch of the input with its columns arranged.
     */
    private record Arranger(Operator input, Schema schema, List<Integer> columns) implements Operator {

        @Override
        public Result<Optional<Batch>, ErrorDetails> next() {
            return input.next().map(next -> next.map(batch -> {
                final var out = new ArrayList<Column>(columns.size());
                for (final int column : columns) {
                    out.add(batch.columns().get(column));
                }
                return new Batch(out, schema, batch.rows(), batch.selection());
            }));
        }

        @Override
        public boolean narrows(final int column) {
            return input.narrows(columns.get(column));
        }

        @Override
        public boolean narrow(final int column, final Narrowing narrowing) {
            return input.narrow(columns.get(column), narrowing);
        }

        @Override
        public void close() {
            input.close();
        }
    }
}

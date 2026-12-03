package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Profile;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.Deadline;
import com.libdbm.bigdata.sql.internal.Kernels;
import com.libdbm.bigdata.sql.internal.Narrowing;
import com.libdbm.bigdata.sql.internal.Operator;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * The input's rows with its columns qualified by one alias, as a scan's alias qualifies a table's. It gives a derived
 * relation a scope of its own, so the outer query can address {@code alias.col}, a repeated name numbered
 * ({@link Schema#scope(List, String)}).
 *
 * @param input the rows
 * @param alias the qualifier
 * @param keep  true to leave a column that already has a qualifier as it is (a DataFrame join side that holds an
 *              earlier join), numbering nothing
 */
public record PhysicalAlias(PhysicalPlan input, String alias, boolean keep) implements PhysicalPlan {

    /**
     * Checks the components.
     *
     * @param input the rows
     * @param alias the qualifier
     * @param keep  true to keep existing qualifiers
     */
    public PhysicalAlias {
        Objects.requireNonNull(input, "input");
        Objects.requireNonNull(alias, "alias");
    }

    @Override
    public Schema schema() {
        final var schema = input.schema();
        if (!keep) {
            return schema.scope(alias);
        }
        return new Schema(schema.fields().stream()
                .map(field -> field.qualifier() == null ? field.withQualifier(alias) : field).toList(),
                schema.metadata());
    }

    @Override
    public OptionalLong estimate() {
        return input.estimate();
    }

    @Override
    public Operator execute() {
        return new Aliaser(input.execute(), schema());
    }

    @Override
    public Profile profile(final int column) {
        return input.profile(column);
    }

    /**
     * The alias's iterator: each batch of the input under the qualified schema.
     */
    private record Aliaser(Operator input, Schema schema) implements Operator {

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
            return input.next().map(next -> next.map(batch -> new Batch(named(batch.columns()), schema,
                    batch.rows())));
        }

        // The columns under the schema's names, which number a repeated name (id_1).
        private List<Column> named(final List<Column> columns) {
            final var out = new ArrayList<Column>(columns.size());
            for (var i = 0; i < columns.size(); i++) {
                out.add(Kernels.rename(columns.get(i), schema.get(i).name()));
            }
            return out;
        }

        @Override
        public void close() {
            input.close();
        }
    }
}

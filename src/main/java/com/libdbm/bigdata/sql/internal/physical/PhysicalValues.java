package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.Deadline;
import com.libdbm.bigdata.sql.internal.Kernels;
import com.libdbm.bigdata.sql.internal.Operator;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;
import com.libdbm.bigdata.sql.internal.expression.PhysicalExpression;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * Literal rows, {@code VALUES (1), (2)}, and the one-row source a SELECT with no FROM reads.
 * Each cell is evaluated once, over a batch of one row and no columns, so a literal gives its
 * value and a column reference fails rather than quietly giving a null. A decimal cell is restated at its column's
 * scale, and a value its column's type cannot hold is INVALID. The rows are written in the query, so they are one
 * batch.
 *
 * @param rows   the rows, each one expression per field
 * @param schema the fields
 */
public record PhysicalValues(List<List<PhysicalExpression>> rows, Schema schema) implements PhysicalPlan {

    /**
     * Copies the rows.
     *
     * @param rows   the rows
     * @param schema the fields
     */
    public PhysicalValues {
        rows = rows.stream().map(List::copyOf).toList();
        Objects.requireNonNull(schema, "schema");
    }

    @Override
    public OptionalLong estimate() {
        return OptionalLong.of(rows.size());
    }

    @Override
    public Operator execute() {
        return new Valuer(rows, schema);
    }

    /**
     * The values' iterator: one batch of the evaluated cells.
     */
    private static final class Valuer implements Operator {

        private final List<List<PhysicalExpression>> rows;
        private final Schema schema;
        private boolean done;

        Valuer(final List<List<PhysicalExpression>> rows, final Schema schema) {
            this.rows = rows;
            this.schema = schema;
        }

        @Override
        public Schema schema() {
            return schema;
        }

        @Override
        public Result<Optional<Batch>, ErrorDetails> next() {
            final var checked = Deadline.check();
            if (!(checked instanceof Ok<Void, ErrorDetails>)) {
                return checked.cast();
            }
            if (done) {
                return Result.ok(Optional.empty());
            }
            done = true;
            final var empty = new Batch(List.of(), schema, 1);
            final var materialized = new ArrayList<Map<String, Object>>(rows.size());
            for (final var row : rows) {
                final var values = new LinkedHashMap<String, Object>();
                for (var i = 0; i < row.size(); i++) {
                    final var cell = row.get(i);
                    final var value = Malformed.unwrap(cell.evaluate(empty, 0));
                    // A decimal cell is an unscaled value at its own scale; as a Decimal it is restated at the
                    // column's, and under a float column it is read at its scale.
                    final var field = schema.get(i);
                    final var scale = cell.scale() == null ? 0 : cell.scale();
                    values.put(field.name(), !(value instanceof BigInteger unscaled) ? value
                            : field.type() == DataType.DECIMAL ? new Decimal(unscaled, scale)
                                    : field.type().floating() ? Kernels.toDouble(unscaled, scale) : value);
                }
                materialized.add(values);
            }
            // Strict: a value its column's type cannot hold is INVALID.
            return Columns.rows(materialized, schema, true)
                    .map(columns -> Optional.of(new Batch(columns, schema, rows.size())));
        }

        @Override
        public void close() {
            // The rows are held by the plan.
        }
    }
}

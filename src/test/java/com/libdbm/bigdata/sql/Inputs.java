package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.MemoryManager;
import com.libdbm.bigdata.sql.internal.Operator;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;
import com.libdbm.bigdata.sql.internal.spill.Session;
import com.libdbm.bigdata.sql.internal.spill.SpillBudget;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Supplier;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.ok;

/**
 * Hand-made operator inputs for the spill and failure tests: a list of batches, an input that fails after a batch,
 * and batches of consecutive values.
 */
final class Inputs {

    /**
     * The message of the input that fails.
     */
    static final String FAILED = "input failed";

    private Inputs() {
    }

    /**
     * A one-column int64 schema.
     *
     * @param name     the column's name
     * @param nullable whether the column holds NULLs
     * @return the schema
     */
    static Schema schema(final String name, final boolean nullable) {
        return new Schema(List.of(Field.of(name, DataType.INT64, nullable)));
    }

    /**
     * A batch of one int64 column.
     *
     * @param schema the one-field schema
     * @param values the values, null for a NULL row
     * @return the batch
     */
    static Batch batch(final Schema schema, final List<Long> values) {
        final var field = schema.fields().getFirst();
        return new Batch(List.of(ok(IntegerColumn.of(field.name(), DataType.INT64, values, field.nullable()))),
                schema, values.size());
    }

    /**
     * {@code count} batches of {@code rows} consecutive values from {@code start}, under the one-column
     * {@code schema}.
     *
     * @param start  the first value
     * @param count  the batches
     * @param rows   the rows of each batch
     * @param schema the one-field schema
     * @return the input
     */
    static PhysicalPlan feed(final long start, final int count, final int rows, final Schema schema) {
        final var batches = new ArrayList<Batch>();
        for (var i = 0; i < count; i++) {
            final var from = start + (long) i * rows;
            batches.add(batch(schema, LongStream.range(from, from + rows).boxed().toList()));
        }
        return list(schema, batches);
    }

    /**
     * {@code count} batches of {@code rows} consecutive values from {@code start} in a non-null
     * column k.
     *
     * @param start the first value
     * @param count the batches
     * @param rows  the rows of each batch
     * @return the input
     */
    static PhysicalPlan feed(final long start, final int count, final int rows) {
        return feed(start, count, rows, schema("k", false));
    }

    /**
     * {@code batches}, then the end.
     *
     * @param schema  the schema of the batches
     * @param batches the batches
     * @return the input
     */
    static PhysicalPlan list(final Schema schema, final List<Batch> batches) {
        return plan(schema, () -> new Source(schema) {
            private int index;

            @Override
            public Result<Optional<Batch>, ErrorDetails> next() {
                return Result.ok(index < batches.size() ? Optional.of(batches.get(index++)) : Optional.empty());
            }
        });
    }

    /**
     * {@code batch}, then an Err of kind IO {@value #FAILED}.
     *
     * @param schema the schema of the batch
     * @param batch  the one batch it yields
     * @return the input
     */
    static PhysicalPlan failing(final Schema schema, final Batch batch) {
        return plan(schema, () -> new Source(schema) {
            private boolean done;

            @Override
            public Result<Optional<Batch>, ErrorDetails> next() {
                if (done) {
                    return Result.fail(Kind.IO, FAILED);
                }
                done = true;
                return Result.ok(Optional.of(batch));
            }
        });
    }

    /**
     * Read {@code operator} to its end or its first Err.
     *
     * @param operator the operator, left open
     * @return the rows read, or the Err that ended the stream
     */
    static Result<Long, ErrorDetails> drain(final Operator operator) {
        var rows = 0L;
        while (true) {
            final var next = operator.next();
            if (!(next instanceof Ok<Optional<Batch>, ErrorDetails>(var batch))) {
                return next.cast();
            }
            if (batch.isEmpty()) {
                return Result.ok(rows);
            }
            rows += batch.get().rows();
        }
    }

    /**
     * The spill files under {@code directory}: {@link SortSpillTests#files}, for use inside a session's body.
     *
     * @param directory the spill directory
     * @return how many there are
     */
    static long spilled(final Path directory) {
        try {
            return SortSpillTests.files(directory);
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * Run {@code body} in a spill session under {@code directory}, with {@code manager} the memory budget in force,
     * then remove the session: the harness of the operator spill tests.
     *
     * @param <T>       the body's result type
     * @param directory the spill directory
     * @param manager   the memory budget, or null for none
     * @param body      the work, which builds and runs its operators
     * @return what {@code body} returns
     */
    static <T> T run(final Path directory, final MemoryManager manager, final Supplier<T> body) {
        final var session = ok(Session.open(directory, new SpillBudget(Long.MAX_VALUE)));
        final var out = session.run(() -> manager == null ? body.get() : manager.run(body));
        ok(session.remove());
        return out;
    }

    private static PhysicalPlan plan(final Schema schema, final Supplier<Operator> operator) {
        return new PhysicalPlan() {
            @Override
            public Schema schema() {
                return schema;
            }

            @Override
            public Operator execute() {
                return operator.get();
            }

            @Override
            public OptionalLong estimate() {
                return OptionalLong.empty();
            }
        };
    }

    /**
     * An operator over a fixed schema that holds nothing to close.
     */
    private abstract static class Source implements Operator {

        private final Schema schema;

        Source(final Schema schema) {
            this.schema = schema;
        }

        @Override
        public Schema schema() {
            return schema;
        }

        @Override
        public void close() {
        }
    }
}

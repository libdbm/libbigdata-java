package org.libdbm.bigdata.sql.internal.physical;

import org.libdbm.bigdata.core.*;
import org.libdbm.bigdata.scan.Scan;
import org.libdbm.bigdata.sql.internal.*;

import java.util.*;

/**
 * {@code COUNT(*)} over a file source with no filter, from the source's metadata ({@link Scan#count}), reading no
 * column data: one row of the count in each of the schema's columns. When the metadata cannot say, the fallback (the
 * aggregate this replaces) runs instead, under its own caps, deadline and spill.
 *
 * @param source   the file source
 * @param fallback the aggregate this replaces, whose schema this has
 */
public record PhysicalCount(Catalog.Source source, PhysicalPlan fallback) implements PhysicalPlan {

    /**
     * Checks the components.
     *
     * @param source   the file source
     * @param fallback the aggregate it replaces
     */
    public PhysicalCount {
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(fallback, "fallback");
    }

    @Override
    public Schema schema() {
        return fallback.schema();
    }

    @Override
    public OptionalLong estimate() {
        return OptionalLong.of(1);
    }

    @Override
    public Operator execute() {
        return new Counter(this);
    }

    /**
     * The source's count, from its metadata, with a failure named as every file scan names it.
     *
     * @return the count, empty when the metadata cannot say, or the failure
     */
    public Result<OptionalLong, ErrorDetails> count() {
        final var opened = source.open().get();
        if (!(opened instanceof Ok<Scan, ErrorDetails>(var scan))) {
            return PhysicalFileScan.named(source.path(), opened);
        }
        final var counted = scan.count();
        return counted.ok() ? counted : PhysicalFileScan.named(source.path(), counted);
    }

    /**
     * The count's iterator: the count on the first pull, or the fallback's batches.
     */
    private static final class Counter implements Operator {

        private final PhysicalCount plan;
        private Operator fallback;
        private boolean done;

        Counter(final PhysicalCount plan) {
            this.plan = plan;
        }

        @Override
        public Schema schema() {
            return plan.schema();
        }

        @Override
        public Result<Optional<Batch>, ErrorDetails> next() {
            final var checked = Deadline.check();
            if (!(checked instanceof Ok<Void, ErrorDetails>)) {
                return checked.cast();
            }
            if (fallback != null) {
                return fallback.next();
            }
            if (done) {
                return Result.ok(Optional.empty());
            }
            done = true;
            final var counted = plan.count();
            if (!(counted instanceof Ok<OptionalLong, ErrorDetails>(var rows))) {
                return counted.cast();
            }
            if (rows.isEmpty()) {
                fallback = plan.fallback().execute();
                return fallback.next();
            }
            final var schema = schema();
            final var columns = new ArrayList<Column>(schema.size());
            for (final var field : schema.fields()) {
                final var column = IntegerColumn.of(field.name(), DataType.INT64, List.of(rows.getAsLong()),
                        field.nullable());
                if (!(column instanceof Ok<IntegerColumn, ErrorDetails>(var value))) {
                    return column.cast();
                }
                columns.add(value);
            }
            return Result.ok(Optional.of(new Batch(columns, schema, 1)));
        }

        @Override
        public void close() {
            done = true;
            if (fallback != null) {
                fallback.close();
            }
        }
    }
}

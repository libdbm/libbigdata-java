package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Profile;
import com.libdbm.bigdata.scan.Scan;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.Catalog;
import com.libdbm.bigdata.sql.internal.Deadline;
import com.libdbm.bigdata.sql.internal.Narrowing;
import com.libdbm.bigdata.sql.internal.Operator;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.stream.Stream;

/**
 * A lazy scan of a file source: one table at a time from the format's {@link Scan#batches}, never the whole file. The
 * format receives the pushed filter and projection, each best-effort (CSV and JSON select columns and leave rows to the
 * plan's exact filter), so the columns of each batch are taken in the scan's own order. Its columns are qualified by
 * {@code alias}.
 *
 * @param source     the file source
 * @param filter     the pushed pruning filter, or null
 * @param projection the columns to read, in order, or null for all
 * @param alias      the qualifier of the columns, or null
 * @param size       the most rows per batch
 */
public record PhysicalFileScan(Catalog.Source source, RowFilter filter, List<String> projection, String alias,
        int size) implements PhysicalPlan {

    /**
     * Checks the components. Throws {@link IllegalArgumentException} for a size below 1 or a projected name the
     * source does not have.
     *
     * @param source     the file source
     * @param filter     the pruning filter, or null
     * @param projection the columns to read, or null
     * @param alias      the qualifier, or null
     * @param size       the rows per batch
     */
    public PhysicalFileScan {
        Objects.requireNonNull(source, "source");
        if (size < 1) {
            throw new IllegalArgumentException("A batch size below 1: " + size);
        }
        if (projection != null) {
            projection = List.copyOf(projection);
            for (final var column : projection) {
                if (!source.schema().has(column)) {
                    throw new IllegalArgumentException("Field not found: " + column);
                }
            }
        }
    }

    /**
     * {@code failed}, a failed read of the file at {@code path}, with a corrupt file named in the failure as every
     * file scan names it. A failure of any other kind is {@code failed}'s own.
     *
     * @param <T>    the value type of the result
     * @param path   the file's location
     * @param failed the failed read
     * @return CORRUPT "Failed to read &lt;path&gt;: &lt;message&gt;", caused by the reader's cause or error, or
     * {@code failed}'s error
     */
    public static <T> Result<T, ErrorDetails> named(final String path, final Result<?, ErrorDetails> failed) {
        final var error = failed.error();
        return error.kind() == Kind.CORRUPT ? Result.fail(Kind.CORRUPT, "Failed to read " + path + ": "
                + error.message(), error.cause() == null ? error : error.cause()) : failed.cast();
    }

    @Override
    public Schema schema() {
        final var full = source.schema();
        var base = full;
        if (projection != null) {
            final var fields = new ArrayList<Field>(projection.size());
            for (final var column : projection) {
                fields.add(full.field(column).orElseThrow());
            }
            base = new Schema(fields, full.metadata());
        }
        return alias == null ? base : base.qualify(alias);
    }

    @Override
    public OptionalLong estimate() {
        return source.rows();
    }

    @Override
    public Profile profile(final int column) {
        return source.profiles().apply(schema().get(column).name()).within(source.rows());
    }

    @Override
    public Operator execute() {
        return new Reader(this, schema());
    }

    /**
     * The scan's iterator: opens the scan on the first pull, and closes its stream when closed.
     */
    private static final class Reader implements Operator {

        private final PhysicalFileScan plan;
        private final Schema schema;
        // The runtime filters handed down before the scan opened, by the source's column names.
        private final List<RowFilter> narrowings = new ArrayList<>();
        private Stream<Result<Table, ErrorDetails>> stream;
        private Iterator<Result<Table, ErrorDetails>> batches;
        private boolean done;

        Reader(final PhysicalFileScan plan, final Schema schema) {
            this.plan = plan;
            this.schema = schema;
        }

        @Override
        public Schema schema() {
            return schema;
        }

        @Override
        public boolean narrows(final int column) {
            return batches == null && !done;
        }

        @Override
        public boolean narrow(final int column, final Narrowing narrowing) {
            if (!narrows(column)) {
                return false;
            }
            narrowings.add(narrowing.filter(schema.get(column).name()));
            Choice.note("runtime", true, "a scan takes a runtime filter");
            return true;
        }

        /**
         * The pushed filter, with each runtime filter ANDed in.
         */
        private RowFilter filter() {
            if (narrowings.isEmpty()) {
                return plan.filter();
            }
            final var parts = new ArrayList<RowFilter>(narrowings);
            if (plan.filter() != null) {
                parts.addFirst(plan.filter());
            }
            return RowFilter.and(parts);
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
            if (batches == null) {
                final var opened = plan.source().open().get();
                if (!(opened instanceof Ok<Scan, ErrorDetails>(var scan))) {
                    done = true;
                    return opened.cast();
                }
                stream = scan.batches(plan.size(), plan.projection(), filter());
                batches = stream.iterator();
            }
            if (!batches.hasNext()) {
                done = true;
                return Result.ok(Optional.empty());
            }
            final var pulled = batches.next();
            if (!(pulled instanceof Ok<Table, ErrorDetails>(var table))) {
                done = true;
                return named(plan.source().path(), pulled);
            }
            // The columns in the scan's field order, by base name, whatever order the reader gives them in and
            // whether or not it honoured the projection.
            final var columns = new ArrayList<Column>(schema.size());
            for (final var field : schema.fields()) {
                final var found = table.column(field.name());
                if (!found.ok()) {
                    done = true;
                    return found.cast();
                }
                final var column = found.value();
                if (column.isEmpty()) {
                    done = true;
                    return Result.fail(Kind.CORRUPT, "Failed to read " + plan.source().path() + ": no column "
                            + field.name() + " in a batch");
                }
                columns.add(column.get());
            }
            return Result.ok(Optional.of(new Batch(columns, schema, table.size())));
        }

        @Override
        public void close() {
            done = true;
            if (stream != null) {
                stream.close();
                stream = null;
            }
        }
    }
}

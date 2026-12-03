package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Profile;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.Deadline;
import com.libdbm.bigdata.sql.internal.Operator;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;
import com.libdbm.bigdata.sql.internal.Profiles;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * Read a registered table in slices. Its columns are qualified by {@code alias}.
 *
 * @param name       the table's catalog name
 * @param table      the table
 * @param projection the columns to read, in order, or null for all
 * @param alias      the qualifier of the columns, or null
 * @param size       the rows per batch
 */
public record PhysicalTableScan(String name, Table table, List<String> projection, String alias, int size)
        implements
            PhysicalPlan {

    /**
     * The rows per batch.
     */
    public static final int SIZE = 1024;

    /**
     * Checks the components. Throws {@link IllegalArgumentException} for a size below 1 or a projected name the
     * table does not have.
     *
     * @param name       the table's name
     * @param table      the table
     * @param projection the columns to read, or null
     * @param alias      the qualifier, or null
     * @param size       the rows per batch
     */
    public PhysicalTableScan {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(table, "table");
        if (size < 1) {
            throw new IllegalArgumentException("A batch size below 1: " + size);
        }
        if (projection != null) {
            projection = List.copyOf(projection);
            for (final var column : projection) {
                if (!table.schema().has(column)) {
                    throw new IllegalArgumentException("Field not found: " + column);
                }
            }
        }
    }

    /**
     * A scan of every column in batches of {@link #SIZE}.
     *
     * @param name  the table's name
     * @param table the table
     * @param alias the qualifier, or null
     */
    public PhysicalTableScan(final String name, final Table table, final String alias) {
        this(name, table, null, alias, SIZE);
    }

    @Override
    public Schema schema() {
        final var source = table.schema();
        var base = source;
        if (projection != null) {
            final var fields = new ArrayList<Field>(projection.size());
            for (final var column : projection) {
                fields.add(source.field(column).orElseThrow());
            }
            base = new Schema(fields, source.metadata());
        }
        return alias == null ? base : base.qualify(alias);
    }

    @Override
    public OptionalLong estimate() {
        return OptionalLong.of(table.size());
    }

    @Override
    public Profile profile(final int column) {
        final var name = projection == null ? table.schema().get(column).name() : projection.get(column);
        return table.column(name).or(Optional.empty()).map(Profiles::of).orElse(Profile.NONE);
    }

    @Override
    public Operator execute() {
        return new Scanner(table, projection, schema(), size);
    }

    /**
     * The scan's iterator: slices of the table's columns.
     */
    private static final class Scanner implements Operator {

        private final Table table;
        private final List<String> projection;
        private final Schema schema;
        private final int size;
        private int offset;

        Scanner(final Table table, final List<String> projection, final Schema schema, final int size) {
            this.table = table;
            this.projection = projection;
            this.schema = schema;
            this.size = size;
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
            if (offset >= table.size()) {
                return Result.ok(Optional.empty());
            }
            final var end = Math.min(offset + size, table.size());
            final var rows = end - offset;
            final var columns = new ArrayList<Column>();
            if (projection == null) {
                // Every column by position, so a table naming a column twice is read whole.
                for (var i = 0; i < table.width(); i++) {
                    columns.add(table.column(i).slice(offset, end));
                }
            } else {
                // No columns needed (a COUNT(*) input) still yields the rows.
                for (final var column : projection) {
                    final var found = table.column(column);
                    if (!found.ok()) {
                        return found.cast();
                    }
                    found.value().ifPresent(value -> columns.add(value.slice(offset, end)));
                }
            }
            offset = end;
            return Result.ok(Optional.of(new Batch(columns, schema, rows)));
        }

        @Override
        public void close() {
            // An in-memory table holds nothing to release.
        }
    }
}

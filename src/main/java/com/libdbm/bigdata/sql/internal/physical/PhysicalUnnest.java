package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.Operator;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;
import com.libdbm.bigdata.sql.internal.expression.PhysicalExpression;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * The elements of {@code lists} for each row of {@code input}, zipped: the n-th row of an input row holds its columns,
 * then each list's n-th element, NULL past a shorter list's end. An input row whose lists are all empty or NULL gives
 * none. Rows are made a batch at a time, so nothing holds more than a batch of them; the operators that pull them
 * check the deadline. Past {@code max} rows in all the read is LIMIT.
 *
 * @param input  the rows each list is read for
 * @param lists  the lists, each a LIST
 * @param schema the input's fields, then one per list, its element's
 * @param max    the most rows given in all; null for no cap
 */
public record PhysicalUnnest(PhysicalPlan input, List<PhysicalExpression> lists, Schema schema, Long max)
        implements
            PhysicalPlan {

    /**
     * Checks the components and copies the lists.
     *
     * @param input  the rows
     * @param lists  the lists
     * @param schema the fields
     * @param max    the cap; null for none
     */
    public PhysicalUnnest {
        Objects.requireNonNull(input, "input");
        lists = List.copyOf(lists);
        Objects.requireNonNull(schema, "schema");
    }

    @Override
    public OptionalLong estimate() {
        return OptionalLong.empty();
    }

    @Override
    public Operator execute() {
        return new Elements(this, input.execute());
    }

    /**
     * The iterator: it reads an input batch, and for each of its rows gives the row's elements, ending an output batch
     * at an input batch's end so each holds one input batch's rows.
     */
    private static final class Elements implements Operator {

        private final PhysicalUnnest plan;
        private final Operator source;
        private Batch batch;
        private List<Column> lists;
        private int row;
        private int index;
        private int count;
        private boolean done;
        private long total;

        Elements(final PhysicalUnnest plan, final Operator source) {
            this.plan = plan;
            this.source = source;
        }

        @Override
        public Schema schema() {
            return plan.schema();
        }

        @Override
        public Result<Optional<Batch>, ErrorDetails> next() {
            final var rows = new ArrayList<Integer>();
            final var made = new ArrayList<List<Object>>();
            plan.lists().forEach(_ -> made.add(new ArrayList<>()));
            while (rows.size() < PhysicalTableScan.SIZE && !done) {
                if (index < count) {
                    rows.add(row);
                    for (var i = 0; i < made.size(); i++) {
                        made.get(i).add(element(i));
                    }
                    index++;
                } else if (batch != null && row + 1 < batch.rows()) {
                    row++;
                    index = 0;
                    count = 0;
                    for (final var list : lists) {
                        if (list.value(row) instanceof List<?> values) {
                            count = Math.max(count, values.size());
                        }
                    }
                } else if (!rows.isEmpty()) {
                    // The next input batch starts the next output batch.
                    break;
                } else {
                    final var next = Malformed.unwrap(source.next());
                    if (next.isEmpty()) {
                        done = true;
                    } else {
                        batch = next.get();
                        lists = plan.lists().stream().map(list -> Malformed.unwrap(list.column(batch))).toList();
                        row = -1;
                        index = 0;
                        count = 0;
                    }
                }
            }
            if (rows.isEmpty()) {
                return Result.ok(Optional.empty());
            }
            total += rows.size();
            if (plan.max() != null && total > plan.max()) {
                return Result.fail(Kind.LIMIT, "A table function produced more than maxOutputRows=" + plan.max()
                        + " rows");
            }
            final var indices = rows.stream().mapToInt(Integer::intValue).toArray();
            final var columns = new ArrayList<>(batch.gather(indices).columns());
            final var start = plan.schema().size() - made.size();
            for (var i = 0; i < made.size(); i++) {
                columns.add(Malformed.unwrap(Columns.of(plan.schema().get(start + i), made.get(i))));
            }
            return Result.ok(Optional.of(new Batch(columns, plan.schema(), rows.size())));
        }

        /**
         * The current element of list {@code list}: NULL past its end, or when it is NULL.
         */
        private Object element(final int list) {
            return lists.get(list).value(row) instanceof List<?> values && index < values.size()
                    ? values.get(index) : null;
        }

        @Override
        public void close() {
            source.close();
        }
    }
}

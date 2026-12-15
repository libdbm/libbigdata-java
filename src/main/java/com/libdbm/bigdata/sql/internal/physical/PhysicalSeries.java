package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Interval;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Calendar;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.Operator;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;
import com.libdbm.bigdata.sql.internal.expression.PhysicalExpression;

import java.math.BigInteger;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * The series {@code range} or {@code generate_series} gives for each row of {@code input}, BIGINT or TIMESTAMP,
 * each value with its input row's columns before it. Values are made a batch at a time, so nothing holds a whole
 * series; the operators that pull them check the deadline. Past {@code max} rows in all the read is LIMIT.
 *
 * @param input     the rows each series is made for
 * @param start     the first value
 * @param stop      the end
 * @param step      the step
 * @param inclusive whether the stop is a value
 * @param schema    the input's fields, then the series'
 * @param max       the most rows the series give in all; null for no cap
 */
public record PhysicalSeries(PhysicalPlan input, PhysicalExpression start, PhysicalExpression stop,
        PhysicalExpression step, boolean inclusive, Schema schema, Long max) implements PhysicalPlan {

    /**
     * Checks the components.
     *
     * @param input     the rows
     * @param start     the first value
     * @param stop      the end
     * @param step      the step
     * @param inclusive whether the stop is a value
     * @param schema    the fields
     * @param max       the cap; null for none
     */
    public PhysicalSeries {
        Objects.requireNonNull(input, "input");
        Objects.requireNonNull(start, "start");
        Objects.requireNonNull(stop, "stop");
        Objects.requireNonNull(step, "step");
        Objects.requireNonNull(schema, "schema");
    }

    @Override
    public OptionalLong estimate() {
        return OptionalLong.empty();
    }

    @Override
    public Operator execute() {
        return new Generator(this, input.execute());
    }

    /**
     * The values of the BIGINT series from {@code start} by {@code step} to {@code stop}. The count is found in
     * BigInteger, as the span may pass int64; each value fits, and is found in wrapping long arithmetic.
     *
     * @param start     the first value
     * @param stop      the end
     * @param step      the step, not 0
     * @param inclusive whether the stop is a value
     * @return the values
     */
    static Iterator<Object> whole(final long start, final long stop, final long step, final boolean inclusive) {
        if (step == 0) {
            throw new Malformed(new ErrorDetails(Kind.INVALID, "interval cannot be 0"));
        }
        final var span = BigInteger.valueOf(stop).subtract(BigInteger.valueOf(start));
        final var by = BigInteger.valueOf(step);
        if (span.signum() != 0 && span.signum() != by.signum()) {
            return Collections.emptyIterator();
        }
        final var parts = span.divideAndRemainder(by);
        final var count = parts[0].add(inclusive || parts[1].signum() != 0 ? BigInteger.ONE : BigInteger.ZERO);
        // Past 2^63 - 1 values the series never ends in practice.
        final var limit = count.bitLength() < 64 ? count.longValueExact() : Long.MAX_VALUE;
        return new Iterator<>() {
            private long index;

            @Override
            public boolean hasNext() {
                return index < limit;
            }

            @Override
            public Object next() {
                if (index >= limit) {
                    throw new NoSuchElementException();
                }
                return start + index++ * step;
            }
        };
    }

    /**
     * The values of the TIMESTAMP series from {@code start} by {@code step} to {@code stop}, each the value before it
     * plus the step, as DuckDB adds it: January 31 plus a month is February 29, and plus a month again March 29. The
     * series ends past the last instant a TIMESTAMP holds.
     *
     * @param start     the first value
     * @param stop      the end
     * @param step      the step: not 0, and its parts of one sign
     * @param inclusive whether the stop is a value
     * @return the values
     */
    static Iterator<Object> times(final Instant start, final Instant stop, final Interval step,
            final boolean inclusive) {
        final var up = sign(step) > 0;
        return new Iterator<>() {
            private Instant at = start;

            @Override
            public boolean hasNext() {
                if (at == null) {
                    return false;
                }
                final var order = at.compareTo(stop);
                return up ? inclusive ? order <= 0 : order < 0 : inclusive ? order >= 0 : order > 0;
            }

            @Override
            public Object next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                final var value = at;
                at = Calendar.shift(at, step.months(), step.days(),
                        step.micros()) instanceof Ok<Instant, ErrorDetails>(var shifted) ? shifted : null;
                return value;
            }
        };
    }

    /**
     * 1 for a step forward, -1 for one back. A step of 0 is INVALID, and one whose parts have mixed signs
     * UNSUPPORTED, as DuckDB refuses them.
     */
    private static int sign(final Interval step) {
        final var parts = List.of((long) step.months(), (long) step.days(), step.micros());
        if (parts.stream().allMatch(part -> part == 0)) {
            throw new Malformed(new ErrorDetails(Kind.INVALID, "interval cannot be 0"));
        }
        if (parts.stream().allMatch(part -> part >= 0)) {
            return 1;
        }
        if (parts.stream().allMatch(part -> part <= 0)) {
            return -1;
        }
        throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED,
                "RANGE with composite interval that has mixed signs is not supported"));
    }

    /**
     * The series' iterator: it reads an input batch, and for each of its rows gives the row's series, ending an
     * output batch at an input batch's end so each holds one input batch's rows.
     */
    private static final class Generator implements Operator {

        private final PhysicalSeries plan;
        private final Operator source;
        private Batch batch;
        private List<Column> arguments;
        private int row;
        private Iterator<Object> values = Collections.emptyIterator();
        private boolean done;
        private long total;

        Generator(final PhysicalSeries plan, final Operator source) {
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
            final var made = new ArrayList<Object>();
            while (made.size() < PhysicalTableScan.SIZE && !done) {
                if (values.hasNext()) {
                    rows.add(row);
                    made.add(values.next());
                } else if (batch != null && row + 1 < batch.rows()) {
                    row++;
                    values = values(row);
                } else if (!made.isEmpty()) {
                    // The next input batch starts the next output batch.
                    break;
                } else {
                    final var next = Malformed.unwrap(source.next());
                    if (next.isEmpty()) {
                        done = true;
                    } else {
                        batch = next.get();
                        arguments = List.of(Malformed.unwrap(plan.start().column(batch)),
                                Malformed.unwrap(plan.stop().column(batch)),
                                Malformed.unwrap(plan.step().column(batch)));
                        row = -1;
                    }
                }
            }
            if (made.isEmpty()) {
                return Result.ok(Optional.empty());
            }
            total += made.size();
            if (plan.max() != null && total > plan.max()) {
                return Result.fail(Kind.LIMIT, "A table function produced more than maxOutputRows=" + plan.max()
                        + " rows");
            }
            final var indices = rows.stream().mapToInt(Integer::intValue).toArray();
            final var columns = new ArrayList<>(batch.gather(indices).columns());
            final var field = plan.schema().get(plan.schema().size() - 1);
            columns.add(Malformed.unwrap(Columns.values(field.name(), field.type(), made)));
            return Result.ok(Optional.of(new Batch(columns, plan.schema(), made.size())));
        }

        /**
         * The series of input row {@code index}: none when an argument is NULL.
         */
        private Iterator<Object> values(final int index) {
            final var start = arguments.getFirst().value(index);
            final var stop = arguments.get(1).value(index);
            final var step = arguments.get(2).value(index);
            if (start == null || stop == null || step == null) {
                return Collections.emptyIterator();
            }
            if (step instanceof Interval interval) {
                return times((Instant) start, (Instant) stop, interval, plan.inclusive());
            }
            return whole(((Number) start).longValue(), ((Number) stop).longValue(), ((Number) step).longValue(),
                    plan.inclusive());
        }

        @Override
        public void close() {
            source.close();
        }
    }
}

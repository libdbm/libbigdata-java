package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Access;
import com.libdbm.bigdata.core.internal.Doubles;
import com.libdbm.bigdata.core.internal.Internals;
import com.libdbm.bigdata.core.internal.Key;
import com.libdbm.bigdata.sql.internal.Deadline;
import com.libdbm.bigdata.sql.internal.Kernels;
import com.libdbm.bigdata.sql.internal.expression.Functions;
import com.libdbm.bigdata.sql.internal.expression.PhysicalAggregateExpression;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.MathContext;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The running value of one aggregate over one group, fed a value at a time. A value is the boxed value of the
 * aggregate's argument on one row, null for SQL NULL; a DISTINCT accumulator keys values by content ({@link Key}), so
 * equal binary values count once.
 */
sealed interface Accumulator permits Accumulator.Count, Accumulator.Numeric, Accumulator.Extreme,
        Accumulator.Distinct, Accumulator.Spread, Accumulator.Quantile, Accumulator.Mode, Accumulator.Joined,
        Accumulator.Listed,
        Accumulator.First, Accumulator.Argument, Accumulator.Truth, Accumulator.Tally, Accumulator.Product,
        Accumulator.Single, Accumulator.Zero {

    /**
     * A new accumulator for {@code aggregate}. Throws {@link IllegalArgumentException} for a function the registry
     * does not accumulate, which the planner never builds.
     *
     * @param aggregate the aggregate
     * @param budget    the budget its DISTINCT values are charged to
     * @return its accumulator, empty
     */
    static Accumulator of(final PhysicalAggregateExpression aggregate, final Budget budget) {
        final var scale = aggregate.argument() == null || aggregate.argument().scale() == null ? 0
                : aggregate.argument().scale();
        final Accumulator inner = switch (aggregate.function()) {
            case "COUNT" -> new Count(aggregate.argument() == null, aggregate.distinct(), budget);
            case "SUM" -> new Sum(aggregate.distinct(), budget);
            case "AVG" -> new Average(aggregate.distinct(), budget, scale);
            case "MIN" -> new Extreme(true);
            case "MAX" -> new Extreme(false);
            case "STDDEV", "STDDEV_SAMP" -> new Spread(true, false, scale);
            case "STDDEV_POP" -> new Spread(false, false, scale);
            case "VARIANCE", "VAR_SAMP" -> new Spread(true, true, scale);
            case "VAR_POP" -> new Spread(false, true, scale);
            case "MEDIAN" -> new Quantile(aggregate, budget, 0.5);
            case "QUANTILE_CONT", "QUANTILE_DISC", "QUANTILE" -> new Quantile(aggregate, budget, null);
            case "MODE" -> new Mode(budget);
            case "STRING_AGG", "GROUP_CONCAT", "LISTAGG" -> new Joined(aggregate, budget);
            case "LIST", "ARRAY_AGG" -> new Listed(aggregate, budget);
            case "FIRST" -> new First(aggregate, false);
            case "ANY_VALUE" -> new First(aggregate, true);
            case "ARG_MIN" -> new Argument(false);
            case "ARG_MAX" -> new Argument(true);
            case "BOOL_AND" -> new Truth(true);
            case "BOOL_OR" -> new Truth(false);
            case "COUNT_IF" -> new Tally();
            case "PRODUCT" -> new Product(scale);
            // Exact, which a sketch approximates: equal on every input small enough to hold.
            case "APPROX_COUNT_DISTINCT" -> new Count(false, true, budget);
            case Functions.SINGLE -> new Single();
            case Functions.GROUPING_SET -> new Zero();
            default -> throw new IllegalArgumentException("aggregate " + aggregate.function());
        };
        // COUNT, SUM and AVG deduplicate themselves, and MIN and MAX need not.
        if (!aggregate.distinct() || inner instanceof Count || inner instanceof Numeric || inner instanceof Extreme) {
            return inner;
        }
        return new Distinct(inner, budget);
    }

    /**
     * AVG of {@code count} values whose exact sum is {@code exact}, unscaled at {@code scale}, plus {@code floats}.
     * A decimal's exact sum is divided once, by the count and the scale together, as DuckDB divides it: three rows of
     * 100.1 average 100.1, where dividing by the scale and then the count gives 100.10000000000001.
     *
     * @param exact  the exact part of the sum, unscaled
     * @param scale  the decimal scale of the exact part
     * @param floats the float part of the sum
     * @param count  the number of values, above 0
     * @return the average
     */
    static double average(final BigInteger exact, final int scale, final double floats, final long count) {
        if (scale == 0) {
            return (exact.doubleValue() + floats) / count;
        }
        final var divisor = BigDecimal.valueOf(count).scaleByPowerOfTen(scale);
        return new BigDecimal(exact).divide(divisor, MathContext.DECIMAL128).doubleValue() + floats / count;
    }

    /**
     * {@code value}, an integer, float or unscaled decimal at {@code scale}, as a double.
     *
     * @param value the value
     * @param scale the decimal scale of an unscaled value
     * @return the double
     */
    static double number(final Object value, final int scale) {
        return value instanceof BigInteger unscaled ? unscaled.doubleValue() / Math.pow(10.0, scale)
                : ((Number) value).doubleValue();
    }

    /**
     * Whether {@code value} is new to {@code seen}, keyed by content; a new value is charged to {@code budget}.
     */
    private static boolean fresh(final Set<Key> seen, final Object value, final Budget budget) {
        if (!seen.add(new Key(Collections.singletonList(value)))) {
            return false;
        }
        budget.charge(value);
        return true;
    }

    /**
     * The order of two rows' ORDER BY keys by {@code aggregate}'s directions, a NULL after every value unless NULLS
     * FIRST.
     */
    private static int ordered(final PhysicalAggregateExpression aggregate, final List<Object> a,
            final List<Object> b) {
        for (var i = 0; i < aggregate.order().size(); i++) {
            final var direction = aggregate.order().get(i);
            final var x = a.get(i);
            final var y = b.get(i);
            if (x == null || y == null) {
                if (x == null && y == null) {
                    continue;
                }
                return (x == null) == direction.nullsFirst() ? -1 : 1;
            }
            final var order = Kernels.compare(x, y);
            if (order != 0) {
                return direction.ascending() ? order : -order;
            }
        }
        return 0;
    }

    /**
     * Fold in one row's value.
     *
     * @param value the argument's value, or null (any value for {@code COUNT(*)})
     */
    void add(Object value);

    /**
     * Fold in one row's value with its extras, the values of the arguments after the first and then of the keys of
     * the ORDER BY inside the call. Most aggregates read the value alone.
     *
     * @param value  the argument's value, or null
     * @param extras the extras' values on the row, then the ORDER BY keys' values
     */
    default void add(final Object value, final List<Object> extras) {
        add(value);
    }

    /**
     * Fold in the first {@code n} rows of {@code column}, a value at a time.
     *
     * @param column the argument's values, or null for an aggregate with no argument ({@code COUNT(*)})
     * @param n      the rows
     */
    default void rows(final Column column, final int n) {
        for (var i = 0; i < n; i++) {
            add(column == null ? null : column.value(i));
        }
    }

    /**
     * The aggregate over every value added.
     *
     * @return the result, of the aggregate's type, or null; an Err of kind INVALID for a SUM past 38 digits
     */
    Result<Object, ErrorDetails> result();

    /**
     * The values all the DISTINCT and held accumulators (STRING_AGG, LIST, MEDIAN, the quantiles, MODE) of one aggregate hold
     * together, across every group and partition. A group's held values are otherwise unbounded, and the count alone is
     * blind to size, so each new value is charged by count and by its bytes. Past either cap the budget holds a LIMIT
     * failure, and an accumulator that meets a bad value (a quantile's fraction) puts its failure here too, which the
     * aggregate reports once the batch is folded.
     */
    final class Budget {

        private final Long rows;
        private final long cap;
        private long count;
        private long bytes;
        private Kind kind;
        private String failure;

        /**
         * A budget of {@code rows} values and {@code cap} bytes.
         *
         * @param rows the most values, or null for no count cap
         * @param cap  the most bytes: the spill threshold
         */
        Budget(final Long rows, final long cap) {
            this.rows = rows;
            this.cap = cap;
        }

        /**
         * Charge one new DISTINCT value; the first cap passed is kept as the failure.
         */
        void charge(final Object value) {
            if (failure != null) {
                return;
            }
            if (rows != null && ++count > rows) {
                kind = Kind.LIMIT;
                failure = "An aggregate holds more than maxOutputRows=" + rows + " values across all groups "
                        + "(DISTINCT, STRING_AGG, LIST, MEDIAN, a quantile or MODE); pass "
                        + "EngineOptions.builder().maxOutputRows(null) to allow it (risking OOM) or reduce the query";
                return;
            }
            bytes += Key.bytes(value);
            if (bytes > cap) {
                kind = Kind.LIMIT;
                failure = "An aggregate holds more than its " + cap + "-byte budget across all groups (DISTINCT, "
                        + "STRING_AGG, LIST, MEDIAN, a quantile or MODE); raise spillThresholdBytes or reduce the query";
            }
        }

        /**
         * Keep {@code error} as the failure, unless one is kept already.
         *
         * @param error the failure of an accumulator
         */
        void fail(final ErrorDetails error) {
            if (failure == null) {
                kind = error.kind();
                failure = error.message();
            }
        }

        /**
         * Whether every charge so far is within the caps and no accumulator failed.
         *
         * @return Ok, or an Err of kind LIMIT naming the cap passed, or the accumulator's failure
         */
        Result<Void, ErrorDetails> check() {
            return failure == null ? Result.ok(null) : Result.fail(kind, failure);
        }

        /**
         * The charges so far, for {@link #reset}.
         *
         * @return the mark
         */
        Mark mark() {
            return new Mark(count, bytes);
        }

        /**
         * Go back to the charges at {@code mark}: a partition that gives up and is partitioned again discards its
         * values, which its children charge again.
         *
         * @param mark the charges to go back to
         */
        void reset(final Mark mark) {
            count = mark.count();
            bytes = mark.bytes();
        }

        /**
         * The charges of a budget at one point.
         *
         * @param count the values charged
         * @param bytes their bytes
         */
        record Mark(long count, long bytes) {
        }
    }

    /**
     * COUNT: every row for {@code COUNT(*)}, otherwise the values that are not NULL (once each with DISTINCT).
     */
    final class Count implements Accumulator {

        private static final Access ACCESS = Internals.access();

        private final boolean star;
        private final Set<Key> seen;
        private final Budget budget;
        private long count;
        // Whether rows were counted from a NULL bitmap, noted once.
        private boolean noted;

        Count(final boolean star, final boolean distinct, final Budget budget) {
            this.star = star;
            this.seen = distinct ? new HashSet<>() : null;
            this.budget = budget;
        }

        /**
         * The bits set among the first {@code n} of {@code bits}, the least significant bit first.
         */
        static int ones(final byte[] bits, final int n) {
            var total = 0;
            final var whole = n >> 3;
            for (var i = 0; i < whole; i++) {
                total += Integer.bitCount(bits[i] & 0xFF);
            }
            for (var i = whole << 3; i < n; i++) {
                total += (bits[i >> 3] >> (i & 7)) & 1;
            }
            return total;
        }

        @Override
        public void add(final Object value) {
            if (star) {
                count++;
                return;
            }
            if (value == null || seen != null && !fresh(seen, value, budget)) {
                return;
            }
            count++;
        }

        /**
         * {@code COUNT(*)} adds {@code n}; {@code COUNT(x)} adds the rows its argument's NULL bitmap leaves, reading
         * no value, except for a DISTINCT count and a boxed column with NULLs.
         */
        @Override
        public void rows(final Column column, final int n) {
            if (star) {
                count += n;
                return;
            }
            if (column != null && seen == null) {
                // From the column's first row: a slice's own range.
                final var bitmap = ACCESS.nulls(column);
                if (!column.nulls() || bitmap != null) {
                    if (!noted) {
                        noted = true;
                        Choice.note("accumulator", true, "COUNT reads the NULL bitmap alone");
                    }
                    count += bitmap == null ? n : n - ones(bitmap, n);
                    return;
                }
            }
            Accumulator.super.rows(column, n);
        }

        @Override
        public Result<Object, ErrorDetails> result() {
            return Result.ok(count);
        }
    }

    /**
     * The exact accumulation SUM and AVG share: integers and decimals (an unscaled value at the argument's scale),
     * and a boolean as 1 or 0, add into an unbounded integer, so nothing overflows or rounds; floating values add
     * into a double.
     */
    abstract sealed class Numeric implements Accumulator permits Sum, Average {

        private final Set<Key> seen;
        private final Budget budget;
        /**
         * The exact part of the sum, unscaled at the argument's scale.
         */
        BigInteger ints = BigInteger.ZERO;
        /**
         * The floating part of the sum.
         */
        double doubles;
        /**
         * Whether a floating value was added.
         */
        boolean floating;
        /**
         * The values added, after DISTINCT.
         */
        long count;

        Numeric(final boolean distinct, final Budget budget) {
            this.seen = distinct ? new HashSet<>() : null;
            this.budget = budget;
        }

        @Override
        public void add(final Object value) {
            if (value == null || seen != null && !fresh(seen, value, budget)) {
                return;
            }
            count++;
            switch (value) {
                case BigInteger unscaled -> ints = ints.add(unscaled);
                case Double number -> {
                    floating = true;
                    doubles += number;
                }
                case Float number -> {
                    floating = true;
                    doubles += number;
                }
                case Number whole -> ints = ints.add(BigInteger.valueOf(whole.longValue()));
                // SUM of a boolean counts its TRUEs; AVG refuses one when planned.
                case Boolean flag -> ints = flag ? ints.add(BigInteger.ONE) : ints;
                default -> throw new IllegalArgumentException("Not a number: " + value);
            }
        }
    }

    /**
     * SUM: NULL over no values; an exact sum at the argument's scale, or a double once a float was added. An exact sum
     * needing more than 38 digits is INVALID, as decimal arithmetic is, where DuckDB and PostgreSQL give a value past
     * the column's precision.
     */
    final class Sum extends Numeric {

        /**
         * The smallest magnitude a DECIMAL(38) cannot hold, 10^38.
         */
        private static final BigInteger LIMIT = BigInteger.TEN.pow(38);

        Sum(final boolean distinct, final Budget budget) {
            super(distinct, budget);
        }

        /**
         * An exact sum, unscaled, within 38 digits; INVALID past them. A window frame's sum is checked as a group's.
         *
         * @param sum the sum
         * @return the sum, or an Err of kind INVALID
         */
        static Result<Object, ErrorDetails> exact(final BigInteger sum) {
            if (sum.abs().compareTo(LIMIT) >= 0) {
                return Result.fail(Kind.INVALID, "decimal overflow in \"SUM\": the sum needs more than 38 digits "
                        + "(cast the argument to DOUBLE)");
            }
            return Result.ok(sum);
        }

        @Override
        public Result<Object, ErrorDetails> result() {
            if (count == 0) {
                return Result.ok(null);
            }
            if (floating) {
                return Result.ok(doubles + ints.doubleValue());
            }
            return exact(ints);
        }
    }

    /**
     * AVG: NULL over no values; the exact sum scaled back to its value, then divided, as a double.
     */
    final class Average extends Numeric {

        private final int scale;

        Average(final boolean distinct, final Budget budget, final int scale) {
            super(distinct, budget);
            this.scale = scale;
        }

        @Override
        public Result<Object, ErrorDetails> result() {
            if (count == 0) {
                return Result.ok(null);
            }
            // 1.50 + 2.50 accumulates as 400 at scale 2, whose average is 2.0, not 200.
            return Result.ok(Accumulator.average(ints, scale, doubles, count));
        }
    }

    /**
     * MIN or MAX by {@link Kernels#compare}: binary by its bytes, booleans false first, numbers by value.
     */
    final class Extreme implements Accumulator {

        private final boolean min;
        private Object best;

        Extreme(final boolean min) {
            this.min = min;
        }

        @Override
        public void add(final Object value) {
            if (value == null) {
                return;
            }
            if (best == null) {
                best = value;
                return;
            }
            final var order = Kernels.compare(value, best);
            if (min ? order < 0 : order > 0) {
                best = value;
            }
        }

        @Override
        public Result<Object, ErrorDetails> result() {
            return Result.ok(best);
        }
    }

    /**
     * A DISTINCT call of an aggregate whose own accumulator does not deduplicate (the spread aggregates, the
     * quantiles, MODE): each value of the first argument reaches {@code inner} once, as DuckDB applies DISTINCT to the
     * first argument, and each new value is charged to the budget.
     */
    final class Distinct implements Accumulator {

        private final Accumulator inner;
        private final Budget budget;
        private final Set<Key> seen = new HashSet<>();

        Distinct(final Accumulator inner, final Budget budget) {
            this.inner = inner;
            this.budget = budget;
        }

        @Override
        public void add(final Object value) {
            if (fresh(seen, value, budget)) {
                inner.add(value);
            }
        }

        @Override
        public void add(final Object value, final List<Object> extras) {
            if (fresh(seen, value, budget)) {
                inner.add(value, extras);
            }
        }

        @Override
        public Result<Object, ErrorDetails> result() {
            return inner.result();
        }
    }

    /**
     * STDDEV and VARIANCE, sample or population, by Welford's update: a sample one of fewer than
     * two values is NULL, as in DuckDB.
     */
    final class Spread implements Accumulator {

        private final boolean sample;
        private final boolean variance;
        private final int scale;
        private long count;
        private double mean;
        private double squares;

        Spread(final boolean sample, final boolean variance, final int scale) {
            this.sample = sample;
            this.variance = variance;
            this.scale = scale;
        }

        @Override
        public void add(final Object value) {
            if (value == null) {
                return;
            }
            final var x = number(value, scale);
            count++;
            final var delta = x - mean;
            mean += delta / count;
            squares += delta * (x - mean);
        }

        @Override
        public Result<Object, ErrorDetails> result() {
            if (count == 0 || sample && count < 2) {
                return Result.ok(null);
            }
            final var spread = squares / (sample ? count - 1 : count);
            return Result.ok(variance ? spread : Math.sqrt(spread));
        }
    }

    /**
     * MEDIAN and the quantiles over a group's values, each charged to the budget: QUANTILE_CONT (and MEDIAN of a
     * number, a date, a timestamp or a time) interpolates between the two values about the fraction's position,
     * QUANTILE_DISC, QUANTILE (and MEDIAN of anything else) takes the value at the position below it, as in DuckDB.
     * The fraction is the first row's second argument that is not NULL.
     */
    final class Quantile implements Accumulator {

        private final PhysicalAggregateExpression aggregate;
        private final Budget budget;
        private final Double median;
        private final List<Object> values = new ArrayList<>();
        private Double fraction;
        private boolean failed;

        Quantile(final PhysicalAggregateExpression aggregate, final Budget budget, final Double median) {
            this.aggregate = aggregate;
            this.budget = budget;
            this.median = median;
        }

        /**
         * The microseconds of a date or timestamp since the epoch, or of a time of day.
         */
        private static long micros(final Object value) {
            return switch (value) {
                case Instant moment -> moment.getEpochSecond() * 1_000_000L + moment.getNano() / 1000;
                case Duration time -> time.toNanos() / 1000;
                default -> throw new IllegalStateException("not a temporal value: " + value);
            };
        }

        @Override
        public void add(final Object value) {
            add(value, List.of());
        }

        @Override
        public void add(final Object value, final List<Object> extras) {
            if (fraction == null && !failed) {
                fraction = median;
                if (fraction == null && extras.getFirst() != null) {
                    final var extra = aggregate.extras().getFirst();
                    final var checked = Functions.fraction(aggregate.function(),
                            number(extras.getFirst(), extra.scale() == null ? 0 : extra.scale()));
                    if (checked instanceof Ok<Double, ErrorDetails>(var read)) {
                        fraction = read;
                    } else {
                        failed = true;
                        budget.fail(checked.error());
                    }
                }
            }
            if (value == null) {
                return;
            }
            budget.charge(value);
            values.add(value);
        }

        @Override
        public Result<Object, ErrorDetails> result() {
            if (values.isEmpty()) {
                return Result.ok(null);
            }
            // Deadline.sort, which checks the deadline.
            final var order = values.toArray();
            if (Deadline.sort(order, Kernels::compare) instanceof Err<Void, ErrorDetails>(var error)) {
                return Result.err(error);
            }
            final var q = fraction == null ? 0.5 : fraction;
            final var position = (order.length - 1) * q;
            final var low = (int) Math.floor(position);
            final var type = aggregate.argument().type();
            final var temporal = type == DataType.DATE || type == DataType.TIMESTAMP || type == DataType.TIME;
            final var continuous = (aggregate.function().equals("QUANTILE_CONT")
                    || aggregate.function().equals("MEDIAN")) && (type.numeric() || temporal);
            if (!continuous) {
                return Result.ok(order[low]);
            }
            final var high = Math.min(low + 1, order.length - 1);
            if (temporal) {
                // Interpolated over microseconds: a date's midnight, a time of day.
                final var a = micros(order[low]);
                final var b = micros(order[high]);
                // The round is half away from zero; the values are sorted, so the step is never negative.
                final var at = a + Math.round((b - a) * (position - low));
                return Result.ok(type == DataType.TIME ? Duration.ofNanos(at * 1000)
                        : Instant.ofEpochSecond(Math.floorDiv(at, 1_000_000L), Math.floorMod(at, 1_000_000L) * 1000));
            }
            final var scale = aggregate.argument().scale() == null ? 0 : aggregate.argument().scale();
            final var a = number(order[low], scale);
            final var b = number(order[high], scale);
            final var value = a + (b - a) * (position - low);
            if (type != DataType.DECIMAL) {
                return Result.ok(value);
            }
            // A decimal stays one, rounded half away from zero at its scale.
            final var scaled = value * Math.pow(10.0, scale);
            return Result.ok(new BigDecimal(scaled < 0 ? scaled - 0.5 : scaled + 0.5).toBigInteger());
        }
    }

    /**
     * MODE: the most frequent value that is not NULL; of two as frequent, the first met, as in DuckDB. Each new value
     * is charged to the budget.
     */
    final class Mode implements Accumulator {

        private final Budget budget;
        private final Map<Key, Long> counts = new LinkedHashMap<>();
        private final Map<Key, Object> values = new HashMap<>();

        Mode(final Budget budget) {
            this.budget = budget;
        }

        @Override
        public void add(final Object value) {
            if (value == null) {
                return;
            }
            final var key = new Key(Collections.singletonList(value));
            final var count = counts.get(key);
            if (count == null) {
                budget.charge(value);
                values.put(key, value);
            }
            counts.put(key, count == null ? 1 : count + 1);
        }

        @Override
        public Result<Object, ErrorDetails> result() {
            Object best = null;
            var most = 0L;
            var seen = 0L;
            for (final var entry : counts.entrySet()) {
                // A loop over the held values checks the deadline.
                if (Deadline.check(seen++) instanceof Err<Void, ErrorDetails>(var error)) {
                    return Result.err(error);
                }
                if (entry.getValue() > most) {
                    most = entry.getValue();
                    best = values.get(entry.getKey());
                }
            }
            return Result.ok(best);
        }
    }

    /**
     * STRING_AGG, GROUP_CONCAT and LISTAGG: the values that are not NULL as text (their CAST to VARCHAR), joined by
     * the separator (the second argument, ',' without one; a row whose separator is NULL is left out), in the order
     * of the ORDER BY inside the call when it has one, a stable sort. Each text is charged to the budget.
     */
    final class Joined implements Accumulator {

        private final PhysicalAggregateExpression aggregate;
        private final Budget budget;
        private final List<Entry> entries = new ArrayList<>();

        Joined(final PhysicalAggregateExpression aggregate, final Budget budget) {
            this.aggregate = aggregate;
            this.budget = budget;
        }

        @Override
        public void add(final Object value) {
            add(value, List.of());
        }

        @Override
        public void add(final Object value, final List<Object> extras) {
            if (value == null) {
                return;
            }
            final var parameters = extras.size() - aggregate.order().size();
            final var separator = parameters > 0 ? extras.getFirst() : ",";
            if (parameters > 0 && separator == null) {
                return;
            }
            final var text = value instanceof String string ? string : Functions.text(value, aggregate.argument());
            budget.charge(text);
            entries.add(new Entry(text, separator instanceof Double number ? Doubles.text(number)
                    : String.valueOf(separator), extras.subList(parameters, extras.size())));
        }

        @Override
        public Result<Object, ErrorDetails> result() {
            if (entries.isEmpty()) {
                return Result.ok(null);
            }
            final var order = entries.toArray(Entry[]::new);
            // Deadline.sort, stable, and checking the deadline.
            if (!aggregate.order().isEmpty() && Deadline.sort(order,
                    (a, b) -> ordered(aggregate, a.keys(), b.keys())) instanceof Err<Void, ErrorDetails>(var error)) {
                return Result.err(error);
            }
            final var out = new StringBuilder(order[0].text());
            for (var i = 1; i < order.length; i++) {
                out.append(order[i].separator()).append(order[i].text());
            }
            return Result.ok(out.toString());
        }

        /**
         * One value's text, the separator before it and its ORDER BY keys.
         *
         * @param text      the value's text
         * @param separator the separator written before it
         * @param keys      its ORDER BY keys' values
         */
        private record Entry(String text, String separator, List<Object> keys) {
        }
    }

    /**
     * LIST and ARRAY_AGG: the values, NULLs kept, in input order or by the ORDER BY inside the call; NULL of no rows.
     * Each value is charged to the budget.
     */
    final class Listed implements Accumulator {

        private final PhysicalAggregateExpression aggregate;
        private final Budget budget;
        private final List<Entry> entries = new ArrayList<>();

        Listed(final PhysicalAggregateExpression aggregate, final Budget budget) {
            this.aggregate = aggregate;
            this.budget = budget;
        }

        @Override
        public void add(final Object value) {
            add(value, List.of());
        }

        @Override
        public void add(final Object value, final List<Object> extras) {
            budget.charge(value);
            entries.add(new Entry(value, extras.subList(extras.size() - aggregate.order().size(), extras.size())));
        }

        @Override
        public Result<Object, ErrorDetails> result() {
            if (entries.isEmpty()) {
                return Result.ok(null);
            }
            final var order = entries.toArray(Entry[]::new);
            // Deadline.sort, stable, and checking the deadline.
            if (!aggregate.order().isEmpty() && Deadline.sort(order,
                    (a, b) -> ordered(aggregate, a.keys(), b.keys())) instanceof Err<Void, ErrorDetails>(var error)) {
                return Result.err(error);
            }
            final var out = new ArrayList<Object>(order.length);
            for (final var entry : order) {
                out.add(entry.value());
            }
            return Result.ok(Collections.unmodifiableList(out));
        }

        /**
         * One value and its ORDER BY keys.
         *
         * @param value the value
         * @param keys  its ORDER BY keys' values
         */
        private record Entry(Object value, List<Object> keys) {
        }
    }

    /**
     * FIRST (the first value, NULL included) and ANY_VALUE (the first that is not NULL); with an ORDER BY inside the
     * call, the first in that order.
     */
    final class First implements Accumulator {

        private final PhysicalAggregateExpression aggregate;
        private final boolean skip;
        private boolean seen;
        private Object value;
        private List<Object> keys = List.of();

        First(final PhysicalAggregateExpression aggregate, final boolean skip) {
            this.aggregate = aggregate;
            this.skip = skip;
        }

        @Override
        public void add(final Object value) {
            add(value, List.of());
        }

        @Override
        public void add(final Object value, final List<Object> extras) {
            if (skip && value == null) {
                return;
            }
            final var row = extras.subList(extras.size() - aggregate.order().size(), extras.size());
            if (seen && (aggregate.order().isEmpty() || ordered(aggregate, row, keys) >= 0)) {
                return;
            }
            seen = true;
            this.value = value;
            this.keys = row;
        }

        @Override
        public Result<Object, ErrorDetails> result() {
            return Result.ok(value);
        }
    }

    /**
     * The value of a group's one row, INVALID for a second: a correlated scalar subquery's ({@link Functions#SINGLE}).
     */
    final class Single implements Accumulator {

        private long rows;
        private Object value;

        @Override
        public void add(final Object value) {
            rows++;
            this.value = value;
        }

        @Override
        public Result<Object, ErrorDetails> result() {
            if (rows > 1) {
                return Result.fail(Kind.INVALID, "A scalar subquery returned more than one row");
            }
            return Result.ok(value);
        }
    }

    /**
     * The number of a plain GROUP BY's one grouping set, 0. Under grouping sets the aggregate gives each set's number
     * in its place.
     */
    final class Zero implements Accumulator {

        @Override
        public void add(final Object value) {
        }

        @Override
        public Result<Object, ErrorDetails> result() {
            return Result.ok(0L);
        }
    }

    /**
     * ARG_MIN and ARG_MAX: the value at the least or greatest of the second argument, the rows where it is NULL left
     * out; of two as great, the first.
     */
    final class Argument implements Accumulator {

        private final boolean max;
        private Object value;
        private Object best;

        Argument(final boolean max) {
            this.max = max;
        }

        @Override
        public void add(final Object value) {
            throw new IllegalStateException("ARG_MIN takes two arguments");
        }

        @Override
        public void add(final Object value, final List<Object> extras) {
            final var by = extras.getFirst();
            if (by == null) {
                return;
            }
            if (best != null) {
                final var order = Kernels.compare(by, best);
                if (max ? order <= 0 : order >= 0) {
                    return;
                }
            }
            best = by;
            this.value = value;
        }

        @Override
        public Result<Object, ErrorDetails> result() {
            return Result.ok(value);
        }
    }

    /**
     * BOOL_AND and BOOL_OR over the values that are not NULL; NULL over none.
     */
    final class Truth implements Accumulator {

        private final boolean all;
        private Boolean state;

        Truth(final boolean all) {
            this.all = all;
        }

        @Override
        public void add(final Object value) {
            if (value == null) {
                return;
            }
            final var truth = (Boolean) value;
            state = all ? (state == null || state) && truth : state != null && state || truth;
        }

        @Override
        public Result<Object, ErrorDetails> result() {
            return Result.ok(state);
        }
    }

    /**
     * COUNT_IF: the rows where the condition is TRUE.
     */
    final class Tally implements Accumulator {

        private long count;

        @Override
        public void add(final Object value) {
            if (Boolean.TRUE.equals(value)) {
                count++;
            }
        }

        @Override
        public Result<Object, ErrorDetails> result() {
            return Result.ok(count);
        }
    }

    /**
     * PRODUCT: the double product of the values that are not NULL, NULL over none: {@code _ProductAccumulator}.
     */
    final class Product implements Accumulator {

        private final int scale;
        private Double product;

        Product(final int scale) {
            this.scale = scale;
        }

        @Override
        public void add(final Object value) {
            if (value == null) {
                return;
            }
            product = (product == null ? 1 : product) * number(value, scale);
        }

        @Override
        public Result<Object, ErrorDetails> result() {
            return Result.ok(product);
        }
    }
}

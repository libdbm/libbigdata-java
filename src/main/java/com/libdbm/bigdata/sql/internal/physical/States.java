package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.internal.Access;
import com.libdbm.bigdata.core.internal.Internals;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.internal.BoolMask;
import com.libdbm.bigdata.sql.internal.Kernels;
import com.libdbm.bigdata.sql.internal.expression.PhysicalAggregateExpression;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntBinaryOperator;

/**
 * One aggregate's state across every group of a table, updated a batch at a time from the batch's group ids (-1 for a
 * row left out of the table). COUNT, SUM and AVG hold their state in arrays ({@link Counts},
 * {@link Sums}); MIN and MAX find each batch's best row per group on the argument's buffers and give only that row's
 * value to the group's {@link Accumulator} ({@link Extremes}); any other aggregate (a DISTINCT call, one with a second
 * argument or an ORDER BY, every other function) and every global aggregate is an {@link Accumulator} per group
 * ({@link Boxed}). A FILTER feeds each only the rows where its condition is TRUE. Each answers as the accumulator it
 * replaces: the same values, types and order of float additions.
 */
abstract sealed class States permits States.Counts, States.Sums, States.Extremes, States.Boxed {

    private static final Access ACCESS = Internals.access();

    /**
     * The state of {@code aggregate} across the groups of a table, noted as typed or boxed ({@link Choice}).
     *
     * @param aggregate the aggregate
     * @param budget    the budget its DISTINCT and held values are charged to
     * @param keyed     whether the table has keys; a global aggregate is boxed
     * @return its state, of no groups
     */
    static States of(final PhysicalAggregateExpression aggregate, final Accumulator.Budget budget,
            final boolean keyed) {
        final var function = aggregate.function();
        final String reason;
        if (aggregate.distinct()) {
            reason = keyed ? "a DISTINCT " + function : "a global aggregate";
        } else if (!aggregate.extras().isEmpty() || !aggregate.order().isEmpty()) {
            reason = keyed ? function + " with extras or an ORDER BY" : "a global aggregate";
        } else {
            // A global COUNT, SUM and AVG have the typed state of a grouped one, their one group 0:
            // no BigInteger a row.
            final States typed = switch (function) {
                case "COUNT" -> new Counts(aggregate.argument() == null, !keyed);
                case "SUM" -> new Sums(false, scale(aggregate));
                case "AVG" -> new Sums(true, scale(aggregate));
                case "MIN" -> keyed ? new Extremes(true, new Boxed(aggregate, budget, false)) : null;
                case "MAX" -> keyed ? new Extremes(false, new Boxed(aggregate, budget, false)) : null;
                default -> null;
            };
            if (typed != null) {
                Choice.note("accumulator", true, function + " has typed state");
                return typed;
            }
            reason = keyed ? function : "a global aggregate";
        }
        Choice.note("accumulator", false, reason + " is boxed");
        return new Boxed(aggregate, budget, !keyed);
    }

    /**
     * The decimal scale of {@code aggregate}'s argument, 0 for any other type.
     */
    private static int scale(final PhysicalAggregateExpression aggregate) {
        return aggregate.argument() == null || aggregate.argument().scale() == null ? 0
                : aggregate.argument().scale();
    }

    /**
     * The length of an array of {@code length} that holds {@code groups} groups.
     */
    private static int room(final int length, final int groups) {
        return groups <= length ? length : Math.max(groups, Math.max(1024, length * 2));
    }

    /**
     * {@code column}'s null bitmap from its first row (a set bit is NULL), or null when no row is NULL.
     */
    private static byte[] nulls(final Column column) {
        return ACCESS.nulls(column);
    }

    /**
     * {@code column}'s integers as longs: its own buffer when it is one, read from {@link #at}, else its range
     * widened, read from 0.
     */
    private static long[] longs(final Column column) {
        return ACCESS.buffer(column) instanceof long[] values ? values : Lanes.widened(ACCESS.range(column));
    }

    /**
     * {@code column}'s floats as doubles, as {@link #longs} gives integers.
     */
    private static double[] doubles(final Column column) {
        return ACCESS.buffer(column) instanceof double[] values ? values : doubles(ACCESS.range(column));
    }

    /**
     * The index of {@code column}'s first row in what {@link #longs} or {@link #doubles} give.
     */
    private static int at(final Column column) {
        final var buffer = ACCESS.buffer(column);
        return buffer instanceof long[] || buffer instanceof double[] ? ACCESS.start(column) : 0;
    }

    /**
     * Whether row {@code i} is out: its group none, its FILTER not TRUE or its value NULL by {@code nulls}.
     */
    private static boolean out(final int group, final BoolMask mask, final byte[] nulls, final int i) {
        return group < 0 || mask != null && !mask.isTrue(i) || nulls != null && (nulls[i >> 3] & (1 << (i & 7))) != 0;
    }

    /**
     * A float buffer's values as doubles: the buffer itself when it already is one.
     */
    private static double[] doubles(final Object buffer) {
        if (buffer instanceof double[] values) {
            return values;
        }
        final var floats = (float[]) buffer;
        final var out = new double[floats.length];
        for (var i = 0; i < floats.length; i++) {
            out[i] = floats[i];
        }
        return out;
    }

    /**
     * Make room for {@code groups} groups.
     *
     * @param groups the groups
     */
    abstract void grow(int groups);

    /**
     * Add each of the {@code n} rows whose {@code ids} entry is a group, and whose {@code mask} is TRUE, to that group.
     *
     * @param ids      each row's group, -1 for a row left out
     * @param argument the argument's values, or null for {@code COUNT(*)}
     * @param mask     the FILTER's mask, or null for none
     * @param extras   the extras' columns and then the ORDER BY keys', or null for none
     * @param n        the rows
     */
    abstract void update(int[] ids, Column argument, BoolMask mask, Column[] extras, int n);

    /**
     * The result of group {@code group}.
     *
     * @param group the group
     * @return its value, of the aggregate's type, or null; an Err as the accumulator gives one
     */
    abstract Result<Object, ErrorDetails> result(int group);

    /**
     * The results of the first {@code groups} groups as a column of {@code type}: each group's {@link #result}, boxed,
     * where a state has no typed form of its own.
     *
     * @param name   the column's name
     * @param type   the aggregate's type
     * @param groups the groups
     * @return the column; an Err as {@link #result} gives one
     */
    Result<Column, ErrorDetails> column(final String name, final DataType type, final int groups) {
        final var values = new ArrayList<Object>(groups);
        for (var group = 0; group < groups; group++) {
            final var value = Malformed.unwrap(result(group));
            values.add(value);
        }
        return Kernels.values(name, type, values);
    }

    /**
     * COUNT(*) and COUNT(x): a count per group.
     */
    static final class Counts extends States {

        private final boolean star;
        // Whether every row is in the one group, 0: a batch is then counted whole, from its argument's NULL bitmap.
        private final boolean global;
        private long[] counts = new long[0];
        // Whether rows were counted from a NULL bitmap, noted once.
        private boolean noted;

        Counts(final boolean star, final boolean global) {
            this.star = star;
            this.global = global;
        }

        @Override
        void grow(final int groups) {
            final var size = room(counts.length, groups);
            if (size != counts.length) {
                counts = Arrays.copyOf(counts, size);
            }
        }

        @Override
        void update(final int[] ids, final Column argument, final BoolMask mask, final Column[] extras, final int n) {
            if (global && mask == null) {
                // COUNT(*) adds the rows, COUNT(x) those its argument's NULL bitmap leaves, reading no value
                // (Accumulator.Count.rows); a boxed column with NULLs is read a row at a time below.
                final var bitmap = star || argument == null ? null : nulls(argument);
                if (star || argument == null || !argument.nulls() || bitmap != null) {
                    if (!star && argument != null && !noted) {
                        noted = true;
                        Choice.note("accumulator", true, "COUNT reads the NULL bitmap alone");
                    }
                    counts[0] += bitmap == null ? n : n - Accumulator.Count.ones(bitmap, n);
                    return;
                }
            }
            if (star || argument == null || !argument.nulls()) {
                for (var i = 0; i < n; i++) {
                    if (!out(ids[i], mask, null, i)) {
                        counts[ids[i]]++;
                    }
                }
                return;
            }
            final var nulls = nulls(argument);
            for (var i = 0; i < n; i++) {
                // A boxed column has no bitmap, so its NULLs are read a row at a time.
                if (!out(ids[i], mask, nulls, i) && (nulls != null || !argument.isNull(i))) {
                    counts[ids[i]]++;
                }
            }
        }

        @Override
        Result<Object, ErrorDetails> result(final int group) {
            return Result.ok(counts[group]);
        }

        /**
         * The counts themselves, as an INT64 column with no NULL.
         */
        @Override
        Result<Column, ErrorDetails> column(final String name, final DataType type, final int groups) {
            return Result.ok(ACCESS.integers(name, DataType.INT64, Arrays.copyOf(counts, groups), null));
        }
    }

    /**
     * SUM and AVG, exact as {@link Accumulator.Numeric} is: per group an int64 sum that carries into a
     * {@link BigInteger} only when it would overflow, a double sum, and the count of values added.
     * Integer, float and primitive decimal columns are read on their buffers; any other column a value
     * at a time, as the accumulator reads it.
     */
    static final class Sums extends States {

        private final boolean average;
        private final int scale;
        // A group's integer sum past int64, beside its small sum.
        private final Map<Integer, BigInteger> big = new HashMap<>();
        private long[] small = new long[0];
        private long[] counts = new long[0];
        private double[] doubles = new double[0];
        private boolean[] floats = new boolean[0];
        // Whether a batch was read a value at a time, noted once.
        private boolean boxed;
        // Whether an integer may have been added to a group: until then every value was a double, so floats is not
        // written a row.
        private boolean exact;

        Sums(final boolean average, final int scale) {
            this.average = average;
            this.scale = scale;
        }

        @Override
        void grow(final int groups) {
            final var size = room(counts.length, groups);
            if (size != counts.length) {
                small = Arrays.copyOf(small, size);
                counts = Arrays.copyOf(counts, size);
                doubles = Arrays.copyOf(doubles, size);
                floats = Arrays.copyOf(floats, size);
            }
        }

        /**
         * Before an integer is added: every group with a value so far added only doubles.
         */
        private void mark() {
            if (exact) {
                return;
            }
            exact = true;
            for (var g = 0; g < counts.length; g++) {
                if (counts[g] != 0) {
                    floats[g] = true;
                }
            }
        }

        /**
         * Add {@code value} to group {@code g}'s int64 sum, carrying the sum so far when it would overflow.
         */
        private void add(final int g, final long value) {
            final var total = small[g];
            final var sum = total + value;
            if (((total ^ sum) & (value ^ sum)) < 0) {
                big.merge(g, BigInteger.valueOf(total), BigInteger::add);
                small[g] = value;
            } else {
                small[g] = sum;
            }
        }

        /**
         * Add one boxed value to group {@code g}, as {@link Accumulator.Numeric#add} adds it.
         */
        private void add(final int g, final Object value) {
            counts[g]++;
            switch (value) {
                case BigInteger unscaled when unscaled.bitLength() < 64 -> add(g, unscaled.longValue());
                case BigInteger unscaled -> big.merge(g, unscaled, BigInteger::add);
                case Double number -> {
                    floats[g] = true;
                    doubles[g] += number;
                }
                case Float number -> {
                    floats[g] = true;
                    doubles[g] += number;
                }
                case Number whole -> add(g, whole.longValue());
                // SUM of a boolean counts its TRUEs; AVG refuses one when planned.
                case Boolean flag -> add(g, flag ? 1L : 0L);
                default -> throw new IllegalArgumentException("Not a number: " + value);
            }
        }

        @Override
        void update(final int[] ids, final Column argument, final BoolMask mask, final Column[] extras, final int n) {
            if (argument == null) {
                return;
            }
            final var nulls = nulls(argument);
            switch (argument) {
                case IntegerColumn integers -> {
                    mark();
                    final var raw = longs(integers);
                    final var at = at(integers);
                    for (var i = 0; i < n; i++) {
                        final var g = ids[i];
                        if (!out(g, mask, nulls, i)) {
                            counts[g]++;
                            add(g, raw[at + i]);
                        }
                    }
                }
                case FloatColumn numbers -> {
                    final var raw = doubles(numbers);
                    final var at = at(numbers);
                    for (var i = 0; i < n; i++) {
                        final var g = ids[i];
                        if (!out(g, mask, nulls, i)) {
                            counts[g]++;
                            if (exact) {
                                floats[g] = true;
                            }
                            doubles[g] += raw[at + i];
                        }
                    }
                }
                case Column primitive when ACCESS.primitive(primitive) && primitive.type() == DataType.DECIMAL -> {
                    mark();
                    final var raw = (long[]) ACCESS.buffer(primitive);
                    final var at = ACCESS.start(primitive);
                    for (var i = 0; i < n; i++) {
                        final var g = ids[i];
                        if (!out(g, mask, nulls, i)) {
                            counts[g]++;
                            add(g, raw[at + i]);
                        }
                    }
                }
                default -> {
                    if (!boxed) {
                        boxed = true;
                        Choice.note("accumulator", false, "a " + argument.type() + " batch is read boxed");
                    }
                    mark();
                    for (var i = 0; i < n; i++) {
                        final var g = ids[i];
                        if (!out(g, mask, null, i)) {
                            final var value = argument.value(i);
                            if (value != null) {
                                add(g, value);
                            }
                        }
                    }
                }
            }
        }

        /**
         * Group {@code g}'s exact integer (or unscaled decimal) sum.
         */
        private BigInteger total(final int g) {
            final var carried = big.isEmpty() ? null : big.get(g);
            final var sum = BigInteger.valueOf(small[g]);
            return carried == null ? sum : carried.add(sum);
        }

        /**
         * Group {@code g}'s exact sum as a double, as {@link #total} rounds: no BigInteger while it is in int64.
         */
        private double real(final int g) {
            return big.isEmpty() || !big.containsKey(g) ? (double) small[g] : total(g).doubleValue();
        }

        /**
         * Group {@code g}'s average, as {@link Accumulator#average} divides it: a decimal's exact sum once.
         */
        private double mean(final int g) {
            return scale == 0 ? (real(g) + doubles[g]) / counts[g]
                    : Accumulator.average(total(g), scale, doubles[g], counts[g]);
        }

        @Override
        Result<Object, ErrorDetails> result(final int group) {
            if (counts[group] == 0) {
                return Result.ok(null);
            }
            if (average) {
                // 1.50 + 2.50 accumulates as 400 at scale 2, whose average is 2.0, not 200.
                return Result.ok(mean(group));
            }
            return !exact || floats[group] ? Result.ok(doubles[group] + real(group))
                    : Accumulator.Sum.exact(total(group));
        }

        /**
         * A float result in a {@code double[]}: AVG, and a SUM whose every group with a value added a float; any other
         * boxed, as {@link #result} gives it.
         */
        @Override
        Result<Column, ErrorDetails> column(final String name, final DataType type, final int groups) {
            var typed = type == DataType.FLOAT64;
            if (typed && !average && exact) {
                for (var g = 0; g < groups && typed; g++) {
                    typed = counts[g] == 0 || floats[g];
                }
            }
            if (!typed) {
                return super.column(name, type, groups);
            }
            final var data = new double[groups];
            byte[] missing = null;
            for (var g = 0; g < groups; g++) {
                final var count = counts[g];
                if (count == 0) {
                    missing = missing == null ? new byte[(groups + 7) >> 3] : missing;
                    missing[g >> 3] |= (byte) (1 << (g & 7));
                } else {
                    data[g] = average ? mean(g) : doubles[g] + real(g);
                }
            }
            return Result.ok(ACCESS.floats(name, DataType.FLOAT64, data, missing));
        }
    }

    /**
     * MIN and MAX: each batch's best row per group found on the argument's buffers ({@link #order}), and only that
     * row's value given to the group's accumulator, so a batch boxes a value a group rather than a row.
     * A column with no such order (a boolean, binary, nested or boxed one) is read a value at a
     * time.
     */
    static final class Extremes extends States {

        private final boolean min;
        private final Boxed state;
        // Each group's best row in the batch being read, -1 for none.
        private int[] rows = new int[0];
        // Whether a batch was read a value at a time, noted once.
        private boolean boxed;

        Extremes(final boolean min, final Boxed state) {
            this.min = min;
            this.state = state;
        }

        /**
         * The order of two rows of {@code column} as {@code Kernels.compare} orders their values, on its buffers:
         * integers and a date, timestamp, time or decimal column's integers by value, floats with NaN above every
         * number and -0.0 equal to 0.0, text by its UTF-8 bytes (code-point order). Null for another column.
         */
        private static IntBinaryOperator order(final Column column) {
            return switch (column) {
                case IntegerColumn integers -> {
                    final var raw = longs(integers);
                    final var at = at(integers);
                    yield (i, j) -> Long.compare(raw[at + i], raw[at + j]);
                }
                case FloatColumn numbers -> {
                    final var raw = doubles(numbers);
                    final var at = at(numbers);
                    yield (i, j) -> raw[at + i] == raw[at + j] ? 0 : Double.compare(raw[at + i], raw[at + j]);
                }
                case StringColumn text -> {
                    final var bytes = (byte[]) ACCESS.buffer(text);
                    final var offsets = ACCESS.offsets(text);
                    yield (i, j) -> Arrays.compareUnsigned(bytes, offsets[i], offsets[i + 1], bytes, offsets[j],
                            offsets[j + 1]);
                }
                case Column primitive when ACCESS.primitive(primitive) -> {
                    final var raw = (long[]) ACCESS.buffer(primitive);
                    final var at = ACCESS.start(primitive);
                    yield (i, j) -> Long.compare(raw[at + i], raw[at + j]);
                }
                default -> null;
            };
        }

        @Override
        void grow(final int groups) {
            state.grow(groups);
            final var size = room(rows.length, groups);
            if (size != rows.length) {
                final var length = rows.length;
                rows = Arrays.copyOf(rows, size);
                Arrays.fill(rows, length, size, -1);
            }
        }

        @Override
        void update(final int[] ids, final Column argument, final BoolMask mask, final Column[] extras, final int n) {
            final var order = order(argument);
            if (order == null) {
                if (!boxed) {
                    boxed = true;
                    Choice.note("accumulator", false, "a " + argument.type() + " batch is read boxed");
                }
                state.update(ids, argument, mask, extras, n);
                return;
            }
            final var nulls = nulls(argument);
            final var touched = new int[n];
            var count = 0;
            for (var i = 0; i < n; i++) {
                final var g = ids[i];
                if (out(g, mask, nulls, i)) {
                    continue;
                }
                final var row = rows[g];
                if (row < 0) {
                    rows[g] = i;
                    touched[count++] = g;
                } else {
                    final var compared = order.applyAsInt(i, row);
                    if (min ? compared < 0 : compared > 0) {
                        rows[g] = i;
                    }
                }
            }
            for (var t = 0; t < count; t++) {
                final var g = touched[t];
                state.accumulators.get(g).add(argument.value(rows[g]));
                rows[g] = -1;
            }
        }

        @Override
        Result<Object, ErrorDetails> result(final int group) {
            return state.result(group);
        }
    }

    /**
     * Any other aggregate: an {@link Accumulator} per group, fed a value at a time. A global
     * aggregate's one group with no FILTER or extras takes each batch whole ({@link Accumulator#rows}), so a
     * COUNT reads its argument's NULL bitmap alone.
     */
    static final class Boxed extends States {

        private final PhysicalAggregateExpression aggregate;
        private final Accumulator.Budget budget;
        // Whether every row is in the one group, 0.
        private final boolean global;
        private final List<Accumulator> accumulators = new ArrayList<>();

        Boxed(final PhysicalAggregateExpression aggregate, final Accumulator.Budget budget, final boolean global) {
            this.aggregate = aggregate;
            this.budget = budget;
            this.global = global;
        }

        @Override
        void grow(final int groups) {
            while (accumulators.size() < groups) {
                accumulators.add(Accumulator.of(aggregate, budget));
            }
        }

        @Override
        void update(final int[] ids, final Column argument, final BoolMask mask, final Column[] extras, final int n) {
            if (global && mask == null && extras == null) {
                accumulators.getFirst().rows(argument, n);
                return;
            }
            for (var i = 0; i < n; i++) {
                final var g = ids[i];
                if (out(g, mask, null, i)) {
                    continue;
                }
                final var value = argument == null ? null : argument.value(i);
                if (extras == null) {
                    accumulators.get(g).add(value);
                } else {
                    final var values = new ArrayList<Object>(extras.length);
                    for (final var extra : extras) {
                        values.add(extra.value(i));
                    }
                    accumulators.get(g).add(value, values);
                }
            }
        }

        @Override
        Result<Object, ErrorDetails> result(final int group) {
            return accumulators.get(group).result();
        }
    }
}

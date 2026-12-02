package com.libdbm.bigdata.sql.internal.expression;

import com.libdbm.bigdata.core.*;
import com.libdbm.bigdata.core.internal.Access;
import com.libdbm.bigdata.core.internal.Internals;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.BoolMask;
import com.libdbm.bigdata.sql.internal.Kernels;
import com.libdbm.bigdata.sql.internal.physical.Choice;

import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.util.*;

/**
 * {@code CASE WHEN ... THEN ... [ELSE ...] END}. The planner types it as the common type of its results; a decimal
 * result holds every result ({@link PhysicalExpression#decimal}: the widest scale and integer part, at most 38 digits),
 * and a timestamp settles on their widest fractional-seconds precision.
 *
 * @param whens     the branches, in order
 * @param otherwise the ELSE result, or null for none (NULL)
 * @param type      the result type
 */
public record PhysicalCaseExpression(List<When> whens, PhysicalExpression otherwise, DataType type)
        implements PhysicalExpression {

    private static final Access ACCESS = Internals.access();

    /**
     * The types a primitive column holds.
     */
    private static final Set<DataType> PRIMITIVE = Set.of(DataType.DATE, DataType.TIMESTAMP, DataType.TIME,
            DataType.DECIMAL);

    /**
     * The largest unscaled value a primitive decimal holds: 18 digits.
     */
    private static final BigInteger EIGHTEEN = BigInteger.valueOf(999_999_999_999_999_999L);

    /**
     * Checks the components.
     *
     * @param whens     the branches, at least one
     * @param otherwise the ELSE result, or null
     * @param type      the result type
     */
    public PhysicalCaseExpression {
        whens = List.copyOf(whens);
        Objects.requireNonNull(type, "type");
    }

    /**
     * Whether {@code side} fails on no row: a literal or a column.
     */
    private static boolean total(final PhysicalExpression side) {
        return side instanceof PhysicalLiteralExpression || side instanceof PhysicalColumnExpression;
    }

    /**
     * An integer column's values as longs, from its first row: its own buffer when it holds just them.
     */
    private static long[] longs(final IntegerColumn column) {
        if (ACCESS.buffer(column) instanceof long[]) {
            return (long[]) ACCESS.range(column);
        }
        final var out = new long[column.size()];
        for (var i = 0; i < out.length; i++) {
            out[i] = column.toLong(i);
        }
        return out;
    }

    /**
     * A float column's values as doubles, from its first row: its own buffer when it holds just them.
     */
    private static double[] doubles(final FloatColumn column) {
        if (ACCESS.buffer(column) instanceof double[]) {
            return (double[]) ACCESS.range(column);
        }
        final var out = new double[column.size()];
        for (var i = 0; i < out.length; i++) {
            out[i] = column.toDouble(i);
        }
        return out;
    }

    /**
     * The rows {@code picked} of {@code batch} for {@code expression}: the batch itself when it picks every row.
     */
    private static Result<Batch, ErrorDetails> on(final Batch batch, final int[] picked,
                                                  final PhysicalExpression expression) {
        return picked.length == batch.rows() ? Result.ok(batch) : PhysicalExpression.subset(batch, picked, expression);
    }

    /**
     * The results, the ELSE last when there is one.
     */
    private List<PhysicalExpression> results() {
        final var results = new ArrayList<PhysicalExpression>();
        for (final var when : whens) {
            results.add(when.result());
        }
        if (otherwise != null) {
            results.add(otherwise);
        }
        return results;
    }

    @Override
    public Integer scale() {
        return type == DataType.DECIMAL ? PhysicalExpression.decimal(results()).scale() : null;
    }

    @Override
    public Integer precision() {
        return type == DataType.DECIMAL ? PhysicalExpression.decimal(results()).precision() : null;
    }

    @Override
    public Optional<Set<PhysicalColumnExpression>> references() {
        final var all = new ArrayList<PhysicalExpression>();
        for (final var when : whens) {
            all.add(when.condition());
            all.add(when.result());
        }
        if (otherwise != null) {
            all.add(otherwise);
        }
        return PhysicalExpression.union(all);
    }

    /**
     * Each WHEN's condition is evaluated only on the rows no earlier WHEN took, and each result only on the rows its
     * condition selected, so a branch that would fail (an integer overflow, say) is never evaluated on a row that
     * does not reach it, as SQL requires. Each value is coerced to the result's type and scale.
     */
    @Override
    public Result<Column, ErrorDetails> column(final Batch batch) {
        final var chosen = choose(batch);
        if (!(chosen instanceof Ok<Optional<Column>, ErrorDetails>(var typed))) {
            return chosen.cast();
        }
        if (typed.isPresent()) {
            return Result.ok(typed.get());
        }
        final var rows = batch.rows();
        final var out = new ArrayList<Object>(Arrays.asList(new Object[rows]));
        var remaining = new int[rows];
        for (var i = 0; i < rows; i++) {
            remaining[i] = i;
        }
        for (final var when : whens) {
            if (remaining.length == 0) {
                break;
            }
            final var condition = when.condition();
            final var mask = on(batch, remaining, condition).then(condition::mask);
            if (!(mask instanceof Ok<BoolMask, ErrorDetails>(var tested))) {
                return mask.cast();
            }
            final var taken = new int[remaining.length];
            final var left = new int[remaining.length];
            var took = 0;
            var kept = 0;
            for (var j = 0; j < remaining.length; j++) {
                if (tested.isTrue(j)) {
                    taken[took++] = remaining[j];
                } else {
                    left[kept++] = remaining[j];
                }
            }
            final var placed = place(batch, Arrays.copyOf(taken, took), when.result(), out);
            if (!placed.ok()) {
                return placed.cast();
            }
            remaining = Arrays.copyOf(left, kept);
        }
        if (otherwise != null) {
            final var placed = place(batch, remaining, otherwise, out);
            if (!placed.ok()) {
                return placed.cast();
            }
        }
        return Kernels.values("expr", type, out);
    }

    /**
     * {@code CASE WHEN c THEN x ELSE y END} with {@code x} and {@code y} columns or literals of an int64, float64,
     * date, timestamp, time or decimal CASE, which fail on no row, so each is read where it stands: one pass picks each
     * row's value by the condition, with no row lists made. The column is the one the boxed
     * path gives: its values, its type, nullable only where a row is null.
     *
     * @return the column, or empty for another shape or a side with no typed form ({@link #slot}), for the boxed path
     */
    private Result<Optional<Column>, ErrorDetails> choose(final Batch batch) {
        if (whens.size() != 1 || !total(whens.getFirst().result()) || (otherwise != null && !total(otherwise))) {
            Choice.note("case", false, "another shape");
            return Result.ok(Optional.empty());
        }
        final var floats = type == DataType.FLOAT64;
        if (type != DataType.INT64 && !floats && !PRIMITIVE.contains(type)) {
            Choice.note("case", false, "a type with no typed buffer");
            return Result.ok(Optional.empty());
        }
        final var target = scale() == null ? 0 : scale();
        final var then = slot(whens.getFirst().result(), batch, target);
        if (!(then instanceof Ok<Slot, ErrorDetails>(var yes))) {
            return then.cast();
        }
        final var other = otherwise == null ? Result.<Slot, ErrorDetails>ok(Slot.NONE)
                : slot(otherwise, batch, target);
        if (!(other instanceof Ok<Slot, ErrorDetails>(var no))) {
            return other.cast();
        }
        if (yes == null || no == null) {
            Choice.note("case", false, "a side with no typed form");
            return Result.ok(Optional.empty());
        }
        final var mask = whens.getFirst().condition().mask(batch);
        if (!(mask instanceof Ok<BoolMask, ErrorDetails>(var tested))) {
            return mask.cast();
        }
        final var rows = batch.rows();
        final var size = (rows + 7) >> 3;
        // Every row starts with the ELSE side, copied in bulk; the rows the condition takes are then given the THEN
        // side.
        final var nulls = new byte[size];
        if (no.empty()) {
            Arrays.fill(nulls, (byte) 0xFF);
        } else if (no.nulls() != null) {
            System.arraycopy(no.nulls(), 0, nulls, 0, size);
        }
        final var ints = floats ? null : new long[rows];
        final var doubles = floats ? new double[rows] : null;
        if (floats) {
            if (no.doubles() != null) {
                System.arraycopy(no.doubles(), 0, doubles, 0, rows);
            } else if (no.constant() != null) {
                Arrays.fill(doubles, no.constant().doubleValue());
            }
        } else if (no.ints() != null) {
            System.arraycopy(no.ints(), 0, ints, 0, rows);
        } else if (no.constant() != null) {
            Arrays.fill(ints, no.constant().longValue());
        }
        final var yesInt = yes.constant() == null ? 0 : yes.constant().longValue();
        final var yesDouble = yes.constant() == null ? 0 : yes.constant().doubleValue();
        for (var i = 0; i < rows; i++) {
            if (!tested.isTrue(i)) {
                continue;
            }
            final var bit = (byte) (1 << (i & 7));
            if (yes.empty() || (yes.nulls() != null && (yes.nulls()[i >> 3] & bit) != 0)) {
                nulls[i >> 3] |= bit;
                continue;
            }
            nulls[i >> 3] &= (byte) ~bit;
            if (floats) {
                doubles[i] = yes.doubles() != null ? yes.doubles()[i] : yesDouble;
            } else {
                ints[i] = yes.ints() != null ? yes.ints()[i] : yesInt;
            }
        }
        if ((rows & 7) != 0) {
            nulls[size - 1] &= (byte) ((1 << (rows & 7)) - 1);
        }
        var missing = false;
        for (final var each : nulls) {
            if (each != 0) {
                missing = true;
                break;
            }
        }
        final var bitmap = missing ? nulls : null;
        Choice.note("case", true, "one pass");
        return Result.ok(Optional.of(floats ? ACCESS.floats("expr", DataType.FLOAT64, doubles, bitmap)
                : PRIMITIVE.contains(type) ? ACCESS.primitives("expr", type, ints, bitmap)
                : ACCESS.integers("expr", DataType.INT64, ints, bitmap)));
    }

    /**
     * {@code side}, a column or literal of this CASE, as a {@link Slot} of the CASE's typed buffer, or null when its
     * values have no form there. A literal the result type does not take is null too, so the
     * boxed path reports it on the rows that reach it.
     */
    private Result<Slot, ErrorDetails> slot(final PhysicalExpression side, final Batch batch, final int scale) {
        if (side instanceof PhysicalLiteralExpression literal) {
            final var coerced = Kernels.coerce(literal.value(), literal.scale() == null ? 0 : literal.scale(), type,
                    scale);
            if (!(coerced instanceof Ok<Object, ErrorDetails>(var value))) {
                return Result.ok(null);
            }
            if (value == null) {
                return Result.ok(Slot.NONE);
            }
            final var raw = raw(value);
            return Result.ok(raw == null ? null : new Slot(null, null, raw, null, false));
        }
        return side.column(batch).map(column -> {
            if (column.type() == DataType.NULL) {
                return Slot.NONE;
            }
            // A slot is indexed from 0: a slice's values and bitmap from its first row.
            final var nulls = ACCESS.nulls(column);
            if (type == DataType.INT64 && column instanceof IntegerColumn integers) {
                return new Slot(longs(integers), null, null, nulls, false);
            }
            if (type == DataType.FLOAT64 && column instanceof FloatColumn floats) {
                return new Slot(null, doubles(floats), null, nulls, false);
            }
            final var from = side.scale() == null ? 0 : side.scale();
            if (ACCESS.primitive(column) && column.type() == type && from == scale) {
                return new Slot((long[]) ACCESS.range(column), null, null, nulls, false);
            }
            return null;
        });
    }

    /**
     * A coerced literal of this CASE's type as the number its typed buffer holds, or null when it has none.
     */
    private Number raw(final Object value) {
        return switch (value) {
            case Double number when type == DataType.FLOAT64 -> number;
            case Long number when type == DataType.INT64 -> number;
            case Integer number when type == DataType.INT64 -> number.longValue();
            case Short number when type == DataType.INT64 -> number.longValue();
            case Byte number when type == DataType.INT64 -> number.longValue();
            case BigInteger unscaled when type == DataType.DECIMAL && unscaled.abs().compareTo(EIGHTEEN) <= 0 ->
                    unscaled.longValue();
            case Instant _, Duration _ -> ACCESS.encode("expr", type, List.of(value), false)
                    .map(column -> ((long[]) ACCESS.buffer(column))[0]).orElse(null);
            default -> null;
        };
    }

    /**
     * {@code result} evaluated on the rows {@code picked}, each value coerced and placed in {@code out}.
     */
    private Result<Void, ErrorDetails> place(final Batch batch, final int[] picked, final PhysicalExpression result,
                                             final List<Object> out) {
        if (picked.length == 0) {
            return Result.ok(null);
        }
        final var evaluated = on(batch, picked, result).then(result::column);
        if (!(evaluated instanceof Ok<Column, ErrorDetails>(var values))) {
            return evaluated.cast();
        }
        final var target = scale() == null ? 0 : scale();
        for (var j = 0; j < picked.length; j++) {
            final var coerced = Kernels.coerce(values.value(j), result.scale() == null ? 0 : result.scale(), type,
                    target);
            if (!(coerced instanceof Ok<Object, ErrorDetails>(var value))) {
                return coerced.cast();
            }
            out.set(picked[j], value);
        }
        return Result.ok(null);
    }

    /**
     * One {@code WHEN condition THEN result}.
     *
     * @param condition the condition
     * @param result    the value where the condition holds
     */
    public record When(PhysicalExpression condition, PhysicalExpression result) {

        /**
         * Checks the components.
         *
         * @param condition the condition
         * @param result    the result
         */
        public When {
            Objects.requireNonNull(condition, "condition");
            Objects.requireNonNull(result, "result");
        }
    }

    /**
     * One side of a two-way CASE ({@link #choose}): its integers or doubles, or one constant, and its null bitmap, or
     * NULL throughout.
     *
     * @param ints     the side's integers, or null
     * @param doubles  the side's doubles, or null
     * @param constant the side's one value, or null
     * @param nulls    the side's null bitmap, or null when it has no null
     * @param empty    whether the side is NULL on every row
     */
    private record Slot(long[] ints, double[] doubles, Number constant, byte[] nulls, boolean empty) {

        /**
         * NULL on every row.
         */
        static final Slot NONE = new Slot(null, null, null, null, true);
    }
}

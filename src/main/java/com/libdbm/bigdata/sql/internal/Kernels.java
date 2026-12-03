package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FixedColumn;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Access;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Doubles;
import com.libdbm.bigdata.core.internal.Internals;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.core.internal.Stats;
import com.libdbm.bigdata.sql.internal.physical.Choice;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static com.libdbm.bigdata.core.internal.Calendar.DAY;

/**
 * Vectorized kernels over columns. Comparison, arithmetic, three-valued logic, gather and
 * concat. Integer and float columns are read from their primitive buffers; boxed columns by value. Every comparison
 * follows SQL three-valued logic: a null operand is UNKNOWN.
 *
 * <p>A fault in the data (an integer overflow, an ordered comparison of values of different types) is an Err of kind
 * {@link Kind#INVALID}.
 */
public final class Kernels {

    /**
     * A moment as its text in UTC, to the millisecond.
     */
    private static final DateTimeFormatter STAMP = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSS")
            .withZone(ZoneOffset.UTC);

    private static final Access ACCESS = Internals.access();

    /**
     * The smallest magnitude a DECIMAL(38) cannot hold, 10^38.
     */
    private static final BigInteger DECIMAL = BigInteger.TEN.pow(38);

    /**
     * Nanoseconds a day and a microsecond: the units of a date and of a timestamp or time against a literal.
     */
    private static final BigInteger DAYS = BigInteger.valueOf(86_400_000_000_000L);
    private static final BigInteger MICROSECOND = BigInteger.valueOf(1000);

    /**
     * The largest unscaled value a primitive decimal holds: 18 digits.
     */
    private static final long EIGHTEEN = 999_999_999_999_999_999L;

    /**
     * 10^0 to 10^18.
     */
    private static final long[] TENS = new long[19];

    static {
        TENS[0] = 1;
        for (var i = 1; i < TENS.length; i++) {
            TENS[i] = TENS[i - 1] * 10;
        }
    }

    private Kernels() {
    }

    /**
     * The order of two non-null values of the same kind: booleans as false before true, binary as unsigned bytes with
     * a shorter prefix first, numbers by value (-0.0 equal to 0.0, NaN equal to NaN and after every number), text by
     * code point ({@code Stats.compare}), UUIDs as their bytes unsigned ({@link Conversions#compare(UUID, UUID)}), lists element by element and structs and maps entry by entry as
     * DuckDB orders them ({@link #nested}), anything else by {@link Comparable#compareTo}. Shared by comparisons, MIN
     * and MAX, and sorting. Throws {@link ClassCastException} for values that do not compare.
     *
     * @param a the first value, not null
     * @param b the second value, not null
     * @return a negative number, zero or a positive number as {@code a} is before, equal to or after {@code b}
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public static int compare(final Object a, final Object b) {
        if (a instanceof Boolean x && b instanceof Boolean y) {
            return Boolean.compare(x, y);
        }
        if (a instanceof byte[] x && b instanceof byte[] y) {
            return bytes(x, y);
        }
        if (a instanceof String x && b instanceof String y) {
            return Stats.compare(x, y);
        }
        if (a instanceof UUID x && b instanceof UUID y) {
            return Conversions.compare(x, y);
        }
        if (number(a) && number(b)) {
            // An integer against a double exactly, -0.0 equal to 0.0, and NaN equal to NaN and above every other
            // number.
            return Stats.compare((Number) a, (Number) b);
        }
        if (a instanceof List<?> x && b instanceof List<?> y) {
            return nested(x, y);
        }
        if (a instanceof Map<?, ?> x && b instanceof Map<?, ?> y) {
            return nested(entries(x), entries(y));
        }
        return ((Comparable) a).compareTo(b);
    }

    /**
     * The order of two lists as DuckDB orders LIST values: element by element, a NULL element equal to another
     * and after every value, and a list that is a prefix of the other first. Its elements order by {@link #compare}.
     *
     * @param a the first list, not null
     * @param b the second list, not null
     * @return a negative number, zero or a positive number as {@code a} is before, equal to or after {@code b}
     */
    public static int nested(final List<?> a, final List<?> b) {
        final var shorter = Math.min(a.size(), b.size());
        for (var i = 0; i < shorter; i++) {
            final var x = a.get(i);
            final var y = b.get(i);
            if (x == null || y == null) {
                if (x == null && y == null) {
                    continue;
                }
                return x == null ? 1 : -1;
            }
            final var sign = compare(x, y);
            if (sign != 0) {
                return sign;
            }
        }
        return Integer.compare(a.size(), b.size());
    }

    /**
     * A struct's or map's entries in order, each as its key and value.
     */
    private static List<List<Object>> entries(final Map<?, ?> map) {
        final var out = new ArrayList<List<Object>>(map.size());
        for (final var entry : map.entrySet()) {
            out.add(Arrays.asList(entry.getKey(), entry.getValue()));
        }
        return out;
    }

    private static int bytes(final byte[] a, final byte[] b) {
        final var shared = Math.min(a.length, b.length);
        for (var i = 0; i < shared; i++) {
            final var difference = (a[i] & 0xff) - (b[i] & 0xff);
            if (difference != 0) {
                return difference;
            }
        }
        return a.length - b.length;
    }

    /**
     * {@code column [NOT] IN (values)} in one pass over the column. A null value is UNKNOWN; a hit is TRUE (FALSE
     * when {@code negated}); a miss is UNKNOWN when {@code values} holds a null (the row might have matched it), else
     * FALSE (TRUE when {@code negated}). The values must be ones whose {@code equals} and {@code hashCode} agree with
     * the engine's comparisons; the IN expression decides when that holds.
     *
     * @param column  the values tested
     * @param values  the list, as a set; it may hold a null
     * @param negated true for {@code NOT IN}
     * @return the mask, one row per row of {@code column}
     */
    public static BoolMask isIn(final Column column, final Set<Object> values, final boolean negated) {
        final var n = column.size();
        final var mask = new BoolMask(n);
        final var hasNull = values.stream().anyMatch(Objects::isNull);
        if (column instanceof StringColumn strings) {
            // Test each distinct value once, then spread the answer by code.
            final var codes = ACCESS.codes(strings);
            final var hits = new boolean[codes.firsts().length];
            for (var code = 0; code < hits.length; code++) {
                final var value = strings.toString(codes.firsts()[code]);
                hits[code] = value != null && values.contains(value);
            }
            for (var i = 0; i < n; i++) {
                if (strings.isNull(i)) {
                    mask.nullify(i);
                } else if (hits[codes.codes()[i]]) {
                    if (!negated) {
                        mask.set(i);
                    }
                } else if (hasNull) {
                    mask.nullify(i);
                } else if (negated) {
                    mask.set(i);
                }
            }
            return mask;
        }
        for (var i = 0; i < n; i++) {
            final var value = column.value(i);
            if (value == null) {
                mask.nullify(i);
            } else if (values.contains(value)) {
                if (!negated) {
                    mask.set(i);
                }
            } else if (hasNull) {
                mask.nullify(i);
            } else if (negated) {
                mask.set(i);
            }
        }
        return mask;
    }

    /**
     * {@code a OP b}, row by row, for a comparison {@code operator}, {@code b} a column or a
     * literal. A null on either side is UNKNOWN.
     *
     * <p>{@code scaleA} and {@code scaleB} are the operands' decimal scales, 0 for every other type. Two decimal
     * columns are aligned to the wider scale and compared exactly, as are a decimal and an integer column; a decimal
     * against a float column compares as doubles. A decimal column against a number compares exactly: both become
     * unscaled at the wider of the column's scale and the number's own (from its shortest round-trip form), so a
     * literal finer than the column never equals any of its values. A folded decimal literal (a {@link BigInteger},
     * unscaled at {@code scaleB}) compares as a column of it would: as a double against a float column, exactly
     * against any other.
     *
     * @param a        the left column
     * @param operator a comparison
     * @param b        the right column, or a literal value (null for SQL NULL)
     * @param scaleA   the decimal scale of {@code a}, 0 when it is not a decimal
     * @param scaleB   the decimal scale of {@code b}, 0 when it is not a decimal
     * @return the mask, or an Err of kind INVALID for an ordered comparison of values of different types
     */
    public static Result<BoolMask, ErrorDetails> compare(final Column a, final BinaryOperator operator,
            final Object b, final int scaleA, final int scaleB) {
        if (b instanceof Column column) {
            return columns(a, operator, column, scaleA, scaleB);
        }
        if (b != null && ACCESS.primitive(a)) {
            final var mask = literal(a, operator, b, scaleA, scaleB);
            Choice.note("compare", mask != null, mask != null ? "a primitive column and a literal"
                    : "a literal with no integer form");
            if (mask != null) {
                return Result.ok(mask);
            }
        }
        if (b instanceof BigInteger unscaled) {
            return a instanceof FloatColumn ? scalar(a, operator, toDouble(unscaled, scaleB), scaleA)
                    : columns(a, operator, constant(unscaled, DataType.DECIMAL, "literal", a.size()), scaleA, scaleB);
        }
        return scalar(a, operator, b, scaleA);
    }

    private static Result<BoolMask, ErrorDetails> scalar(final Column column, final BinaryOperator operator,
            final Object literal, final int scale) {
        final var n = column.size();
        final var mask = new BoolMask(n);
        if (literal == null) {
            for (var i = 0; i < n; i++) {
                mask.nullify(i);
            }
            return Result.ok(mask);
        }
        if (column.type() == DataType.DECIMAL && number(literal)
                && (integral(literal) || Double.isFinite(((Number) literal).doubleValue()))) {
            return Result.ok(decimal(column, operator, (Number) literal, scale));
        }
        if (column instanceof StringColumn strings && literal instanceof String text) {
            final var bytes = text.getBytes(StandardCharsets.UTF_8);
            for (var i = 0; i < n; i++) {
                if (strings.isNull(i)) {
                    mask.nullify(i);
                } else if (order(strings.compare(i, bytes), operator)) {
                    mask.set(i);
                }
            }
            return Result.ok(mask);
        }
        // A long or double buffer against a literal runs a loop of its own an operator, which the per-row switch of
        // holds kept from the JIT.
        if (column instanceof IntegerColumn && number(literal) && integral(literal)
                && ACCESS.buffer(column) instanceof long[] raw) {
            final var bits = new byte[(n + 7) >> 3];
            ints(raw, ACCESS.start(column), n, operator, ((Number) literal).longValue(), bits);
            return Result.ok(masked(n, bits, nulls(n, column, null)));
        }
        if (column instanceof FloatColumn && number(literal) && !Double.isNaN(((Number) literal).doubleValue())
                && ACCESS.buffer(column) instanceof double[] raw) {
            final var bits = new byte[(n + 7) >> 3];
            doubles(raw, ACCESS.start(column), n, operator, ((Number) literal).doubleValue(), bits);
            return Result.ok(masked(n, bits, nulls(n, column, null)));
        }
        if (column instanceof IntegerColumn integers && number(literal)) {
            final var number = (Number) literal;
            for (var i = 0; i < n; i++) {
                if (integers.isNull(i)) {
                    mask.nullify(i);
                } else if (integral(number) ? holds(integers.toLong(i), operator, number.longValue())
                        : holds((double) integers.toLong(i), operator, number.doubleValue())) {
                    mask.set(i);
                }
            }
            return Result.ok(mask);
        }
        if (column instanceof FloatColumn floats && number(literal)) {
            final var number = ((Number) literal).doubleValue();
            for (var i = 0; i < n; i++) {
                if (floats.isNull(i)) {
                    mask.nullify(i);
                } else if (holds(floats.toDouble(i), operator, number)) {
                    mask.set(i);
                }
            }
            return Result.ok(mask);
        }
        for (var i = 0; i < n; i++) {
            final var value = column.value(i);
            if (value == null) {
                mask.nullify(i);
                continue;
            }
            final var held = check(value, operator, literal);
            if (held < 0) {
                return mismatch(value, literal);
            }
            if (held > 0) {
                mask.set(i);
            }
        }
        return Result.ok(mask);
    }

    /**
     * {@code column OP literal} for a decimal column at {@code scale}, compared exactly.
     */
    private static BoolMask decimal(final Column column, final BinaryOperator operator, final Number literal,
            final int scale) {
        final var parts = integral(literal) ? Conversions.parts(literal.longValue())
                : Conversions.parts(literal.doubleValue());
        final var target = Math.max(scale, parts.scale());
        final var value = parts.unscaled().multiply(BigInteger.TEN.pow(target - parts.scale()));
        final var widen = BigInteger.TEN.pow(target - scale);
        final var n = column.size();
        final var mask = new BoolMask(n);
        for (var i = 0; i < n; i++) {
            final var unscaled = big(column, i);
            if (unscaled == null) {
                mask.nullify(i);
            } else if (order(widen.equals(BigInteger.ONE) ? unscaled.compareTo(value)
                    : unscaled.multiply(widen).compareTo(value), operator)) {
                mask.set(i);
            }
        }
        return mask;
    }

    /**
     * {@code column OP literal} on the integers of a primitive {@code column}. A date literal is taken as days, a
     * timestamp or time as microseconds, a decimal at the column's {@code scale}. The literal is {@code value / unit}
     * in the column's units, so one finer than the column (a timestamp against days, more decimal places) compares
     * exactly through the floor {@code q} of that quotient: {@code =} holds nowhere, {@code <>} everywhere, {@code <}
     * and {@code <=} are {@code <= q}, {@code >} and {@code >=} are {@code > q}. A moment is read to the nanosecond, so
     * a literal finer than microseconds compares exactly too.
     *
     * @return the mask, or null when {@code literal} has no such form or {@code q} is past 64 bits, for the boxed path
     */
    private static BoolMask literal(final Column column, final BinaryOperator operator, final Object literal,
            final int scale, final int literalScale) {
        final var type = column.type();
        final var form = switch (literal) {
            case Instant at when type == DataType.DATE -> new Form(nanos(at.getEpochSecond(), at.getNano()), DAYS);
            case Instant at when type == DataType.TIMESTAMP -> new Form(nanos(at.getEpochSecond(), at.getNano()),
                    MICROSECOND);
            case Duration at when type == DataType.TIME -> new Form(nanos(at.getSeconds(), at.getNano()), MICROSECOND);
            case BigInteger unscaled when type == DataType.DECIMAL -> aligned(unscaled, literalScale, scale);
            case Number number when type == DataType.DECIMAL && number(number)
                    && (integral(number) || Double.isFinite(number.doubleValue())) -> {
                final var parts = integral(number) ? Conversions.parts(number.longValue())
                        : Conversions.parts(number.doubleValue());
                yield aligned(parts.unscaled(), parts.scale(), scale);
            }
            default -> null;
        };
        if (form == null) {
            return null;
        }
        final var parts = form.value().divideAndRemainder(form.unit());
        final var exact = parts[1].signum() == 0;
        final var quotient = !exact && form.value().signum() < 0 ? parts[0].subtract(BigInteger.ONE) : parts[0];
        if (quotient.bitLength() > 63) {
            return null;
        }
        final var raw = (long[]) ACCESS.buffer(column);
        final var at = ACCESS.start(column);
        final var n = column.size();
        final var bits = new byte[(n + 7) >> 3];
        final var q = quotient.longValue();
        if (exact) {
            ints(raw, at, n, operator, q, bits);
        } else {
            switch (operator) {
                case EQUAL -> {
                }
                case UNEQUAL -> invert(bits, n);
                case LESS, LESSEQUAL -> ints(raw, at, n, BinaryOperator.LESSEQUAL, q, bits);
                default -> ints(raw, at, n, BinaryOperator.GREATER, q, bits);
            }
        }
        return masked(n, bits, nulls(n, column, null));
    }

    /**
     * {@code seconds} and {@code nanos} as nanoseconds.
     */
    private static BigInteger nanos(final long seconds, final int nanos) {
        return BigInteger.valueOf(seconds).multiply(BigInteger.valueOf(1_000_000_000L))
                .add(BigInteger.valueOf(nanos));
    }

    /**
     * An unscaled decimal at {@code places} as a {@link Form} at {@code scale}.
     */
    private static Form aligned(final BigInteger unscaled, final int places, final int scale) {
        return places <= scale ? new Form(unscaled.multiply(BigInteger.TEN.pow(scale - places)), BigInteger.ONE)
                : new Form(unscaled, BigInteger.TEN.pow(places - scale));
    }

    /**
     * {@code a OP b} on the integers of two primitive columns. Dates, timestamps or times of one type; a date against a
     * timestamp, its days as microseconds; decimals, those at different scales aligned by 10^d with a
     * {@link BigInteger} compare only for a value past 2^63 / 10^d.
     *
     * @return the mask, or null for another pair (or a date whose microseconds pass 64 bits), for the boxed path
     */
    private static BoolMask paired(final Column a, final BinaryOperator operator, final Column b, final int scaleA,
            final int scaleB) {
        final var x = (long[]) ACCESS.buffer(a);
        final var y = (long[]) ACCESS.buffer(b);
        final var ax = ACCESS.start(a);
        final var ay = ACCESS.start(b);
        final var n = a.size();
        final var bits = new byte[(n + 7) >> 3];
        final var first = a.type();
        final var second = b.type();
        if (first == second && (first != DataType.DECIMAL || scaleA == scaleB)) {
            ints(x, ax, n, operator, y, ay, bits);
        } else if (first == DataType.DATE && second == DataType.TIMESTAMP) {
            final var days = days(x, ax, n);
            if (days == null) {
                return null;
            }
            ints(days, 0, n, operator, y, ay, bits);
        } else if (first == DataType.TIMESTAMP && second == DataType.DATE) {
            final var days = days(y, ay, n);
            if (days == null) {
                return null;
            }
            ints(x, ax, n, operator, days, 0, bits);
        } else if (first == DataType.DECIMAL && second == DataType.DECIMAL) {
            final var places = Math.abs(scaleA - scaleB);
            if (places > 18) {
                return null;
            }
            final var factor = TENS[places];
            final var limit = Long.MAX_VALUE / factor;
            final var widen = scaleA < scaleB;
            final var big = BigInteger.valueOf(factor);
            for (var i = 0; i < n; i++) {
                final var left = x[ax + i];
                final var right = y[ay + i];
                final var narrow = widen ? left : right;
                final int sign;
                if (narrow <= limit && narrow >= -limit) {
                    sign = widen ? Long.compare(left * factor, right) : Long.compare(left, right * factor);
                } else {
                    sign = widen ? BigInteger.valueOf(left).multiply(big).compareTo(BigInteger.valueOf(right))
                            : BigInteger.valueOf(left).compareTo(BigInteger.valueOf(right).multiply(big));
                }
                if (order(sign, operator)) {
                    bits[i >> 3] |= (byte) (1 << (i & 7));
                }
            }
        } else {
            return null;
        }
        return masked(n, bits, nulls(n, a, b));
    }

    /**
     * The {@code n} days of a date column from {@code at} as microseconds, from 0, or null when one passes 64 bits.
     */
    private static long[] days(final long[] raw, final int at, final int n) {
        final var out = new long[n];
        final var limit = Long.MAX_VALUE / DAY;
        for (var i = 0; i < n; i++) {
            final var value = raw[at + i];
            if (value > limit || value < -limit) {
                return null;
            }
            out[i] = value * DAY;
        }
        return out;
    }

    /**
     * Set the bit of each {@code raw} value for which {@code value OP literal} holds. {@code <>}, {@code >} and
     * {@code >=} are computed as {@code =}, {@code <=} and {@code <}, inverted.
     */
    private static void ints(final long[] raw, final int at, final int n, final BinaryOperator operator,
            final long literal, final byte[] bits) {
        switch (operator) {
            case EQUAL, UNEQUAL -> {
                for (var i = 0; i < n; i++) {
                    if (raw[at + i] == literal) {
                        bits[i >> 3] |= (byte) (1 << (i & 7));
                    }
                }
            }
            case LESS, GREATEREQUAL -> {
                for (var i = 0; i < n; i++) {
                    if (raw[at + i] < literal) {
                        bits[i >> 3] |= (byte) (1 << (i & 7));
                    }
                }
            }
            case LESSEQUAL, GREATER -> {
                for (var i = 0; i < n; i++) {
                    if (raw[at + i] <= literal) {
                        bits[i >> 3] |= (byte) (1 << (i & 7));
                    }
                }
            }
            default -> throw new IllegalArgumentException("not a comparison: " + operator);
        }
        if (inverted(operator)) {
            invert(bits, n);
        }
    }

    /**
     * Set the bit of each {@code raw} value for which {@code value OP literal} holds, {@code literal} not NaN, in
     * this order: as {@link #ints(long[], int, int, BinaryOperator, long, byte[])} computes {@code <>}, {@code >} and
     * {@code >=} as the inverse of {@code =}, {@code <=} and {@code <}, a NaN value, for which those are false, is
     * above every number, and -0.0 equals 0.0, as IEEE {@code ==} has it.
     */
    private static void doubles(final double[] raw, final int at, final int n, final BinaryOperator operator,
            final double literal, final byte[] bits) {
        switch (operator) {
            case EQUAL, UNEQUAL -> {
                for (var i = 0; i < n; i++) {
                    if (raw[at + i] == literal) {
                        bits[i >> 3] |= (byte) (1 << (i & 7));
                    }
                }
            }
            case LESS, GREATEREQUAL -> {
                for (var i = 0; i < n; i++) {
                    if (raw[at + i] < literal) {
                        bits[i >> 3] |= (byte) (1 << (i & 7));
                    }
                }
            }
            case LESSEQUAL, GREATER -> {
                for (var i = 0; i < n; i++) {
                    if (raw[at + i] <= literal) {
                        bits[i >> 3] |= (byte) (1 << (i & 7));
                    }
                }
            }
            default -> throw new IllegalArgumentException("not a comparison: " + operator);
        }
        if (inverted(operator)) {
            invert(bits, n);
        }
    }

    /**
     * As {@link #ints(long[], int, int, BinaryOperator, long, byte[])}, row by row against {@code other}.
     */
    private static void ints(final long[] raw, final int at, final int n, final BinaryOperator operator,
            final long[] other, final int from, final byte[] bits) {
        switch (operator) {
            case EQUAL, UNEQUAL -> {
                for (var i = 0; i < n; i++) {
                    if (raw[at + i] == other[from + i]) {
                        bits[i >> 3] |= (byte) (1 << (i & 7));
                    }
                }
            }
            case LESS, GREATEREQUAL -> {
                for (var i = 0; i < n; i++) {
                    if (raw[at + i] < other[from + i]) {
                        bits[i >> 3] |= (byte) (1 << (i & 7));
                    }
                }
            }
            case LESSEQUAL, GREATER -> {
                for (var i = 0; i < n; i++) {
                    if (raw[at + i] <= other[from + i]) {
                        bits[i >> 3] |= (byte) (1 << (i & 7));
                    }
                }
            }
            default -> throw new IllegalArgumentException("not a comparison: " + operator);
        }
        if (inverted(operator)) {
            invert(bits, n);
        }
    }

    /**
     * Whether {@link #ints} computes {@code operator} as its inverse.
     */
    private static boolean inverted(final BinaryOperator operator) {
        return operator == BinaryOperator.UNEQUAL || operator == BinaryOperator.GREATER
                || operator == BinaryOperator.GREATEREQUAL;
    }

    /**
     * Invert the first {@code n} bits of {@code bits}, leaving those past {@code n} clear.
     */
    private static void invert(final byte[] bits, final int n) {
        for (var j = 0; j < bits.length; j++) {
            bits[j] = (byte) ~bits[j];
        }
        if ((n & 7) != 0) {
            bits[bits.length - 1] &= (byte) ((1 << (n & 7)) - 1);
        }
    }

    /**
     * A new bitmap of the rows null in {@code a} or {@code b} (which may be absent), clear when neither has one.
     */
    private static byte[] nulls(final int n, final Column a, final Column b) {
        return either(n, ACCESS.nulls(a), b == null ? null : ACCESS.nulls(b));
    }

    /**
     * The mask of {@code bits} with the rows of {@code nulls} UNKNOWN, their bits cleared.
     */
    private static BoolMask masked(final int n, final byte[] bits, final byte[] nulls) {
        for (var j = 0; j < bits.length; j++) {
            bits[j] &= (byte) ~nulls[j];
        }
        return new BoolMask(n, bits, nulls);
    }

    private static Result<BoolMask, ErrorDetails> columns(final Column a, final BinaryOperator operator,
            final Column b, final int scaleA, final int scaleB) {
        if (ACCESS.primitive(a) && ACCESS.primitive(b)) {
            final var mask = paired(a, operator, b, scaleA, scaleB);
            Choice.note("compare", mask != null, mask != null ? "two primitive columns" : "a pair of another form");
            if (mask != null) {
                return Result.ok(mask);
            }
        }
        final var left = a.type() == DataType.DECIMAL;
        final var right = b.type() == DataType.DECIMAL;
        if (left || right) {
            return decimals(a, operator, b, left ? scaleA : null, right ? scaleB : null);
        }
        final var n = a.size();
        final var mask = new BoolMask(n);
        if (a instanceof StringColumn x && b instanceof StringColumn y) {
            for (var i = 0; i < n; i++) {
                if (x.isNull(i) || y.isNull(i)) {
                    mask.nullify(i);
                } else if (order(x.compare(i, y, i), operator)) {
                    mask.set(i);
                }
            }
            return Result.ok(mask);
        }
        if (a instanceof IntegerColumn x && b instanceof IntegerColumn y) {
            for (var i = 0; i < n; i++) {
                if (x.isNull(i) || y.isNull(i)) {
                    mask.nullify(i);
                } else if (holds(x.toLong(i), operator, y.toLong(i))) {
                    mask.set(i);
                }
            }
            return Result.ok(mask);
        }
        if (primitive(a) && primitive(b)) {
            for (var i = 0; i < n; i++) {
                if (a.isNull(i) || b.isNull(i)) {
                    mask.nullify(i);
                } else if (holds(primitive(a, i), operator, primitive(b, i))) {
                    mask.set(i);
                }
            }
            return Result.ok(mask);
        }
        for (var i = 0; i < n; i++) {
            final var x = a.value(i);
            final var y = b.value(i);
            if (x == null || y == null) {
                mask.nullify(i);
                continue;
            }
            final var held = check(x, operator, y);
            if (held < 0) {
                return mismatch(x, y);
            }
            if (held > 0) {
                mask.set(i);
            }
        }
        return Result.ok(mask);
    }

    /**
     * {@code a OP b} where at least one side is a decimal column; a null scale marks a side that is not.
     */
    private static Result<BoolMask, ErrorDetails> decimals(final Column a, final BinaryOperator operator,
            final Column b, final Integer scaleA, final Integer scaleB) {
        final var n = a.size();
        final var mask = new BoolMask(n);
        if (scaleA != null && scaleB != null) {
            // Both decimal: align to the wider scale and compare exactly.
            final var target = Math.max(scaleA, scaleB);
            final var widenA = BigInteger.TEN.pow(target - scaleA);
            final var widenB = BigInteger.TEN.pow(target - scaleB);
            for (var i = 0; i < n; i++) {
                final var x = big(a, i);
                final var y = big(b, i);
                if (x == null || y == null) {
                    mask.nullify(i);
                } else if (order(x.multiply(widenA).compareTo(y.multiply(widenB)), operator)) {
                    mask.set(i);
                }
            }
            return Result.ok(mask);
        }
        // One decimal, one not. An integer operand is lifted exactly to the decimal's scale: the double path loses
        // precision above 2^53. Only a float operand is inherently inexact.
        final var first = scaleA != null;
        final var decimal = first ? a : b;
        final var scale = first ? scaleA : scaleB;
        final var other = first ? b : a;
        if (other.type().integer()) {
            final var widen = BigInteger.TEN.pow(scale);
            for (var i = 0; i < n; i++) {
                final var unscaled = big(decimal, i);
                final var integer = big(other, i);
                if (unscaled == null || integer == null) {
                    mask.nullify(i);
                    continue;
                }
                final var lifted = integer.multiply(widen);
                if (order(first ? unscaled.compareTo(lifted) : lifted.compareTo(unscaled), operator)) {
                    mask.set(i);
                }
            }
            return Result.ok(mask);
        }
        for (var i = 0; i < n; i++) {
            final var x = number(a, i, scaleA);
            final var y = number(b, i, scaleB);
            if (x == null || y == null) {
                mask.nullify(i);
            } else if (!number(x) || !number(y)) {
                return mismatch(x, y);
            } else if (holds((Number) x, operator, (Number) y)) {
                mask.set(i);
            }
        }
        return Result.ok(mask);
    }

    /**
     * An unscaled decimal as a double, lossy above 2^53.
     *
     * @param unscaled the decimal's digits with the point removed
     * @param scale    the number of fractional digits
     * @return {@code unscaled / 10^scale} as a double
     */
    public static double toDouble(final BigInteger unscaled, final int scale) {
        return unscaled.doubleValue() / Math.pow(10, scale);
    }

    /**
     * Row {@code index} of {@code column}: a decimal at a non-null {@code scale} as a double, otherwise its value.
     */
    private static Object number(final Column column, final int index, final Integer scale) {
        if (scale == null) {
            return column.value(index);
        }
        final var unscaled = big(column, index);
        return unscaled == null ? null : toDouble(unscaled, scale);
    }

    /**
     * Whether arithmetic over {@code a} and {@code b} under {@code operator} floats: division always does.
     */
    private static boolean floating(final DataType a, final DataType b, final BinaryOperator operator) {
        return operator == BinaryOperator.DIVIDE || a.floating() || b.floating();
    }

    /**
     * The type {@link #arithmetic} produces for operands of {@code a} and {@code b} under {@code operator}: float64 for
     * division or a float operand, decimal for a decimal operand (lossless), int64 otherwise (checked for overflow).
     *
     * @param a        the left operand's type
     * @param b        the right operand's type
     * @param operator an arithmetic operator
     * @return {@link DataType#FLOAT64}, {@link DataType#DECIMAL} or {@link DataType#INT64}
     */
    public static DataType type(final DataType a, final DataType b, final BinaryOperator operator) {
        if (floating(a, b, operator)) {
            return DataType.FLOAT64;
        }
        if (a == DataType.DECIMAL || b == DataType.DECIMAL) {
            return DataType.DECIMAL;
        }
        return DataType.INT64;
    }

    /**
     * {@code a OP b} for an arithmetic {@code operator}, where {@code b} is a column or a literal number, as a column
     * of {@link #type}. A null operand gives a null. Division or modulo by zero, of any numeric type, is an Err, as in
     * standard SQL (SQLSTATE 22012). Integer arithmetic is checked: a result outside 64 bits is an Err. A decimal
     * result holds unscaled values at {@code scale}: {@code +}, {@code -} and {@code %} align both operands to it, and
     * {@code *} adds the operand scales (the caller computes {@code scale} as their sum). A decimal operand on the
     * float path is divided back down by its scale. An integer result is a column of {@code type}, and a value
     * outside its range an overflow.
     *
     * @param a        the left column
     * @param operator an arithmetic operator
     * @param b        the right column, or a literal {@link Number}, or null
     * @param name     the result column's name, also named in an overflow message
     * @param scaleA   the decimal scale of {@code a}, 0 when it is not a decimal
     * @param scaleB   the decimal scale of {@code b}, 0 when it is not a decimal
     * @param scale    the result's decimal scale, or null for 0
     * @param type     the integer result's type, {@link DataType#INT8} to {@link DataType#INT64} (int64 for any other);
     *                 ignored for a float or decimal result
     * @return the result column, or an Err of kind INVALID for an integer overflow, a decimal result past 38 digits
     * or {@code division by zero}
     */
    public static Result<Column, ErrorDetails> arithmetic(final Column a, final BinaryOperator operator,
            final Object b, final String name, final int scaleA, final int scaleB, final Integer scale,
            final DataType type) {
        final var n = a.size();
        final var column = b instanceof Column value ? value : null;
        final var literal = column == null ? (Number) b : null;
        final var typeB = column != null ? column.type()
                : literal instanceof Double || literal instanceof Float ? DataType.FLOAT64 : DataType.INT64;
        final var zero = operator == BinaryOperator.DIVIDE || operator == BinaryOperator.MODULO;
        if (floating(a.type(), typeB, operator)) {
            final var left = a.type() == DataType.DECIMAL ? (Integer) scaleA : null;
            final var right = column != null && column.type() == DataType.DECIMAL ? (Integer) scaleB : null;
            final var out = new double[n];
            final var nulls = new byte[(n + 7) >> 3];
            var any = false;
            for (var i = 0; i < n; i++) {
                final var x = (Number) number(a, i, left);
                final var y = column == null ? literal : (Number) number(column, i, right);
                if (x == null || y == null) {
                    nulls[i >> 3] |= (byte) (1 << (i & 7));
                    any = true;
                } else if (zero && y.doubleValue() == 0) {
                    return divided();
                } else {
                    out[i] = calculate(x, operator, y).doubleValue();
                }
            }
            return Result.ok(ACCESS.floats(name, DataType.FLOAT64, out, any ? nulls : null));
        }
        if (type(a.type(), typeB, operator) == DataType.DECIMAL) {
            final var target = scale == null ? 0 : scale;
            final var fast = decimals(a, operator, b, name, scaleA, scaleB, target);
            if (fast.isPresent()) {
                return Result.ok(fast.get());
            }
            final var data = new ArrayList<Object>(n);
            var any = false;
            for (var i = 0; i < n; i++) {
                final var x = big(a, i);
                final var y = column == null ? (literal == null ? null : BigInteger.valueOf(literal.longValue()))
                        : big(column, i);
                if (x == null || y == null) {
                    data.add(null);
                    any = true;
                } else if (zero && y.signum() == 0) {
                    return divided();
                } else {
                    final var value = scaled(x, scaleA, operator, y, scaleB, target);
                    if (value.abs().compareTo(DECIMAL) >= 0) {
                        return decimal(operator, name);
                    }
                    data.add(value);
                }
            }
            return ListColumn.of(name, DataType.DECIMAL, data, any).map(Column.class::cast);
        }
        // Any type but a narrower integer is computed and held as int64.
        final var width = type.integer() ? type : DataType.INT64;
        final var bits = width.size() * 8;
        if (bits == 64 && a instanceof IntegerColumn && a.type() == DataType.INT64) {
            final var right = column == null ? integral(literal) ? view(literal) : null
                    : column instanceof IntegerColumn && column.type() == DataType.INT64 ? view(column) : null;
            if (right != null) {
                return longs(view(a), operator, right, n, name);
            }
        }
        final var limit = bits == 64 ? 0 : 1L << (bits - 1);
        final var out = new long[n];
        final var nulls = new byte[(n + 7) >> 3];
        var any = false;
        for (var i = 0; i < n; i++) {
            final var x = (Number) a.value(i);
            final var y = column == null ? literal : (Number) column.value(i);
            if (x == null || y == null) {
                nulls[i >> 3] |= (byte) (1 << (i & 7));
                any = true;
            } else if (zero && y.doubleValue() == 0) {
                return divided();
            } else if (integral(x) && integral(y)) {
                if (overflows(x.longValue(), operator, y.longValue())) {
                    return overflow(x.longValue(), operator, y.longValue(), name, 64);
                }
                final var value = checked(x.longValue(), operator, y.longValue());
                if (bits < 64 && (value < -limit || value >= limit)) {
                    return overflow(x.longValue(), operator, y.longValue(), name, bits);
                }
                out[i] = value;
            } else {
                out[i] = calculate(x, operator, y).longValue();
            }
        }
        return Result.ok(ACCESS.integers(name, width, narrow(out, width), any ? nulls : null));
    }

    /**
     * {@code a OP b} over int64 operands, on their {@code long}s. Each row is checked as the boxed loop checks it, in
     * its order: a null row is null, then a zero divisor fails, then an overflow does.
     */
    private static Result<Column, ErrorDetails> longs(final View a, final BinaryOperator operator, final View b,
            final int n, final String name) {
        final var out = new long[n];
        final var any = a.nulls() != null || b.nulls() != null;
        final var nulls = any ? either(n, a.nulls(), b.nulls()) : null;
        final var zero = operator == BinaryOperator.DIVIDE || operator == BinaryOperator.MODULO;
        for (var i = 0; i < n; i++) {
            if (any && (nulls[i >> 3] & 1 << (i & 7)) != 0) {
                continue;
            }
            final var x = a.values() == null ? a.constant() : a.values()[i];
            final var y = b.values() == null ? b.constant() : b.values()[i];
            if (zero && y == 0) {
                return divided();
            }
            if (overflows(x, operator, y)) {
                return overflow(x, operator, y, name, 64);
            }
            out[i] = checked(x, operator, y);
        }
        return Result.ok(ACCESS.integers(name, DataType.INT64, out, nulls));
    }

    /**
     * {@code operand} as a {@link View}, or null for one {@link #decimals} does not read.
     */
    private static View view(final Object operand) {
        return switch (operand) {
            case BigInteger value when value.bitLength() < 64 -> new View(null, value.longValue(), null);
            case Number value when integral(value) -> new View(null, value.longValue(), null);
            // Indexed from 0: a slice's values and bitmap from its first row.
            case Column column when column.type() == DataType.DECIMAL && ACCESS.primitive(column) -> new View(
                    (long[]) ACCESS.range(column), 0, ACCESS.nulls(column));
            case IntegerColumn column when column.type() == DataType.INT64 -> new View((long[]) ACCESS.range(column), 0,
                    ACCESS.nulls(column));
            case null, default -> null;
        };
    }

    /**
     * {@code a OP b} for a decimal result at {@code scale} in int64, {@code OP} one of {@code +}, {@code -} and
     * {@code *}. Each operand is a primitive decimal column (unscaled at its scale), an int64
     * column (scale 0), or an integer or unscaled {@link BigInteger} literal (at its scale); one of them is a column.
     * {@code +} and {@code -} align both operands to {@code scale}, {@code *} adds the scales. Every step is checked:
     * empty when any value would pass 18 digits, so the caller computes the batch in {@link BigInteger}, or for
     * another shape. The result is a primitive decimal column, nullable only where an operand has a null.
     *
     * @param a        the left operand: a column or a literal value
     * @param operator an arithmetic operator
     * @param b        the right operand: a column or a literal value
     * @param name     the result column's name
     * @param scaleA   the decimal scale of {@code a}, 0 when it is not a decimal
     * @param scaleB   the decimal scale of {@code b}, 0 when it is not a decimal
     * @param scale    the result's decimal scale
     * @return the result column, or empty when the batch takes the {@link BigInteger} path
     */
    public static Optional<Column> decimals(final Object a, final BinaryOperator operator, final Object b,
            final String name, final int scaleA, final int scaleB, final int scale) {
        if (operator != BinaryOperator.PLUS && operator != BinaryOperator.MINUS && operator != BinaryOperator.TIMES) {
            Choice.note("arithmetic", false, "an operator other than +, - or *");
            return Optional.empty();
        }
        final var left = view(a);
        final var right = view(b);
        final var values = left == null || right == null ? null
                : left.values() != null ? left.values() : right.values();
        if (values == null) {
            Choice.note("arithmetic", false, "an operand with no int64 form");
            return Optional.empty();
        }
        final var n = values.length;
        final var aligned = operator != BinaryOperator.TIMES;
        final var placesA = aligned ? scale - scaleA : 0;
        final var placesB = aligned ? scale - scaleB : 0;
        if (placesA < 0 || placesB < 0 || placesA > 17 || placesB > 17) {
            Choice.note("arithmetic", false, "an alignment past 17 places");
            return Optional.empty();
        }
        final var widenA = TENS[placesA];
        final var widenB = TENS[placesB];
        final var limitA = EIGHTEEN / widenA;
        final var limitB = EIGHTEEN / widenB;
        final var nulls = left.nulls() == null && right.nulls() == null ? null : either(n, left.nulls(), right.nulls());
        final var out = new long[n];
        final var xs = left.values();
        final var ys = right.values();
        for (var i = 0; i < n; i++) {
            if (nulls != null && (nulls[i >> 3] & (1 << (i & 7))) != 0) {
                continue;
            }
            final var x = xs == null ? left.constant() : xs[i];
            final var y = ys == null ? right.constant() : ys[i];
            final long value;
            if (aligned) {
                if (x > limitA || x < -limitA || y > limitB || y < -limitB) {
                    Choice.note("arithmetic", false, "a value passes 18 digits");
                    return Optional.empty();
                }
                value = operator == BinaryOperator.PLUS ? x * widenA + y * widenB : x * widenA - y * widenB;
            } else if (x < 0x80000000L && x > -0x80000000L && y < 0x80000000L && y > -0x80000000L) {
                value = x * y;
            } else {
                final var product = x * y;
                if (x != 0 && (product / x != y || x == -1 || y == -1)) {
                    Choice.note("arithmetic", false, "a value passes 18 digits");
                    return Optional.empty();
                }
                value = product;
            }
            if (value > EIGHTEEN || value < -EIGHTEEN) {
                Choice.note("arithmetic", false, "a value passes 18 digits");
                return Optional.empty();
            }
            out[i] = value;
        }
        Choice.note("arithmetic", true, "int64");
        return Optional.of(ACCESS.primitives(name, DataType.DECIMAL, out, nulls));
    }

    /**
     * The rows null in {@code a} or {@code b}, either of which may be absent.
     */
    private static byte[] either(final int n, final byte[] a, final byte[] b) {
        final var out = new byte[(n + 7) >> 3];
        for (var j = 0; j < out.length; j++) {
            out[j] = (byte) ((a == null ? 0 : a[j]) | (b == null ? 0 : b[j]));
        }
        return out;
    }

    /**
     * {@code values}, each in the range of {@code type}, in the buffer a column of {@code type} holds.
     */
    private static Object narrow(final long[] values, final DataType type) {
        return switch (type) {
            case INT8 -> {
                final var out = new byte[values.length];
                for (var i = 0; i < values.length; i++) {
                    out[i] = (byte) values[i];
                }
                yield out;
            }
            case INT16 -> {
                final var out = new short[values.length];
                for (var i = 0; i < values.length; i++) {
                    out[i] = (short) values[i];
                }
                yield out;
            }
            case INT32 -> {
                final var out = new int[values.length];
                for (var i = 0; i < values.length; i++) {
                    out[i] = (int) values[i];
                }
                yield out;
            }
            default -> values;
        };
    }

    /**
     * One row of {@link #arithmetic}, with the same float, decimal and checked integer rules.
     * The operands must not be null; the caller owes SQL's null rule.
     *
     * @param x        the left value: a {@link Number}, or an unscaled {@link BigInteger} for a decimal
     * @param typeX    the left value's type
     * @param scaleX   the left value's decimal scale, 0 when it is not a decimal
     * @param operator an arithmetic operator
     * @param y        the right value, as {@code x}
     * @param typeY    the right value's type
     * @param scaleY   the right value's decimal scale, 0 when it is not a decimal
     * @param scale    the result's decimal scale, or null for 0
     * @param name     the expression's name, for an overflow message
     * @return the result, or an Err of kind INVALID for an integer overflow or {@code division by zero}
     */
    public static Result<Object, ErrorDetails> scalar(final Object x, final DataType typeX, final int scaleX,
            final BinaryOperator operator, final Object y, final DataType typeY, final int scaleY,
            final Integer scale, final String name) {
        final var zero = operator == BinaryOperator.DIVIDE || operator == BinaryOperator.MODULO;
        if (floating(typeX, typeY, operator)) {
            final Number a = typeX == DataType.DECIMAL ? toDouble((BigInteger) x, scaleX) : (Number) x;
            final Number b = typeY == DataType.DECIMAL ? toDouble((BigInteger) y, scaleY) : (Number) y;
            if (zero && b.doubleValue() == 0) {
                return divided();
            }
            return Result.ok(calculate(a, operator, b).doubleValue());
        }
        if (type(typeX, typeY, operator) == DataType.DECIMAL) {
            final var a = x instanceof BigInteger value ? value : BigInteger.valueOf(((Number) x).longValue());
            final var b = y instanceof BigInteger value ? value : BigInteger.valueOf(((Number) y).longValue());
            if (zero && b.signum() == 0) {
                return divided();
            }
            return Result.ok(scaled(a, scaleX, operator, b, scaleY, scale == null ? 0 : scale));
        }
        final var a = (Number) x;
        final var b = (Number) y;
        if (zero && b.doubleValue() == 0) {
            return divided();
        }
        if (integral(a) && integral(b)) {
            if (overflows(a.longValue(), operator, b.longValue())) {
                return overflow(a.longValue(), operator, b.longValue(), name, 64);
            }
            return Result.ok(checked(a.longValue(), operator, b.longValue()));
        }
        return Result.ok(calculate(a, operator, b).longValue());
    }

    /**
     * Row {@code index} of {@code column} as an unscaled integer, or null: an integer is lifted exactly.
     */
    private static BigInteger big(final Column column, final int index) {
        return switch (column.value(index)) {
            case null -> null;
            case BigInteger value -> value;
            case BigDecimal value -> value.toBigInteger();
            case Number value -> BigInteger.valueOf(value.longValue());
            default -> throw new IllegalArgumentException("Not a number: column " + column.name());
        };
    }

    /**
     * {@code x OP y} on unscaled decimals at {@code scaleX} and {@code scaleY}, unscaled at {@code scale}: {@code +},
     * {@code -} and {@code %} align both to {@code scale}, which is their wider scale; {@code *} needs no alignment.
     */
    private static BigInteger scaled(final BigInteger x, final int scaleX, final BinaryOperator operator,
            final BigInteger y, final int scaleY, final int scale) {
        return switch (operator) {
            case TIMES -> x.multiply(y);
            case PLUS, MINUS, MODULO -> {
                final var left = scaleX == scale ? x : x.multiply(BigInteger.TEN.pow(scale - scaleX));
                final var right = scaleY == scale ? y : y.multiply(BigInteger.TEN.pow(scale - scaleY));
                // SQL MOD takes the sign of the dividend, as BigInteger.remainder does.
                yield operator == BinaryOperator.PLUS ? left.add(right)
                        : operator == BinaryOperator.MINUS ? left.subtract(right) : left.remainder(right);
            }
            default -> throw new IllegalStateException("unsupported decimal arithmetic operator " + operator);
        };
    }

    /**
     * Whether {@code x OP y} leaves the signed 64-bit range; modulo cannot.
     */
    private static boolean overflows(final long x, final BinaryOperator operator, final long y) {
        return switch (operator) {
            case PLUS -> {
                final var sum = x + y;
                yield ((x ^ sum) & (y ^ sum)) < 0;
            }
            case MINUS -> {
                final var difference = x - y;
                yield ((x ^ y) & (x ^ difference)) < 0;
            }
            case TIMES -> Math.multiplyHigh(x, y) != (x * y) >> 63;
            default -> false;
        };
    }

    /**
     * {@code x OP y} for two integers that {@link #overflows} cleared.
     */
    private static long checked(final long x, final BinaryOperator operator, final long y) {
        return switch (operator) {
            case PLUS -> x + y;
            case MINUS -> x - y;
            case TIMES -> x * y;
            case MODULO -> x % y;
            default -> throw new IllegalArgumentException("not an arithmetic op: " + operator);
        };
    }

    /**
     * The Err for a decimal result of {@code operator} needing more than 38 digits, which no DECIMAL(38) column
     * holds.
     */
    private static <T> Result<T, ErrorDetails> decimal(final BinaryOperator operator, final String name) {
        return Result.fail(Kind.INVALID, "decimal overflow in \"" + name + "\": the result of " + operator.text()
                + " needs more than 38 digits (cast an operand to DOUBLE)");
    }

    /**
     * The Err for a division or modulo by zero, as PostgreSQL's (SQLSTATE 22012).
     */
    private static <T> Result<T, ErrorDetails> divided() {
        return Result.fail(Kind.INVALID, "division by zero");
    }

    /**
     * The Err for {@code x OP y} past the signed {@code bits} range; unary minus is {@code 0 - y}.
     */
    private static <T> Result<T, ErrorDetails> overflow(final long x, final BinaryOperator operator, final long y,
            final String name, final int bits) {
        if (operator == BinaryOperator.MINUS && x == 0) {
            return Result.fail(Kind.INVALID, "integer overflow in negation of " + y + ": the result exceeds the "
                    + "signed " + bits + "-bit range (cast the operand to a wider/decimal type)");
        }
        return Result.fail(Kind.INVALID, "integer overflow in \"" + name + "\": " + x + " " + operator.text() + " "
                + y + " exceeds the signed " + bits + "-bit range (cast an operand to a wider/decimal type)");
    }

    /**
     * {@code a OP b} in plain number arithmetic: two integers stay integral (wrapping), anything else is a
     * double; division always is. The callers refuse a zero divisor first.
     */
    private static Number calculate(final Number a, final BinaryOperator operator, final Number b) {
        final var whole = integral(a) && integral(b);
        return switch (operator) {
            case PLUS -> whole ? (Number) (a.longValue() + b.longValue()) : a.doubleValue() + b.doubleValue();
            case MINUS -> whole ? (Number) (a.longValue() - b.longValue()) : a.doubleValue() - b.doubleValue();
            case TIMES -> whole ? (Number) (a.longValue() * b.longValue()) : a.doubleValue() * b.doubleValue();
            case DIVIDE -> a.doubleValue() / b.doubleValue();
            // SQL MOD takes the sign of the dividend (-7 % 3 = -1), as Java's % does.
            case MODULO -> whole ? (Number) (a.longValue() % b.longValue()) : a.doubleValue() % b.doubleValue();
            default -> throw new IllegalArgumentException("not an arithmetic op: " + operator);
        };
    }

    /**
     * Three-valued AND: FALSE wins, then UNKNOWN.
     *
     * @param a the left mask
     * @param b the right mask, of the same length
     * @return the combined mask
     */
    public static BoolMask and(final BoolMask a, final BoolMask b) {
        return a.and(b);
    }

    /**
     * Three-valued OR: TRUE wins, then UNKNOWN.
     *
     * @param a the left mask
     * @param b the right mask, of the same length
     * @return the combined mask
     */
    public static BoolMask or(final BoolMask a, final BoolMask b) {
        return a.or(b);
    }

    /**
     * Three-valued NOT: UNKNOWN stays UNKNOWN.
     *
     * @param a the mask
     * @return the negated mask
     */
    public static BoolMask not(final BoolMask a) {
        return a.not();
    }

    /**
     * Rows {@code indices} of {@code column}, in order, keeping its typed buffer. A negative index gives a null row,
     * for an outer join's padding.
     *
     * @param column  the source column
     * @param indices row positions below {@code column.size()}, or negative for a null row
     * @return a column of {@code indices.length} rows, nullable when the source is or an index is negative
     */
    public static Column gather(final Column column, final int[] indices) {
        var padded = false;
        for (final var index : indices) {
            if (index < 0) {
                padded = true;
                break;
            }
        }
        // A numeric column gathered from one with no null and no padding has no bitmap, so it is not
        // nullable: a result's schema says nullable only where a null can be.
        final var bitmap = padded || column.nulls();
        return switch (column) {
            case StringColumn strings -> strings.gather(indices);
            case BoolColumn booleans -> booleans.gather(indices);
            case IntegerColumn integers -> ACCESS.integers(integers.name(), integers.type(),
                    pick(integers, indices), bitmap ? nulls(integers, indices) : null);
            case FloatColumn floats -> ACCESS.floats(floats.name(), floats.type(), pick(floats, indices),
                    bitmap ? nulls(floats, indices) : null);
            case ListColumn list -> {
                final var data = new ArrayList<Object>(indices.length);
                for (final var index : indices) {
                    data.add(index < 0 ? null : list.value(index));
                }
                yield ListColumn.of(list.name(), list.type(), data, true).value();
            }
            // Fixed-width values stay end to end, nullable when the source is or a row is padding.
            case FixedColumn fixed -> {
                final var width = fixed.width();
                final var out = new byte[indices.length * width];
                for (var i = 0; i < indices.length; i++) {
                    if (indices[i] >= 0) {
                        fixed.read(indices[i], out, i * width);
                    }
                }
                yield ACCESS.fixed(fixed.name(), fixed.type(), width, out,
                        padded || fixed.nullable() ? nulls(fixed, indices) : null);
            }
            // A date, timestamp, time or decimal held as integers stays so, nullable when its source is or a row is
            // padding.
            default -> ACCESS.primitives(column.name(), column.type(), (long[]) pick(column, indices),
                    padded || column.nullable() ? nulls(column, indices) : null);
        };
    }

    /**
     * The primitive buffer of {@code column} at {@code indices}; a negative index leaves a zero.
     */
    private static Object pick(final Column column, final int[] indices) {
        final var at = ACCESS.start(column);
        final var size = column.size();
        final var count = indices.length;
        // A loop per buffer type, each element read and written directly, where one System.arraycopy an element cost
        // a call and its checks for each row.
        return switch (ACCESS.buffer(column)) {
            case long[] source -> {
                final var out = new long[count];
                for (var i = 0; i < count; i++) {
                    if (indices[i] >= 0) {
                        out[i] = source[at + Objects.checkIndex(indices[i], size)];
                    }
                }
                yield out;
            }
            case double[] source -> {
                final var out = new double[count];
                for (var i = 0; i < count; i++) {
                    if (indices[i] >= 0) {
                        out[i] = source[at + Objects.checkIndex(indices[i], size)];
                    }
                }
                yield out;
            }
            case int[] source -> {
                final var out = new int[count];
                for (var i = 0; i < count; i++) {
                    if (indices[i] >= 0) {
                        out[i] = source[at + Objects.checkIndex(indices[i], size)];
                    }
                }
                yield out;
            }
            case float[] source -> {
                final var out = new float[count];
                for (var i = 0; i < count; i++) {
                    if (indices[i] >= 0) {
                        out[i] = source[at + Objects.checkIndex(indices[i], size)];
                    }
                }
                yield out;
            }
            case short[] source -> {
                final var out = new short[count];
                for (var i = 0; i < count; i++) {
                    if (indices[i] >= 0) {
                        out[i] = source[at + Objects.checkIndex(indices[i], size)];
                    }
                }
                yield out;
            }
            case byte[] source -> {
                final var out = new byte[count];
                for (var i = 0; i < count; i++) {
                    if (indices[i] >= 0) {
                        out[i] = source[at + Objects.checkIndex(indices[i], size)];
                    }
                }
                yield out;
            }
            default -> throw new IllegalStateException("Not a primitive buffer: " + column.type());
        };
    }

    /**
     * A null bitmap for {@code indices} of {@code column}: a negative index or a null row is null.
     */
    private static byte[] nulls(final Column column, final int[] indices) {
        final var out = new byte[(indices.length + 7) >> 3];
        for (var i = 0; i < indices.length; i++) {
            if (indices[i] < 0 || column.isNull(indices[i])) {
                out[i >> 3] |= (byte) (1 << (i & 7));
            }
        }
        return out;
    }

    /**
     * Row {@code rows[i]} of {@code parts[sources[i]]} for each output row {@code i}, keeping typed buffers: each part
     * gives its rows in one gather, and one more gather puts them in output order. The parts share a name and a
     * type.
     *
     * @param parts   the source columns
     * @param sources for each output row, the index of its part
     * @param rows    for each output row, its row in that part
     * @return the column of {@code sources.length} rows, or an Err of kind INVALID when the parts do not concat
     */
    public static Result<Column, ErrorDetails> interleave(final List<Column> parts, final int[] sources,
            final int[] rows) {
        final var n = sources.length;
        final var counts = new int[parts.size()];
        for (final var source : sources) {
            counts[source]++;
        }
        final var offsets = new int[parts.size()];
        for (var p = 1; p < parts.size(); p++) {
            offsets[p] = offsets[p - 1] + counts[p - 1];
        }
        final var picks = new int[parts.size()][];
        for (var p = 0; p < parts.size(); p++) {
            picks[p] = new int[counts[p]];
        }
        final var filled = new int[parts.size()];
        final var order = new int[n];
        for (var i = 0; i < n; i++) {
            final var p = sources[i];
            picks[p][filled[p]] = rows[i];
            order[i] = offsets[p] + filled[p]++;
        }
        final var pieces = new ArrayList<Column>();
        for (var p = 0; p < parts.size(); p++) {
            if (counts[p] > 0) {
                pieces.add(gather(parts.get(p), picks[p]));
            }
        }
        if (pieces.size() == 1) {
            return Result.ok(gather(pieces.getFirst(), order));
        }
        return concat(pieces).map(joined -> gather(joined, order));
    }

    /**
     * {@code pieces} joined into one column: {@link Column#concat}.
     *
     * @param pieces columns of one name and type, at least one
     * @return the joined column, or an Err of kind INVALID for differing names or incompatible types
     */
    public static Result<Column, ErrorDetails> concat(final List<Column> pieces) {
        return Column.concat(pieces);
    }

    /**
     * A column of {@code values}: typed when they match {@code type}, boxed otherwise.
     *
     * @param name   the column's name
     * @param type   the column's type
     * @param values the boxed values, null for a null row
     * @return the column, or an Err of kind INVALID for an integer outside its type's range
     */
    public static Result<Column, ErrorDetails> values(final String name, final DataType type,
            final List<?> values) {
        return Columns.values(name, type, values);
    }

    /**
     * A query result with each repeated name numbered from its second occurrence, {@code id}, {@code id_1}, as DuckDB
     * numbers a derived table's columns ({@link Schema#numbered}), one rule at the top level and in derived tables.
     * Every field keeps its qualifier, decimal precision, scale and children. Applied only where a result reaches the
     * user, never to intermediate schemas.
     *
     * @param table the result
     * @return {@code table} itself when no name repeats, otherwise the renamed table
     */
    public static Result<Table, ErrorDetails> number(final Table table) {
        final var fields = table.schema().fields();
        final var names = Schema.numbered(table.schema().names());
        if (names.equals(table.schema().names())) {
            return Result.ok(table);
        }
        final var renamed = new ArrayList<Field>(fields.size());
        final var columns = new ArrayList<Column>(fields.size());
        for (var i = 0; i < fields.size(); i++) {
            renamed.add(fields.get(i).withName(names.get(i)));
            columns.add(rename(table.column(i), names.get(i)));
        }
        final var value = Malformed.unwrap(Schema.of(renamed, table.schema().metadata()));
        return Table.of(table.name(), columns, value, table.metadata());
    }

    /**
     * {@code column} under {@code name}, sharing its storage.
     *
     * @param column the column
     * @param name   the new name
     * @return {@code column} itself when it already has the name, otherwise the renamed column
     */
    public static Column rename(final Column column, final String name) {
        return column.name().equals(name) ? column : column.withName(name);
    }

    /**
     * A boxed column of {@code length} copies of {@code value}, for a literal in a projection. A number under a float
     * type is stored as a double, so the values match the type.
     *
     * @param value  the value, or null
     * @param type   the column's type
     * @param name   the column's name
     * @param length the number of rows
     * @return the column, nullable only when {@code value} is null
     */
    public static Column constant(final Object value, final DataType type, final String name, final int length) {
        final var coerced = number(value) && type.floating() ? ((Number) value).doubleValue() : value;
        return ListColumn.of(name, type, Collections.nCopies(length, coerced), value == null).value();
    }

    /**
     * {@code mask} as a boolean column, for a projection.
     *
     * @param mask the mask
     * @param name the column's name
     * @return a boolean column, nullable when any row is UNKNOWN
     */
    public static Column column(final BoolMask mask, final String name) {
        var nullable = false;
        for (final var value : mask.nulls()) {
            if (value != 0) {
                nullable = true;
                break;
            }
        }
        return ACCESS.booleans(name, mask.length(), mask.bits().clone(), nullable ? mask.nulls().clone() : null);
    }

    /**
     * A boolean column read into a mask: TRUE for true, UNKNOWN for null, FALSE for anything else.
     *
     * @param column the column
     * @return the mask, one row per row of {@code column}
     */
    public static BoolMask mask(final Column column) {
        final var n = column.size();
        if (column instanceof BoolColumn booleans) {
            // From the column's first row.
            final var bits = (byte[]) ACCESS.range(booleans);
            final var bitmap = ACCESS.aligned(booleans);
            return new BoolMask(n, Arrays.copyOf(bits, (n + 7) >> 3),
                    bitmap == null ? new byte[(n + 7) >> 3] : Arrays.copyOf(bitmap, (n + 7) >> 3));
        }
        final var mask = new BoolMask(n);
        for (var i = 0; i < n; i++) {
            final var value = column.value(i);
            if (value == null) {
                mask.nullify(i);
            } else if (Boolean.TRUE.equals(value)) {
                mask.set(i);
            }
        }
        return mask;
    }

    /**
     * Whether {@code value} is a plain number: a Java number other than an unscaled decimal.
     */
    private static boolean number(final Object value) {
        return value instanceof Number && !(value instanceof BigInteger) && !(value instanceof BigDecimal);
    }

    /**
     * Whether {@code value} is an integer of 64 bits or fewer.
     */
    private static boolean integral(final Object value) {
        return value instanceof Long || value instanceof Integer || value instanceof Short || value instanceof Byte;
    }

    private static boolean primitive(final Column column) {
        return column instanceof IntegerColumn || column instanceof FloatColumn;
    }

    /**
     * Row {@code index} of an integer or float column, as a double.
     */
    private static double primitive(final Column column, final int index) {
        return column instanceof IntegerColumn integers ? integers.toLong(index)
                : ((FloatColumn) column).toDouble(index);
    }

    private static boolean holds(final long a, final BinaryOperator operator, final long b) {
        return switch (operator) {
            case EQUAL -> a == b;
            case UNEQUAL -> a != b;
            case LESS -> a < b;
            case LESSEQUAL -> a <= b;
            case GREATER -> a > b;
            case GREATEREQUAL -> a >= b;
            default -> throw new IllegalArgumentException("not a comparison: " + operator);
        };
    }

    /**
     * A comparison of doubles, or of an integer against one: -0.0 equals 0.0, and NaN equals NaN and is
     * above every other number (as DuckDB and PostgreSQL order it), where IEEE comparison is false for
     * every NaN operand.
     */
    private static boolean holds(final double a, final BinaryOperator operator, final double b) {
        if (Double.isNaN(a) || Double.isNaN(b)) {
            return order(Boolean.compare(Double.isNaN(a), Double.isNaN(b)), operator);
        }
        return switch (operator) {
            case EQUAL -> a == b;
            case UNEQUAL -> a != b;
            case LESS -> a < b;
            case LESSEQUAL -> a <= b;
            case GREATER -> a > b;
            case GREATEREQUAL -> a >= b;
            default -> throw new IllegalArgumentException("not a comparison: " + operator);
        };
    }

    private static boolean holds(final Number a, final BinaryOperator operator, final Number b) {
        return integral(a) && integral(b) ? holds(a.longValue(), operator, b.longValue())
                : holds(a.doubleValue(), operator, b.doubleValue());
    }

    /**
     * Whether a comparison that came out {@code sign} satisfies {@code operator}; false for any other operator.
     */
    private static boolean order(final int sign, final BinaryOperator operator) {
        return switch (operator) {
            case EQUAL -> sign == 0;
            case UNEQUAL -> sign != 0;
            case LESS -> sign < 0;
            case LESSEQUAL -> sign <= 0;
            case GREATER -> sign > 0;
            case GREATEREQUAL -> sign >= 0;
            default -> false;
        };
    }

    /**
     * Whether {@code a OP b} holds for two non-null values: 1 for true, 0 for false, and -1
     * for an ordered comparison of values of different types. Binary values compare by their bytes, as standard SQL
     * compares them.
     */
    private static int check(final Object a, final BinaryOperator operator, final Object b) {
        if (number(a) && number(b)) {
            return holds((Number) a, operator, (Number) b) ? 1 : 0;
        }
        if (a instanceof byte[] x && b instanceof byte[] y) {
            return order(bytes(x, y), operator) ? 1 : 0;
        }
        // Lists, structs and maps by content, as they order.
        if ((a instanceof List<?> && b instanceof List<?>) || (a instanceof Map<?, ?> && b instanceof Map<?, ?>)) {
            return order(compare(a, b), operator) ? 1 : 0;
        }
        if (operator == BinaryOperator.EQUAL) {
            return a.equals(b) ? 1 : 0;
        }
        if (operator == BinaryOperator.UNEQUAL) {
            return a.equals(b) ? 0 : 1;
        }
        if (!kind(a).equals(kind(b))) {
            return -1;
        }
        if (a instanceof Comparable<?> && b instanceof Comparable<?>) {
            final var sign = compare(a, b);
            return switch (operator) {
                case LESS -> sign < 0 ? 1 : 0;
                case LESSEQUAL -> sign <= 0 ? 1 : 0;
                case GREATER -> sign > 0 ? 1 : 0;
                case GREATEREQUAL -> sign >= 0 ? 1 : 0;
                default -> 0;
            };
        }
        return 0;
    }

    /**
     * {@code value} as text, as a CAST from it and a message read it: a double always with a fraction or an
     * exponent ({@code 1.0}, {@code 1e+21}), anything else by its {@code toString}. The text of a value of a
     * known type, as a CAST to VARCHAR gives it, is {@code Text.of}'s. A decimal value does not carry its scale, and
     * nested values have children, so neither is taken here.
     *
     * @param value a column value, not null, not an unscaled decimal and not a list or map
     * @return the text
     */
    public static String text(final Object value) {
        if (value instanceof BigInteger || value instanceof List || value instanceof Map) {
            throw new IllegalArgumentException("Not a value with a text of its own: " + value.getClass().getName());
        }
        return switch (value) {
            case Double number -> Doubles.text(number);
            case Float number -> Doubles.text(Double.parseDouble(Float.toString(number)));
            default -> value.toString();
        };
    }

    /**
     * {@code value} as message and plan text: a double as {@link #text} writes it, a moment in UTC
     * ({@code 2024-01-02 03:04:05.006Z}), bytes as a list of numbers, a decimal by its unscaled digits, anything else
     * by its {@code toString}. Users: the planner's count messages and {@link Explain}'s literals.
     *
     * @param value a value, or null
     * @return the text; {@code null} for none
     */
    public static String interpolated(final Object value) {
        return switch (value) {
            case null -> "null";
            case Double _,Float _ -> text(value);
            case Instant time -> {
                final var micros = time.getNano() / 1000 % 1000;
                yield STAMP.format(time) + (micros == 0 ? "" : "%03d".formatted(micros)) + "Z";
            }
            case byte[] bytes -> {
                final var numbers = new ArrayList<String>(bytes.length);
                for (final var each : bytes) {
                    numbers.add(Integer.toString(Byte.toUnsignedInt(each)));
                }
                yield "[" + String.join(", ", numbers) + "]";
            }
            default -> value.toString();
        };
    }

    /**
     * As {@link #text(Object)}, but a decimal (an unscaled integer) is written at {@code scale}, as written:
     * unscaled 150 at scale 2 is {@code 1.50}.
     *
     * @param value a column value, not null
     * @param scale the decimal scale of the value's expression, 0 when it is not a decimal
     * @return the text
     */
    public static String text(final Object value, final int scale) {
        return value instanceof BigInteger unscaled ? Conversions.format(unscaled, scale) : text(value);
    }

    /**
     * {@code value} as an unscaled decimal at {@code scale}, or an Err when the scale would drop
     * digits.
     *
     * @param value an integer or a double
     * @param scale the target scale
     * @return the unscaled value, or an Err of kind INVALID when {@code value} has more fractional digits than
     * {@code scale}, or is not finite
     */
    public static Result<BigInteger, ErrorDetails> unscaled(final Number value, final int scale) {
        if (value instanceof Double number && !Double.isFinite(number)) {
            return Result.fail(Kind.INVALID, "Cannot represent " + text(number) + " exactly as a decimal");
        }
        final var parts = value instanceof Double || value instanceof Float
                ? Conversions.parts(value.doubleValue())
                : Conversions.parts(value.longValue());
        if (parts.scale() > scale) {
            return Result.fail(Kind.INVALID, "toUnscaled: target scale " + scale + " is smaller than the natural scale "
                    + parts.scale() + " of " + text(value) + " (would lose precision)");
        }
        return Result.ok(Conversions.unscaled(value, scale));
    }

    /**
     * A value of one branch of a CASE or COALESCE coerced to the result's {@code type} and {@code scale}.
     * A float result holds doubles (a decimal branch's value read at its scale); a decimal
     * result holds unscaled values at its scale (a decimal branch is lifted, a number scaled); a string result holds
     * each value's text (a decimal at its scale).
     *
     * @param value the branch's value, or null
     * @param from  the branch's decimal scale, 0 when it is not a decimal
     * @param type  the result type
     * @param scale the result's decimal scale, 0 when it is not a decimal
     * @return the coerced value, or an Err of kind INVALID for a value that is not a number under a numeric type,
     * or a number with more fractional digits than {@code scale}
     */
    public static Result<Object, ErrorDetails> coerce(final Object value, final int from, final DataType type,
            final int scale) {
        if (value == null) {
            return Result.ok(null);
        }
        final var floating = type == DataType.FLOAT32 || type == DataType.FLOAT64;
        if ((floating || type == DataType.DECIMAL) && !(value instanceof Number)) {
            return Result.fail(Kind.INVALID, "a " + kind(value) + " value is not a number");
        }
        if (floating) {
            // A decimal branch holds unscaled values at its own scale.
            return Result.ok(value instanceof BigInteger unscaled ? toDouble(unscaled, from)
                    : ((Number) value).doubleValue());
        }
        if (type == DataType.DECIMAL) {
            if (value instanceof BigInteger unscaled) {
                return Result.ok(from == scale ? unscaled : unscaled.multiply(BigInteger.TEN.pow(scale - from)));
            }
            return unscaled((Number) value, scale).map(Object.class::cast);
        }
        if (type == DataType.STRING && !(value instanceof String)) {
            return Result.ok(text(value, from));
        }
        return Result.ok(value);
    }

    /**
     * {@code value} rounded to the nearest integer, a tie away from zero.
     *
     * @param value any double
     * @return the rounded value; a non-finite value, and a value past 2^52, unchanged
     */
    public static double round(final double value) {
        final var magnitude = Math.abs(value);
        final var floor = Math.floor(magnitude);
        return Math.copySign(magnitude - floor >= 0.5 ? floor + 1 : floor, value);
    }

    /**
     * The SQL kind of {@code value}, for a message; values that compare with each other share a kind.
     */
    private static String kind(final Object value) {
        return switch (value) {
            case Long ignored -> "INTEGER";
            case Integer ignored -> "INTEGER";
            case Short ignored -> "INTEGER";
            case Byte ignored -> "INTEGER";
            case Double ignored -> "DOUBLE";
            case Float ignored -> "DOUBLE";
            case BigInteger ignored -> "DECIMAL";
            case Boolean ignored -> "BOOLEAN";
            case String ignored -> "VARCHAR";
            case byte[] ignored -> "BLOB";
            case Instant ignored -> "TIMESTAMP";
            case UUID ignored -> "UUID";
            default -> value.getClass().getSimpleName();
        };
    }

    private static <T> Result<T, ErrorDetails> mismatch(final Object a, final Object b) {
        return Result.fail(Kind.INVALID, "Cannot order-compare " + kind(a) + " with " + kind(b));
    }

    /**
     * A literal as a value in a primitive column's units: {@code value / unit}, exact or not.
     */
    private record Form(BigInteger value, BigInteger unit) {
    }

    /**
     * An operand of {@link #decimals}: its int64 values and null bitmap, or one constant.
     */
    private record View(long[] values, long constant, byte[] nulls) {
    }
}

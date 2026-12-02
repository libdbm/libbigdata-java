package com.libdbm.bigdata.sql.internal.expression;

import com.libdbm.bigdata.core.*;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.Kernels;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;

/**
 * The numeric functions, as DuckDB has them: a function of a NULL is NULL, one outside its domain (a logarithm of zero,
 * ASIN of 2) is INVALID, and one past the range of a float is infinite. The logarithms, EXP, the trigonometric
 * functions and CBRT are {@link StrictMath}'s, the same on every platform, so the last bit of a result can differ from
 * a C library's ({@code TAN(1)} is 1.5574077246549023 here).
 */
final class Numbers {

    /**
     * The natural logarithm of 10: LOG and LOG10 divide by it rather than call a base-10 logarithm.
     */
    private static final double LN10 = 2.302585092994046;

    /**
     * The natural logarithm of 2, by which LOG2 divides.
     */
    private static final double LN2 = 0.6931471805599453;

    private Numbers() {
    }

    private static int scale(final PhysicalExpression expression) {
        return expression.scale() == null ? 0 : expression.scale();
    }

    /**
     * GREATEST and LEAST: the greatest or least argument, NULLs skipped (NULL only when every one is), each compared
     * at the call's type and scale.
     *
     * @param call  the call
     * @param batch the input rows
     * @return one value per row, or the Err of an argument or of a value the call's type cannot hold
     */
    static Result<Column, ErrorDetails> extreme(final PhysicalFunctionExpression call, final Batch batch) {
        final var columns = new ArrayList<Column>(call.arguments().size());
        for (final var argument : call.arguments()) {
            final var evaluated = argument.column(batch);
            if (!(evaluated instanceof Ok<Column, ErrorDetails>(var column))) {
                return evaluated;
            }
            columns.add(column);
        }
        final var greatest = call.function().name().equals("GREATEST");
        final var scale = scale(call);
        final var out = new ArrayList<Object>(batch.rows());
        for (var i = 0; i < batch.rows(); i++) {
            Object best = null;
            for (var k = 0; k < columns.size(); k++) {
                final var value = columns.get(k).value(i);
                if (value == null) {
                    continue;
                }
                final var coerced = Kernels.coerce(value, scale(call.arguments().get(k)), call.type(), scale);
                if (!(coerced instanceof Ok<Object, ErrorDetails>(var typed))) {
                    return coerced.cast();
                }
                final var order = best == null ? 0 : Kernels.compare(typed, best);
                if (best == null || (greatest ? order > 0 : order < 0)) {
                    best = typed;
                }
            }
            out.add(best);
        }
        return Kernels.values("expr", call.type(), out);
    }

    /**
     * SIGN: -1, 0 or 1, as a TINYINT; 0 for NaN.
     *
     * @param call   the call
     * @param values the row's argument value
     * @return the sign, or NULL for NULL
     */
    static Object sign(final PhysicalFunctionExpression call, final List<Object> values) {
        if (values.getFirst() == null) {
            return null;
        }
        final var value = Functions.number(call, values, 0).doubleValue();
        return value > 0 ? 1 : value < 0 ? -1 : 0;
    }

    /**
     * The message for a logarithm of {@code x}, or null when {@code x} has one.
     */
    private static String refusal(final double x) {
        if (x == 0) {
            return "cannot take logarithm of zero";
        }
        return x < 0 ? "cannot take logarithm of a negative number" : null;
    }

    /**
     * EXP, LN, LOG10, LOG2, SIN, COS, TAN, ASIN, ACOS, ATAN and CBRT of a number, by the function's name, as doubles.
     * A logarithm of zero or of a negative number, and ASIN or ACOS outside [-1, 1], are INVALID.
     *
     * @param call   the call
     * @param values the row's argument value
     * @return the value, NULL for NULL, or an INVALID Err outside the function's domain
     */
    static Result<Object, ErrorDetails> unary(final PhysicalFunctionExpression call, final List<Object> values) {
        if (values.getFirst() == null) {
            return Result.ok(null);
        }
        final var x = Functions.number(call, values, 0).doubleValue();
        final var name = call.function().name();
        if ((name.equals("LN") || name.equals("LOG10") || name.equals("LOG2")) && refusal(x) != null) {
            return Result.fail(Kind.INVALID, refusal(x));
        }
        if ((name.equals("ASIN") || name.equals("ACOS")) && (x < -1 || x > 1)) {
            return Result.fail(Kind.INVALID, name + " is undefined outside [-1,1]");
        }
        return Result.ok(switch (name) {
            case "EXP" -> StrictMath.exp(x);
            case "LN" -> StrictMath.log(x);
            case "LOG10" -> StrictMath.log(x) / LN10;
            case "LOG2" -> StrictMath.log(x) / LN2;
            case "SIN" -> StrictMath.sin(x);
            case "COS" -> StrictMath.cos(x);
            case "TAN" -> StrictMath.tan(x);
            case "ASIN" -> StrictMath.asin(x);
            case "ACOS" -> StrictMath.acos(x);
            case "ATAN" -> StrictMath.atan(x);
            default -> root(x);
        });
    }

    /**
     * CBRT: the cube root of {@code |x|}, made exact when the nearest whole number cubes to it
     * (27 is 3, not 3.0000000000000004), with x's sign.
     */
    private static double root(final double x) {
        final var root = StrictMath.pow(Math.abs(x), 1.0 / 3);
        final var near = Math.rint(root);
        final var exact = near * near * near == Math.abs(x) ? near : root;
        return x < 0 ? -exact : exact;
    }

    /**
     * LOG(x), the base-10 logarithm, and LOG(b, x), the base-b one; a base or value of zero or below is INVALID,
     * and a base of 1 is INVALID {@code division by zero}, as DuckDB and PostgreSQL have it.
     *
     * @param call   the call
     * @param values the row's argument values: the value, or the base and the value
     * @return the logarithm, NULL when an argument is NULL, or an INVALID Err outside its domain
     */
    static Result<Object, ErrorDetails> logarithm(final PhysicalFunctionExpression call, final List<Object> values) {
        if (values.contains(null)) {
            return Result.ok(null);
        }
        final var numbers = new double[values.size()];
        for (var i = 0; i < numbers.length; i++) {
            numbers[i] = Functions.number(call, values, i).doubleValue();
            if (refusal(numbers[i]) != null) {
                return Result.fail(Kind.INVALID, refusal(numbers[i]));
            }
        }
        if (numbers.length == 1) {
            return Result.ok(StrictMath.log(numbers[0]) / LN10);
        }
        if (numbers[0] == 1) {
            return Result.fail(Kind.INVALID, "division by zero");
        }
        return Result.ok(StrictMath.log(numbers[1]) / StrictMath.log(numbers[0]));
    }

    /**
     * ATAN2(y, x).
     *
     * @param call   the call
     * @param values the row's argument values
     * @return the angle, or NULL when an argument is NULL
     */
    static Object arctangent(final PhysicalFunctionExpression call, final List<Object> values) {
        if (values.contains(null)) {
            return null;
        }
        return StrictMath.atan2(Functions.number(call, values, 0).doubleValue(),
                Functions.number(call, values, 1).doubleValue());
    }

    /**
     * TRUNC: toward zero, at d places (0 without d; a negative d zeroes digits before the point), exactly for a
     * decimal (an unscaled value at the call's scale) and an integer, which keeps its type. The
     * int64 minimum truncated at 18 places before the point is -9000000000000000000.
     *
     * @param call   the call
     * @param values the row's argument values: the number and the digits, if given
     * @return the value, NULL when an argument is NULL, or INVALID for digits that are not an integer
     */
    static Result<Object, ErrorDetails> truncated(final PhysicalFunctionExpression call, final List<Object> values) {
        final var value = values.getFirst();
        if (value == null || values.size() > 1 && values.get(1) == null) {
            return Result.ok(null);
        }
        final var counted = values.size() > 1 ? Functions.whole(call, values, 1) : Result.<Long, ErrorDetails>ok(0L);
        if (!(counted instanceof Ok<Long, ErrorDetails>(var digits))) {
            return counted.cast();
        }
        if (value instanceof BigInteger unscaled) {
            final var from = scale(call.arguments().getFirst());
            final var to = scale(call);
            // A decimal holds at most 38 digits, so cutting at more than 39 before its scale leaves nothing.
            final var dropped = (int) (from - Math.max(digits, -40L));
            final var cut = digits >= from ? unscaled
                    : unscaled.divide(BigInteger.TEN.pow(dropped)).multiply(BigInteger.TEN.pow(dropped));
            return Result.ok(to >= from ? cut.multiply(BigInteger.TEN.pow(to - from))
                    : cut.divide(BigInteger.TEN.pow(from - to)));
        }
        if (call.arguments().getFirst().type().integer()) {
            final var whole = ((Number) value).longValue();
            if (digits >= 0) {
                return Result.ok(whole);
            }
            // No int64 reaches 10^19.
            if (digits < -18) {
                return Result.ok(0L);
            }
            var unit = 1L;
            for (var i = 0; i < -digits; i++) {
                unit *= 10;
            }
            return Result.ok(whole / unit * unit);
        }
        final var x = Functions.number(call, values, 0).doubleValue();
        if (digits == 0 || !Double.isFinite(x)) {
            return Result.ok(truncate(x));
        }
        final var factor = StrictMath.pow(10.0, Math.clamp(digits, -307, 307));
        final var scaled = x * factor;
        if (!Double.isFinite(scaled)) {
            return Result.ok(x);
        }
        return Result.ok(truncate(scaled) / factor);
    }

    /**
     * {@code x} toward zero: -0.5 is -0.0.
     */
    private static double truncate(final double x) {
        return x < 0 ? Math.ceil(x) : Math.floor(x);
    }

    /**
     * GCD and LCM of two integers, each non-negative, by the function's name; a result past int64 is INVALID
     * ({@code lcm value is out of range}, DuckDB's message, and {@code gcd value is out of range} for the
     * GCD of the int64 minimum and itself or 0).
     *
     * @param call   the call
     * @param values the row's argument values
     * @return the divisor or multiple, NULL when an argument is NULL, or INVALID past int64
     */
    static Result<Object, ErrorDetails> divisor(final PhysicalFunctionExpression call, final List<Object> values) {
        if (values.contains(null)) {
            return Result.ok(null);
        }
        final var x = BigInteger.valueOf(((Number) values.getFirst()).longValue()).abs();
        final var y = BigInteger.valueOf(((Number) values.get(1)).longValue()).abs();
        final var gcd = x.gcd(y);
        final var lcm = call.function().name().equals("LCM");
        if (lcm && (x.signum() == 0 || y.signum() == 0)) {
            return Result.ok(0L);
        }
        final var result = lcm ? x.divide(gcd).multiply(y) : gcd;
        if (result.bitLength() > 63) {
            return Result.fail(Kind.INVALID, (lcm ? "lcm" : "gcd") + " value is out of range");
        }
        return Result.ok(result.longValue());
    }
}

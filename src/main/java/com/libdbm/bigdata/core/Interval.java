package com.libdbm.bigdata.core;

import java.util.ArrayList;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * A span of {@code months}, {@code days} and {@code micros}, kept apart as DuckDB keeps them: a month is no fixed
 * number of days, so {@code 1 month} added to a date and {@code 30 days} added to it can differ. The value of SQL's
 * INTERVAL type ({@link DataType#INTERVAL}).
 *
 * <p>Two spans compare, and are equal, by their normalized form, as in DuckDB: the micros carried into days,
 * then the days into months of 30 days, each field keeping its sign. {@code 1 month}, {@code 30 days} and
 * {@code 720 hours} are one value, which sorts, groups and joins as one, though each is written as given.
 *
 * <p>The months and days are 32-bit, as DuckDB holds them: arithmetic whose result does not fit
 * is an Err of kind INVALID, never a wrapped value.
 *
 * @param months whole months
 * @param days   whole days
 * @param micros microseconds
 */
public record Interval(int months, int days, long micros) implements Comparable<Interval> {

    /**
     * The span of nothing, written {@code 00:00:00}.
     */
    public static final Interval ZERO = new Interval(0, 0, 0);

    /**
     * The message of an interval result whose fields do not fit.
     */
    static final String OVERFLOW = "interval overflow: the result is outside the range of an INTERVAL";

    private static final long DAY = 86_400_000_000L;
    private static final long HOUR = 3_600_000_000L;
    private static final long MINUTE = 60_000_000L;
    private static final long SECOND = 1_000_000L;

    /**
     * 2^63, the first double past a long.
     */
    private static final double LONGS = 9.223372036854775808e18;

    /**
     * Fractional months, days and micros as a span, each fraction carried to the field below.
     */
    private static Result<Interval, ErrorDetails> spread(final double months, final double days,
                                                         final double micros) {
        final var month = truncate(months);
        final var day = days + (months - month) * 30;
        final var whole = truncate(day);
        final var micro = micros + (day - whole) * DAY;
        final var floor = Math.floor(micro);
        if (!fits(month) || !fits(whole) || !(floor >= -LONGS && floor < LONGS)) {
            return Result.fail(Kind.INVALID, OVERFLOW);
        }
        // Rounded to the nearest whole number, a half to the even one.
        final var fraction = micro - floor;
        final var low = (long) floor;
        final var rounded = fraction > 0.5 || fraction == 0.5 && low % 2 != 0 ? low + 1 : low;
        return Result.ok(new Interval((int) month, (int) whole, rounded));
    }

    private static double truncate(final double value) {
        return value < 0 ? Math.ceil(value) : Math.floor(value);
    }

    // A whole double within an int's range; false for NaN and the infinities.
    private static boolean fits(final double value) {
        return value >= Integer.MIN_VALUE && value <= Integer.MAX_VALUE;
    }

    private static Result<Interval, ErrorDetails> exact(final Supplier<Interval> compute) {
        try {
            return Result.ok(compute.get());
        } catch (final ArithmeticException error) {
            return Result.fail(Kind.INVALID, OVERFLOW);
        }
    }

    private static void add(final ArrayList<String> words, final long count, final String unit) {
        if (count != 0) {
            words.add(count + " " + unit + (count == 1 || count == -1 ? "" : "s"));
        }
    }

    private Normal normal() {
        final var total = days + micros / DAY;
        return new Normal(months + total / 30, total % 30, micros % DAY);
    }

    /**
     * The order of this span against {@code other} by their normalized forms: months, then days, then micros.
     *
     * @param other the span to compare with
     * @return negative, zero or positive as this span is shorter, the same or longer
     */
    @Override
    public int compareTo(final Interval other) {
        final var a = normal();
        final var b = other.normal();
        if (a.months != b.months) {
            return Long.compare(a.months, b.months);
        }
        if (a.days != b.days) {
            return Long.compare(a.days, b.days);
        }
        return Long.compare(a.micros, b.micros);
    }

    /**
     * Whether {@code other} is a span of the same normalized value: {@code 1 month} equals {@code 30 days}.
     *
     * @param other the object to compare with
     * @return true for an interval comparing as zero against this one
     */
    @Override
    public boolean equals(final Object other) {
        return other instanceof Interval span && compareTo(span) == 0;
    }

    /**
     * The hash of the normalized value, so equal spans hash alike.
     *
     * @return the hash code
     */
    @Override
    public int hashCode() {
        final var normal = normal();
        return Objects.hash(normal.months, normal.days, normal.micros);
    }

    /**
     * This span with each field negated.
     *
     * @return the negated span, or an Err of kind INVALID for a field at its minimum
     */
    public Result<Interval, ErrorDetails> negate() {
        return exact(() -> new Interval(Math.negateExact(months), Math.negateExact(days), Math.negateExact(micros)));
    }

    /**
     * The field-by-field sum of this span and {@code other}.
     *
     * @param other the span to add
     * @return the sum, or an Err of kind INVALID for a field past its range
     */
    public Result<Interval, ErrorDetails> plus(final Interval other) {
        return exact(() -> new Interval(Math.addExact(months, other.months), Math.addExact(days, other.days),
                Math.addExact(micros, other.micros)));
    }

    /**
     * The field-by-field difference of this span and {@code other}.
     *
     * @param other the span to subtract
     * @return the difference, or an Err of kind INVALID for a field past its range
     */
    public Result<Interval, ErrorDetails> minus(final Interval other) {
        return exact(() -> new Interval(Math.subtractExact(months, other.months),
                Math.subtractExact(days, other.days), Math.subtractExact(micros, other.micros)));
    }

    /**
     * This span {@code factor} times, each field multiplied.
     *
     * @param factor a whole number
     * @return the product, or an Err of kind INVALID for a field past its range
     */
    public Result<Interval, ErrorDetails> times(final long factor) {
        return exact(() -> new Interval(Math.toIntExact(Math.multiplyExact(factor, months)),
                Math.toIntExact(Math.multiplyExact(factor, days)), Math.multiplyExact(micros, factor)));
    }

    /**
     * This span {@code factor} times, the fraction of a month carried down as 30 days and that of a day as micros,
     * rounded half to even, as DuckDB multiplies one.
     *
     * @param factor any number
     * @return the product, or an Err of kind INVALID for a non-finite factor or a field past its range
     */
    public Result<Interval, ErrorDetails> times(final double factor) {
        return spread(months * factor, days * factor, micros * factor);
    }

    /**
     * This span divided by {@code divisor}, as {@link #times(double)} multiplies it; NULL (an Ok of null) for a zero
     * divisor, as DuckDB gives NULL.
     *
     * @param divisor any number
     * @return the quotient, an Ok of null for a zero divisor, or an Err of kind INVALID for a field past its range
     */
    public Result<Interval, ErrorDetails> divide(final double divisor) {
        if (divisor == 0) {
            return Result.ok(null);
        }
        return spread(months / divisor, days / divisor, micros / divisor);
    }

    /**
     * The span as DuckDB writes it: {@code 1 year 2 months 3 days 04:05:06.789}, each field with its sign,
     * and {@code 00:00:00} for none.
     *
     * @return the text form
     */
    @Override
    public String toString() {
        final var words = new ArrayList<String>();
        final var years = months / 12;
        add(words, years, "year");
        add(words, months - years * 12, "month");
        add(words, days, "day");
        if (micros != 0) {
            // Each part from a remainder, so the long minimum has no absolute value to overflow.
            final var rest = Math.abs(micros % HOUR);
            final var fraction = rest % SECOND;
            final var digits = fraction == 0 ? "" : ("." + "%06d".formatted(fraction)).replaceFirst("0+$", "");
            words.add((micros < 0 ? "-" : "") + "%02d:%02d:%02d".formatted(Math.abs(micros / HOUR), rest / MINUTE,
                    rest / SECOND % 60) + digits);
        }
        return words.isEmpty() ? "00:00:00" : String.join(" ", words);
    }

    /**
     * The normalized form, which compares and hashes: the months may pass 32 bits.
     */
    private record Normal(long months, long days, long micros) {
    }
}

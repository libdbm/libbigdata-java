package com.libdbm.bigdata.core;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Objects;

/**
 * An exact decimal number: an {@code unscaled} integer and a {@code scale} (the number of digits to the right of the
 * point), so {@code new Decimal(BigInteger.valueOf(150), 2)} is 1.50.
 *
 * <p>Columns store decimals unscaled, with the scale on their {@link Field}: a column alone cannot render one. This
 * is the value a {@code Table} hands back, where the schema supplies the scale.
 *
 * <p>Equality is by value, so 1.5 equals 1.50, unlike {@link java.math.BigDecimal}, which requires equal scales.
 *
 * @param unscaled the value as an integer, before applying {@code scale}
 * @param scale    digits to the right of the decimal point; never negative
 */
public record Decimal(BigInteger unscaled, int scale) implements Comparable<Decimal> {

    /**
     * Validates the components. Throws {@link NullPointerException} for a null {@code unscaled} and
     * {@link IllegalArgumentException} for a negative {@code scale}.
     *
     * @param unscaled the value as an integer, before applying {@code scale}; never null
     * @param scale    digits to the right of the decimal point; never negative
     */
    public Decimal {
        Objects.requireNonNull(unscaled, "unscaled");
        if (scale < 0) {
            throw new IllegalArgumentException("Negative decimal scale: " + scale);
        }
    }

    /**
     * {@code value} as an exact decimal, taking its scale from the shortest round-trip form ({@code 1.50} becomes
     * 1.5, scale 1; an integer scale 0). Throws {@link IllegalArgumentException} for a non-finite double.
     *
     * @param value a finite double
     * @return the exact decimal of the double's shortest round-trip form
     */
    public static Decimal of(final double value) {
        final var parts = Conversions.parts(value);
        return new Decimal(parts.unscaled(), parts.scale());
    }

    /**
     * {@code value} as a decimal of scale 0.
     *
     * @param value any long, held exactly
     * @return a decimal with {@code value} unscaled and scale 0
     */
    public static Decimal of(final long value) {
        return new Decimal(BigInteger.valueOf(value), 0);
    }

    /**
     * The nearest double. Lossy above 2^53; prefer {@link #toString} or {@link #unscaled} when exactness matters.
     *
     * @return the double nearest this value
     */
    public double toDouble() {
        return scale == 0 ? unscaled.doubleValue() : Double.parseDouble(toString());
    }

    /**
     * This value with trailing fractional zeros removed (1.50 becomes 1.5, 0.00 becomes 0).
     *
     * @return an equal decimal of the smallest scale, or this one when it has no trailing zeros
     */
    public Decimal normalized() {
        if (unscaled.signum() == 0) {
            return scale == 0 ? this : new Decimal(BigInteger.ZERO, 0);
        }
        var value = unscaled;
        var digits = scale;
        while (digits > 0) {
            final var division = value.divideAndRemainder(BigInteger.TEN);
            if (division[1].signum() != 0) {
                break;
            }
            value = division[0];
            digits--;
        }
        return digits == scale ? this : new Decimal(value, digits);
    }

    /**
     * Compares by value, so 1.5 and 1.50 are equal despite differing scales.
     */
    @Override
    public int compareTo(final Decimal other) {
        if (scale == other.scale) {
            return unscaled.compareTo(other.unscaled);
        }
        // BigDecimal compares signs and magnitudes before it scales, so scales far apart never take a power of ten
        // of their difference.
        return new BigDecimal(unscaled, scale).compareTo(new BigDecimal(other.unscaled, other.scale));
    }

    @Override
    public boolean equals(final Object other) {
        return other instanceof Decimal decimal && compareTo(decimal) == 0;
    }

    @Override
    public int hashCode() {
        final var normal = normalized();
        return Objects.hash(normal.unscaled, normal.scale);
    }

    /**
     * The human and Spark-readable form: unscaled 12345 at scale 2 is "123.45".
     */
    @Override
    public String toString() {
        return Conversions.format(unscaled, scale);
    }
}

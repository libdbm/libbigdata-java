package org.libdbm.bigdata.core.internal;

import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;

/**
 * The shortest decimal form of a double.
 */
public final class Doubles {

    private static final MathContext ONE = new MathContext(1, RoundingMode.HALF_EVEN);

    private Doubles() {
    }

    /**
     * The fewest significant digits that read back as {@code value}, with trailing zeros stripped. Java's
     * {@code Double.toString} always writes at least two digits, so for some subnormals it gives two digits
     * ({@code 4.9E-324}) where one ({@code 5e-324}) also reads back.
     *
     * @param value a finite double
     * @return the shortest round-trip digits of {@code value}, at their natural scale
     */
    public static BigDecimal shortest(final double value) {
        final var exact = new BigDecimal(Double.toString(value)).stripTrailingZeros();
        if (exact.precision() == 2) {
            final var one = exact.round(ONE);
            if (one.doubleValue() == value) {
                return one.stripTrailingZeros();
            }
        }
        return exact;
    }

    /**
     * {@code value} as text: plain digits, with at least one fractional digit,
     * from 1e-6 up to 1e21, and the exponent form ({@code 1e+21}, {@code 1.5e-7}) outside that range;
     * {@code NaN}, {@code Infinity} and {@code -Infinity} for the non-finite values.
     *
     * @param value any double
     * @return the text
     */
    public static String text(final double value) {
        if (Double.isNaN(value)) {
            return "NaN";
        }
        if (Double.isInfinite(value)) {
            return value > 0 ? "Infinity" : "-Infinity";
        }
        final var out = new StringBuilder();
        if (Double.doubleToRawLongBits(value) < 0) {
            out.append('-');
        }
        final var magnitude = Math.abs(value);
        if (magnitude == 0) {
            return out.append("0.0").toString();
        }
        final var exact = shortest(magnitude);
        if (magnitude >= 1e-6 && magnitude < 1e21) {
            final var plain = exact.toPlainString();
            out.append(plain);
            if (plain.indexOf('.') < 0) {
                out.append(".0");
            }
            return out.toString();
        }
        final var digits = exact.unscaledValue().toString();
        final var exponent = digits.length() - 1 - exact.scale();
        out.append(digits.charAt(0));
        if (digits.length() > 1) {
            out.append('.').append(digits, 1, digits.length());
        }
        return out.append('e').append(exponent < 0 ? '-' : '+').append(Math.abs(exponent)).toString();
    }
}

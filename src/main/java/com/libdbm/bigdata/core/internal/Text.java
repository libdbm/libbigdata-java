package com.libdbm.bigdata.core.internal;

import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.MathContext;
import java.math.RoundingMode;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static com.libdbm.bigdata.core.internal.Calendar.DAY;

/**
 * The one text form of a value: the form {@code CAST(... AS VARCHAR)} gives, which the string functions read
 * and the writers share.
 */
public final class Text {

    private static final String HEX = "0123456789ABCDEF";

    private Text() {
    }

    /**
     * {@code value}, of {@code field}'s type, as text, as DuckDB writes it:
     *
     * <ul>
     *   <li>a decimal (unscaled) at the field's scale: {@code 1.50};</li>
     *   <li>a date as {@code YYYY-MM-DD}, a timestamp (in UTC) as {@code YYYY-MM-DD HH:MM:SS} and a time as
     *       {@code HH:MM:SS}, each fraction without trailing zeros, a year outside 0 to 9999 as ISO 8601 writes it
     *       ({@code -0005-03-04}, {@code +10000-01-02});</li>
     *   <li>binary with each byte outside printable ASCII, and the backslash and both quotes, as {@code \xHH};</li>
     *   <li>a list as {@code [a, b]}, a struct as {@code {'a': 1}} and a map as {@code {k=v}}, a null inside as
     *       {@code NULL}, and each value inside that is not itself nested quoted as DuckDB 1.5.5 quotes it
     *       ({@code ['a:b', x]}), so the text reads back.</li>
     * </ul>
     *
     * <p>A double is written in its shortest form, switching to an exponent below 1e-4 and from 1e16, with a signed
     * two-digit exponent, as DuckDB writes it ({@code 2.0}, {@code 1e+20}, {@code 1.5e-07}); {@code NaN},
     * {@code Infinity} and {@code -Infinity} as they are, where DuckDB writes {@code nan} and {@code inf}. A float32
     * value is written with its float32 digits ({@link #single}). Anything else is its {@code toString}.
     *
     * @param value the value, not null
     * @param field the field the value is of, for its type, decimal scale and children
     * @return the text
     */
    public static String of(final Object value, final Field field) {
        final var type = field.type();
        final var children = field.children();
        return switch (value) {
            case Double number when type == DataType.FLOAT32 -> number(single(number));
            case Double number -> number(number);
            case Float number -> number(single(number));
            case BigInteger unscaled when type == DataType.DECIMAL -> Conversions.format(unscaled,
                    field.scale() == null ? 0 : field.scale());
            case Instant at when type == DataType.DATE -> day(at);
            case Instant at -> day(at) + " "
                    + Calendar.clock(Conversions.time(Math.floorMod(Conversions.micros(at), DAY)), false);
            case Duration at -> Calendar.clock(at, false);
            case byte[] bytes -> blob(bytes);
            case List<?> items when type == DataType.LIST && !children.isEmpty() -> items.stream()
                    .map(item -> inner(item, children.getFirst())).collect(Collectors.joining(", ", "[", "]"));
            case Map<?, ?> members when type == DataType.STRUCT && !children.isEmpty() -> children.stream()
                    .map(child -> escaped(child.name(), true) + ": " + inner(members.get(child.name()), child))
                    .collect(Collectors.joining(", ", "{", "}"));
            case Map<?, ?> entries when type == DataType.MAP && !children.isEmpty() -> entries.entrySet().stream()
                    .map(entry -> inner(entry.getKey(), children.getFirst().children().getFirst()) + "="
                            + inner(entry.getValue(), children.getFirst().children().get(1)))
                    .collect(Collectors.joining(", ", "{", "}"));
            default -> value.toString();
        };
    }

    /**
     * The double with the fewest significant digits that rounds to the same float32 as {@code value}: a float32
     * column's value as its text, not its float64 digits ({@code 0.1}, not {@code 0.10000000149011612}).
     *
     * @param value the value
     * @return the shortest double of the same float32, or the float32's own value past eight digits
     */
    public static double single(final double value) {
        if (!Double.isFinite(value)) {
            return value;
        }
        final var target = (float) value;
        for (var digits = 1; digits < 9; digits++) {
            final var shorter = new BigDecimal(target).round(new MathContext(digits, RoundingMode.HALF_EVEN))
                    .doubleValue();
            if ((float) shorter == target) {
                return shorter;
            }
        }
        return target;
    }

    /**
     * Whether {@code c} is white space, as the SQL parser reads it: the ASCII controls tab to
     * carriage return, the space, the Unicode spaces and the byte-order mark U+FEFF.
     *
     * @param c the character
     * @return whether it is white space
     */
    public static boolean blank(final char c) {
        return (c >= 0x09 && c <= 0x0D) || c == 0x20 || c == 0x85 || c == 0xA0 || c == 0x1680
                || (c >= 0x2000 && c <= 0x200A) || c == 0x2028 || c == 0x2029 || c == 0x202F || c == 0x205F
                || c == 0x3000 || c == 0xFEFF;
    }

    /**
     * Whether {@code c} may start an unquoted SQL name: a Unicode letter or {@code _}.
     *
     * @param c the code point
     * @return whether it may start a name
     */
    public static boolean initial(final int c) {
        return Character.isLetter(c) || c == '_';
    }

    /**
     * Whether {@code c} may continue an unquoted SQL name: a Unicode letter, mark or number, or {@code _}.
     *
     * @param c the code point
     * @return whether it may continue a name
     */
    public static boolean part(final int c) {
        return switch (Character.getType(c)) {
            case Character.NON_SPACING_MARK, Character.ENCLOSING_MARK, Character.COMBINING_SPACING_MARK,
                    Character.DECIMAL_DIGIT_NUMBER, Character.LETTER_NUMBER, Character.OTHER_NUMBER -> true;
            default -> initial(c);
        };
    }

    /**
     * {@code text} without the white space ({@link #blank}) at either end.
     *
     * @param text the text
     * @return the trimmed text
     */
    public static String trim(final String text) {
        var start = 0;
        var end = text.length();
        while (start < end && blank(text.charAt(start))) {
            start++;
        }
        while (end > start && blank(text.charAt(end - 1))) {
            end--;
        }
        return text.substring(start, end);
    }

    /**
     * {@code value} in DuckDB's shortest text form (see {@link #of}).
     */
    private static String number(final double value) {
        final var written = Doubles.text(value);
        if (!Double.isFinite(value)) {
            return written;
        }
        final var exponent = written.indexOf('e');
        if (exponent >= 0) {
            // Doubles.text writes 1.5e-7 and 1e+21; DuckDB a sign and two digits.
            return written.substring(0, exponent) + power(Integer.parseInt(written.substring(exponent + 1)));
        }
        if (value != 0 && Math.abs(value) < 1e-4) {
            // A small value Doubles.text writes in full (0.000012): its significant digits with an exponent.
            final var negative = written.startsWith("-");
            final var fraction = written.substring(written.indexOf('.') + 1);
            final var zeros = fraction.length() - fraction.replaceFirst("^0+", "").length();
            final var significant = fraction.substring(zeros);
            final var rest = significant.length() > 1 ? "." + significant.substring(1) : "";
            return (negative ? "-" : "") + significant.charAt(0) + rest + power(-(zeros + 1));
        }
        if (Math.abs(value) < 1e16) {
            return written;
        }
        // A large value Doubles.text writes in full (100000000000000000000.0): its significant digits with an
        // exponent.
        final var negative = written.startsWith("-");
        final var body = negative ? written.substring(1) : written;
        final var digits = body.substring(0, body.indexOf('.'));
        final var significant = digits.replaceFirst("0+$", "");
        final var fraction = significant.length() > 1 ? "." + significant.substring(1) : "";
        return (negative ? "-" : "") + significant.charAt(0) + fraction + power(digits.length() - 1);
    }

    /**
     * An exponent as DuckDB writes it: {@code e+20}, {@code e-07}.
     */
    private static String power(final int power) {
        final var digits = Integer.toString(Math.abs(power));
        return "e" + (power < 0 ? '-' : '+') + (digits.length() < 2 ? "0" : "") + digits;
    }

    private static String inner(final Object item, final Field child) {
        return item == null ? "NULL" : child.type().nested() ? of(item, child) : escaped(of(item, child), false);
    }

    /**
     * {@code value}, the text of a value inside a list, struct or map, as DuckDB 1.5.5 writes it
     * ({@code VectorCastHelpers::CalculateEscapedStringLength}): in quotes, a {@code '} or {@code \} inside written
     * {@code \'} or {@code \\}, when it is a struct {@code key}, empty, starts or ends with white space, is
     * {@code NULL} in any case, or holds a character the text reader splits on; else as it is.
     */
    private static String escaped(final String value, final boolean key) {
        final var quoted = key || value.isEmpty() || space(value.charAt(0)) || space(value.charAt(value.length() - 1))
                || value.equalsIgnoreCase("NULL") || value.chars().anyMatch(c -> "\"'(),:=[]{}".indexOf(c) >= 0);
        if (!quoted) {
            return value;
        }
        final var out = new StringBuilder("'");
        for (final var c : value.toCharArray()) {
            if (c == '\'' || c == '\\') {
                out.append('\\');
            }
            out.append(c);
        }
        return out.append('\'').toString();
    }

    // White space as DuckDB's CharacterIsSpace reads it: a space, tab, newline, vertical tab, form feed or return.
    private static boolean space(final char c) {
        return c == ' ' || c >= '\t' && c <= '\r';
    }

    /**
     * {@code at}'s day as ISO 8601 writes it: {@code YYYY-MM-DD}, a year below 0 with a minus sign and four digits at
     * least ({@code -0005-03-04}, the year before 1 being 0), and one past 9999 with a plus sign
     * ({@code +10000-01-01}), as {@code java.time} writes them.
     */
    private static String day(final Instant at) {
        final var date = at.atOffset(ZoneOffset.UTC);
        final var year = date.getYear();
        final var sign = year < 0 ? "-" : year > 9999 ? "+" : "";
        return sign + pad(Math.abs(year), 4) + "-" + pad(date.getMonthValue(), 2) + "-"
                + pad(date.getDayOfMonth(), 2);
    }

    private static String pad(final int value, final int width) {
        final var text = Integer.toString(value);
        return text.length() >= width ? text : "0".repeat(width - text.length()) + text;
    }

    /**
     * {@code bytes} as DuckDB writes a BLOB as text.
     */
    private static String blob(final byte[] bytes) {
        final var out = new StringBuilder();
        for (final var raw : bytes) {
            final var value = raw & 0xFF;
            if (value >= 32 && value <= 126 && value != '\\' && value != '\'' && value != '"') {
                out.append((char) value);
            } else {
                out.append("\\x").append(HEX.charAt(value >> 4)).append(HEX.charAt(value & 0xF));
            }
        }
        return out.toString();
    }
}

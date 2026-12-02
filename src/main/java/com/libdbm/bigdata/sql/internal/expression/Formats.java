package com.libdbm.bigdata.sql.internal.expression;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Doubles;
import com.libdbm.bigdata.sql.internal.Kernels;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.MathContext;
import java.math.RoundingMode;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;

/**
 * FORMAT and PRINTF: FORMAT as DuckDB's fmt ({@code {}}, {@code {n}} and a spec after a colon), PRINTF as C's
 * ({@code %[flags][width][.precision]type}). Lengths and widths count UTF-16 units and a FORMAT spec is read by them. A
 * bad format is INVALID. A width or precision past {@link Strings#LONGEST} is LIMIT, as REPEAT's text is.
 */
final class Formats {

    /**
     * The natural logarithm of 10, by which {@code g} finds a number's power of ten.
     */
    private static final double LN10 = 2.302585092994046;

    /**
     * One PRINTF conversion: its flags, width, precision and type.
     */
    private static final Pattern CONVERSION = Pattern.compile("%([-+ 0#]*)(\\d+)?(?:\\.(\\d+))?([diusfFeEgGxXoc%])");

    private Formats() {
    }

    private static String text(final PhysicalFunctionExpression call, final List<Object> values, final int index) {
        return Functions.text(values.get(index), call.arguments().get(index));
    }

    /**
     * Argument {@code index}'s value as a number when it is one: a long of an integer, a double of a float or a
     * decimal (at its own scale); null for any other value.
     */
    private static Number number(final PhysicalFunctionExpression call, final List<Object> values, final int index) {
        final var argument = call.arguments().get(index);
        final var value = values.get(index);
        if (argument.type().integer()) {
            return ((Number) value).longValue();
        }
        if (value instanceof BigInteger unscaled) {
            return Kernels.toDouble(unscaled, argument.scale() == null ? 0 : argument.scale());
        }
        return argument.type().floating() ? ((Number) value).doubleValue() : null;
    }

    /**
     * The digits of {@code text} as a number: past int64 the largest long.
     */
    private static long digits(final String text) {
        try {
            return Long.parseLong(text);
        } catch (final NumberFormatException overflow) {
            return Long.MAX_VALUE;
        }
    }

    private static <T> Result<T, ErrorDetails> invalid(final PhysicalFunctionExpression call, final int index,
                                                       final char type) {
        return Result.fail(Kind.INVALID, "Invalid type specifier \"" + type + "\" for formatting a value of type "
                + call.arguments().get(index).type().label());
    }

    private static <T> Result<T, ErrorDetails> tooLong(final String name) {
        return Result.fail(Kind.LIMIT, name + " would make text longer than " + Strings.LONGEST + " characters");
    }

    /**
     * FORMAT: {@code {}} takes the next argument, {@code {n}} argument n (from 0, ASCII digits), and {@code {:spec}}
     * or {@code {n:spec}} formats it by the spec; {@code {{} and {@code }}} are braces.
     *
     * @param call   the call
     * @param values the row's argument values: the format and the arguments
     * @return the text, NULL when an argument is NULL, INVALID for a bad format or LIMIT for too wide a field
     */
    static Result<Object, ErrorDetails> format(final PhysicalFunctionExpression call, final List<Object> values) {
        if (values.contains(null)) {
            return Result.ok(null);
        }
        final var format = text(call, values, 0);
        final var out = new StringBuilder();
        var next = 0L;
        for (var i = 0; i < format.length(); i++) {
            final var c = format.charAt(i);
            if (c == '}' && i + 1 < format.length() && format.charAt(i + 1) == '}') {
                out.append('}');
                i++;
                continue;
            }
            if (c != '{') {
                out.append(c);
                continue;
            }
            if (i + 1 < format.length() && format.charAt(i + 1) == '{') {
                out.append('{');
                i++;
                continue;
            }
            final var close = format.indexOf('}', i);
            if (close < 0) {
                return Result.fail(Kind.INVALID, "FORMAT: missing } in format");
            }
            final var field = format.substring(i + 1, close);
            final var colon = field.indexOf(':');
            final var index = colon < 0 ? field : field.substring(0, colon);
            final var spec = colon < 0 ? "" : field.substring(colon + 1);
            // An index is digits alone, so {-1} is refused.
            final var position = index.isEmpty() ? (Long) next++
                    : index.chars().allMatch(Formats::digit) && digits(index) < Long.MAX_VALUE ? digits(index) : null;
            if (position == null || position + 1 >= values.size()) {
                return Result.fail(Kind.INVALID, "Argument index \"" + (position == null ? index : position)
                        + "\" out of range");
            }
            final var formatted = specified(call, values, (int) (position + 1), spec);
            if (!(formatted instanceof Ok<String, ErrorDetails>(var written))) {
                return formatted.cast();
            }
            out.append(written);
            i = close;
        }
        return Result.ok(out.toString());
    }

    private static boolean digit(final int c) {
        return c >= '0' && c <= '9';
    }

    private static boolean aligns(final char c) {
        return c == '<' || c == '>' || c == '^';
    }

    /**
     * {@code spec} read as {@code ^(?:(.)?([<>^]))?([+\- ])?(0)?(\d+)?(?:\.(\d+))?([sdxXobfeg])?$} reads it,
     * by UTF-16 unit; null when it does not match.
     */
    private static Spec spec(final String spec) {
        final var length = spec.length();
        var at = 0;
        String fill = null;
        var align = (char) 0;
        if (length >= 2 && aligns(spec.charAt(1)) && "\n\r\u2028\u2029".indexOf(spec.charAt(0)) < 0) {
            fill = spec.substring(0, 1);
            align = spec.charAt(1);
            at = 2;
        } else if (length >= 1 && aligns(spec.charAt(0))) {
            align = spec.charAt(0);
            at = 1;
        }
        var sign = (char) 0;
        if (at < length && "+- ".indexOf(spec.charAt(at)) >= 0) {
            sign = spec.charAt(at++);
        }
        final var zero = at < length && spec.charAt(at) == '0';
        if (zero) {
            at++;
        }
        final var from = at;
        while (at < length && digit(spec.charAt(at))) {
            at++;
        }
        final var width = at > from ? digits(spec.substring(from, at)) : 0L;
        Long precision = null;
        if (at + 1 < length && spec.charAt(at) == '.' && digit(spec.charAt(at + 1))) {
            final var start = ++at;
            while (at < length && digit(spec.charAt(at))) {
                at++;
            }
            precision = digits(spec.substring(start, at));
        }
        var type = (char) 0;
        if (at < length && "sdxXobfeg".indexOf(spec.charAt(at)) >= 0) {
            type = spec.charAt(at++);
        }
        return at == length ? new Spec(fill, align, sign, zero, width, precision, type) : null;
    }

    /**
     * Argument {@code index} by a FORMAT {@code spec}.
     */
    private static Result<String, ErrorDetails> specified(final PhysicalFunctionExpression call,
                                                          final List<Object> values, final int index, final String written) {
        final var spec = spec(written);
        if (spec == null) {
            return Result.fail(Kind.INVALID, "FORMAT: invalid spec {:" + written + "}");
        }
        final var fill = spec.fill() != null ? spec.fill() : spec.zero() && spec.align() == 0 ? "0" : " ";
        final var type = spec.type();
        final var number = number(call, values, index);
        final var integer = number instanceof Long;
        final Result<String, ErrorDetails> made;
        if (type == 'd' && integer) {
            made = Result.ok(number.toString());
        } else if ((type == 'x' || type == 'X' || type == 'o' || type == 'b') && integer) {
            made = Result.ok(radix(number.longValue(), type));
        } else if ((type == 'f' || type == 'e' || type == 'g') && number != null) {
            made = real(number.doubleValue(), type, spec.precision(), "FORMAT");
        } else if (type == 0 && number instanceof Double real && spec.precision() != null) {
            made = spec.precision() > Strings.LONGEST ? tooLong("FORMAT") : Result.ok(fixed(real,
                    spec.precision().intValue()));
        } else if (type == 0 || type == 's') {
            made = Result.ok(text(call, values, index));
        } else {
            made = invalid(call, index, type);
        }
        if (!(made instanceof Ok<String, ErrorDetails>(var body))) {
            return made;
        }
        if (spec.width() > Strings.LONGEST) {
            return tooLong("FORMAT");
        }
        if (number != null && spec.sign() == '+' && !body.startsWith("-")) {
            body = "+" + body;
        }
        final var width = (int) spec.width();
        if (body.length() >= width) {
            return Result.ok(body);
        }
        final var gap = width - body.length();
        final var align = spec.align() != 0 ? spec.align() : number != null ? '>' : '<';
        return Result.ok(switch (align) {
            case '<' -> body + fill.repeat(gap);
            case '^' -> fill.repeat(gap / 2) + body + fill.repeat(gap - gap / 2);
            default -> fill.equals("0") && body.startsWith("-") ? "-" + fill.repeat(gap) + body.substring(1)
                    : fill.repeat(gap) + body;
        });
    }

    /**
     * {@code n} in base 16 ({@code x}, {@code X} in upper case), 8 ({@code o}) or 2 ({@code b}), a sign before a
     * negative one, the int64 minimum with one sign.
     */
    private static String radix(final long n, final char type) {
        final var text = Long.toUnsignedString(Math.abs(n), switch (type) {
            case 'o' -> 8;
            case 'b' -> 2;
            default -> 16;
        });
        final var sign = n < 0 ? "-" : "";
        return type == 'X' ? sign + text.toUpperCase(Locale.ROOT) : sign + text;
    }

    /**
     * {@code value} with {@code digits} fraction digits: rounded half up from its exact value, the sign of a negative
     * value or -0.0 kept, its shortest text ({@link Doubles#text}) from 1e21 up, and {@code NaN} and
     * {@code Infinity} as themselves. Any number of digits is written.
     */
    private static String fixed(final double value, final int digits) {
        if (!Double.isFinite(value) || Math.abs(value) >= 1e21) {
            return Doubles.text(value);
        }
        final var sign = Double.doubleToRawLongBits(value) < 0 ? "-" : "";
        return sign + new BigDecimal(Math.abs(value)).setScale(digits, RoundingMode.HALF_UP).toPlainString();
    }

    /**
     * {@code value} in exponent form with {@code places} fraction digits, rounded half up from its exact value, with
     * the exponent of at least two digits, as C writes it ({@code 1.5e+03}). A value that is not finite is
     * {@code NaN} or {@code Infinity}, as {@link #fixed} writes it.
     */
    private static String exponent(final double value, final int places) {
        if (!Double.isFinite(value)) {
            return Doubles.text(value);
        }
        final var sign = Double.doubleToRawLongBits(value) < 0 ? "-" : "";
        final var magnitude = Math.abs(value);
        final String digits;
        final int power;
        if (magnitude == 0) {
            digits = "0".repeat(places + 1);
            power = 0;
        } else {
            final var rounded = new BigDecimal(magnitude).round(new MathContext(places + 1, RoundingMode.HALF_UP));
            final var unscaled = rounded.unscaledValue().toString();
            power = unscaled.length() - 1 - rounded.scale();
            digits = unscaled + "0".repeat(places + 1 - unscaled.length());
        }
        final var mantissa = places == 0 ? digits : digits.charAt(0) + "." + digits.substring(1);
        final var exponent = String.valueOf(Math.abs(power));
        return sign + mantissa + "e" + (power < 0 ? "-" : "+") + (exponent.length() < 2 ? "0" + exponent : exponent);
    }

    /**
     * {@code value} as {@code f} (fixed), {@code e} (exponent) or {@code g} (the shorter, without trailing zeros), at
     * {@code precision} digits (6 by default).
     */
    private static Result<String, ErrorDetails> real(final double value, final char type, final Long precision,
                                                     final String name) {
        final long digits = precision == null ? 6 : precision;
        if (digits > Strings.LONGEST) {
            return tooLong(name);
        }
        final var places = (int) digits;
        if (type == 'f') {
            return Result.ok(fixed(value, places));
        }
        if (type == 'e') {
            return Result.ok(exponent(value, places));
        }
        final var significant = places == 0 ? 1 : places;
        if (value == 0) {
            return Result.ok("0");
        }
        // NaN's power is 0 and Infinity's past every precision, so it is written as f and e write it.
        final var power = (int) Math.floor(Math.log(Math.abs(value)) / LN10);
        final var text = power < -4 || power >= significant ? exponent(value, significant - 1)
                : fixed(value, Math.max(0, significant - 1 - power));
        final var mark = text.indexOf('e');
        final var mantissa = mark < 0 ? text : text.substring(0, mark);
        final var tail = mark < 0 ? "" : text.substring(mark);
        if (mantissa.indexOf('.') < 0) {
            return Result.ok(text);
        }
        return Result.ok(mantissa.replaceFirst("\\.?0+$", "") + tail);
    }

    /**
     * PRINTF, as C's: {@code %[flags][width][.precision]type}, flags {@code - + 0 space #}, types
     * {@code d i u s f F e E g G x X o c %}; any other {@code %} is itself.
     *
     * @param call   the call
     * @param values the row's argument values: the format and the arguments
     * @return the text, NULL when an argument is NULL, INVALID for a bad format or LIMIT for too wide a field
     */
    static Result<Object, ErrorDetails> printf(final PhysicalFunctionExpression call, final List<Object> values) {
        if (values.contains(null)) {
            return Result.ok(null);
        }
        final var format = text(call, values, 0);
        final var out = new StringBuilder();
        final var matcher = CONVERSION.matcher(format);
        var next = 1;
        var at = 0;
        while (matcher.find()) {
            out.append(format, at, matcher.start());
            at = matcher.end();
            final var type = matcher.group(4).charAt(0);
            if (type == '%') {
                out.append('%');
                continue;
            }
            if (next >= values.size()) {
                return Result.fail(Kind.INVALID, "PRINTF: too few arguments for the format");
            }
            final var index = next++;
            final var flags = matcher.group(1);
            final var width = matcher.group(2) == null ? 0L : digits(matcher.group(2));
            final var precision = matcher.group(3) == null ? null : (Long) digits(matcher.group(3));
            final var number = number(call, values, index);
            final var integer = number instanceof Long;
            final Result<String, ErrorDetails> made = switch (type) {
                case 'd', 'i', 'u' -> integer ? Result.ok(number.toString()) : invalid(call, index, type);
                case 'x', 'X', 'o' -> integer ? Result.ok(radix(number.longValue(), type)) : invalid(call, index, type);
                case 'c' -> integer ? character(number.longValue()) : invalid(call, index, type);
                case 'f', 'F', 'e', 'E', 'g', 'G' -> number == null ? invalid(call, index, type)
                        : Character.isUpperCase(type)
                        ? real(number.doubleValue(), Character.toLowerCase(type), precision, "PRINTF")
                        .map(written -> written.toUpperCase(Locale.ROOT))
                        : real(number.doubleValue(), type, precision, "PRINTF");
                default -> {
                    final var text = text(call, values, index);
                    yield Result.ok(precision == null || precision >= text.length() ? text
                            : text.codePoints().limit(precision).collect(StringBuilder::new,
                            StringBuilder::appendCodePoint, StringBuilder::append).toString());
                }
            };
            if (!(made instanceof Ok<String, ErrorDetails>(var body))) {
                return made.cast();
            }
            if (width > Strings.LONGEST) {
                return tooLong("PRINTF");
            }
            if (number != null && !body.startsWith("-")) {
                if (flags.indexOf('+') >= 0) {
                    body = "+" + body;
                } else if (flags.indexOf(' ') >= 0) {
                    body = " " + body;
                }
            }
            if (body.length() < width) {
                final var gap = (int) width - body.length();
                if (flags.indexOf('-') >= 0) {
                    body = body + " ".repeat(gap);
                } else if (flags.indexOf('0') >= 0 && number != null) {
                    final var sign = body.startsWith("-") || body.startsWith("+") ? 1 : 0;
                    body = body.substring(0, sign) + "0".repeat(gap) + body.substring(sign);
                } else {
                    body = " ".repeat(gap) + body;
                }
            }
            out.append(body);
        }
        out.append(format.substring(at));
        return Result.ok(out.toString());
    }

    /**
     * {@code %c}: the character of a code point. One outside Unicode is INVALID; a surrogate gives a text the result
     * column refuses.
     */
    private static Result<String, ErrorDetails> character(final long code) {
        if (code < 0 || code > Character.MAX_CODE_POINT) {
            return Result.fail(Kind.INVALID, "Invalid value: Not in inclusive range 0.." + Character.MAX_CODE_POINT
                    + ": " + code);
        }
        return Result.ok(Character.toString((int) code));
    }

    /**
     * A FORMAT spec, {@code [[fill]align][sign][0][width][.precision][type]}.
     *
     * @param fill      the fill character, or null
     * @param align     the alignment ({@code <}, {@code >} or {@code ^}), or 0 for none
     * @param sign      the sign ({@code +}, {@code -} or a space), or 0 for none
     * @param zero      whether a {@code 0} was given
     * @param width     the width, 0 for none
     * @param precision the precision, or null
     * @param type      the type ({@code s d x X o b f e g}), or 0 for none
     */
    private record Spec(String fill, char align, char sign, boolean zero, long width, Long precision, char type) {
    }
}

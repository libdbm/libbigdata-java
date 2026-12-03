package com.libdbm.bigdata.util;

import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Doubles;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * JSON text to and from plain Java values: objects are
 * {@code Map<String, Object>} in key order, arrays {@code List<Object>}, and numbers a {@link Long} when the literal
 * is an integer that fits one, a {@link Double} otherwise.
 */
public final class JSON {

    /**
     * The deepest nesting of arrays and objects {@link #parse} accepts and {@link #write(Object)} writes.
     */
    public static final int DEPTH = 512;

    private JSON() {
    }

    /**
     * The value {@code text} holds. A duplicate key keeps its last value.
     *
     * @param text one JSON value, with optional surrounding whitespace
     * @return the value ({@code null} for the literal {@code null}), or an Err of kind CORRUPT for malformed text or
     * nesting past {@link #DEPTH}, whose message gives the 1-based character position
     */
    public static Result<Object, ErrorDetails> parse(final String text) {
        return parse(text, false);
    }

    /**
     * The value {@code text} holds, as {@link #parse(String)} reads it, except that with {@code exact} an integer
     * literal past the range of a {@code long} is a {@link BigInteger} rather than a {@link Double} that would round
     * it (a 64-bit unsigned id, say).
     *
     * @param text  one JSON value, with optional surrounding whitespace
     * @param exact whether a large integer is read exactly
     * @return the value, or an Err of kind CORRUPT as {@link #parse(String)} fails
     */
    public static Result<Object, ErrorDetails> parse(final String text, final boolean exact) {
        return parse(text, exact, false);
    }

    /**
     * The value {@code text} holds, as {@link #parse(String, boolean)} reads it, except that with {@code decimals} a
     * number is read as the JSON reader of the {@code format.json} module reads it: a
     * literal of more than {@link Conversions#LONGEST} characters is a {@code Double}, as DuckDB reads it, without
     * exact arithmetic, and a decimal literal with no exponent that a double would round
     * ({@code 0.12345678901234567890}) is the exact {@link Decimal} its digits give, at the scale its fraction has.
     *
     * @param text     one JSON value, with optional surrounding whitespace
     * @param exact    whether a large integer is read exactly
     * @param decimals whether a decimal a double would round is read exactly, and a long literal as a double
     * @return the value, or an Err of kind CORRUPT as {@link #parse(String)} fails
     */
    public static Result<Object, ErrorDetails> parse(final String text, final boolean exact, final boolean decimals) {
        return parse(text, exact, decimals, null, false);
    }

    /**
     * The value {@code text} holds, as {@link #parse(String, boolean, boolean)} reads it, except that each record is
     * given to {@code sink} member by member, never built as a map, and stands as {@code sink} in the value returned.
     * A record is an object at the top of the text, or, with {@code array}, an object element of an array at the top.
     * Each member's own value is built as {@link #parse(String)} builds it; a duplicate key is given again. A record is
     * closed once it is known whole: an array element at its closing brace, an object at the top once the text after
     * it is known blank; a record the text fails within, or after, is opened and never closed. The depth cap holds.
     *
     * @param text     one JSON value, with optional surrounding whitespace
     * @param exact    whether a large integer is read exactly
     * @param decimals whether a decimal a double would round is read exactly, and a long literal as a double
     * @param sink     what takes the records
     * @param array    whether the object elements of an array at the top are records too
     * @return the value, {@code sink} for each record, or an Err of kind CORRUPT as {@link #parse(String)} fails
     */
    public static Result<Object, ErrorDetails> parse(final String text, final boolean exact, final boolean decimals,
            final Sink sink, final boolean array) {
        final var parser = new Parser(text, exact, decimals, sink, array);
        parser.space();
        final var record = sink != null && parser.index < text.length() && text.charAt(parser.index) == '{';
        final var value = record ? parser.object(1, true) : parser.value(0);
        if (value != Parser.FAILED) {
            parser.space();
            if (parser.index < text.length()) {
                parser.fail("Unexpected character", parser.index);
            }
        }
        if (parser.failure != null) {
            return Result.fail(Kind.CORRUPT, parser.failure);
        }
        if (record) {
            sink.close();
        }
        return Result.ok(value);
    }

    /**
     * {@code value} as compact JSON text: no whitespace, a double as plain digits with at least one fractional digit
     * from 1e-6 up to 1e21 and in the exponent form ({@code 1e+21}) outside that range, and only quotes, backslashes
     * and control characters escaped. Throws
     * {@link IllegalArgumentException} for a value JSON cannot hold (NaN, an infinity, a map with a non-string key,
     * or any other type) or nested past {@link #DEPTH} (a cycle among them). A {@code BigDecimal} is written as its exact digits, at its scale ({@code 12.50}).
     *
     * @param value a {@code Map} with string keys, a {@code List}, a {@code String}, a {@code Boolean}, a
     *              {@code Long}, {@code Integer}, {@code Short}, {@code Byte} or {@code BigInteger}, a {@code BigDecimal},
     *              a {@code Double} or {@code Float}, or null
     * @return the JSON text
     */
    public static String write(final Object value) {
        final var out = new StringBuilder();
        write(value, out, null, 0, 0);
        return out.toString();
    }

    /**
     * {@code value} as indented JSON text: each element
     * and member on its own line, nested one {@code indent} deeper, a member as {@code "key": value}, and an empty
     * object or array as {@code {}} or {@code []}. Throws {@link IllegalArgumentException} as {@link #write(Object)}
     * does.
     *
     * @param value  the value, of the types {@link #write(Object)} takes
     * @param indent the text one level of nesting adds, such as two spaces
     * @return the JSON text
     */
    public static String write(final Object value, final String indent) {
        final var out = new StringBuilder();
        write(value, out, indent, 0, 0);
        return out.toString();
    }

    /**
     * {@code value} as indented JSON text nested {@code level} deep, as {@link #write(Object, String)} writes it
     * inside that many arrays or objects: its inner lines indented {@code level + 1} times, its first line and
     * closing bracket not indented, so a caller writing an indented array a member at a time writes the same text.
     *
     * @param value  the value, of the types {@link #write(Object)} takes
     * @param indent the text one level of nesting adds, such as two spaces
     * @param level  the depth the value is at
     * @return the JSON text
     */
    public static String write(final Object value, final String indent, final int level) {
        final var out = new StringBuilder();
        write(value, out, indent, level, 0);
        return out.toString();
    }

    private static void line(final StringBuilder out, final String indent, final int level) {
        if (indent != null) {
            out.append('\n');
            out.repeat(indent, level);
        }
    }

    /**
     * Writes {@code value}, {@code depth} arrays and objects deep in the value written, at most {@link #DEPTH}.
     */
    private static void write(final Object value, final StringBuilder out, final String indent, final int level,
            final int depth) {
        if ((value instanceof Map<?, ?> || value instanceof List<?>) && depth >= DEPTH) {
            // A guard, as the reader's, so a value nested deeper (or a cycle) is refused, never a stack overflow.
            throw new IllegalArgumentException("JSON nesting deeper than " + DEPTH + " levels");
        }
        switch (value) {
            case null -> out.append("null");
            case Boolean flag -> out.append(flag);
            case String text -> quote(text, out);
            case Long number -> out.append(number);
            case Integer number -> out.append(number);
            case Short number -> out.append(number);
            case Byte number -> out.append(number);
            case BigInteger number -> out.append(number);
            case BigDecimal number -> out.append(number.toPlainString());
            case Double number -> number(number, out);
            // A float is written by its own shortest digits, read as the double they name.
            case Float number -> number(Double.parseDouble(Float.toString(number)), out);
            case Map<?, ?> map -> {
                out.append('{');
                var first = true;
                for (final var entry : map.entrySet()) {
                    if (!(entry.getKey() instanceof String key)) {
                        throw new IllegalArgumentException("A JSON object key must be a string: " + entry.getKey());
                    }
                    if (!first) {
                        out.append(',');
                    }
                    first = false;
                    line(out, indent, level + 1);
                    quote(key, out);
                    out.append(indent == null ? ":" : ": ");
                    write(entry.getValue(), out, indent, level + 1, depth + 1);
                }
                if (!map.isEmpty()) {
                    line(out, indent, level);
                }
                out.append('}');
            }
            case List<?> list -> {
                out.append('[');
                for (var i = 0; i < list.size(); i++) {
                    if (i > 0) {
                        out.append(',');
                    }
                    line(out, indent, level + 1);
                    write(list.get(i), out, indent, level + 1, depth + 1);
                }
                if (!list.isEmpty()) {
                    line(out, indent, level);
                }
                out.append(']');
            }
            default -> throw new IllegalArgumentException("Not a JSON value: " + value.getClass().getName());
        }
    }

    /**
     * Writes a double: plain digits, with at least one fractional digit,
     * from 1e-6 up to 1e21, and the exponent form ({@code 1e+21}, {@code 1.5e-7}) outside that range.
     */
    private static void number(final double value, final StringBuilder out) {
        if (!Double.isFinite(value)) {
            throw new IllegalArgumentException("JSON cannot hold " + value);
        }
        out.append(Doubles.text(value));
    }

    private static void quote(final String text, final StringBuilder out) {
        out.append('"');
        for (var i = 0; i < text.length(); i++) {
            final var c = text.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\n' -> out.append("\\n");
                case '\t' -> out.append("\\t");
                case '\b' -> out.append("\\b");
                case '\f' -> out.append("\\f");
                case '\r' -> out.append("\\r");
                default -> {
                    if (c < 0x20) {
                        out.append("\\u00").append(Character.forDigit(c >> 4, 16))
                                .append(Character.forDigit(c & 15, 16));
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        out.append('"');
    }

    /**
     * What takes the records of {@link #parse(String, boolean, boolean, Sink, boolean)}, member by member, in the
     * order the text holds them.
     */
    public interface Sink {

        /**
         * A record begins.
         */
        void open();

        /**
         * A member of the record open.
         *
         * @param key   the member's key
         * @param value its value, built as {@link #parse(String)} builds it
         */
        void member(String key, Object value);

        /**
         * The record open is whole.
         */
        void close();
    }

    /**
     * A recursive descent parser. A failure records its message and returns {@link #FAILED}, which every caller
     * passes up unchanged.
     */
    private static final class Parser {

        static final Object FAILED = new Object();

        final String text;
        final boolean exact;
        final boolean decimals;
        final Sink sink;
        final boolean array;
        int index;
        String failure;

        Parser(final String text, final boolean exact, final boolean decimals, final Sink sink, final boolean array) {
            this.decimals = decimals;
            this.text = text;
            this.exact = exact;
            this.sink = sink;
            this.array = array;
        }

        Object fail(final String message, final int at) {
            failure = message + " (at character " + (at + 1) + ")";
            return FAILED;
        }

        void space() {
            while (index < text.length()) {
                final var c = text.charAt(index);
                if (c != ' ' && c != '\t' && c != '\n' && c != '\r') {
                    return;
                }
                index++;
            }
        }

        Object value(final int depth) {
            if (index >= text.length()) {
                return fail("Unexpected end of input", index);
            }
            final var c = text.charAt(index);
            return switch (c) {
                case '{' -> object(depth + 1, false);
                case '[' -> array(depth + 1);
                case '"' -> string();
                case 't' -> literal("true", Boolean.TRUE);
                case 'f' -> literal("false", Boolean.FALSE);
                case 'n' -> literal("null", null);
                default -> c == '-' || (c >= '0' && c <= '9') ? number() : fail("Unexpected character", index);
            };
        }

        Object literal(final String word, final Object value) {
            for (var i = 0; i < word.length(); i++, index++) {
                if (index >= text.length()) {
                    return fail("Unexpected end of input", index);
                }
                if (text.charAt(index) != word.charAt(i)) {
                    return fail("Unexpected character", index);
                }
            }
            return value;
        }

        Object array(final int depth) {
            if (depth > DEPTH) {
                return fail("Nesting deeper than " + DEPTH, index);
            }
            index++;
            final var list = new ArrayList<Object>();
            space();
            if (index < text.length() && text.charAt(index) == ']') {
                index++;
                return list;
            }
            // The object elements of an array at the top are records when the sink takes them.
            final var records = sink != null && array && depth == 1;
            while (true) {
                space();
                final var record = records && index < text.length() && text.charAt(index) == '{';
                final var element = record ? object(depth + 1, true) : value(depth);
                if (element == FAILED) {
                    return FAILED;
                }
                if (record) {
                    sink.close();
                }
                list.add(element);
                space();
                if (index >= text.length()) {
                    return fail("Unexpected end of input", index);
                }
                final var c = text.charAt(index++);
                if (c == ']') {
                    return list;
                }
                if (c != ',') {
                    return fail("Unexpected character", index - 1);
                }
            }
        }

        /**
         * An object, built as a map, or given to the sink member by member when it is a {@code record}.
         */
        Object object(final int depth, final boolean record) {
            if (depth > DEPTH) {
                return fail("Nesting deeper than " + DEPTH, index);
            }
            index++;
            final var map = record ? null : new LinkedHashMap<String, Object>();
            final Object built = record ? sink : map;
            if (record) {
                sink.open();
            }
            space();
            if (index < text.length() && text.charAt(index) == '}') {
                index++;
                return built;
            }
            while (true) {
                space();
                if (index >= text.length()) {
                    return fail("Unexpected end of input", index);
                }
                if (text.charAt(index) != '"') {
                    return fail("Unexpected character", index);
                }
                final var key = string();
                if (key == FAILED) {
                    return FAILED;
                }
                space();
                if (index >= text.length()) {
                    return fail("Unexpected end of input", index);
                }
                if (text.charAt(index) != ':') {
                    return fail("Unexpected character", index);
                }
                index++;
                space();
                final var element = value(depth);
                if (element == FAILED) {
                    return FAILED;
                }
                if (record) {
                    sink.member((String) key, element);
                } else {
                    map.put((String) key, element);
                }
                space();
                if (index >= text.length()) {
                    return fail("Unexpected end of input", index);
                }
                final var c = text.charAt(index++);
                if (c == '}') {
                    return built;
                }
                if (c != ',') {
                    return fail("Unexpected character", index - 1);
                }
            }
        }

        Object string() {
            index++;
            final var out = new StringBuilder();
            while (true) {
                if (index >= text.length()) {
                    return fail("Unexpected end of input", index);
                }
                final var c = text.charAt(index);
                if (c == '"') {
                    index++;
                    return out.toString();
                }
                if (c < 0x20) {
                    return fail("Control character in string", index);
                }
                if (c != '\\') {
                    out.append(c);
                    index++;
                    continue;
                }
                if (index + 1 >= text.length()) {
                    return fail("Unexpected end of input", index + 1);
                }
                final var escape = text.charAt(index + 1);
                index += 2;
                switch (escape) {
                    case '"' -> out.append('"');
                    case '\\' -> out.append('\\');
                    case '/' -> out.append('/');
                    case 'b' -> out.append('\b');
                    case 'f' -> out.append('\f');
                    case 'n' -> out.append('\n');
                    case 'r' -> out.append('\r');
                    case 't' -> out.append('\t');
                    case 'u' -> {
                        var code = 0;
                        for (var i = 0; i < 4; i++, index++) {
                            if (index >= text.length()) {
                                return fail("Unexpected end of input", index);
                            }
                            final var digit = Character.digit(text.charAt(index), 16);
                            if (digit < 0) {
                                return fail("Invalid unicode escape", index);
                            }
                            code = code * 16 + digit;
                        }
                        out.append((char) code);
                    }
                    default -> {
                        return fail("Unrecognized string escape", index);
                    }
                }
            }
        }

        Object number() {
            final var start = index;
            var integral = true;
            if (text.charAt(index) == '-') {
                index++;
            }
            if (!digit()) {
                return unterminated();
            }
            if (text.charAt(index) == '0') {
                index++;
            } else {
                digits();
            }
            if (index < text.length() && text.charAt(index) == '.') {
                integral = false;
                index++;
                if (!digit()) {
                    return unterminated();
                }
                digits();
            }
            if (index < text.length() && (text.charAt(index) == 'e' || text.charAt(index) == 'E')) {
                integral = false;
                index++;
                if (index < text.length() && (text.charAt(index) == '+' || text.charAt(index) == '-')) {
                    index++;
                }
                if (!digit()) {
                    return unterminated();
                }
                digits();
            }
            final var literal = text.substring(start, index);
            if (decimals && literal.length() > Conversions.LONGEST) {
                return Double.parseDouble(literal);
            }
            if (decimals && !integral && literal.indexOf('e') < 0 && literal.indexOf('E') < 0) {
                final var value = Double.parseDouble(literal);
                final var digits = new BigDecimal(literal);
                // The literal differs from the shortest double it reads as.
                if (digits.compareTo(new BigDecimal(Double.toString(value))) != 0) {
                    return new Decimal(digits.unscaledValue(), digits.scale());
                }
                return value;
            }
            if (integral) {
                try {
                    return Long.parseLong(literal);
                } catch (final NumberFormatException tooLarge) {
                    // Past the range of a long: exactly when asked, and otherwise a double.
                    if (exact) {
                        return new BigInteger(literal);
                    }
                }
            }
            return Double.parseDouble(literal);
        }

        Object unterminated() {
            return index >= text.length() ? fail("Unterminated number literal", index)
                    : fail("Unexpected character", index);
        }

        boolean digit() {
            return index < text.length() && text.charAt(index) >= '0' && text.charAt(index) <= '9';
        }

        void digits() {
            while (digit()) {
                index++;
            }
        }
    }
}

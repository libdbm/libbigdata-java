package com.libdbm.bigdata.sql.internal.expression;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.stream.Collectors;

/**
 * The string functions, as DuckDB has them: positions and lengths count code points, any NULL argument gives NULL
 * (CONCAT_WS skips one but its separator), and a value that is not text is read in its CAST to VARCHAR form. A value a
 * function cannot take is INVALID; text past {@link #LONGEST} characters is LIMIT.
 */
final class Strings {

    /**
     * The longest text REPEAT, LPAD and RPAD make, in characters: past it a call is LIMIT rather than an allocation
     * that may exhaust memory.
     */
    static final int LONGEST = 1 << 26;

    private Strings() {
    }

    private static String text(final PhysicalFunctionExpression call, final List<Object> values, final int index) {
        return Functions.text(values.get(index), call.arguments().get(index));
    }

    private static int[] points(final PhysicalFunctionExpression call, final List<Object> values, final int index) {
        return text(call, values, index).codePoints().toArray();
    }

    /**
     * Argument {@code index}, of an integer type the rule has checked, as a long.
     */
    private static long whole(final List<Object> values, final int index) {
        return ((Number) values.get(index)).longValue();
    }

    private static String name(final PhysicalFunctionExpression call) {
        return call.name().toUpperCase(Locale.ROOT);
    }

    private static <T> Result<T, ErrorDetails> tooLong(final PhysicalFunctionExpression call) {
        return Result.fail(Kind.LIMIT, name(call) + " would make text longer than " + LONGEST + " characters");
    }

    /**
     * TRIM ({@code left} and {@code right}), LTRIM ({@code left}) and RTRIM ({@code right}): the code points of the
     * second argument (a space without one) removed from both ends, the left or the right.
     *
     * @param call   the call
     * @param values the row's argument values: the text and the characters, if given
     * @param left   whether to remove from the left
     * @param right  whether to remove from the right
     * @return the text, or NULL when an argument is NULL
     */
    static Object strip(final PhysicalFunctionExpression call, final List<Object> values, final boolean left,
            final boolean right) {
        if (values.contains(null)) {
            return null;
        }
        final var text = points(call, values, 0);
        final var set = values.size() > 1 ? points(call, values, 1) : new int[]{' '};
        Arrays.sort(set);
        var from = 0;
        var to = text.length;
        while (left && from < to && Arrays.binarySearch(set, text[from]) >= 0) {
            from++;
        }
        while (right && to > from && Arrays.binarySearch(set, text[to - 1]) >= 0) {
            to--;
        }
        return new String(text, from, to - from);
    }

    /**
     * REPLACE: every occurrence of the second argument replaced by the third; an empty one replaces nothing.
     *
     * @param call   the call
     * @param values the row's argument values: the text, what to replace and its replacement
     * @return the text, or NULL when an argument is NULL
     */
    static Object replace(final PhysicalFunctionExpression call, final List<Object> values) {
        if (values.contains(null)) {
            return null;
        }
        final var text = text(call, values, 0);
        final var from = text(call, values, 1);
        return from.isEmpty() ? text : text.replace(from, text(call, values, 2));
    }

    /**
     * STRPOS, INSTR and POSITION: the 1-based position of the first occurrence of the second argument in the first,
     * in code points; 0 when there is none, 1 for an empty one.
     *
     * @param call   the call
     * @param values the row's argument values: the text and what to find
     * @return the position, or NULL when an argument is NULL
     */
    static Object position(final PhysicalFunctionExpression call, final List<Object> values) {
        if (values.contains(null)) {
            return null;
        }
        final var text = text(call, values, 0);
        final var at = text.indexOf(text(call, values, 1));
        return at < 0 ? 0L : text.codePointCount(0, at) + 1L;
    }

    /**
     * LPAD ({@code left}) and RPAD: the text cut or padded to the length in code points, the padding repeated from
     * its start; a length below 1 gives the empty text, and padding that is needed but empty is INVALID, as in
     * DuckDB.
     *
     * @param call   the call
     * @param values the row's argument values: the text, the length and the padding
     * @param left   whether the padding goes on the left
     * @return the text, NULL when an argument is NULL, LIMIT past {@link #LONGEST} or INVALID for empty padding
     */
    static Result<Object, ErrorDetails> pad(final PhysicalFunctionExpression call, final List<Object> values,
            final boolean left) {
        if (values.contains(null)) {
            return Result.ok(null);
        }
        final var text = points(call, values, 0);
        final var length = whole(values, 1);
        if (length <= 0) {
            return Result.ok("");
        }
        if (length > LONGEST) {
            return tooLong(call);
        }
        final var size = (int) length;
        if (size <= text.length) {
            return Result.ok(new String(text, 0, size));
        }
        final var pad = points(call, values, 2);
        if (pad.length == 0) {
            return Result.fail(Kind.INVALID, name(call) + " needs padding, but it is empty");
        }
        final var out = new int[size];
        final var fill = size - text.length;
        for (var i = 0; i < fill; i++) {
            out[left ? i : text.length + i] = pad[i % pad.length];
        }
        System.arraycopy(text, 0, out, left ? fill : 0, text.length);
        return Result.ok(new String(out, 0, size));
    }

    /**
     * The parts of {@code text} between occurrences of {@code delimiter}, each code point for an empty one: a
     * delimiter at either end gives an empty part there, and the empty text one empty part
     * (none, for an empty delimiter).
     *
     * @param text      the text
     * @param delimiter the delimiter
     * @return the parts
     */
    static List<String> split(final String text, final String delimiter) {
        if (delimiter.isEmpty()) {
            return text.codePoints().mapToObj(Character::toString).toList();
        }
        final var parts = new ArrayList<String>();
        var from = 0;
        for (var at = text.indexOf(delimiter); at >= 0; at = text.indexOf(delimiter, from)) {
            parts.add(text.substring(from, at));
            from = at + delimiter.length();
        }
        parts.add(text.substring(from));
        return parts;
    }

    /**
     * SPLIT_PART: the nth field of the text split at the delimiter (each code point for an empty one), from the end
     * when n is negative; the empty text when there is none.
     *
     * @param call   the call
     * @param values the row's argument values: the text, the delimiter and n
     * @return the field, or NULL when an argument is NULL
     */
    static Object field(final PhysicalFunctionExpression call, final List<Object> values) {
        if (values.contains(null)) {
            return null;
        }
        final var parts = split(text(call, values, 0), text(call, values, 1));
        final var n = whole(values, 2);
        final var index = n > 0 ? n - 1 : parts.size() + n;
        if (n == 0 || index < 0 || index >= parts.size()) {
            return "";
        }
        return parts.get((int) index);
    }

    /**
     * STARTS_WITH, ENDS_WITH and CONTAINS, by the function's name.
     *
     * @param call   the call
     * @param values the row's argument values: the text and what to test for
     * @return the answer, or NULL when an argument is NULL
     */
    static Object test(final PhysicalFunctionExpression call, final List<Object> values) {
        if (values.contains(null)) {
            return null;
        }
        final var text = text(call, values, 0);
        final var part = text(call, values, 1);
        return switch (call.function().name()) {
            case "STARTS_WITH" -> text.startsWith(part);
            case "ENDS_WITH" -> text.endsWith(part);
            default -> text.contains(part);
        };
    }

    /**
     * REVERSE: the code points in reverse order, so a surrogate pair stays whole.
     *
     * @param call   the call
     * @param values the row's argument value
     * @return the text, or NULL for NULL
     */
    static Object reverse(final PhysicalFunctionExpression call, final List<Object> values) {
        if (values.getFirst() == null) {
            return null;
        }
        final var text = points(call, values, 0);
        final var out = new int[text.length];
        for (var i = 0; i < text.length; i++) {
            out[i] = text[text.length - 1 - i];
        }
        return new String(out, 0, out.length);
    }

    /**
     * REPEAT: the text n times; the empty text for n below 1. Past {@link #LONGEST} UTF-16 units it is
     * LIMIT, a huge n included.
     *
     * @param call   the call
     * @param values the row's argument values: the text and n
     * @return the text, NULL when an argument is NULL, or LIMIT when it would be too long
     */
    static Result<Object, ErrorDetails> repeat(final PhysicalFunctionExpression call, final List<Object> values) {
        if (values.contains(null)) {
            return Result.ok(null);
        }
        final var text = text(call, values, 0);
        final var n = whole(values, 1);
        if (n <= 0 || text.isEmpty()) {
            return Result.ok("");
        }
        if (n > LONGEST / text.length()) {
            return tooLong(call);
        }
        return Result.ok(text.repeat((int) n));
    }

    /**
     * CONCAT_WS: the arguments after the first, NULLs skipped, joined by the first; NULL when the separator is.
     *
     * @param call   the call
     * @param values the row's argument values: the separator and the parts
     * @return the text, or NULL when the separator is NULL
     */
    static Object joined(final PhysicalFunctionExpression call, final List<Object> values) {
        if (values.getFirst() == null) {
            return null;
        }
        final var separator = text(call, values, 0);
        final var parts = new ArrayList<String>();
        for (var i = 1; i < values.size(); i++) {
            if (values.get(i) != null) {
                parts.add(text(call, values, i));
            }
        }
        return parts.stream().collect(Collectors.joining(separator));
    }

    /**
     * ASCII: the code point of the first character, 0 for the empty text.
     *
     * @param call   the call
     * @param values the row's argument value
     * @return the code point, or NULL for NULL
     */
    static Object ascii(final PhysicalFunctionExpression call, final List<Object> values) {
        if (values.getFirst() == null) {
            return null;
        }
        final var text = text(call, values, 0);
        return text.isEmpty() ? 0 : text.codePointAt(0);
    }

    /**
     * CHR: the character of a code point; one outside Unicode, or a surrogate, is INVALID.
     *
     * @param call   the call
     * @param values the row's argument value
     * @return the character, NULL for NULL, or INVALID {@code Invalid UTF8 Codepoint -1}
     */
    static Result<Object, ErrorDetails> character(final PhysicalFunctionExpression call, final List<Object> values) {
        if (values.getFirst() == null) {
            return Result.ok(null);
        }
        final var code = whole(values, 0);
        if (code < 0 || code > Character.MAX_CODE_POINT || code >= Character.MIN_SURROGATE
                && code <= Character.MAX_SURROGATE) {
            return Result.fail(Kind.INVALID, "Invalid UTF8 Codepoint " + code);
        }
        return Result.ok(Character.toString((int) code));
    }

    /**
     * MD5: the digest of the text's UTF-8 bytes, in lower-case hex.
     *
     * @param call   the call
     * @param values the row's argument value
     * @return the digest, or NULL for NULL
     */
    static Object digest(final PhysicalFunctionExpression call, final List<Object> values) {
        if (values.getFirst() == null) {
            return null;
        }
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("MD5")
                    .digest(text(call, values, 0).getBytes(StandardCharsets.UTF_8)));
        } catch (final NoSuchAlgorithmException missing) {
            // Every Java platform has MD5.
            throw new IllegalStateException(missing);
        }
    }

    /**
     * STRING_SPLIT: the text split at the delimiter, into each code point for an empty one, as {@link #split}.
     *
     * @param call   the call
     * @param values the row's argument values: the text and the delimiter
     * @return the parts, or NULL when an argument is NULL
     */
    static Object parts(final PhysicalFunctionExpression call, final List<Object> values) {
        if (values.contains(null)) {
            return null;
        }
        return split(text(call, values, 0), text(call, values, 1));
    }
}

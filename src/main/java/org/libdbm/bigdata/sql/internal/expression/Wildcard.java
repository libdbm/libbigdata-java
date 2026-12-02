package org.libdbm.bigdata.sql.internal.expression;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.Result;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * A compiled LIKE or GLOB pattern, the one matcher of LIKE, NOT LIKE, LIKE_ESCAPE and GLOB. A pattern of literal
 * characters with a run at either end or both, and no single character, is matched on a string column's UTF-8 bytes as
 * exact text, a prefix, a suffix or a substring, which UTF-8 keeps (a code point's bytes never begin inside another's);
 * any other pattern decodes each value's code points and matches its tokens. Compiled once, it is used for every row.
 */
final class Wildcard {

    private static final Token RUN = new Token(Token.RUN, new int[0], false);
    private static final Token ONE = new Token(Token.ONE, new int[0], false);
    private static final int EXACT = 0;
    private static final int PREFIX = 1;
    private static final int SUFFIX = 2;
    private static final int CONTAINS = 3;
    private static final int GENERAL = 4;
    private final List<Token> tokens;
    private final int shape;
    // The literal text of a shaped pattern, in UTF-8.
    private final byte[] text;

    private Wildcard(final List<Token> tokens) {
        this.tokens = List.copyOf(tokens);
        final var runs = new ArrayList<Integer>();
        var ones = false;
        for (var i = 0; i < tokens.size(); i++) {
            final var token = tokens.get(i);
            if (token.kind() == Token.RUN) {
                runs.add(i);
            } else if (!token.single()) {
                ones = true;
            }
        }
        final var last = tokens.size() - 1;
        final var lead = !runs.isEmpty() && runs.getFirst() == 0;
        final var trail = !runs.isEmpty() && runs.getLast() == last;
        final var inner = runs.stream().anyMatch(at -> at != 0 && at != last);
        if (!ones && !inner && runs.size() <= 2) {
            final var points = tokens.stream().filter(token -> token.kind() != Token.RUN)
                    .mapToInt(token -> token.ranges()[0]).toArray();
            text = new String(points, 0, points.length).getBytes(StandardCharsets.UTF_8);
            shape = lead && trail ? CONTAINS : lead ? SUFFIX : trail ? PREFIX : EXACT;
        } else {
            text = new byte[0];
            shape = GENERAL;
        }
    }

    /**
     * The LIKE pattern {@code pattern}: {@code %} a run, {@code _} one character, anything else itself.
     *
     * @param pattern the pattern
     * @return the compiled pattern
     */
    static Wildcard like(final String pattern) {
        return new Wildcard(tokens(pattern.codePoints().toArray(), -1).value());
    }

    /**
     * The pattern of {@code tokens}.
     *
     * @param tokens a LIKE or GLOB pattern's tokens
     * @return the compiled pattern
     */
    static Wildcard of(final List<Token> tokens) {
        return new Wildcard(tokens);
    }

    /**
     * The tokens of a LIKE pattern: {@code %} a run, {@code _} one character, and {@code escape} (-1 for none) before
     * a character making it literal; a pattern ending in the escape is INVALID, as in DuckDB.
     *
     * @param pattern the pattern's code points
     * @param escape  the escape code point, or -1
     * @return the tokens, or INVALID for a pattern ending in the escape
     */
    static Result<List<Token>, ErrorDetails> tokens(final int[] pattern, final int escape) {
        final var tokens = new ArrayList<Token>();
        for (var i = 0; i < pattern.length; i++) {
            final var c = pattern[i];
            if (c == escape) {
                if (++i >= pattern.length) {
                    return Result.fail(Kind.INVALID, "Like pattern must not end with escape character!");
                }
                tokens.add(Token.literal(pattern[i]));
            } else if (c == '%') {
                tokens.add(RUN);
            } else if (c == '_') {
                tokens.add(ONE);
            } else {
                tokens.add(Token.literal(c));
            }
        }
        return Result.ok(tokens);
    }

    /**
     * The tokens of a GLOB pattern: {@code *} a run, {@code ?} one character, and {@code [...]} one of a set
     * ({@code [!...]} or {@code [^...]} one not in it, {@code a-z} a range); a {@code [} with no closing bracket is
     * itself.
     *
     * @param pattern the pattern's code points
     * @return the tokens
     */
    static List<Token> globbing(final int[] pattern) {
        final var tokens = new ArrayList<Token>();
        for (var i = 0; i < pattern.length; i++) {
            final var c = pattern[i];
            if (c == '*') {
                tokens.add(RUN);
            } else if (c == '?') {
                tokens.add(ONE);
            } else if (c == '[') {
                var j = i + 1;
                final var negated = j < pattern.length && (pattern[j] == '!' || pattern[j] == '^');
                if (negated) {
                    j++;
                }
                final var ranges = new ArrayList<Integer>();
                var first = true;
                while (j < pattern.length && (pattern[j] != ']' || first)) {
                    first = false;
                    final var low = pattern[j];
                    if (j + 2 < pattern.length && pattern[j + 1] == '-' && pattern[j + 2] != ']') {
                        ranges.add(low);
                        ranges.add(pattern[j + 2]);
                        j += 3;
                    } else {
                        ranges.add(low);
                        ranges.add(low);
                        j++;
                    }
                }
                if (j >= pattern.length) {
                    // No closing bracket: the [ is itself.
                    tokens.add(Token.literal(c));
                    continue;
                }
                tokens.add(new Token(Token.SET, ranges.stream().mapToInt(Integer::intValue).toArray(), negated));
                i = j;
            } else {
                tokens.add(Token.literal(c));
            }
        }
        return tokens;
    }

    /**
     * Whether {@code text} matches {@code tokens} whole. Greedy wildcard matching that backtracks only to the most
     * recent run, so it runs in O(n m) at worst and is safe on untrusted patterns.
     *
     * @param text   the code points
     * @param tokens the pattern's tokens
     * @return whether it matches
     */
    static boolean matches(final int[] text, final List<Token> tokens) {
        var i = 0;
        var j = 0;
        var star = -1;
        var mark = 0;
        while (i < text.length) {
            if (j < tokens.size() && tokens.get(j).kind() != Token.RUN && tokens.get(j).accepts(text[i])) {
                i++;
                j++;
            } else if (j < tokens.size() && tokens.get(j).kind() == Token.RUN) {
                star = j++;
                mark = i;
            } else if (star >= 0) {
                j = star + 1;
                i = ++mark;
            } else {
                return false;
            }
        }
        while (j < tokens.size() && tokens.get(j).kind() == Token.RUN) {
            j++;
        }
        return j == tokens.size();
    }

    /**
     * Whether the UTF-8 text {@code bytes[from, to)} matches the pattern whole.
     *
     * @param bytes a string column's bytes
     * @param from  the value's first byte
     * @param to    the byte past its last
     * @return whether it matches
     */
    boolean matches(final byte[] bytes, final int from, final int to) {
        final var length = to - from;
        return switch (shape) {
            case EXACT -> Arrays.equals(bytes, from, to, text, 0, text.length);
            case PREFIX -> length >= text.length && Arrays.equals(bytes, from, from + text.length, text, 0,
                    text.length);
            case SUFFIX -> length >= text.length && Arrays.equals(bytes, to - text.length, to, text, 0,
                    text.length);
            case CONTAINS -> within(bytes, from, to);
            default -> matches(new String(bytes, from, length, StandardCharsets.UTF_8).codePoints().toArray(),
                    tokens);
        };
    }

    /**
     * Whether {@code value} matches the pattern whole.
     *
     * @param value the text
     * @return whether it matches
     */
    boolean matches(final String value) {
        if (shape == GENERAL) {
            return matches(value.codePoints().toArray(), tokens);
        }
        final var bytes = value.getBytes(StandardCharsets.UTF_8);
        return matches(bytes, 0, bytes.length);
    }

    /**
     * Whether the pattern's text occurs in {@code bytes[from, to)}.
     */
    private boolean within(final byte[] bytes, final int from, final int to) {
        if (text.length == 0) {
            return true;
        }
        final var first = text[0];
        for (var at = from; at <= to - text.length; at++) {
            if (bytes[at] == first && Arrays.equals(bytes, at, at + text.length, text, 0, text.length)) {
                return true;
            }
        }
        return false;
    }

    /**
     * One element of a LIKE or GLOB pattern: a run of anything, one character, or one of a set of code points
     * ({@code ranges}, inclusive pairs, unless {@code negated}).
     *
     * @param kind    {@link #RUN}, {@link #ONE} or {@link #SET}
     * @param ranges  a set's inclusive code point pairs
     * @param negated whether a set matches the code points not in it
     */
    record Token(int kind, int[] ranges, boolean negated) {

        static final int RUN = 0;
        static final int ONE = 1;
        static final int SET = 2;

        static Token literal(final int c) {
            return new Token(SET, new int[]{c, c}, false);
        }

        boolean accepts(final int c) {
            if (kind == ONE) {
                return true;
            }
            var found = false;
            for (var i = 0; i < ranges.length; i += 2) {
                if (c >= ranges[i] && c <= ranges[i + 1]) {
                    found = true;
                    break;
                }
            }
            return found != negated;
        }

        /**
         * Whether it is one literal code point.
         */
        boolean single() {
            return kind == SET && !negated && ranges.length == 2 && ranges[0] == ranges[1];
        }
    }
}

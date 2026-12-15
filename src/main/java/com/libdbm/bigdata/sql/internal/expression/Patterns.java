package com.libdbm.bigdata.sql.internal.expression;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.internal.Regex;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The pattern functions: REGEXP_MATCHES, REGEXP_FULL_MATCH, REGEXP_REPLACE and REGEXP_EXTRACT over {@link Regex}, and
 * LIKE_ESCAPE and GLOB over wildcard tokens. Each takes its text in the form a CAST to VARCHAR gives, gives NULL when
 * any argument is NULL, and counts code points. A bad pattern, option or rewrite is INVALID.
 */
final class Patterns {

    /**
     * The most compiled patterns kept: past it the cache is emptied.
     */
    private static final int CACHED = 256;

    /**
     * Recently compiled patterns, by flags and pattern: a pattern is almost always a literal, compiled once.
     */
    private static final Map<Key, Regex> CACHE = new ConcurrentHashMap<>();

    private Patterns() {
    }

    /**
     * The pattern of argument {@code index}, with the options of argument {@code options} when the call has one:
     * {@code i} and {@code c} for case, {@code s} for a {@code .} that matches a newline ({@code m}, {@code n} and
     * {@code p} for one that does not), and {@code g} when {@code global} allows it. With {@code whole}, the pattern
     * must match to the end of the text.
     */
    private static Result<Compiled, ErrorDetails> pattern(final PhysicalFunctionExpression call,
            final List<Object> values, final int index, final int options, final boolean global,
            final boolean whole) {
        var ignoreCase = false;
        var dotAll = false;
        var all = false;
        if (options < values.size()) {
            final var written = Functions.text(values.get(options), call.arguments().get(options));
            for (final var option : written.codePoints().toArray()) {
                switch (option) {
                    case 'i' -> ignoreCase = true;
                    case 'c' -> ignoreCase = false;
                    case 's' -> dotAll = true;
                    case 'm', 'n', 'p' -> dotAll = false;
                    case 'g' -> {
                        if (!global) {
                            return unrecognized(option);
                        }
                        all = true;
                    }
                    default -> {
                        return unrecognized(option);
                    }
                }
            }
        }
        final var written = Functions.text(values.get(index), call.arguments().get(index));
        final var source = whole ? "(?:" + written + ")\\z" : written;
        final var key = new Key(ignoreCase, dotAll, source);
        final var cached = CACHE.get(key);
        if (cached != null) {
            return Result.ok(new Compiled(cached, all));
        }
        final var regex = Malformed.unwrap(Regex.compile(source, ignoreCase, dotAll));
        if (CACHE.size() >= CACHED) {
            CACHE.clear();
        }
        CACHE.put(key, regex);
        return Result.ok(new Compiled(regex, all));
    }

    private static <T> Result<T, ErrorDetails> unrecognized(final int option) {
        return Result.fail(Kind.INVALID, "Unrecognized Regex option " + Character.toString(option));
    }

    private static int[] points(final PhysicalFunctionExpression call, final List<Object> values, final int index) {
        return Functions.text(values.get(index), call.arguments().get(index)).codePoints().toArray();
    }

    private static String text(final int[] points, final int start, final int end) {
        return new String(points, start, end - start);
    }

    /**
     * REGEXP_MATCHES: whether the pattern matches anywhere in the text; REGEXP_FULL_MATCH, which SIMILAR TO is too:
     * whether it matches the whole text.
     *
     * @param call   the call
     * @param values the row's argument values: the text, the pattern and the options, if given
     * @return the answer, NULL when an argument is NULL, or an INVALID Err for a bad pattern or option
     */
    static Result<Object, ErrorDetails> matches(final PhysicalFunctionExpression call, final List<Object> values) {
        if (values.contains(null)) {
            return Result.ok(null);
        }
        final var whole = call.function().name().equals("REGEXP_FULL_MATCH");
        return pattern(call, values, 1, 2, false, whole)
                .map(compiled -> compiled.regex().matches(points(call, values, 0), whole));
    }

    /**
     * REGEXP_REPLACE: the text with the first match (each match, with the {@code g} option) replaced by the
     * rewrite, in which {@code \0} to {@code \9} stand for the match and its groups and {@code \\} for a backslash.
     * After a match, an empty match where it ended is not replaced, as RE2's global replace has it.
     *
     * @param call   the call
     * @param values the row's argument values: the text, the pattern, the rewrite and the options, if given
     * @return the text, NULL when an argument is NULL, or an INVALID Err for a bad pattern, option or rewrite
     */
    static Result<Object, ErrorDetails> substitute(final PhysicalFunctionExpression call, final List<Object> values) {
        if (values.contains(null)) {
            return Result.ok(null);
        }
        final var found = Malformed.unwrap(pattern(call, values, 1, 3, true, false));
        final var regex = found.regex();
        final var text = points(call, values, 0);
        final var rewrite = points(call, values, 2);
        final var out = new StringBuilder();
        var at = 0;
        var after = -1;
        while (at <= text.length) {
            final var match = regex.find(text, at, false, after);
            if (match == null) {
                break;
            }
            out.append(text(text, at, match[0]));
            Malformed.unwrap(rewrite(out, rewrite, text, match, regex.groups()));
            if (!found.all()) {
                at = match[1];
                break;
            }
            if (match[1] == match[0]) {
                // An empty match: copy one character and go on past it.
                if (match[1] < text.length) {
                    out.appendCodePoint(text[match[1]]);
                }
                at = match[1] + 1;
                after = -1;
            } else {
                at = match[1];
                after = at;
            }
        }
        if (at < text.length) {
            out.append(text(text, at, text.length));
        }
        return Result.ok(out.toString());
    }

    private static Result<Void, ErrorDetails> rewrite(final StringBuilder out, final int[] rewrite, final int[] text,
            final int[] match, final int groups) {
        for (var i = 0; i < rewrite.length; i++) {
            final var c = rewrite[i];
            if (c != '\\' || i + 1 >= rewrite.length) {
                out.appendCodePoint(c);
                continue;
            }
            final var next = rewrite[++i];
            if (next == '\\') {
                out.append('\\');
            } else if (next >= '0' && next <= '9') {
                final var group = next - '0';
                if (group > groups) {
                    return Result.fail(Kind.INVALID, "invalid rewrite pattern: \\" + group + " names no group");
                }
                final var start = match[2 * group];
                if (start >= 0) {
                    out.append(text(text, start, match[2 * group + 1]));
                }
            } else {
                return Result.fail(Kind.INVALID,
                        "invalid rewrite pattern: a backslash must precede a digit or a backslash");
            }
        }
        return Result.ok(null);
    }

    /**
     * REGEXP_EXTRACT: the first match, or its group n (the third argument); empty when there is no match or the
     * group did not take part.
     *
     * @param call   the call
     * @param values the row's argument values: the text, the pattern, the group and the options, if given
     * @return the text, NULL when an argument is NULL, or an INVALID Err for a bad pattern, option or group
     */
    static Result<Object, ErrorDetails> captured(final PhysicalFunctionExpression call, final List<Object> values) {
        if (values.contains(null)) {
            return Result.ok(null);
        }
        final var found = Malformed.unwrap(pattern(call, values, 1, 3, false, false));
        final var regex = found.regex();
        final var group = values.size() > 2 ? ((Number) values.get(2)).longValue() : 0;
        if (group < 0 || group > regex.groups()) {
            return Result.fail(Kind.INVALID, "REGEXP_EXTRACT group " + group + " is not in the pattern, which has "
                    + regex.groups());
        }
        final var text = points(call, values, 0);
        final var match = regex.find(text, 0);
        final var index = (int) group;
        if (match == null || match[2 * index] < 0) {
            return Result.ok("");
        }
        return Result.ok(text(text, match[2 * index], match[2 * index + 1]));
    }

    /**
     * {@code s LIKE p ESCAPE e}, the function LIKE_ESCAPE, and {@code s ILIKE p ESCAPE e}, ILIKE_ESCAPE: the escape
     * is empty or one character. ILIKE reads the escape from the pattern as written, then matches the lower case of
     * the text against the lower case of each literal character, as PostgreSQL does.
     *
     * @param call   the call
     * @param values the row's argument values: the text, the pattern and the escape
     * @return whether the text matches, NULL when an argument is NULL, or an INVALID Err for a bad escape
     */
    static Result<Object, ErrorDetails> escaped(final PhysicalFunctionExpression call, final List<Object> values) {
        if (values.contains(null)) {
            return Result.ok(null);
        }
        final var escape = points(call, values, 2);
        if (escape.length > 1) {
            return Result.fail(Kind.INVALID,
                    "Invalid escape string. Escape string must be empty or one character.");
        }
        final var caseless = call.name().equals("ILIKE_ESCAPE");
        return Wildcard.tokens(points(call, values, 1), escape.length == 0 ? -1 : escape[0]).map(tokens -> {
            if (!caseless) {
                return Wildcard.matches(points(call, values, 0), tokens);
            }
            final var lowered = tokens.stream().map(token -> token.kind() == Wildcard.Token.SET
                    ? Wildcard.Token.literal(Character.toLowerCase(token.ranges()[0])) : token).toList();
            final var text = points(call, values, 0);
            for (var i = 0; i < text.length; i++) {
                text[i] = Character.toLowerCase(text[i]);
            }
            return Wildcard.matches(text, lowered);
        });
    }

    /**
     * {@code s GLOB p}, the function GLOB: whether the text matches the pattern whole.
     *
     * @param call   the call
     * @param values the row's argument values: the text and the pattern
     * @return whether the text matches, or NULL when an argument is NULL
     */
    static Object globbed(final PhysicalFunctionExpression call, final List<Object> values) {
        if (values.contains(null)) {
            return null;
        }
        return Wildcard.matches(points(call, values, 0), Wildcard.globbing(points(call, values, 1)));
    }

    /**
     * A cached pattern's flags and source.
     */
    private record Key(boolean ignoreCase, boolean dotAll, String source) {
    }

    /**
     * A compiled pattern and whether the {@code g} option was given.
     */
    private record Compiled(Regex regex, boolean all) {
    }
}

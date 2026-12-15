package com.libdbm.bigdata.sql.parser;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Scanner;

import java.util.Locale;
import java.util.Set;

/**
 * The checks the parser runs on SQL text before parsing it, and the line and column of an offset.
 * Each failure is INVALID.
 */
final class Source {

    /**
     * The longest SQL text read, in UTF-16 units.
     */
    static final int LENGTH = 1 << 20;

    /**
     * The deepest nesting of parentheses and {@code CASE ... END} read.
     */
    static final int NESTING = 256;

    private Source() {
    }

    /**
     * {@code sql} with its comments blanked, once it passes the size and nesting checks.
     *
     * @param sql the SQL text
     * @return the text to parse, the same length as {@code sql}; or INVALID
     */
    static Result<String, ErrorDetails> prepare(final String sql) {
        if (sql.length() > LENGTH) {
            return Result.fail(Kind.INVALID,
                    "SQL statement too large: " + sql.length() + " chars (limit " + LENGTH + ")");
        }
        return blank(sql).then(Source::nesting);
    }

    /**
     * {@code sql} with each {@code --} comment and {@code /* *}{@code /} comment outside the quoted forms replaced by
     * spaces, a block comment running to its matching close (they nest), keeping its line breaks, so offsets still
     * point into the original text. The quoted forms and comments are found by {@link Scanner}, which the CLI's
     * statement splitter reads them with too: {@code '...'}, {@code "..."} and backtick quotes (a doubled quote
     * escaping one), {@code E'...'} with its backslash escapes and dollar strings are left alone.
     *
     * @param sql the SQL text
     * @return the blanked text; or INVALID for an unterminated block comment
     */
    static Result<String, ErrorDetails> blank(final String sql) {
        final var out = new StringBuilder(sql.length());
        final var scanner = new Scanner();
        scanner.scan(sql, (kind, text, from, to) -> {
            if (kind != Scanner.Kind.COMMENT) {
                out.append(text, from, to);
                return;
            }
            for (var k = from; k < to; k++) {
                out.append(text.charAt(k) == '\n' ? '\n' : ' ');
            }
        });
        if (scanner.commented()) {
            return Result.fail(Kind.INVALID, "Unterminated /* comment");
        }
        return Result.ok(out.toString());
    }

    /**
     * {@code sql} unchanged, unless parentheses, brackets, braces and {@code CASE ... END} outside the quoted forms
     * nest deeper than {@link #NESTING}, run before parsing so a deep input never reaches the recursion. Each opener
     * is kept on a stack: {@code )}, {@code ]} and <code>}</code> close the nearest of their kind, and {@code END} closes a {@code CASE} on top only, never when
     * qualified ({@code t.end} is a column), so a column named {@code end} cannot hide a level.
     *
     * @param sql the text, with comments blanked
     * @return {@code sql}; or INVALID with the depth reached
     */
    static Result<String, ErrorDetails> nesting(final String sql) {
        // The openers in hand, ( or C for a CASE, counted over the code outside the quoted forms (Scanner).
        final var open = new StringBuilder();
        final var deepest = new int[1];
        new Scanner().scan(sql, (kind, text, from, to) -> {
            if (kind != Scanner.Kind.CODE) {
                return;
            }
            var word = -1;
            for (var i = from; i <= to; i++) {
                final var c = i < to ? text.charAt(i) : ' ';
                if (letter(c) || (c >= '0' && c <= '9') || c == '_') {
                    if (word < 0) {
                        word = i;
                    }
                    continue;
                }
                if (word >= 0) {
                    final var token = text.substring(word, i);
                    final var qualified = word > 0 && text.charAt(word - 1) == '.';
                    word = -1;
                    if (token.equalsIgnoreCase("CASE") && !qualified) {
                        open.append('C');
                    } else if (token.equalsIgnoreCase("END") && !qualified && !open.isEmpty()
                            && open.charAt(open.length() - 1) == 'C') {
                        open.setLength(open.length() - 1);
                    }
                }
                if (c == '(' || c == '[' || c == '{') {
                    open.append(c);
                } else if (c == ')' || c == ']' || c == '}') {
                    final var nearest = open.lastIndexOf(c == ')' ? "(" : c == ']' ? "[" : "{");
                    if (nearest >= 0) {
                        open.setLength(nearest);
                    }
                }
                deepest[0] = Math.max(deepest[0], open.length());
            }
        });
        if (deepest[0] > NESTING) {
            return Result.fail(Kind.INVALID, "SQL nesting too deep: " + deepest[0] + " levels");
        }
        return Result.ok(sql);
    }

    /**
     * {@code "line L, column C"} for {@code offset} in {@code text}, counted from 1: a line
     * break starts a new line, and every other character, a carriage return included, is one column.
     *
     * @param text   the text
     * @param offset the offset, from 0
     * @return the place
     */
    static String place(final String text, final int offset) {
        var line = 1;
        var column = 1;
        for (var i = 0; i < offset && i < text.length(); i++) {
            if (text.charAt(i) == '\n') {
                line++;
                column = 1;
            } else {
                column++;
            }
        }
        return "line " + line + ", column " + column;
    }

    /**
     * A hint for a parse that failed at a reserved word where a name was expected, a likely cause: {@code SELECT
     * select FROM t} uses one as a name. Empty when the text at {@code offset} is not a reserved word, or does not
     * follow {@code SELECT}, {@code DISTINCT}, {@code AS}, {@code BY}, a comma or a dot, where a name goes:
     * elsewhere ({@code SELECT * FROM (}, {@code t NATURAL JOIN}) the word was meant as a keyword.
     *
     * @param text   the text parsed
     * @param offset the offset the parse failed at
     * @return the hint, starting with a space; or empty
     */
    static String reserved(final String text, final int offset) {
        var end = offset;
        while (end < text.length() && (letter(text.charAt(end)) || text.charAt(end) == '_')) {
            end++;
        }
        final var word = text.substring(offset, end);
        if (word.isEmpty() || !Grammar.RESERVED.contains(word.toUpperCase(Locale.ROOT))) {
            return "";
        }
        var stop = offset;
        while (stop > 0 && Grammar.blank(text.charAt(stop - 1))) {
            stop--;
        }
        var from = stop;
        while (from > 0 && (letter(text.charAt(from - 1)) || text.charAt(from - 1) == '_')) {
            from--;
        }
        final var previous = text.substring(from, stop).toUpperCase(Locale.ROOT);
        final var last = stop > 0 ? text.charAt(stop - 1) : ' ';
        if (last != ',' && last != '.' && !Set.of("SELECT", "DISTINCT", "AS", "BY").contains(previous)) {
            return "";
        }
        return " (reserved word " + word.toUpperCase(Locale.ROOT) + "; to use it as a name, quote it: \"" + word
                + "\")";
    }

    private static boolean letter(final char c) {
        return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z');
    }
}

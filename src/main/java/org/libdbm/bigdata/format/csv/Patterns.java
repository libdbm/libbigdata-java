package org.libdbm.bigdata.format.csv;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.Result;

import java.util.ArrayList;
import java.util.List;

/**
 * The tokens of a date or timestamp pattern, shared by the reader and the writer so they cannot disagree. A run of
 * one of the given letters is a field; text in single quotes is literal, token letters included; two single quotes
 * are one apostrophe, inside quotes or out; any other character is literal. The quoting follows
 * {@code java.time.format.DateTimeFormatter}.
 */
final class Patterns {

    /**
     * The reader's field letters.
     */
    static final String READ = "yMdHms";

    /**
     * The writer's field letters: the reader's, and {@code S} for milliseconds.
     */
    static final String WRITE = "yMdHmsS";

    private Patterns() {
    }

    /**
     * The tokens of {@code pattern}. Throws {@link IllegalArgumentException} for an unterminated quote, which
     * {@link CSVOptions#check} reports before a reader or writer reads or writes anything.
     */
    static List<Token> tokens(final String pattern, final String letters) {
        final var tokens = new ArrayList<Token>();
        final var literal = new StringBuilder();
        var index = 0;
        while (index < pattern.length()) {
            final var c = pattern.charAt(index);
            if (c == '\'') {
                if (index + 1 < pattern.length() && pattern.charAt(index + 1) == '\'') {
                    literal.append('\'');
                    index += 2;
                    continue;
                }
                var end = index + 1;
                var closed = false;
                while (end < pattern.length()) {
                    if (pattern.charAt(end) == '\'') {
                        if (end + 1 < pattern.length() && pattern.charAt(end + 1) == '\'') {
                            literal.append('\'');
                            end += 2;
                            continue;
                        }
                        closed = true;
                        break;
                    }
                    literal.append(pattern.charAt(end++));
                }
                if (!closed) {
                    throw new IllegalArgumentException("unterminated quote");
                }
                index = end + 1;
                continue;
            }
            if (letters.indexOf(c) < 0) {
                literal.append(c);
                index++;
                continue;
            }
            if (!literal.isEmpty()) {
                tokens.add(new Token((char) 0, 0, literal.toString()));
                literal.setLength(0);
            }
            var run = 1;
            while (index + run < pattern.length() && pattern.charAt(index + run) == c) {
                run++;
            }
            tokens.add(new Token(c, run, null));
            index += run;
        }
        if (!literal.isEmpty()) {
            tokens.add(new Token((char) 0, 0, literal.toString()));
        }
        return tokens;
    }

    /**
     * Ok, or an Err of kind INVALID naming the option when {@code pattern} has an unterminated quote.
     */
    static Result<Void, ErrorDetails> check(final String name, final String pattern) {
        if (pattern == null) {
            return Result.ok(null);
        }
        try {
            tokens(pattern, WRITE);
            return Result.ok(null);
        } catch (final IllegalArgumentException unterminated) {
            return Result.fail(Kind.INVALID, "CSVOptions." + name + " has an unterminated quote: " + pattern);
        }
    }

    /**
     * A field (a run of one letter) or literal text.
     *
     * @param symbol the field's letter, or 0 for literal text
     * @param run    how many times the letter repeats
     * @param text   the literal text, or null for a field
     */
    record Token(char symbol, int run, String text) {
    }
}

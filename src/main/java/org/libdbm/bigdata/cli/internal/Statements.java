package org.libdbm.bigdata.cli.internal;

import java.util.List;

/**
 * A script's statements, as {@link Splitter} splits them: on each {@code ;} outside the quoted forms and comments the
 * parser reads ({@code '...'}, {@code "..."} and backtick quotes, {@code E'...'} strings, dollar strings, {@code --}
 * comments and nested {@code /* *}{@code /} comments, an unterminated one running to the end), each piece trimmed of
 * white space (a byte-order mark included), a piece of only comments and white space dropped, and the comments
 * before a statement's first token dropped with it. {@code -f} and the REPL both split with it.
 *
 * @param list  the statements, in order, without their {@code ;}
 * @param ended whether the script holds a statement and ends after one: outside every quoted form and block comment,
 *              with nothing but comments and white space after its last {@code ;}; the REPL reads lines until it does
 */
public record Statements(List<String> list, boolean ended) {

    /**
     * Split {@code script}.
     *
     * @param script the text
     * @return its statements, and whether it ends after one; a statement past the parser's 1 MiB ends the split, with
     * the statements before it
     */
    public static Statements split(final String script) {
        final var splitter = new Splitter();
        var start = 0;
        while (true) {
            final var end = script.indexOf('\n', start);
            final var added = splitter.add(script.substring(start, end < 0 ? script.length() : end));
            if (end < 0 || !added.ok()) {
                return splitter.statements();
            }
            start = end + 1;
        }
    }
}

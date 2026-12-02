package com.libdbm.bigdata.cli.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Scanner;
import com.libdbm.bigdata.core.internal.Text;

import java.util.ArrayList;
import java.util.List;

/**
 * Splits a script into its statements a line at a time, keeping its place between lines, so text of any length is
 * read once: {@link Statements#split} feeds it a whole script, the REPL each line as it is typed. A statement
 * ends at each {@code ;} outside the quoted forms and comments the parser reads, found by the parser's own
 * {@link Scanner}: {@code '...'}, {@code "..."} and backtick quotes, {@code E'...'} strings, dollar strings,
 * {@code --} comments and nested {@code /* *}{@code /} comments. Each piece is trimmed by {@link Text#trim}, and a
 * piece of only comments and white space is dropped. The comments and white space before a statement's first token
 * are not kept, so they do not count toward the parser's 1 MiB, and a script of any length holds at most one
 * statement's text at once: {@code -f} {@link #take}s each statement as it ends.
 */
public final class Splitter {

    /**
     * The longest statement, in characters: the parser's limit, refused here as it is read rather than held.
     */
    static final int LIMIT = 1 << 20;

    private final Scanner scanner = new Scanner();
    private final List<String> list = new ArrayList<>();
    private final StringBuilder current = new StringBuilder();
    // Whether current holds a statement's first token: until then, comments and white space are dropped.
    private boolean code;
    private boolean first = true;
    // Whether a statement has ended, taken or not.
    private boolean any;
    // A statement past LIMIT: once set, nothing more is read.
    private ErrorDetails failure;

    /**
     * Read {@code line}, after a line break when it is not the first. A statement past the parser's 1 MiB is refused
     * here, so it is never held whole; the statements ended before it can still be taken, and
     * nothing after it is read.
     *
     * @param line the line, without its line break
     * @return Ok, or an Err of kind LIMIT {@code Statement too large: more than 1048576 characters (the parser's
     * limit)}, then and for every later line
     */
    public Result<Void, ErrorDetails> add(final String line) {
        if (failure == null) {
            scanner.scan(first ? line : "\n" + line, this::span);
            first = false;
            over();
        }
        return failure == null ? Result.ok(null) : Result.err(failure);
    }

    /**
     * Refuse the statement being read once it passes {@link #LIMIT}, dropping its text.
     */
    private void over() {
        if (failure == null && current.length() > LIMIT) {
            failure = new ErrorDetails(Kind.LIMIT, "Statement too large: more than " + LIMIT
                    + " characters (the parser's limit)");
            current.setLength(0);
            code = false;
        }
    }

    /**
     * Whether the text holds a statement and ends after one: outside every quoted form and block comment, with
     * nothing but comments and white space after its last {@code ;}, or a statement was refused past the parser's
     * limit. The REPL reads lines until it does.
     *
     * @return whether the text has ended
     */
    public boolean ended() {
        return failure != null || !scanner.open() && !code && any;
    }

    /**
     * The statements ended since the last call, each with its {@code ;} read, no longer kept here: {@code -f} runs
     * each as it ends.
     *
     * @return the statements, in order
     */
    public List<String> take() {
        final var taken = List.copyOf(list);
        list.clear();
        return taken;
    }

    /**
     * The statements read so far and not taken, the last one included though it has no {@code ;}.
     *
     * @return the statements, and whether the text has ended
     */
    public Statements statements() {
        final var all = new ArrayList<>(list);
        if (code) {
            all.add(Text.trim(current.toString()));
        }
        return new Statements(List.copyOf(all), ended());
    }

    private void span(final Scanner.Kind kind, final String text, final int from, final int to) {
        if (failure != null) {
            return;
        }
        if (kind != Scanner.Kind.CODE) {
            code = code || kind == Scanner.Kind.QUOTE;
            if (code) {
                current.append(text, from, to);
            }
            return;
        }
        for (var i = from; i < to; i++) {
            final var c = text.charAt(i);
            if (c == ';') {
                over();
                if (failure != null) {
                    return;
                }
                if (code) {
                    list.add(Text.trim(current.toString()));
                    any = true;
                }
                current.setLength(0);
                code = false;
                continue;
            }
            code = code || !Text.blank(c);
            if (code) {
                current.append(c);
            }
        }
    }
}

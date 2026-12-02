package org.libdbm.bigdata.core.internal;

/**
 * Finds the quoted forms and the comments in SQL text as the SQL grammar reads them, so the parser's comment pass
 * ({@code sql.parser.Source.blank}) and the CLI's statement splitter cannot read them differently:
 *
 * <ul>
 *   <li>{@code '...'}, {@code "..."} and backtick quotes, a doubled quote escaping one;
 *   <li>{@code E'...'} in either case, not after a name's character ({@link Text#part}), a backslash escaping the
 *       next character and a doubled quote escaping one, as {@code Grammar.escapes} reads it;
 *   <li>{@code $$...$$} and {@code $tag$...$tag$}, the tag ASCII letters and underscores, to the tag again, as
 *       {@code Grammar.dollars} reads it ({@code $1} is a parameter);
 *   <li>{@code --} comments to the end of the line, and {@code /* *}{@code /} comments to their matching close (they
 *       nest, as in the standard, DuckDB and PostgreSQL).
 * </ul>
 *
 * <p>The text may come in pieces, each ending at the end of the text or just before a line break, so that no token
 * but a quoted form or a block comment runs past a piece; the scanner keeps its place between them. Each piece's
 * characters are handed to a {@link Visitor} in order, in spans of one kind.
 */
public final class Scanner {

    private State state = State.OUTSIDE;
    // The quote character, the dollar tag and the comment depth of the form the text is in.
    private char quote;
    private String tag;
    private int depth;
    // The kind of the span the last step read.
    private Kind kind;

    /**
     * Whether a quoted form or a comment starts at {@code i}.
     */
    private static boolean opens(final String text, final int i) {
        return switch (text.charAt(i)) {
            case '\'', '"', '`' -> true;
            case 'E', 'e' -> text.startsWith("'", i + 1) && (i == 0 || !Text.part(text.codePointBefore(i)));
            case '$' -> {
                var end = i + 1;
                while (end < text.length() && (letter(text.charAt(end)) || text.charAt(end) == '_')) {
                    end++;
                }
                yield end < text.length() && text.charAt(end) == '$';
            }
            case '-' -> text.startsWith("--", i);
            case '/' -> text.startsWith("/*", i);
            default -> false;
        };
    }

    private static boolean letter(final char c) {
        return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z');
    }

    /**
     * Whether the text read so far ends inside a quoted form or a block comment.
     *
     * @return whether a form is open
     */
    public boolean open() {
        return state != State.OUTSIDE;
    }

    /**
     * Whether the text read so far ends inside a block comment.
     *
     * @return whether a block comment is open
     */
    public boolean commented() {
        return state == State.BLOCK;
    }

    /**
     * Read {@code text}, the next piece, handing its spans to {@code visitor}.
     *
     * @param text    the piece, ending at the end of the text or just before a line break
     * @param visitor what takes the spans
     */
    public void scan(final String text, final Visitor visitor) {
        var i = 0;
        while (i < text.length()) {
            final var from = i;
            i = switch (state) {
                case OUTSIDE -> outside(text, i);
                case QUOTE -> quoted(text, i);
                case ESCAPED -> escaped(text, i);
                case DOLLAR -> dollar(text, i);
                case BLOCK -> block(text, i);
            };
            if (i > from) {
                visitor.visit(kind, text, from, i);
            }
        }
    }

    /**
     * Read code from {@code i} up to the next form, or open the form at {@code i}; where the next step starts.
     */
    private int outside(final String text, final int i) {
        var end = i;
        while (end < text.length() && !opens(text, end)) {
            end++;
        }
        if (end > i) {
            kind = Kind.CODE;
            return end;
        }
        final var c = text.charAt(i);
        kind = Kind.QUOTE;
        if (c == '\'' || c == '"' || c == '`') {
            state = State.QUOTE;
            quote = c;
            return i + 1;
        }
        if (c == 'E' || c == 'e') {
            state = State.ESCAPED;
            return i + 2;
        }
        if (c == '$') {
            final var close = text.indexOf('$', i + 1);
            state = State.DOLLAR;
            tag = text.substring(i, close + 1);
            return close + 1;
        }
        kind = Kind.COMMENT;
        if (text.startsWith("--", i)) {
            final var line = text.indexOf('\n', i);
            return line < 0 ? text.length() : line;
        }
        state = State.BLOCK;
        depth = 1;
        return i + 2;
    }

    /**
     * Read in a quote from {@code i}: a doubled quote escapes one, a single one ends it.
     */
    private int quoted(final String text, final int i) {
        kind = Kind.QUOTE;
        final var close = text.indexOf(quote, i);
        if (close < 0) {
            return text.length();
        }
        if (close + 1 < text.length() && text.charAt(close + 1) == quote) {
            return close + 2;
        }
        state = State.OUTSIDE;
        return close + 1;
    }

    /**
     * Read in an E string from {@code i}: {@code ''} and a backslash escape the next character, {@code '} ends it.
     */
    private int escaped(final String text, final int i) {
        kind = Kind.QUOTE;
        // A backslash at the end of a piece escapes the line break after it, which ends nothing either way.
        var at = i;
        while (at < text.length()) {
            final var c = text.charAt(at);
            if ((c == '\'' && at + 1 < text.length() && text.charAt(at + 1) == '\'') || c == '\\') {
                at += 2;
            } else if (c == '\'') {
                state = State.OUTSIDE;
                return at + 1;
            } else {
                at++;
            }
        }
        return Math.min(at, text.length());
    }

    /**
     * Read in a dollar string from {@code i}, to its tag.
     */
    private int dollar(final String text, final int i) {
        kind = Kind.QUOTE;
        final var close = text.indexOf(tag, i);
        if (close < 0) {
            return text.length();
        }
        state = State.OUTSIDE;
        return close + tag.length();
    }

    /**
     * Read in a block comment from {@code i}: each {@code /*} opens one more, each {@code *}{@code /} closes one.
     */
    private int block(final String text, final int i) {
        kind = Kind.COMMENT;
        var at = i;
        while (at < text.length()) {
            if (text.startsWith("/*", at)) {
                depth++;
                at += 2;
            } else if (text.startsWith("*/", at)) {
                depth--;
                at += 2;
                if (depth == 0) {
                    state = State.OUTSIDE;
                    return at;
                }
            } else {
                at++;
            }
        }
        return at;
    }

    /**
     * What a span of text is.
     */
    public enum Kind {
        /**
         * Text outside every quoted form and comment.
         */
        CODE,
        /**
         * Part of a quoted form, its quotes or tags included.
         */
        QUOTE,
        /**
         * Part of a comment, its markers included.
         */
        COMMENT
    }

    /**
     * Where the text read so far ends.
     */
    private enum State {
        /**
         * Outside every quoted form and block comment.
         */
        OUTSIDE,
        /**
         * In a {@code '...'}, {@code "..."} or backtick quote.
         */
        QUOTE,
        /**
         * In an {@code E'...'} string.
         */
        ESCAPED,
        /**
         * In a dollar string.
         */
        DOLLAR,
        /**
         * In a block comment.
         */
        BLOCK
    }

    /**
     * Takes each span as it is found.
     */
    @FunctionalInterface
    public interface Visitor {

        /**
         * Take {@code text} from {@code from} to {@code to}, one kind throughout.
         *
         * @param kind what the span is
         * @param text the piece the span is in
         * @param from where the span starts
         * @param to   where it ends, exclusive
         */
        void visit(Kind kind, String text, int from, int to);
    }
}

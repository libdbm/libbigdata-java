package org.libdbm.bigdata.format.dataset.internal;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * A glob over a path: {@code **}{@code /} zero or more directories, {@code **} any text, {@code *} any text within one
 * name, {@code ?} one character within one name, and every other character itself. It is matched as an automaton, a
 * set of glob positions carried along the text, so a match takes time in proportion to the glob's length times the
 * text's whatever the glob, where a backtracking regular expression of several {@code **} takes time growing as a
 * power of the path's depth.
 */
final class Glob {

    private final List<Token> tokens;

    private Glob(final List<Token> tokens) {
        this.tokens = tokens;
    }

    /**
     * {@code glob} read as a glob.
     *
     * @param glob the glob
     * @return the glob
     */
    static Glob of(final String glob) {
        final var tokens = new ArrayList<Token>();
        for (var i = 0; i < glob.length(); i++) {
            final var character = glob.charAt(i);
            if (character == '*' && i + 1 < glob.length() && glob.charAt(i + 1) == '*') {
                if (i + 2 < glob.length() && glob.charAt(i + 2) == '/') {
                    tokens.add(new Token(Kind.DIRECTORIES, '/'));
                    i += 2;
                } else {
                    tokens.add(new Token(Kind.ANY, '*'));
                    i++;
                }
            } else if (character == '*') {
                tokens.add(new Token(Kind.NAME, '*'));
            } else if (character == '?') {
                tokens.add(new Token(Kind.ONE, '?'));
            } else {
                tokens.add(new Token(Kind.LITERAL, character));
            }
        }
        return new Glob(List.copyOf(tokens));
    }

    /**
     * Whether the glob matches the whole of {@code text}.
     *
     * @param text a path or a name
     * @return true when it matches
     */
    boolean matches(final String text) {
        final var count = tokens.size();
        // at[i]: the glob is at token i, where a DIRECTORIES token may also end; inside[i]: within a DIRECTORIES
        // token's directories, past the last '/', where it cannot end.
        var at = new boolean[count + 1];
        var inside = new boolean[count + 1];
        var next = new boolean[count + 1];
        var nextInside = new boolean[count + 1];
        at[0] = true;
        close(at);
        for (var p = 0; p < text.length(); p++) {
            final var character = text.charAt(p);
            Arrays.fill(next, false);
            Arrays.fill(nextInside, false);
            var any = false;
            for (var i = 0; i < count; i++) {
                if (!at[i] && !inside[i]) {
                    continue;
                }
                final var token = tokens.get(i);
                switch (token.kind()) {
                    case LITERAL -> next[i + 1] |= at[i] && character == token.character();
                    case ONE -> next[i + 1] |= at[i] && character != '/';
                    case NAME -> next[i] |= at[i] && character != '/';
                    case ANY -> next[i] |= at[i];
                    case DIRECTORIES -> {
                        if (character == '/') {
                            next[i] = true;
                        } else {
                            nextInside[i] = true;
                        }
                    }
                }
            }
            close(next);
            for (var i = 0; i <= count; i++) {
                any |= next[i] || nextInside[i];
            }
            if (!any) {
                return false;
            }
            final var swap = at;
            at = next;
            next = swap;
            final var swapInside = inside;
            inside = nextInside;
            nextInside = swapInside;
        }
        return at[count];
    }

    /**
     * Adds to {@code at} the positions reached without a character: past a token that may match nothing.
     */
    private void close(final boolean[] at) {
        for (var i = 0; i < tokens.size(); i++) {
            if (at[i] && tokens.get(i).kind() != Kind.LITERAL && tokens.get(i).kind() != Kind.ONE) {
                at[i + 1] = true;
            }
        }
    }

    private enum Kind {
        LITERAL, ONE, NAME, ANY, DIRECTORIES
    }

    private record Token(Kind kind, char character) {
    }
}

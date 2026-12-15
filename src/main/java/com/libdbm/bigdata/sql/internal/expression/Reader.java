package com.libdbm.bigdata.sql.internal.expression;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Malformed;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;

/**
 * Text read as a LIST, STRUCT or MAP, as DuckDB 1.5.5 casts text to one: {@code [a, b]}, {@code {k: v, ...}} and
 * {@code {k=v, ...}}, at any nesting, white space around them. An element, a member's value, a key and a value are
 * cast as text is to their types; an unquoted {@code NULL} is NULL; quotes ({@code '} or {@code "}) hold commas,
 * brackets and spaces and are dropped, a {@code \} in them taking the next character as it is ({@code 'it\'s'},
 * {@code 'a\\b'}). A STRUCT's keys name its members exactly, and a member not written is NULL; a MAP's key is never
 * NULL nor written twice.
 */
final class Reader {

    private Reader() {
    }

    /**
     * Text that does not read as its type under TRY_CAST: NULL at the level it is caught.
     */
    private static final class Unread extends RuntimeException {

        private Unread() {
            super(null, null, false, false);
        }
    }

    /**
     * {@code text} read as a value of the LIST, STRUCT or MAP {@code to}. Under TRY_CAST ({@code lenient}) a scalar
     * that does not convert is NULL, and text that does not read as {@code to} (unbalanced, a key naming no member, a
     * MAP key NULL or not converting) is NULL at that level, an element's text NULL in its list; a MAP key written
     * twice is still an error.
     *
     * @param text    the text
     * @param to      the shape it is read as
     * @param lenient whether it is a TRY_CAST
     * @return the value, or INVALID for text that does not read as {@code to}
     */
    static Result<Object, ErrorDetails> read(final String text, final Field to, final boolean lenient) {
        try {
            return Malformed.capture(() -> parse(text, to, lenient));
        } catch (final Unread unread) {
            return Result.ok(null);
        }
    }

    private static Object parse(final String text, final Field to, final boolean lenient) {
        final var trimmed = text.strip();
        final var list = to.type() == DataType.LIST;
        if (trimmed.length() < 2 || !trimmed.startsWith(list ? "[" : "{") || !trimmed.endsWith(list ? "]" : "}")) {
            throw fail(text, to, lenient);
        }
        final var body = trimmed.substring(1, trimmed.length() - 1);
        final var commas = marks(body, ',');
        if (commas == null) {
            throw fail(text, to, lenient);
        }
        final var items = new ArrayList<String>();
        if (!body.isBlank()) {
            var start = 0;
            for (final var comma : commas) {
                items.add(body.substring(start, comma));
                start = comma + 1;
            }
            items.add(body.substring(start));
        }
        if (list) {
            final var out = new ArrayList<Object>(items.size());
            for (final var item : items) {
                out.add(item(item, to.children().getFirst(), lenient));
            }
            return Collections.unmodifiableList(out);
        }
        final var map = to.type() == DataType.MAP;
        final var out = new LinkedHashMap<Object, Object>();
        if (!map) {
            for (final var member : to.children()) {
                out.put(member.name(), null);
            }
        }
        for (final var item : items) {
            final var found = marks(item, map ? '=' : ':');
            if (found == null || found.isEmpty()) {
                throw fail(text, to, lenient);
            }
            final var key = item.substring(0, found.getFirst());
            final var value = item.substring(found.getFirst() + 1);
            if (!map) {
                final var name = unquoted(key.strip()).text();
                final var member = to.children().stream().filter(child -> child.name().equals(name)).findFirst();
                if (member.isEmpty()) {
                    throw fail(text, to, lenient);
                }
                out.put(name, item(value, member.get(), lenient));
                continue;
            }
            final var entry = to.children().getFirst().children();
            final var parsed = item(key, entry.getFirst(), lenient);
            if (parsed == null) {
                throw fail(text, to, lenient);
            }
            if (out.containsKey(parsed)) {
                throw new Malformed(new ErrorDetails(Kind.INVALID, "Map keys must be unique"));
            }
            out.put(parsed, item(value, entry.get(1), lenient));
        }
        return Collections.unmodifiableMap(out);
    }

    // The failure of text that does not read as `to`: NULL under TRY_CAST, else INVALID.
    private static RuntimeException fail(final String text, final Field to, final boolean lenient) {
        return lenient ? new Unread() : new Malformed(new ErrorDetails(Kind.INVALID, "Type VARCHAR with value '"
                + text + "' can't be cast to the destination type " + Functions.sql(to)));
    }

    // `raw`, an element of the text, as a value of `to`.
    private static Object item(final String raw, final Field to, final boolean lenient) {
        final var item = raw.strip();
        final var unquoted = unquoted(item);
        if (!unquoted.quoted() && unquoted.text().equalsIgnoreCase("NULL")) {
            return null;
        }
        if (to.type().nested()) {
            return Malformed.unwrap(read(item, to, lenient));
        }
        return Malformed.unwrap(PhysicalCastExpression.nested(unquoted.text(), Field.of("", DataType.STRING, true),
                to, lenient));
    }

    /**
     * Text with its quotes dropped, and whether it had any.
     *
     * @param text   the text
     * @param quoted whether it had quotes
     */
    private record Unquoted(String text, boolean quoted) {
    }

    // `text` with its quotes dropped; in quotes a `\` is dropped and the character after it kept.
    private static Unquoted unquoted(final String text) {
        final var kept = new StringBuilder();
        var quote = (char) 0;
        var quoted = false;
        var escaped = false;
        for (final var c : text.toCharArray()) {
            if (escaped) {
                kept.append(c);
                escaped = false;
            } else if (quote != 0 && c == '\\') {
                escaped = true;
            } else if (quote == 0 && (c == '"' || c == '\'')) {
                quote = c;
                quoted = true;
            } else if (c == quote) {
                quote = 0;
            } else {
                kept.append(c);
            }
        }
        return new Unquoted(kept.toString(), quoted);
    }

    // The positions in `text` of `mark` outside quotes and brackets, or null when they do not balance. In quotes a
    // `\` takes the character after it.
    private static List<Integer> marks(final String text, final char mark) {
        final var found = new ArrayList<Integer>();
        var depth = 0;
        var quote = (char) 0;
        for (var i = 0; i < text.length(); i++) {
            final var c = text.charAt(i);
            if (quote != 0) {
                if (c == '\\') {
                    i++;
                } else if (c == quote) {
                    quote = 0;
                }
                continue;
            }
            switch (c) {
                case '"', '\'' -> quote = c;
                case '[', '{', '(' -> depth++;
                case ']', '}', ')' -> {
                    if (--depth < 0) {
                        return null;
                    }
                }
                default -> {
                    if (depth == 0 && c == mark) {
                        found.add(i);
                    }
                }
            }
        }
        return depth == 0 && quote == 0 ? found : null;
    }
}

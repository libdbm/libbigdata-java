package com.libdbm.bigdata.format.csv;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;

import java.util.ArrayList;
import java.util.List;

/**
 * Splits one CSV record into fields, and the quote tracking that decides whether a
 * physical line leaves a quoted field open. A quote only quotes at the start of a field, so {@code x,5" nails} is two
 * plain fields whose quote is literal text. With the escape equal to the quote (RFC 4180), a doubled quote inside a
 * quoted field is one quote; with another escape, the escape and any character are that character.
 */
final class Parser {

    private final CSVOptions options;
    private final int quote;
    private final char delimiter;
    private final int escape;
    private final boolean doubled;

    Parser(final CSVOptions options) {
        this.options = options;
        this.quote = unit(options.quote());
        this.delimiter = options.delimiter().charAt(0);
        this.escape = unit(options.escape());
        this.doubled = escape == quote;
    }

    // An empty quote or escape is none: -1 matches no character, and indexOf(-1) finds none.
    private static int unit(final String value) {
        return value.isEmpty() ? -1 : value.charAt(0);
    }

    int quote() {
        return quote;
    }

    /**
     * Whether {@code line} leaves a quoted field open at its end, given whether one was {@code open} when it began,
     * by the same rule the field parser applies.
     */
    boolean opens(final String line, final boolean open) {
        final var length = line.length();
        var position = 0;
        var quoted = open;
        if (!quoted && position < length && line.charAt(position) == quote) {
            quoted = true;
            position++;
        }
        while (position < length) {
            final var c = line.charAt(position);
            if (quoted) {
                if (!doubled && c == escape && position + 1 < length) {
                    position += 2;
                    continue;
                }
                if (c == quote) {
                    if (doubled && position + 1 < length && line.charAt(position + 1) == quote) {
                        position += 2;
                        continue;
                    }
                    quoted = false;
                }
                position++;
                continue;
            }
            // Unquoted: only a delimiter matters; a quote here is literal text.
            position++;
            if (c != delimiter) {
                continue;
            }
            if (position < length && line.charAt(position) == quote) {
                quoted = true;
                position++;
            }
        }
        return quoted;
    }

    /**
     * The fast path for a record with no quote: each field's range goes straight to its cell builder, with no list
     * and no substring for a numeric column. {@code slots} maps a field's index to a builder index, or -1 for a field
     * not read; selected fields past the end of the record are null.
     *
     * @return how many fields the record held
     */
    int split(final String line, final Cells.Builder[] builders, final int[] slots) {
        final var length = line.length();
        final var width = slots.length;
        var field = 0;
        var position = 0;
        while (true) {
            final var start = position;
            while (position < length && line.charAt(position) != delimiter) {
                position++;
            }
            if (field < width && slots[field] >= 0) {
                builders[slots[field]].field(line, start, position);
            }
            field++;
            if (position >= length) {
                break;
            }
            position++;
            if (position >= length) {
                // A trailing delimiter is one more empty field.
                if (field < width && slots[field] >= 0) {
                    builders[slots[field]].field(line, position, position);
                }
                field++;
                break;
            }
        }
        final var seen = field;
        for (; field < width; field++) {
            if (slots[field] >= 0) {
                builders[slots[field]].add(null);
            }
        }
        return seen;
    }

    /**
     * The fields of {@code line}: an unquoted field trimmed when the options say so and null when it is a null token;
     * a quoted field unquoted and trimmed, never null.
     *
     * @return the fields, null for a blank or comment line, or an Err of kind CORRUPT for text after a closing quote
     * (spaces and tabs aside) in strict mode, or of kind LIMIT past {@link CSVOptions#maxColumns} fields
     */
    Result<List<String>, ErrorDetails> parse(final String line) {
        if (line.isEmpty() || (options.comment() != null && line.startsWith(options.comment()))) {
            return Result.ok(null);
        }
        final var fields = new ArrayList<String>();
        final var length = line.length();
        var position = 0;
        while (true) {
            if (position < length && line.charAt(position) == quote) {
                final var value = new StringBuilder();
                position = quoted(line, position, value);
                fields.add(options.trim() ? value.toString().strip() : value.toString());
                // Spaces or tabs after a closing quote are passed over, as DuckDB reads them.
                while (position < length && (line.charAt(position) == ' ' || line.charAt(position) == '\t')
                        && line.charAt(position) != delimiter) {
                    position++;
                }
            } else {
                final var start = position;
                while (position < length && line.charAt(position) != delimiter) {
                    position++;
                }
                fields.add(unquoted(line.substring(start, position)));
            }
            if (position >= length) {
                break;
            }
            // A field ends at a delimiter: text after a closing quote is malformed in strict mode, and ends the
            // record otherwise.
            if (line.charAt(position) != delimiter) {
                if (options.strict()) {
                    return Result.fail(Kind.CORRUPT, "Malformed CSV: unexpected text after closing quote (at "
                            + "character " + (position + 1) + "): " + line);
                }
                break;
            }
            position++;
            // Another field follows the delimiter.
            if (fields.size() >= options.maxColumns()) {
                return Result.fail(Kind.LIMIT, "CSV record has more than the " + options.maxColumns()
                        + " fields CSVOptions.maxColumns allows");
            }
            if (position >= length) {
                fields.add(unquoted(""));
                break;
            }
        }
        return Result.ok(fields);
    }

    private String unquoted(final String value) {
        final var text = options.trim() ? value.strip() : value;
        return options.isNull(text) ? null : text;
    }

    /**
     * Reads the quoted field opening at {@code start} into {@code value}; returns the position after its close.
     */
    private int quoted(final String line, final int start, final StringBuilder value) {
        final var length = line.length();
        var position = start + 1;
        while (position < length) {
            final var c = line.charAt(position);
            if (!doubled && c == escape && position + 1 < length) {
                value.append(line.charAt(position + 1));
                position += 2;
            } else if (c == quote) {
                if (doubled && position + 1 < length && line.charAt(position + 1) == quote) {
                    value.append((char) quote);
                    position += 2;
                } else {
                    return position + 1;
                }
            } else {
                value.append(c);
                position++;
            }
        }
        return position;
    }
}

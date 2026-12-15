package com.libdbm.bigdata.core.internal;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;

import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * The nested forms every writer takes. A writer checks its schema ({@link #form}) and its values ({@link #fit})
 * against them before it encodes anything, so a malformed nested field is {@link Kind#INVALID}
 * {@code <format> cannot write column "<path>": <rule>}, naming the column and the form it breaks.
 */
public final class Forms {

    private Forms() {
    }

    /**
     * Check each field of {@code schema} for the nested form a {@code format} writer writes: a LIST of one element
     * field, a MAP of one entries STRUCT of a scalar key and a value (a key field declared nullable is written NOT
     * NULL), and, unless {@code empty}, a STRUCT of at least one field. With {@code untyped}, a MAP of no children is
     * taken too, for a text writer that writes its entries as they are.
     *
     * @param schema  the schema
     * @param format  the writer's format, for the message
     * @param empty   whether a STRUCT of no fields is taken
     * @param untyped whether a MAP of no children is taken
     * @return Ok, or INVALID naming the column
     */
    public static Result<Void, ErrorDetails> form(final Schema schema, final String format, final boolean empty,
            final boolean untyped) {
        return Malformed.capture(() -> {
            for (final var field : schema.fields()) {
                form(field, field.name(), format, empty, untyped);
            }
            return null;
        });
    }

    private static void form(final Field field, final String path, final String format, final boolean empty,
            final boolean untyped) {
        switch (field.type()) {
            case LIST -> {
                if (field.children().size() != 1) {
                    throw refuse(format, path, "a LIST has one element field, and it has " + field.children()
                            .size());
                }
                form(field.children().getFirst(), path + ".element", format, empty, untyped);
            }
            case STRUCT -> {
                if (field.children().isEmpty() && !empty) {
                    throw refuse(format, path, "a " + format + " STRUCT has at least one field, and it has none");
                }
                for (final var child : field.children()) {
                    form(child, path + "." + child.name(), format, empty, untyped);
                }
            }
            case MAP -> {
                if (untyped && field.children().isEmpty()) {
                    return;
                }
                if (field.children().size() != 1 || field.children().getFirst().type() != DataType.STRUCT
                        || field.children().getFirst().children().size() != 2) {
                    throw refuse(format, path, "a MAP has one entries STRUCT of a key and a value");
                }
                final var key = field.children().getFirst().children().getFirst();
                if (key.type().nested()) {
                    throw refuse(format, path, "a MAP key is a scalar, and its key is a " + name(key.type()));
                }
                form(field.children().getFirst().children().get(1), path + ".value", format, empty, untyped);
            }
            default -> {
            }
        }
    }

    /**
     * Check each value of {@code table}'s nested columns against its field, as a {@code format} writer reads it: a
     * LIST value is a list, a STRUCT value a map of its fields' names, a MAP value a map, and each value inside one
     * of its field's type. {@code table}'s schema has the form {@link #form} checks.
     *
     * @param table  the table
     * @param format the writer's format, for the message
     * @return Ok, or INVALID naming the column and the row
     */
    public static Result<Void, ErrorDetails> fit(final Table table, final String format) {
        return Malformed.capture(() -> {
            final var fields = table.schema().fields();
            for (var i = 0; i < fields.size(); i++) {
                final var field = fields.get(i);
                if (!field.type().nested()) {
                    continue;
                }
                final var column = table.columns().get(i);
                for (var row = 0; row < table.size(); row++) {
                    fit(column.value(row), field, field.name(), row, format);
                }
            }
            return null;
        });
    }

    private static void fit(final Object value, final Field field, final String path, final int row,
            final String format) {
        if (value == null) {
            return;
        }
        if (!Columns.fits(field.type(), value)) {
            throw refuse(format, path, "it is " + name(field.type()) + ", and row " + row + " holds " + text(value));
        }
        switch (field.type()) {
            case LIST -> {
                final var element = field.children().getFirst();
                for (final var item : (List<?>) value) {
                    fit(item, element, path + ".element", row, format);
                }
            }
            case STRUCT -> {
                final var members = (Map<?, ?>) value;
                for (final var name : members.keySet()) {
                    if (field.children().stream().noneMatch(child -> child.name().equals(name))) {
                        throw refuse(format, path, "row " + row + " holds the member " + text(name)
                                + ", which the STRUCT does not have");
                    }
                }
                for (final var child : field.children()) {
                    fit(members.get(child.name()), child, path + "." + child.name(), row, format);
                }
            }
            case MAP -> {
                if (field.children().isEmpty()) {
                    return;
                }
                final var entries = field.children().getFirst().children();
                for (final var entry : ((Map<?, ?>) value).entrySet()) {
                    if (entry.getKey() == null) {
                        throw refuse(format, path + ".key", "a MAP key is NOT NULL, and row " + row
                                + " holds a NULL key");
                    }
                    fit(entry.getKey(), entries.getFirst(), path + ".key", row, format);
                    fit(entry.getValue(), entries.get(1), path + ".value", row, format);
                }
            }
            default -> {
            }
        }
    }

    private static Malformed refuse(final String format, final String path, final String rule) {
        return new Malformed(new ErrorDetails(Kind.INVALID, format + " cannot write column \"" + path + "\": "
                + rule));
    }

    private static String name(final DataType type) {
        return type.name().toUpperCase(Locale.ROOT);
    }

    // `value` for a message, cut to 40 characters.
    private static String text(final Object value) {
        final var text = value instanceof String string ? "'" + string + "'" : String.valueOf(value);
        return text.length() <= 40 ? text : text.substring(0, 37) + "...";
    }
}

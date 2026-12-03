package com.libdbm.bigdata.format.delta.internal;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Calendar;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.delta.TimeForm;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Optional;

/**
 * Conversions between a {@code TIME} column and its stored Delta form. The open Delta
 * protocol has no time type, so the column is a Delta {@code long} (microseconds since midnight) or {@code string}
 * ({@code HH:MM:SS.ffffff}), and its field metadata records {@code "extended.type": "time"}, which this library reads
 * back as {@code TIME} and every other engine reads as the plain stored type. Failures throw a {@link Malformed}.
 */
public final class Times {

    /**
     * The field metadata key that marks a stored {@code TIME} column.
     */
    public static final String KEY = "extended.type";

    private static final String TIME = "time";

    private Times() {
    }

    /**
     * Whether {@code field} is a {@code TIME} column stored in its Delta form.
     *
     * @param field the field, as the log holds it
     * @return whether it carries the marker
     */
    public static boolean stored(final Field field) {
        return TIME.equals(field.metadata().get(KEY));
    }

    /**
     * {@code physical} (a schema as the Delta log holds it) with each stored {@code TIME} column as {@code TIME}.
     *
     * @param physical the log's schema
     * @return the schema a reader reports
     */
    public static Schema logical(final Schema physical) {
        if (physical.fields().stream().noneMatch(Times::stored)) {
            return physical;
        }
        final var fields = physical.fields().stream()
                .map(field -> stored(field) ? field.withType(DataType.TIME) : field).toList();
        return new Schema(fields, physical.metadata());
    }

    /**
     * {@code table} (read from data files) with each stored {@code TIME} column, as {@code schema} (the log's) marks
     * it, decoded to {@link Duration}s.
     *
     * @param table  the table as read
     * @param schema the log's schema
     * @return the table with its {@code TIME} columns decoded
     * @throws Malformed CORRUPT for a stored value that is not a time of day
     */
    public static Table decode(final Table table, final Schema schema) {
        final var marked = new HashSet<String>();
        for (final var field : schema.fields()) {
            if (stored(field)) {
                marked.add(field.name());
            }
        }
        if (table.schema().fields().stream().noneMatch(field -> marked.contains(field.name()))) {
            return table;
        }
        final var fields = new ArrayList<Field>();
        final var columns = new ArrayList<Column>();
        for (var i = 0; i < table.width(); i++) {
            final var field = table.schema().get(i);
            final var column = table.column(i);
            if (!marked.contains(field.name()) || field.type() == DataType.TIME) {
                fields.add(field);
                columns.add(column);
                continue;
            }
            final var values = new ArrayList<Object>(column.size());
            for (var row = 0; row < column.size(); row++) {
                values.add(value(column.value(row)));
            }
            fields.add(field.withType(DataType.TIME));
            columns.add(Malformed.unwrap(Columns.values(field.name(), DataType.TIME, values)));
        }
        return Malformed.unwrap(Table.of(table.name(), columns, new Schema(fields, table.schema().metadata()),
                table.metadata()));
    }

    /**
     * One stored {@code TIME} value decoded: a count of microseconds, or the text form.
     *
     * @param raw the stored value, or null
     * @return the time of day, or null for null
     * @throws Malformed CORRUPT for a value that is not a time of day
     */
    public static Duration value(final Object raw) {
        if (raw == null) {
            return null;
        }
        final Optional<Duration> at = switch (raw) {
            case Long count -> Optional.of(Conversions.time(count));
            case String text -> Calendar.clock(text);
            default -> Optional.empty();
        };
        if (at.isEmpty() || !Calendar.daytime(at.get())) {
            throw Malformed.corrupt("Delta TIME column holds " + raw + ", which is not a time of day");
        }
        return at.get();
    }

    /**
     * One value in {@code form}'s stored form: a {@link Duration} as microseconds or {@code HH:MM:SS.ffffff}, any
     * other value (null included) unchanged.
     *
     * @param at   the value
     * @param form the stored form
     * @return the stored value
     */
    public static Object encode(final Object at, final TimeForm form) {
        if (!(at instanceof Duration time)) {
            return at;
        }
        return form == TimeForm.MICROS ? (Object) Conversions.micros(time) : Calendar.clock(time, true);
    }

    /**
     * The form {@code field} (the log's, for one column) records.
     *
     * @param field the field
     * @return the form, or empty when it is not a stored {@code TIME}
     */
    public static Optional<TimeForm> formOf(final Field field) {
        if (!stored(field)) {
            return Optional.empty();
        }
        return Optional.of(field.type() == DataType.STRING ? TimeForm.TEXT : TimeForm.MICROS);
    }

    /**
     * {@code table} with each {@code TIME} column in its stored form: the form {@code existing} (the table's current
     * schema, if any) records for it, else {@code form}.
     *
     * @param table    the table to write
     * @param existing the committed schema, or null for a new table
     * @param form     the form of a new {@code TIME} column
     * @return the table as stored
     * @throws Malformed SCHEMA for a {@code TIME} column landing on an existing column that is not a stored
     *                   {@code TIME}, as any type mismatch is
     */
    public static Table store(final Table table, final Schema existing, final TimeForm form) {
        if (table.schema().fields().stream().noneMatch(field -> field.type() == DataType.TIME)) {
            return table;
        }
        final var fields = new ArrayList<Field>();
        final var columns = new ArrayList<Column>();
        for (var i = 0; i < table.width(); i++) {
            final var field = table.schema().get(i);
            final var column = table.column(i);
            if (field.type() != DataType.TIME) {
                fields.add(field);
                columns.add(column);
                continue;
            }
            final var prior = existing == null ? Optional.<Field>empty() : existing.field(field.name());
            final var chosen = prior.isEmpty() ? form : formOf(prior.get()).orElseThrow(() -> new Malformed(
                    new ErrorDetails(Kind.SCHEMA, "Column " + field.name() + " is TIME, but the table stores it as "
                            + prior.get().type().label() + " without \"" + KEY + "\": \"" + TIME + "\"")));
            final var type = chosen == TimeForm.MICROS ? DataType.INT64 : DataType.STRING;
            final var metadata = new LinkedHashMap<>(field.metadata());
            metadata.put(KEY, TIME);
            final var values = new ArrayList<Object>(column.size());
            for (var row = 0; row < column.size(); row++) {
                values.add(encode(column.value(row), chosen));
            }
            fields.add(field.withType(type).withMetadata(metadata));
            columns.add(Malformed.unwrap(Columns.values(field.name(), type, values)));
        }
        return Malformed.unwrap(Table.of(table.name(), columns, new Schema(fields, table.schema().metadata()),
                table.metadata()));
    }
}

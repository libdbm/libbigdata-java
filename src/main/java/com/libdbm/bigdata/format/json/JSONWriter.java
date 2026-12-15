package com.libdbm.bigdata.format.json;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Interval;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Encodings;
import com.libdbm.bigdata.core.internal.Forms;
import com.libdbm.bigdata.core.internal.Text;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Output;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.util.JSON;

import java.io.IOException;
import java.io.OutputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.Charset;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Stream;

/**
 * Writes tables as a JSON array or as JSON Lines. A write to storage is atomic: nothing is visible at the location
 * until it succeeds, and a failure leaves any previous object intact. A non-finite double is written as null, and a
 * date, timestamp, time or binary value as the text {@code CAST(... AS VARCHAR)} gives
 * ({@code 2024-01-02 03:04:05.678}); a decimal or a large integer is an exact number, since a JSON number holds any
 * precision (RFC 8259). Options that fail
 * {@link JSONOptions#check} are an Err of kind INVALID from every entry point, before anything is written.
 */
public final class JSONWriter {

    private static final int CHUNK = 1 << 20;

    /**
     * The field of a nested value whose type is not known: a timestamp's form for an instant.
     */
    private static final Field UNTYPED = Field.of("", DataType.NULL);

    private final JSONOptions options;

    /**
     * A writer with {@code options}.
     *
     * @param options how to write
     */
    public JSONWriter(final JSONOptions options) {
        this.options = options;
    }

    /**
     * {@code value} of {@code field} as JSON can hold it. A number, boolean or string is as it
     * is (a float32 with its float32 digits, {@link Text#single}), NaN and the infinities null, a list, struct or map
     * an array or object of its members' forms, and a date, timestamp, time or binary value the text
     * {@code CAST(... AS VARCHAR)} gives ({@link Text}). A decimal is an exact number at its scale. A value of no
     * JSON form is kept in {@code bad}, so the write fails on it.
     */
    private static Object encodable(final Object value, final Field field, final Object[] bad) {
        final var type = field.type();
        final var children = field.children();
        return switch (value) {
            case null -> null;
            case Double number when !Double.isFinite(number) -> null;
            case Float number when !Float.isFinite(number) -> null;
            case Double number when type == DataType.FLOAT32 -> Text.single(number);
            case Boolean flag -> flag;
            case String text -> text;
            case Long number -> number;
            case Integer number -> number;
            case Short number -> number;
            case Byte number -> number;
            case Double number -> number;
            case Float number -> Text.single(number);
            // Exact JSON numbers, at the decimal's scale.
            case BigInteger unscaled when type == DataType.DECIMAL -> new BigDecimal(unscaled,
                    field.scale() == null ? 0 : field.scale());
            case Decimal decimal -> new BigDecimal(decimal.unscaled(), decimal.scale());
            case BigInteger number -> number;
            case Instant _,Duration _,byte[] _,UUID _ -> Text.of(value, field);
            // JSON has no interval: its VARCHAR text.
            case Interval _ -> Text.of(value, field);
            case List<?> items when type == DataType.LIST && !children.isEmpty() -> {
                final var out = new ArrayList<Object>(items.size());
                items.forEach(item -> out.add(encodable(item, children.getFirst(), bad)));
                yield out;
            }
            case Map<?, ?> members when type == DataType.STRUCT && !children.isEmpty() -> {
                final var out = new LinkedHashMap<String, Object>();
                children.forEach(child -> out.put(child.name(), encodable(members.get(child.name()), child, bad)));
                yield out;
            }
            case Map<?, ?> entries when type == DataType.MAP && !children.isEmpty() -> {
                final var pair = children.getFirst().children();
                final var out = new LinkedHashMap<String, Object>();
                entries.forEach((key, item) -> out.put(Text.of(key, pair.getFirst()),
                        encodable(item, pair.get(1), bad)));
                yield out;
            }
            case List<?> items -> {
                final var out = new ArrayList<Object>(items.size());
                items.forEach(item -> out.add(encodable(item, UNTYPED, bad)));
                yield out;
            }
            case Map<?, ?> entries -> {
                final var out = new LinkedHashMap<String, Object>();
                entries.forEach((key, item) -> out.put(String.valueOf(key), encodable(item, UNTYPED, bad)));
                yield out;
            }
            default -> {
                if (bad[0] == null) {
                    bad[0] = value;
                }
                yield null;
            }
        };
    }

    /**
     * {@code table} as text: JSON Lines when the options say so, otherwise an array, indented when they say so.
     *
     * @param table the table
     * @return the text, or an Err of kind INVALID for a value JSON cannot hold or options that fail
     * {@link JSONOptions#check}
     */
    public Result<String, ErrorDetails> text(final Table table) {
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        return text(table, options.lines());
    }

    private Result<String, ErrorDetails> text(final Table table, final boolean lines) {
        final var rows = new ArrayList<Object>(table.size());
        for (var i = 0; i < table.size(); i++) {
            final var row = row(table, i);
            if (!(row instanceof Ok<Map<String, Object>, ErrorDetails>(var value))) {
                return row.cast();
            }
            rows.add(value);
        }
        if (!lines) {
            return Result.ok(options.pretty() ? JSON.write(rows, "  ") : JSON.write(rows));
        }
        final var out = new StringBuilder();
        for (final var row : rows) {
            if (!out.isEmpty()) {
                out.append('\n');
            }
            out.append(JSON.write(row));
        }
        return Result.ok(out.toString());
    }

    /**
     * Whether {@code location} is JSON Lines: by the options, or by a {@code .jsonl} or {@code .ndjson} name.
     */
    private boolean lines(final Location location) {
        final var name = location.name();
        return options.lines() || name.endsWith(".jsonl") || name.endsWith(".ndjson");
    }

    /**
     * Writes {@code table} to {@code location}.
     *
     * @param storage  where to write
     * @param location the file; a {@code .jsonl} or {@code .ndjson} name is written as JSON Lines
     * @param table    the table
     * @return Ok, or an Err of kind IO when the file cannot be written, or INVALID for an unknown encoding or options
     * that fail {@link JSONOptions#check}
     */
    public Result<Void, ErrorDetails> write(final Storage storage, final Location location, final Table table) {
        final var checked = options.check();
        if (!checked.ok()) {
            return checked;
        }
        final var text = text(table, lines(location));
        if (!(text instanceof Ok<String, ErrorDetails>(var content))) {
            return text.cast();
        }
        return publish(storage, location, emit -> emit.apply(content));
    }

    /**
     * Writes {@code batches} to {@code location}, streaming them a row at a time.
     *
     * @param storage  where to write
     * @param location the file; a {@code .jsonl} or {@code .ndjson} name is written as JSON Lines
     * @param batches  the tables, in order
     * @return Ok, or a failed batch's error, IO when the file cannot be written, or INVALID for an unknown encoding
     * or options that fail {@link JSONOptions#check}
     */
    public Result<Void, ErrorDetails> write(final Storage storage, final Location location,
            final Stream<Result<Table, ErrorDetails>> batches) {
        final var checked = options.check();
        if (!checked.ok()) {
            return checked;
        }
        final var lines = lines(location);
        return publish(storage, location, emit -> stream(batches, lines, emit));
    }

    /**
     * Writes {@code batches} to {@code sink}, which the caller owns and closes: JSON Lines when the options say so,
     * otherwise an array.
     *
     * @param sink    where to write
     * @param batches the tables, in order
     * @return Ok, or a failed batch's error, IO when the sink fails, or INVALID for an unknown encoding or options
     * that fail {@link JSONOptions#check}
     */
    public Result<Void, ErrorDetails> write(final OutputStream sink,
            final Stream<Result<Table, ErrorDetails>> batches) {
        final var checked = options.check();
        if (!checked.ok()) {
            return checked;
        }
        final var charset = Encodings.resolve(options.encoding());
        if (!(charset instanceof Ok<Charset, ErrorDetails>(var encoding))) {
            return charset.cast();
        }
        return stream(batches, options.lines(), text -> {
            try {
                sink.write(text.getBytes(encoding));
                return Result.ok(null);
            } catch (final IOException error) {
                return Result.err(ErrorDetails.of(error, Kind.IO));
            }
        });
    }

    private Result<Void, ErrorDetails> publish(final Storage storage, final Location location,
            final Function<Function<String, Result<Void, ErrorDetails>>, Result<Void, ErrorDetails>> body) {
        final var charset = Encodings.resolve(options.encoding());
        if (!(charset instanceof Ok<Charset, ErrorDetails>(var encoding))) {
            return charset.cast();
        }
        final var created = storage.create(location);
        if (!(created instanceof Ok<Output, ErrorDetails>(var output))) {
            return created.cast();
        }
        // A batch stream that throws is abandoned too, as the Arrow and Avro writes abandon theirs, so no partial file
        // or temporary is left.
        final Result<Void, ErrorDetails> written;
        try {
            written = body.apply(text -> output.write(text.getBytes(encoding)));
        } catch (final RuntimeException error) {
            output.abort();
            throw error;
        }
        if (!written.ok()) {
            output.abort();
            return written;
        }
        return output.commit();
    }

    /**
     * Writes {@code batches} to {@code emit} a row at a time, a megabyte at a time: JSON Lines, a compact array, or
     * an indented array, each row as {@code JSON.write} writes it one level deep, so the text is the whole table's.
     */
    private Result<Void, ErrorDetails> stream(final Stream<Result<Table, ErrorDetails>> batches, final boolean lines,
            final Function<String, Result<Void, ErrorDetails>> emit) {
        final var indent = !lines && options.pretty() ? "  " : null;
        try (batches) {
            final var out = new StringBuilder();
            if (!lines) {
                out.append('[');
            }
            var wrote = false;
            for (final var iterator = batches.iterator(); iterator.hasNext();) {
                final var batch = iterator.next();
                if (!(batch instanceof Ok<Table, ErrorDetails>(var table))) {
                    return batch.cast();
                }
                for (var i = 0; i < table.size(); i++) {
                    if (wrote) {
                        out.append(lines ? '\n' : ',');
                    }
                    wrote = true;
                    final var row = row(table, i);
                    if (!(row instanceof Ok<Map<String, Object>, ErrorDetails>(var value))) {
                        return row.cast();
                    }
                    if (indent != null) {
                        out.append('\n').append(indent).append(JSON.write(value, indent, 1));
                    } else {
                        out.append(JSON.write(value));
                    }
                    if (out.length() >= CHUNK) {
                        final var sent = emit.apply(out.toString());
                        out.setLength(0);
                        if (!sent.ok()) {
                            return sent;
                        }
                    }
                }
            }
            if (indent != null && wrote) {
                out.append('\n');
            }
            if (!lines) {
                out.append(']');
            }
            return out.isEmpty() ? Result.ok(null) : emit.apply(out.toString());
        }
    }

    /**
     * Row {@code index} of {@code table} as JSON values, a field whose value is null in JSON (a null, NaN or an
     * infinity) left out when the options say so.
     *
     * @return the row, or an Err of kind INVALID for a value JSON cannot hold
     */
    private Result<Map<String, Object>, ErrorDetails> row(final Table table, final int index) {
        if (index == 0) {
            // Each table is checked once, on its first row; an untyped MAP's entries are written as they are.
            final var paired = Forms.form(table.schema(), "JSON", true, true).then(_ -> Forms.fit(table, "JSON"))
                    .then(_ -> Encodings.paired(table));
            if (!paired.ok()) {
                return paired.cast();
            }
        }
        final var row = new LinkedHashMap<String, Object>();
        final var bad = new Object[1];
        final var fields = table.schema().fields();
        for (var c = 0; c < fields.size(); c++) {
            final var value = encodable(table.columns().get(c).value(index), fields.get(c), bad);
            if (value != null || options.nulls()) {
                row.put(fields.get(c).name(), value);
            }
        }
        if (bad[0] != null) {
            return Result.fail(Kind.INVALID, "Converting object to an encodable object failed: "
                    + bad[0].getClass().getName());
        }
        return Result.ok(row);
    }
}

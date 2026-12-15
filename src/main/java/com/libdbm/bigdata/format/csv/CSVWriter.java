package com.libdbm.bigdata.format.csv;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Encodings;
import com.libdbm.bigdata.core.internal.Forms;
import com.libdbm.bigdata.core.internal.Text;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Output;
import com.libdbm.bigdata.storage.Storage;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.Charset;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Stream;

/**
 * Writes tables as CSV. A write to storage is atomic: nothing is visible at the
 * location until it succeeds, and a failure leaves any previous object intact. A row terminator goes between rows
 * and after the header, so the text does not end with one unless the table has no rows or its last row is a blank
 * line (a NULL in a single-column table), which a terminator closes so it reads back as a row (as DuckDB
 * writes it). Options that fail
 * {@link CSVOptions#check} are an Err of kind INVALID from every entry point, before anything is written.
 */
public final class CSVWriter {

    private static final int CHUNK = 64 * 1024;

    private final CSVOptions options;
    private final String quote;
    private final String escape;

    /**
     * A writer with {@code options}, which each entry point checks with {@link CSVOptions#check}.
     *
     * @param options how to write
     */
    public CSVWriter(final CSVOptions options) {
        this.options = options;
        this.quote = options.quote();
        this.escape = options.escape();
    }

    // The writer quotes a value that needs it, so it needs a quote and an escape, which a read may leave out.
    private Result<Void, ErrorDetails> checked() {
        return options.check().then(_ -> required("quote", quote)).then(_ -> required("escape", escape));
    }

    private static Result<Void, ErrorDetails> required(final String name, final String value) {
        return value.isEmpty() ? Result.fail(Kind.INVALID, "CSVOptions." + name
                + " must be exactly one character for a write") : Result.ok(null);
    }

    private static String pad(final long value, final int width) {
        final var text = Long.toString(value);
        return text.length() >= width ? text : "0".repeat(width - text.length()) + text;
    }

    /**
     * {@code at} written to {@code pattern}, tokenized as the reader tokenizes it: a run of {@code y}, {@code M},
     * {@code d}, {@code H}, {@code m} or {@code s} is one field at least as wide as the run ({@code yy} is the year
     * modulo 100), a run of {@code S} is milliseconds, and any other character, and quoted text (see
     * {@link Patterns}), is literal.
     */
    static String pattern(final Instant at, final String pattern) {
        final var time = at.atOffset(ZoneOffset.UTC);
        final var out = new StringBuilder();
        for (final var token : Patterns.tokens(pattern, Patterns.WRITE)) {
            if (token.text() != null) {
                out.append(token.text());
                continue;
            }
            final var run = token.run();
            final long value = switch (token.symbol()) {
                case 'y' -> run <= 2 ? time.getYear() % 100 : time.getYear();
                case 'M' -> time.getMonthValue();
                case 'd' -> time.getDayOfMonth();
                case 'H' -> time.getHour();
                case 'm' -> time.getMinute();
                case 's' -> time.getSecond();
                default -> time.getNano() / 1_000_000;
            };
            out.append(pad(value, token.symbol() == 'y' && run <= 2 ? 2 : run));
        }
        return out.toString();
    }

    /**
     * {@code table} as CSV text.
     *
     * @param table the table
     * @return the text: the header (when the options have one), then the rows; or an Err of kind INVALID for options
     * that fail {@link CSVOptions#check}
     */
    public Result<String, ErrorDetails> text(final Table table) {
        final var checked = checked();
        if (!checked.ok()) {
            return checked.cast();
        }
        final var paired = formed(table).then(_ -> Encodings.paired(table));
        if (!paired.ok()) {
            return paired.cast();
        }
        final var out = new StringBuilder();
        if (options.header()) {
            out.append(header(table.schema())).append(options.terminator());
        }
        if (rows(table, false, out::append)) {
            out.append(options.terminator());
        }
        return Result.ok(out.toString());
    }

    /**
     * Writes {@code table} to {@code location}.
     *
     * @param storage  where to write
     * @param location the file
     * @param table    the table
     * @return Ok, or an Err of kind IO when the file cannot be written, or INVALID for an unknown encoding or, before
     * the file is created, for options that fail {@link CSVOptions#check}
     */
    public Result<Void, ErrorDetails> write(final Storage storage, final Location location, final Table table) {
        return publish(storage, location, Stream.of(Result.ok(table)));
    }

    /**
     * Writes {@code batches} to {@code location} one at a time, so a large result is never held whole.
     *
     * @param storage  where to write
     * @param location the file
     * @param batches  the tables, in order; the first fixes the header and the column positions
     * @return Ok, or an Err of kind SCHEMA for a later batch whose schema differs from the first, a failed batch's
     * error, IO when the file cannot be written, or INVALID for an unknown encoding or, before the file is
     * created, for options that fail {@link CSVOptions#check}
     */
    public Result<Void, ErrorDetails> write(final Storage storage, final Location location,
            final Stream<Result<Table, ErrorDetails>> batches) {
        return publish(storage, location, batches);
    }

    /**
     * Writes {@code batches} to {@code sink}, which the caller owns and closes.
     *
     * @param sink    where to write
     * @param batches the tables, in order; the first fixes the header and the column positions
     * @return Ok, or an Err of kind IO when the sink fails, SCHEMA for a later batch whose schema differs from the
     * first, a failed batch's error, or INVALID for an unknown encoding or, before anything is written, for
     * options that fail {@link CSVOptions#check}
     */
    public Result<Void, ErrorDetails> write(final OutputStream sink,
            final Stream<Result<Table, ErrorDetails>> batches) {
        final var checked = checked();
        if (!checked.ok()) {
            return checked;
        }
        return stream(batches, bytes -> {
            try {
                sink.write(bytes);
                return Result.ok(null);
            } catch (final IOException error) {
                return Result.err(ErrorDetails.of(error, Kind.IO));
            }
        });
    }

    // A CSV writer writes an untyped MAP's entries as they are.
    private static Result<Void, ErrorDetails> formed(final Table table) {
        return Forms.form(table.schema(), "CSV", true, true).then(_ -> Forms.fit(table, "CSV"));
    }

    private Result<Void, ErrorDetails> publish(final Storage storage, final Location location,
            final Stream<Result<Table, ErrorDetails>> batches) {
        final var checked = checked();
        if (!checked.ok()) {
            return checked;
        }
        final var created = storage.create(location);
        if (!(created instanceof Ok<Output, ErrorDetails>(var output))) {
            return created.cast();
        }
        // A batch stream that throws is abandoned too, as the Arrow and Avro writes abandon theirs, so no partial file
        // or temporary is left.
        final Result<Void, ErrorDetails> written;
        try {
            written = stream(batches, output::write);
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
     * Encodes {@code batches} and hands the bytes to {@code emit} a chunk at a time.
     */
    private Result<Void, ErrorDetails> stream(final Stream<Result<Table, ErrorDetails>> batches,
            final Function<byte[], Result<Void, ErrorDetails>> emit) {
        final var charset = Encodings.resolve(options.encoding());
        if (!(charset instanceof Ok<Charset, ErrorDetails>(var encoding))) {
            return charset.cast();
        }
        final var out = new StringBuilder();
        final ErrorDetails[] failure = new ErrorDetails[1];
        final Function<StringBuilder, Boolean> drain = text -> {
            if (!text.isEmpty() && failure[0] == null) {
                final var sent = emit.apply(text.toString().getBytes(encoding));
                if (!sent.ok()) {
                    failure[0] = sent.error();
                }
            }
            text.setLength(0);
            return failure[0] == null;
        };
        Schema frozen = null;
        var wrote = false;
        var blank = false;
        try (batches) {
            for (final var iterator = batches.iterator(); iterator.hasNext();) {
                final var batch = iterator.next();
                if (!(batch instanceof Ok<Table, ErrorDetails>(var table))) {
                    return batch.cast();
                }
                final var paired = formed(table).then(_ -> Encodings.paired(table));
                if (!paired.ok()) {
                    return paired;
                }
                if (frozen == null) {
                    frozen = table.schema();
                    if (options.header()) {
                        out.append(header(frozen)).append(options.terminator());
                    }
                } else if (!frozen.encodes(table.schema())) {
                    return Result.fail(Kind.SCHEMA, "CSV streaming write: a later batch schema is not "
                            + "encoding-compatible with the first batch (column names, types, and order must match)");
                }
                final var last = rows(table, wrote, text -> {
                    out.append(text);
                    if (out.length() >= CHUNK) {
                        drain.apply(out);
                    }
                });
                if (table.size() > 0) {
                    wrote = true;
                    blank = last;
                }
                if (!drain.apply(out)) {
                    return Result.err(failure[0]);
                }
            }
        }
        if (blank) {
            out.append(options.terminator());
        }
        return drain.apply(out) ? Result.ok(null) : Result.err(failure[0]);
    }

    /**
     * The header line: each column name quoted when it needs it.
     */
    private String header(final Schema schema) {
        final var out = new StringBuilder();
        for (final var field : schema.fields()) {
            if (!out.isEmpty()) {
                out.append(options.delimiter());
            }
            out.append(quoted(field.name()));
        }
        return out.toString();
    }

    /**
     * Writes {@code table}'s rows, a terminator before each but the first unless {@code leading} (a header or an
     * earlier batch already ended a line).
     *
     * @return whether the last row is a blank line
     */
    private boolean rows(final Table table, final boolean leading, final Consumer<String> emit) {
        final var fields = table.schema().fields();
        final var row = new StringBuilder();
        var wrote = leading;
        var blank = false;
        for (var r = 0; r < table.size(); r++) {
            row.setLength(0);
            if (wrote) {
                row.append(options.terminator());
            }
            wrote = true;
            final var start = row.length();
            for (var c = 0; c < fields.size(); c++) {
                if (c > 0) {
                    row.append(options.delimiter());
                }
                row.append(cell(table.column(c).value(r), fields.get(c)));
            }
            blank = row.length() == start;
            emit.accept(row.toString());
        }
        return blank;
    }

    /**
     * One cell, escaped. Null is the sentinel, or an empty field without one. A value a reader would take for null
     * (the empty string, the sentinel or a null token) is quoted, so it reads back as text, and a single-column row
     * is never a blank line.
     */
    private String cell(final Object value, final Field field) {
        final var sentinel = options.sentinel();
        if (value == null) {
            return sentinel == null ? "" : sentinel;
        }
        final var formatted = format(value, field);
        if (options.isNull(formatted)) {
            return quote + formatted + quote;
        }
        return quoted(formatted);
    }

    /**
     * {@code value} as {@code CAST(... AS VARCHAR)} writes it ({@link Text#of}), with the date and
     * timestamp patterns and the decimal separator applied.
     */
    private String format(final Object value, final Field field) {
        return switch (field.type()) {
            case DECIMAL, FLOAT32, FLOAT64 -> separated(Text.of(value, field));
            case DATE -> value instanceof Instant at && options.date() != null ? pattern(at, options.date())
                    : Text.of(value, field);
            case TIMESTAMP -> value instanceof Instant at && options.timestamp() != null
                    ? pattern(at, options.timestamp()) : Text.of(value, field);
            default -> Text.of(value, field);
        };
    }

    private String separated(final String text) {
        return options.decimal().equals(".") ? text : text.replace(".", options.decimal());
    }

    /**
     * {@code value}, quoted when it holds the delimiter, a quote, a line break or the comment text (which would start
     * a comment, as DuckDB reads one anywhere outside quotes), or, when fields are trimmed, has surrounding
     * whitespace. Inside the quotes a distinct escape character is escaped first, then the quotes.
     */
    private String quoted(final String value) {
        final var quoting = value.contains(options.delimiter()) || value.indexOf('\n') >= 0
                || value.indexOf('\r') >= 0 || value.contains(quote)
                || (options.comment() != null && value.contains(options.comment()))
                || (options.trim() && !value.equals(value.strip()));
        if (!quoting) {
            return value;
        }
        final var literal = !escape.equals(quote) && value.contains(escape) ? value.replace(escape, escape + escape)
                : value;
        return quote + literal.replace(quote, escape + quote) + quote;
    }
}

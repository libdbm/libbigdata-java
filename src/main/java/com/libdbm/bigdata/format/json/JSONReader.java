package com.libdbm.bigdata.format.json;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Copies;
import com.libdbm.bigdata.core.internal.Encodings;
import com.libdbm.bigdata.core.internal.Ending;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.format.json.internal.Selection;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.util.Decoder;
import com.libdbm.bigdata.util.JSON;
import com.libdbm.bigdata.util.Lines;

import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.Charset;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.function.IntFunction;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * Reads JSON and JSON Lines into tables: an array of objects, objects one after
 * another, or one object per line, the layout read from the content whatever the file's name. An object is a STRUCT,
 * or a MAP when its keys are unstable, and a field of values of different kinds JSON text, as DuckDB's
 * {@code read_json} reads them; with {@link JSONOptions#flatten} nested objects are flattened into dotted columns
 * instead. Other types are inferred by {@code Schema.infer} from every record of an input read whole, an integer as
 * INT64. Empty or blank input is an empty table. A failure is an Err: CORRUPT for invalid JSON, a non-object record or
 * a flattening collision, LIMIT past a cap or past {@link JSONOptions#maxColumns} inferred columns, SCHEMA for a
 * streamed value its sampled column cannot hold, and INVALID for an unknown projected column or encoding, and, before
 * anything is read, for options that fail {@link JSONOptions#check}.
 */
public final class JSONReader {

    private static final int SIZE = 10_000;

    private final JSONOptions options;
    private final Records records;

    /**
     * A reader with {@code options}.
     *
     * @param options how to read
     */
    public JSONReader(final JSONOptions options) {
        this.options = options;
        this.records = new Records(options);
    }

    /**
     * The rows a filter kept, limited and projected by {@code options} as an unfiltered read is.
     */
    private static Result<Table, ErrorDetails> selected(final Table kept, final ScanOptions options) {
        final var first = options.limit() != null && kept.size() > options.limit() ? Copies.first(kept,
                options.limit()) : kept;
        if (options.projection() == null) {
            return Result.ok(first);
        }
        final Result<Table, ErrorDetails> unknown = Records.unknown(first.schema(), options.projection());
        return unknown != null ? unknown : first.select(options.projection());
    }

    /**
     * Whether {@code chars} hold JSON Lines, read from their content whatever the file's name, as DuckDB's
     * {@code format = auto} reads it: their first non-blank line is one whole object. Otherwise they hold an array, or
     * objects one after another. The chunks read to decide are kept in {@code seen}.
     */
    private static boolean layout(final Iterator<String> chars, final List<String> seen, final int max) {
        final var line = new StringBuilder();
        var start = false;
        Boolean lined = null;
        while (lined == null && chars.hasNext()) {
            final var chunk = chars.next();
            seen.add(chunk);
            var from = 0;
            if (!start) {
                while (from < chunk.length() && Character.isWhitespace(chunk.charAt(from))) {
                    from++;
                }
                if (from == chunk.length()) {
                    continue;
                }
                start = true;
                if (chunk.charAt(from) != '{') {
                    lined = false;
                    continue;
                }
            }
            final var end = chunk.indexOf('\n', from);
            line.append(chunk, from, end < 0 ? chunk.length() : end);
            if (end >= 0) {
                lined = closed(line);
            } else if (line.length() > max) {
                lined = false;
            }
        }
        // One line to the end of the input.
        return lined != null ? lined : !line.isEmpty() && closed(line);
    }

    /**
     * Whether {@code content} holds JSON Lines, as {@link #layout} reads it.
     */
    private static boolean lined(final String content) {
        var from = 0;
        while (from < content.length() && Character.isWhitespace(content.charAt(from))) {
            from++;
        }
        if (from == content.length() || content.charAt(from) != '{') {
            return false;
        }
        final var end = content.indexOf('\n', from);
        return closed(content.substring(from, end < 0 ? content.length() : end));
    }

    /**
     * Whether {@code text} is closed: no string left open, no bracket closed that it did not open, every bracket it
     * opened closed, and no comma outside them.
     */
    private static boolean closed(final CharSequence text) {
        var depth = 0;
        var closed = true;
        var quoted = false;
        var escaped = false;
        for (var i = 0; i < text.length(); i++) {
            final var c = text.charAt(i);
            if (quoted) {
                if (escaped) {
                    escaped = false;
                } else if (c == '\\') {
                    escaped = true;
                } else if (c == '"') {
                    quoted = false;
                }
                continue;
            }
            if (c == '"') {
                quoted = true;
            } else if (c == '[' || c == '{') {
                depth++;
            } else if (c == ']' || c == '}') {
                if (--depth < 0) {
                    closed = false;
                }
            } else if (c == ',' && depth == 0) {
                closed = false;
            }
        }
        return closed && !quoted && depth == 0;
    }

    /**
     * The chunks {@code seen}, then the rest of {@code rest}.
     */
    private static Iterator<String> replay(final List<String> seen, final Iterator<String> rest) {
        final var head = seen.iterator();
        return new Iterator<>() {
            @Override
            public boolean hasNext() {
                return head.hasNext() || rest.hasNext();
            }

            @Override
            public String next() {
                return head.hasNext() ? head.next() : rest.next();
            }
        };
    }

    /**
     * The table {@code text} holds, with the selection of {@code options}: the rows its filter matches
     * ({@code RowFilter.matches}), then its first {@code limit} rows, then its projection's columns in that order. The
     * text is already in memory, so the caps of {@code options} bound the parsed result. The schema is inferred from
     * the records kept: without a filter, a limit keeps only the keys of the records it keeps;
     * with one, every record is read to filter it, so the schema is every record's.
     *
     * @param text    the JSON or JSON Lines text
     * @param options the filter, projection, limit and caps
     * @return the table, empty with no columns when there are no records, or the failure: INVALID, before the text
     * is parsed, for options that fail {@link JSONOptions#check}, and INVALID for a filtered or projected
     * column the records lack
     */
    public Result<Table, ErrorDetails> read(final String text, final ScanOptions options) {
        final var checked = this.options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        if (options.maxBytes() != null && text.length() > options.maxBytes()) {
            return Result.fail(Kind.LIMIT, "JSON exceeds maxBytes=" + options.maxBytes()
                    + "; pass ScanOptions.builder().maxBytes(null) to allow it");
        }
        // The layout is read from the content, as DuckDB's format = auto reads it.
        final var found = new Lists(records, this.options);
        final var parsed = text.isBlank() ? Result.<Void, ErrorDetails>ok(null) : lined(text) ? lines(text, found)
                : text.stripLeading().startsWith("{") ? objects(text, found) : document(text, found);
        if (!parsed.ok()) {
            return parsed.cast();
        }
        if (options.maxRows() != null && found.rows() > options.maxRows()) {
            return Result.fail(Kind.LIMIT, "JSON exceeds maxRows=" + options.maxRows() + "; pass "
                    + "ScanOptions.builder().maxRows(null) to allow it or use batches for bounded-memory streaming");
        }
        if (options.filter() == null) {
            return table(found, options);
        }
        // The filter reads columns the projection may drop and comes before the limit, so the records are read
        // whole, then filtered, then limited and projected as an unfiltered read is.
        final var whole = table(found, new ScanOptions(options.maxRows(), options.maxBytes(), null, null, null));
        if (!(whole instanceof Ok<Table, ErrorDetails>(var table))) {
            return whole;
        }
        final var filter = new ScanOptions(null, null, null, options.filter(), null);
        final var known = Selection.check(table.schema(), filter);
        if (!known.ok()) {
            return known.cast();
        }
        return selected(table.where(options.filter()::matches), options);
    }

    /**
     * The table the text read from {@code stream} holds, selected as {@link #read(String, ScanOptions)} selects. The
     * whole text is held, so {@code maxBytes} is checked as it accumulates, and an unbounded body cannot exhaust
     * memory. The caller owns and closes the stream. One leading
     * UTF-8 byte-order mark is dropped, as the file reads drop it.
     *
     * @param stream  the bytes, in the options' encoding
     * @param options the filter, projection, limit and caps
     * @return the table, or an Err of kind IO when the stream fails, CORRUPT for bytes the encoding does not decode,
     * or as {@link #read(String, ScanOptions)} fails
     */
    public Result<Table, ErrorDetails> read(final InputStream stream, final ScanOptions options) {
        final var checked = this.options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        final var charset = Encodings.resolve(this.options.encoding());
        if (!(charset instanceof Ok<Charset, ErrorDetails>(var encoding))) {
            return charset.cast();
        }
        final var decoder = encoding.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT);
        final var text = new StringBuilder();
        final var buffer = new char[8192];
        // Not closed: closing the reader would close the caller's stream, which the caller owns;
        // the reader holds nothing else.
        final var reader = new InputStreamReader(stream, decoder);
        try {
            for (var read = reader.read(buffer); read >= 0; read = reader.read(buffer)) {
                text.append(buffer, 0, read);
                if (options.maxBytes() != null && text.length() > options.maxBytes()) {
                    return Result.fail(Kind.LIMIT, "JSON stream exceeds maxBytes=" + options.maxBytes()
                            + "; pass ScanOptions.builder().maxBytes(null) to allow it or use batches for "
                            + "bounded-memory streaming");
                }
            }
        } catch (final CharacterCodingException error) {
            return Result.fail(Kind.CORRUPT, "JSON text is not valid " + encoding.name(), error);
        } catch (final IOException error) {
            return Result.err(ErrorDetails.of(error, Kind.IO));
        }
        // A leading UTF-8 byte-order mark is not text, as the file reads drop it.
        if (encoding.equals(StandardCharsets.UTF_8) && !text.isEmpty() && text.charAt(0) == '\uFEFF') {
            text.deleteCharAt(0);
        }
        return read(text.toString(), options);
    }

    /**
     * The table in the JSON or JSON Lines file at {@code location}. With a row or byte cap the file is streamed in
     * batches and the read stops at the cap, so a large file or array is never held whole, and the schema comes from
     * a leading sample; with both caps null the whole text is read and the schema inferred from every record.
     *
     * @param storage  where the file is
     * @param location the file, of any name: its layout is read from its content
     * @param options  the filter, projection, limit and caps
     * @return the table, or an Err of kind MISSING for an absent file, or as {@link #read(String, ScanOptions)} fails
     */
    public Result<Table, ErrorDetails> read(final Storage storage, final Location location,
            final ScanOptions options) {
        final var checked = this.options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        if (options.maxRows() == null && options.maxBytes() == null) {
            final var charset = Encodings.resolve(this.options.encoding());
            if (!(charset instanceof Ok<Charset, ErrorDetails>(var encoding))) {
                return charset.cast();
            }
            final var opened = storage.open(location);
            if (!(opened instanceof Ok<Input, ErrorDetails>(var input))) {
                return opened.cast();
            }
            final var text = new StringBuilder();
            try (input; var chunks = input.stream()) {
                final var decoder = new Decoder(chunks.iterator(), encoding);
                decoder.forEachRemaining(text::append);
                final var failed = decoder.lines(Collections.<Result<String, ErrorDetails>>emptyIterator());
                if (failed.hasNext()) {
                    return failed.next().cast();
                }
            }
            return read(text.toString(), options);
        }
        // A filter reads columns the projection may drop and comes before the limit: whole batches are read and
        // filtered, then the rows kept are limited and projected.
        final var filtered = options.filter() != null;
        final var streamed = filtered ? new ScanOptions(options.maxRows(), options.maxBytes(), null, null, null)
                : options;
        final var tables = new ArrayList<Table>();
        var rows = 0L;
        var bytes = 0L;
        try (var batches = batches(storage, location, SIZE, streamed, null)) {
            for (final var iterator = batches.iterator(); iterator.hasNext();) {
                final var batch = iterator.next();
                if (!(batch instanceof Ok<Table, ErrorDetails>(var read))) {
                    return batch;
                }
                if (filtered && tables.isEmpty()) {
                    final var known = Selection.check(read.schema(), new ScanOptions(null, null, null,
                            options.filter(), null));
                    if (!known.ok()) {
                        return known.cast();
                    }
                }
                final var table = filtered ? read.where(options.filter()::matches) : read;
                rows += table.size();
                bytes += table.memory();
                if (Limits.over(bytes, options.maxBytes())) {
                    return Result.fail(Kind.LIMIT, "JSON exceeds maxBytes=" + options.maxBytes() + "; pass "
                            + "ScanOptions.builder().maxBytes(null) to allow it or use batches for "
                            + "bounded-memory streaming");
                }
                if (options.maxRows() != null && rows > options.maxRows()) {
                    return Result.fail(Kind.LIMIT, "JSON exceeds maxRows=" + options.maxRows() + "; pass maxRows: "
                            + "null to allow it or use batches for bounded-memory streaming");
                }
                tables.add(table);
            }
        }
        if (tables.isEmpty()) {
            return Result.ok(Table.empty("json_data", new Schema(List.of())));
        }
        final var joined = Table.concat(tables);
        return filtered ? joined.then(table -> selected(table, options)) : joined;
    }

    /**
     * The JSON or JSON Lines file at {@code location} as tables of up to {@code size} rows, holding one batch in
     * memory: one object per line, the elements of one top-level array, or objects one after another, read one at a
     * time. The layout is read from the content ({@link #layout}). The schema comes from
     * {@code schema} when given, which records are then conformed to (unknown fields dropped, missing ones null), and
     * otherwise from a leading sample, after which a record with a new field is CORRUPT. The projection is pushed
     * down. The caps of {@code options} are not applied. The stream holds the open file until it ends or fails, or is
     * closed: close it. A size below 1 is an Err of kind INVALID, the stream's only element.
     *
     * @param storage  where the file is
     * @param location the file, of any name: its layout is read from its content
     * @param size     the most rows in a batch
     * @param options  the projection and limit
     * @param schema   the schema to pin; null to infer one from a leading sample
     * @return the batches (none for a file with no records); a failure ends the stream with an Err, options that fail
     * {@link JSONOptions#check} are its only element, and {@code expand} is an Err of kind UNSUPPORTED
     */
    public Stream<Result<Table, ErrorDetails>> batches(final Storage storage, final Location location, final int size,
            final ScanOptions options, final Schema schema) {
        final var sized = Limits.batch(size);
        if (!sized.ok()) {
            return Stream.of(sized.cast());
        }
        final var checked = this.options.check();
        if (!checked.ok()) {
            return Stream.of(checked.cast());
        }
        if (this.options.expand()) {
            return Stream.of(Result.fail(Kind.UNSUPPORTED, "expand is not supported by batches"));
        }
        final var charset = Encodings.resolve(this.options.encoding());
        if (!(charset instanceof Ok<Charset, ErrorDetails>(var encoding))) {
            return Stream.of(charset.cast());
        }
        final var opened = storage.open(location);
        if (!(opened instanceof Ok<Input, ErrorDetails>(var input))) {
            return Stream.of(opened.cast());
        }
        final var chunks = input.stream();
        final var decoder = new Decoder(chunks.iterator(), encoding);
        final var seen = new ArrayList<String>();
        final var lined = layout(decoder, seen, this.options.maxRecordBytes());
        final var text = replay(seen, decoder);
        final var max = this.options.maxRecordBytes();
        // One object per line, each line capped at the record size, or the elements of an array read one at a time.
        final var raw = lined ? decoder.lines(Lines.capped(StreamSupport.stream(Spliterators.spliteratorUnknownSize(
                text, Spliterator.ORDERED), false), max, "JSON line").iterator())
                : decoder.lines(new Elements(text, max));
        final IntFunction<String> where = lined ? number -> "on line " + number
                : number -> "at array element " + number;
        // The file is closed when the batches end or fail, or the stream is closed, whichever is first.
        final var batches = Ending.of(new Batches(this.options, location, records, raw, where, lined, size,
                options.projection(), schema, options.limit()), () -> {
                    chunks.close();
                    input.close();
                });
        return StreamSupport.stream(Spliterators.spliteratorUnknownSize(batches, Spliterator.ORDERED), false)
                .onClose(batches::release);
    }

    /**
     * The records of JSON Lines {@code text} into {@code found}: one object per non-blank line.
     */
    private Result<Void, ErrorDetails> lines(final String text, final Lists found) {
        final var lines = text.split("\n", -1);
        for (var i = 0; i < lines.length; i++) {
            final var line = lines[i].strip();
            if (line.isEmpty()) {
                continue;
            }
            final var record = records.decode(line, "on line " + (i + 1), found);
            if (!record.ok()) {
                return record.cast();
            }
        }
        return Result.ok(null);
    }

    /**
     * The records of objects one after another into {@code found}, a pretty-printed object among them.
     */
    private Result<Void, ErrorDetails> objects(final String text, final Lists found) {
        final var elements = new Elements(List.of(text).iterator(), options.maxRecordBytes());
        var index = 0;
        while (elements.hasNext()) {
            final var element = elements.next();
            if (!(element instanceof Ok<String, ErrorDetails>(var object))) {
                return element.cast();
            }
            final var record = records.decode(object, "at object " + ++index, found);
            if (!record.ok()) {
                return record.cast();
            }
        }
        return Result.ok(null);
    }

    /**
     * The records of a JSON document into {@code found}: an array of objects, or one object, each object given to
     * {@code found} as the parser reads it, unless the text could hold an unpaired surrogate or the read expands
     * arrays (then the document is decoded whole and each record added).
     */
    private Result<Void, ErrorDetails> document(final String text, final Lists found) {
        final var whole = found.expands() || Records.surrogates(text);
        final var parsed = whole ? JSON.parse(text, true, true) : JSON.parse(text, true, true, found, true);
        if (!(parsed instanceof Ok<Object, ErrorDetails>(var raw))) {
            return Result.fail(Kind.CORRUPT, "Invalid JSON: " + parsed.error().message());
        }
        final var decoded = whole ? Records.paired(text, raw) : parsed;
        if (!(decoded instanceof Ok<Object, ErrorDetails>(var value))) {
            return decoded.cast();
        }
        if (value instanceof List<?> elements) {
            // Each element checked here, so a non-object element is named and strict(false) skips it.
            for (var i = 0; i < elements.size(); i++) {
                if (elements.get(i) == found) {
                    continue;
                }
                final var record = records.object(elements.get(i), "at array element " + i);
                if (!(record instanceof Ok<Map<String, Object>, ErrorDetails>(var object))) {
                    return record.cast();
                }
                if (object != null) {
                    found.add(object);
                }
            }
            return Result.ok(null);
        }
        if (value == found) {
            return Result.ok(null);
        }
        if (value instanceof Map<?, ?>) {
            return records.object(value, "").map(object -> {
                found.add(object);
                return null;
            });
        }
        return Result.fail(Kind.CORRUPT, "JSON must be an object or array of objects");
    }

    /**
     * The table of {@code found}, all held: flattened, expanded, limited, inferred from every record (a leading
     * sample would drop a field that first appears later), each nested value in its column's form, and projected.
     */
    private Result<Table, ErrorDetails> table(final Lists found, final ScanOptions options) {
        if (found.rows() == 0) {
            return Result.ok(Table.empty("json_data", new Schema(List.of())));
        }
        if (found.failure() != null) {
            return Result.err(found.failure());
        }
        final Map<String, List<Object>> columns;
        final int rows;
        if (this.options.expand()) {
            final var expanded = Records.expand(found.records(), options.maxRows());
            if (!(expanded instanceof Ok<List<Map<String, Object>>, ErrorDetails>(var value))) {
                return expanded.cast();
            }
            rows = options.limit() == null ? value.size() : Math.min(value.size(), options.limit());
            columns = Columns.lists(value.subList(0, rows));
        } else {
            rows = options.limit() == null ? found.rows() : Math.min(found.rows(), options.limit());
            columns = found.values(rows);
        }
        final var inferred = this.options.infer() ? Records.infer(columns, this.options.maxColumns())
                : Result.<Schema, ErrorDetails>ok(Records.strings(columns));
        if (!(inferred instanceof Ok<Schema, ErrorDetails>(var schema))) {
            return inferred.cast();
        }
        Records.moments(columns, schema);
        final var failure = Records.conform(columns, schema);
        if (failure != null) {
            return failure;
        }
        // The schema was inferred from these records, so a value it widens (a field mixing 1 and "a" is a string) is
        // coerced, not rejected.
        final var table = Records.table(columns, rows, schema, false);
        if (!(table instanceof Ok<Table, ErrorDetails>(var whole)) || options.projection() == null) {
            return table;
        }
        final Result<Table, ErrorDetails> unknown = Records.unknown(schema, options.projection());
        return unknown != null ? unknown : whole.select(options.projection());
    }
}

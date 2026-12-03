package com.libdbm.bigdata.format.csv;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Encodings;
import com.libdbm.bigdata.core.internal.Ending;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.util.Decoder;
import com.libdbm.bigdata.util.Lines;
import com.libdbm.bigdata.util.Lines.Line;

import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * Reads CSV into tables: from text eagerly, and (with a storage location) eagerly
 * or in bounded-memory batches. Every path runs the same pipeline, so the header, the inferred schema and the values
 * agree. A failure is an Err: CORRUPT for malformed CSV or a value that does not parse as its column type, LIMIT past
 * a cap, and INVALID for an unknown selected or filtered column, and, before anything is read, for options that fail
 * {@link CSVOptions#check}.
 */
public final class CSVReader {

    private static final int SIZE = 10_000;

    private final CSVOptions options;

    /**
     * A reader with {@code options}, which each entry point checks with {@link CSVOptions#check}.
     *
     * @param options how to read
     */
    public CSVReader(final CSVOptions options) {
        this.options = options;
    }

    /**
     * The batches as one table, failing with LIMIT past the caps.
     */
    private static Result<Table, ErrorDetails> collect(final Iterator<Result<Table, ErrorDetails>> batches,
            final ScanOptions options) {
        final var tables = new ArrayList<Table>();
        var rows = 0L;
        var bytes = 0L;
        while (batches.hasNext()) {
            final var batch = batches.next();
            if (!(batch instanceof Ok<Table, ErrorDetails>(var table))) {
                return batch;
            }
            rows += table.size();
            bytes += table.memory();
            final var capped = Limits.enforce(rows, bytes, options.maxRows(), options.maxBytes(), "CSV");
            if (!capped.ok()) {
                return capped.cast();
            }
            tables.add(table);
        }
        if (tables.isEmpty()) {
            return Result.ok(Table.empty("csv", new Schema(List.of())));
        }
        return Table.concat(tables);
    }

    /**
     * The table {@code text} holds. The text is already in memory, so the caps of {@code options} bound the parsed
     * result.
     *
     * @param text    the CSV text
     * @param options the columns, filter, limit and caps
     * @return the table, empty with no columns for empty text, or the failure: INVALID, before the text is parsed,
     * for options that fail {@link CSVOptions#check}
     */
    public Result<Table, ErrorDetails> read(final String text, final ScanOptions options) {
        final var checked = this.options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        if (text.isEmpty()) {
            return Result.ok(Table.empty("csv_data", new Schema(List.of())));
        }
        if (options.maxBytes() != null && text.length() > options.maxBytes()) {
            return Result.fail(Kind.LIMIT, "CSV exceeds maxBytes=" + options.maxBytes()
                    + "; pass ScanOptions.builder().maxBytes(null) to allow it");
        }
        final Iterator<Result<Line, ErrorDetails>> lines = this.options.terminator().equals("\n")
                ? Lines.split(Stream.of(text), this.options.maxRecordBytes(), "CSV record").iterator()
                : custom(text);
        return collect(batches(lines, SIZE, options), options);
    }

    /**
     * The table in the CSV file at {@code location}. The default line terminator streams the file, so the caps stop
     * a large one before it is all read; a custom terminator needs the whole text, so its size is checked against
     * {@code maxBytes} first.
     *
     * @param storage  where the file is
     * @param location the file
     * @param options  the columns, filter, limit and caps
     * @return the table, or an Err of kind MISSING for an absent file, LIMIT for a file past {@code maxFileBytes},
     * CORRUPT for text the encoding does not decode, INVALID for an unknown encoding or, before the file is
     * opened, for options that fail {@link CSVOptions#check}, or as {@link #read(String, ScanOptions)} fails
     */
    public Result<Table, ErrorDetails> read(final Storage storage, final Location location,
            final ScanOptions options) {
        final var checked = this.options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        final var charset = Encodings.resolve(this.options.encoding());
        if (!(charset instanceof Ok<Charset, ErrorDetails>(var encoding))) {
            return charset.cast();
        }
        final var opened = storage.open(location);
        if (!(opened instanceof Ok<Input, ErrorDetails>(var input))) {
            return opened.cast();
        }
        try (input) {
            final var cap = this.options.maxFileBytes();
            if (cap != null && input.length() > cap) {
                return Result.fail(Kind.LIMIT, "CSV file is " + input.length() + " bytes, exceeding maxFileBytes ("
                        + cap + "); use batches for streaming");
            }
            if (this.options.terminator().equals("\n")) {
                try (var chunks = input.stream()) {
                    return collect(batches(lines(chunks.iterator(), encoding), SIZE, options), options);
                }
            }
            if (options.maxBytes() != null && input.length() > options.maxBytes()) {
                return Result.fail(Kind.LIMIT, "CSV file is " + input.length() + " bytes, exceeding maxBytes="
                        + options.maxBytes() + "; pass ScanOptions.builder().maxBytes(null) to allow it, or use the "
                        + "default \"\\n\" terminator for bounded-memory streaming");
            }
            if (input.length() > Limits.ARRAY) {
                return Result.fail(Kind.LIMIT, "CSV file is " + input.length() + " bytes, past the " + Limits.ARRAY
                        + " one read can hold; use the default \"\\n\" terminator for bounded-memory streaming");
            }
            final var bytes = input.read(0, (int) input.length());
            if (!(bytes instanceof Ok<byte[], ErrorDetails>(var content))) {
                return bytes.cast();
            }
            final var text = new Decoder(List.<Result<byte[], ErrorDetails>>of(Result.ok(content)).iterator(),
                    encoding);
            final var whole = new StringBuilder();
            text.forEachRemaining(whole::append);
            final var failed = text.lines(Collections.emptyIterator());
            if (failed.hasNext()) {
                return failed.next().cast();
            }
            return collect(batches(custom(whole.toString()), SIZE, options), options);
        }
    }

    /**
     * The CSV file at {@code location} as tables of up to {@code size} rows, holding one batch in memory at a time.
     * The schema is fixed before the first batch, from the explicit schema or a leading sample, and every batch has
     * it; an inferred integer column is int64, so a later batch cannot overflow it. The caps of {@code options} are
     * not applied: a stream is bounded by what its consumer keeps. The stream holds the open file until it ends or
     * fails, or is closed: close it. A size below 1 is an Err of kind INVALID, the stream's only element.
     *
     * @param storage  where the file is
     * @param location the file
     * @param size     the most rows in a batch
     * @param options  the columns, filter and limit
     * @return the batches (one empty table when no row matches); a failure, reported as {@link #read(Storage,
     * Location, ScanOptions)} reports it, ends the stream with an Err, options that fail
     * {@link CSVOptions#check} are its only element, and a custom line terminator is an Err of kind
     * UNSUPPORTED
     */
    public Stream<Result<Table, ErrorDetails>> batches(final Storage storage, final Location location, final int size,
            final ScanOptions options) {
        final var sized = Limits.batch(size);
        if (!sized.ok()) {
            return Stream.of(sized.cast());
        }
        final var checked = this.options.check();
        if (!checked.ok()) {
            return Stream.of(checked.cast());
        }
        if (!this.options.terminator().equals("\n")) {
            return Stream.of(Result.fail(Kind.UNSUPPORTED, "batches supports only the default line terminator; use "
                    + "read for a custom terminator"));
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
        // The file is closed when the batches end or fail, or the stream is closed, whichever is first.
        final var batches = Ending.of(batches(lines(chunks.iterator(), encoding), size, options), () -> {
            chunks.close();
            input.close();
        });
        return StreamSupport.stream(Spliterators.spliteratorUnknownSize(batches, Spliterator.ORDERED), false)
                .onClose(batches::release);
    }

    /**
     * The lines of a file's byte {@code chunks}, decoded with {@code charset}, each bounded by the record cap.
     */
    private Iterator<Result<Line, ErrorDetails>> lines(final Iterator<Result<byte[], ErrorDetails>> chunks,
            final Charset charset) {
        final var decoder = new Decoder(chunks, charset);
        final var text = StreamSupport.stream(Spliterators.spliteratorUnknownSize(decoder, Spliterator.ORDERED),
                false);
        return decoder.lines(Lines.split(text, options.maxRecordBytes(), "CSV record").iterator());
    }

    /**
     * {@code text} split on the custom line terminator.
     */
    private Iterator<Result<Line, ErrorDetails>> custom(final String text) {
        final var end = options.terminator();
        final var parts = text.split(Pattern.quote(end), -1);
        // A terminator closes the line before it: the empty text after the last one is no line (in a one-column
        // file it would read as a NULL row).
        final var count = parts.length > 1 && parts[parts.length - 1].isEmpty() ? parts.length - 1 : parts.length;
        final var lines = new ArrayList<Result<Line, ErrorDetails>>(count);
        for (var i = 0; i < count; i++) {
            lines.add(Result.ok(new Line(parts[i], i < count - 1 ? end : "")));
        }
        return lines.iterator();
    }

    private Batches batches(final Iterator<Result<Line, ErrorDetails>> lines, final int size,
            final ScanOptions selection) {
        final var parser = new Parser(options);
        return new Batches(options, new Records(lines, parser, options.maxRecordBytes()), parser, size,
                selection.filter(), selection.projection(), selection.limit());
    }
}

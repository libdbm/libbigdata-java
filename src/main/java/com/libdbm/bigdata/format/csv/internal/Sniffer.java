package com.libdbm.bigdata.format.csv.internal;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Encodings;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.csv.CSVReader;
import com.libdbm.bigdata.format.csv.Dialect;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.io.ByteArrayOutputStream;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.function.Supplier;

/**
 * Detects a CSV dialect from a sample, following DuckDB 1.5.5's sniffer ({@code dialect_detection.cpp}) in a
 * simpler form, as Dart 4.0.0's does: each candidate parses the sample, and the best has the most rows of one field
 * count, then the most columns, then the earliest; one that quotes is preferred to one that does not, as DuckDB
 * prefers it. Where DuckDB skips leading rows of another count as notes, this refuses the candidate, so no row is
 * dropped.
 */
public final class Sniffer {

    /**
     * A check that never fails, for a caller with no deadline.
     */
    public static final Supplier<Result<Void, ErrorDetails>> NONE = () -> Result.ok(null);

    /**
     * The most bytes a sample holds, 8 MiB, whichever of it and the record count ends first.
     */
    public static final int LIMIT = 8 << 20;

    private static final int CHUNK = 1 << 16;

    /**
     * The delimiters tried, in DuckDB's order.
     */
    public static final List<String> DELIMITERS = List.of(",", "|", ";", "\t");

    /**
     * The quote and escape pairs tried, in DuckDB's order: RFC 4180, a backslash escape with each quote, and no quote.
     */
    public static final List<Quoting> PAIRS = List.of(new Quoting("\"", "\""), new Quoting("\"", "\\"),
            new Quoting("'", "\\"), new Quoting("", ""));

    private final CSVOptions options;
    private final Dialect hints;
    private final Supplier<Result<Void, ErrorDetails>> check;

    /**
     * A sniffer.
     *
     * @param options the options the sample is read under: its {@link CSVOptions#sample} records at most,
     *                {@link CSVOptions#skipRows}, {@link CSVOptions#comment}, {@link CSVOptions#ragged}, and the caps
     *                {@link CSVOptions#maxRecordBytes} and {@link CSVOptions#maxColumns}
     * @param hints   the dimensions the caller fixes, which are not detected
     * @param check   called once before each candidate parses the sample: the query's deadline when SQL sniffs
     */
    public Sniffer(final CSVOptions options, final Dialect hints, final Supplier<Result<Void, ErrorDetails>> check) {
        this.options = options;
        this.hints = hints;
        this.check = check;
    }

    /**
     * The options the file at {@code location} reads with, as {@link CSVReader#sniff} gives them: its sample is at
     * most {@link #LIMIT} bytes and {@link CSVOptions#sample} records after {@link CSVOptions#skipRows}, read a chunk
     * at a time and no further, its partial last record left out when the file is longer, a byte order mark dropped; and
     * {@code check} is called once per candidate.
     *
     * @param storage  where the file is
     * @param location the file
     * @param options  the options to read it with, kept but for the dialect and header
     * @param hints    the dimensions the caller fixes
     * @param check    called once per candidate
     * @return the options, or an Err: INVALID for options that fail {@link CSVOptions#check} or an unknown
     * encoding, MISSING for no file, LIMIT for a record past the caps, or the check's
     */
    public static Result<CSVOptions, ErrorDetails> detect(final Storage storage, final Location location,
            final CSVOptions options, final Dialect hints, final Supplier<Result<Void, ErrorDetails>> check) {
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        final var resolved = Encodings.resolve(options.encoding());
        if (!(resolved instanceof Ok<Charset, ErrorDetails>(var charset))) {
            return resolved.cast();
        }
        final var opened = storage.open(location);
        if (!(opened instanceof Ok<Input, ErrorDetails>(var input))) {
            return opened.cast();
        }
        final var buffer = new ByteArrayOutputStream();
        final boolean whole;
        try (input) {
            // Read a chunk at a time, and no further than the sample needs: its records, the rows skipped and the
            // header, counted by line endings.
            final var length = Math.min(input.length(), LIMIT);
            final var wanted = (long) options.sample() + options.skipRows() + 1;
            var feeds = 0L;
            var returns = 0L;
            while (buffer.size() < length && Math.max(feeds, returns) < wanted) {
                final var read = input.read(buffer.size(), (int) Math.min(CHUNK, length - buffer.size()));
                if (!(read instanceof Ok<byte[], ErrorDetails>(var chunk))) {
                    return read.cast();
                }
                if (chunk.length == 0) {
                    break;
                }
                for (final var value : chunk) {
                    if (value == '\n') {
                        feeds++;
                    } else if (value == '\r') {
                        returns++;
                    }
                }
                buffer.write(chunk, 0, chunk.length);
            }
            whole = buffer.size() >= input.length();
        }
        // A sample that is not the whole file leaves its partial last record out, so a character cut at its end
        // takes no part.
        final var decoded = buffer.toString(charset);
        final var text = decoded.startsWith("\uFEFF") ? decoded.substring(1) : decoded;
        final var sniffer = new Sniffer(options, hints, check);
        return sniffer.sniff(text, whole).then(dialect -> sniffer.header(text, dialect, whole)
                .map(header -> sniffer.apply(dialect, header)));
    }

    /**
     * The dialect of {@code sample}, the start of a file. Fewer than two complete records give the defaults: {@code ,}
     * and {@code "}.
     *
     * @param sample the text
     * @param whole  whether it is the whole file, so its last line is complete without a line ending
     * @return the dialect, or an Err of kind LIMIT for a record past {@link CSVOptions#maxRecordBytes} or
     * {@link CSVOptions#maxColumns}, or the check's
     */
    public Result<Sniffed, ErrorDetails> sniff(final String sample, final boolean whole) {
        Best best = null;
        var enough = false;
        for (final var pair : PAIRS) {
            if (hints.quote() != null && !hints.quote().equals(pair.quote())
                    || hints.escape() != null && !hints.escape().equals(pair.escape())) {
                continue;
            }
            for (final var delimiter : DELIMITERS) {
                if (hints.delimiter() != null && !hints.delimiter().equals(delimiter)) {
                    continue;
                }
                final var checked = check.get();
                if (!checked.ok()) {
                    return checked.cast();
                }
                final var parsed = parse(sample, delimiter, pair.quote(), pair.escape(), whole);
                if (!(parsed instanceof Ok<Parse, ErrorDetails>(var parse))) {
                    return parsed.cast();
                }
                if (parse == null) {
                    continue;
                }
                // The rows skipRows passes over take no part.
                final var counts = parse.counts().subList(Math.min(options.skipRows(), parse.counts().size()),
                        parse.counts().size());
                if (counts.size() >= 2) {
                    enough = true;
                }
                // With ragged rows every row pads to the widest, as DuckDB pads them; otherwise a row wider than the
                // most common count refuses the candidate.
                final var mode = options.ragged()
                        ? new Mode(counts.stream().mapToInt(Integer::intValue).max().orElse(0), counts.size())
                        : mode(counts);
                if (counts.stream().anyMatch(count -> count > mode.columns())) {
                    continue;
                }
                // A candidate that quotes comes first, so a line break inside quotes does not make more rows for
                // another; then the most rows, then the most columns.
                if (best == null || parse.quoted() && !best.quoted() || parse.quoted() == best.quoted()
                        && (mode.rows() > best.rows() || mode.rows() == best.rows()
                                && mode.columns() > best.columns())) {
                    best = new Best(new Sniffed(delimiter, pair.quote(), parse.escaped() ? pair.escape()
                            : pair.quote()), mode.rows(), mode.columns(), parse.quoted());
                }
            }
        }
        if (!enough || best == null) {
            return Result.ok(new Sniffed(hints.delimiter() != null ? hints.delimiter() : ",",
                    hints.quote() != null ? hints.quote() : "\"",
                    hints.escape() != null ? hints.escape() : hints.quote() != null ? hints.quote() : "\""));
        }
        // A sample that never quotes reads with no quote, as DuckDB detects it, unless the caller fixed one.
        if (!best.quoted() && hints.quote() == null) {
            return Result.ok(new Sniffed(best.dialect().delimiter(), "", hints.escape() != null ? hints.escape()
                    : ""));
        }
        return Result.ok(best.dialect());
    }

    /**
     * The options {@code dialect} reads with: the options with its delimiter, quote and escape, and {@code header}
     * when given. The terminator is kept; the reader ends a line at any of {@code \n}, {@code \r\n} and {@code \r}.
     *
     * @param dialect the dialect
     * @param header  whether the first record names the columns; null to keep the options'
     * @return the options
     */
    public CSVOptions apply(final Sniffed dialect, final Boolean header) {
        final var builder = options.toBuilder().delimiter(dialect.delimiter()).quote(dialect.quote())
                .escape(dialect.escape());
        if (header != null) {
            builder.header(header);
        }
        return builder.build();
    }

    /**
     * Whether the first record of {@code sample} (after {@link CSVOptions#skipRows}) is a header under
     * {@code dialect}, as DuckDB 1.5.5 decides it ({@code header_detection.cpp}): the column types are inferred from
     * the records after it, as the reader infers them; when every column is text it is a header, and otherwise it is
     * one when a cell of it does not read as its column's type. One record is a header when every cell of it reads
     * as text, as DuckDB reads it; none gives a header. A fixed
     * {@link Dialect#header} is not detected.
     *
     * @param sample  the text
     * @param dialect its dialect
     * @param whole   whether it is the whole file
     * @return whether it has a header, or an Err as {@link #sniff} fails
     */
    public Result<Boolean, ErrorDetails> header(final String sample, final Sniffed dialect, final boolean whole) {
        if (hints.header() != null) {
            return Result.ok(hints.header());
        }
        final var parsed = parse(sample, dialect.delimiter(), dialect.quote(), dialect.escape(), whole);
        if (!(parsed instanceof Ok<Parse, ErrorDetails>(var parse))) {
            return parsed.cast();
        }
        final var spans = parse == null ? List.<Span>of()
                : parse.spans().subList(Math.min(options.skipRows(), parse.spans().size()), parse.spans().size());
        if (spans.isEmpty()) {
            return Result.ok(true);
        }
        final var base = apply(dialect, false).toBuilder().skipRows(0).comment(null).names(null).schema(null)
                .ragged(true).build();
        // One record is a header when every cell of it is text, as DuckDB reads it; more are typed by the rest.
        final var typed = spans.size() < 2 ? spans.getFirst() : new Span(spans.get(1).start(), spans.getLast().end());
        final var rest = new CSVReader(base).read(sample.substring(typed.start(), typed.end()),
                ScanOptions.defaults());
        if (!(rest instanceof Ok<Table, ErrorDetails>(var table))) {
            return Result.ok(true);
        }
        final var schema = table.schema();
        if (schema.fields().stream().allMatch(field -> field.type() == DataType.STRING)) {
            return Result.ok(true);
        }
        if (spans.size() < 2) {
            return Result.ok(false);
        }
        final var first = new CSVReader(base.toBuilder().schema(schema).strict(true).build()).read(
                sample.substring(spans.getFirst().start(), spans.getFirst().end()), ScanOptions.defaults());
        return Result.ok(!first.ok());
    }

    /**
     * The field count most rows of {@code counts} have, the larger on a tie, and how many have it.
     */
    private static Mode mode(final List<Integer> counts) {
        final var tally = new HashMap<Integer, Integer>();
        for (final var count : counts) {
            tally.merge(count, 1, Integer::sum);
        }
        var columns = 0;
        var rows = 0;
        for (final var entry : tally.entrySet()) {
            if (entry.getValue() > rows || entry.getValue() == rows && entry.getKey() > columns) {
                columns = entry.getKey();
                rows = entry.getValue();
            }
        }
        return new Mode(columns, rows);
    }

    /**
     * The field count of each complete record of {@code sample} under one candidate, up to
     * {@link CSVOptions#sample} records; null when the candidate cannot parse it: a quoted field followed by other
     * text, or, in a {@code whole} file, a quote never closed. A blank line and a {@link CSVOptions#comment} line are
     * no record. A record past {@link CSVOptions#maxRecordBytes} or {@link CSVOptions#maxColumns} is LIMIT.
     */
    private Result<Parse, ErrorDetails> parse(final String sample, final String delimiter, final String quote,
            final String escape, final boolean whole) {
        final var counts = new ArrayList<Integer>();
        final var spans = new ArrayList<Span>();
        final var comment = options.comment();
        final var most = options.sample();
        final var separator = delimiter.charAt(0);
        // An empty quote or escape is none: -1 matches no character.
        final int mark = quote.isEmpty() ? -1 : quote.charAt(0);
        final int escaper = escape.isEmpty() ? -1 : escape.charAt(0);
        var quoted = false;
        var escaped = false;
        var fields = 1;
        var start = 0; // where the record starts
        var fresh = true; // at the start of a field
        var inside = false; // inside a quoted field
        var closed = false; // just after a quoted field's closing quote
        var blank = true; // the record holds nothing yet
        var index = 0;
        final var length = sample.length();
        while (index < length && counts.size() < most) {
            final var character = sample.charAt(index);
            if (index - start > options.maxRecordBytes()) {
                return Result.fail(Kind.LIMIT, "CSV record past maxRecordBytes (" + options.maxRecordBytes()
                        + ") while sniffing the dialect");
            }
            if (inside) {
                if (character == escaper && escaper != mark) {
                    escaped = true;
                    index += 2;
                    continue;
                }
                if (character == mark) {
                    if (escaper == mark && index + 1 < length && sample.charAt(index + 1) == mark) {
                        index += 2;
                        continue;
                    }
                    inside = false;
                    closed = true;
                }
                index++;
                continue;
            }
            if (character == '\n' || character == '\r') {
                if (!blank && (comment == null || !sample.startsWith(comment, start))) {
                    counts.add(fields);
                    spans.add(new Span(start, index));
                }
                if (character == '\r' && index + 1 < length && sample.charAt(index + 1) == '\n') {
                    index++;
                }
                index++;
                start = index;
                fields = 1;
                fresh = true;
                closed = false;
                blank = true;
                continue;
            }
            blank = false;
            if (character == separator) {
                if (++fields > options.maxColumns()) {
                    return Result.fail(Kind.LIMIT, "CSV record past maxColumns (" + options.maxColumns()
                            + ") while sniffing the dialect");
                }
                fresh = true;
                closed = false;
            } else if (closed) {
                return Result.ok(null);
            } else if (fresh && character == mark) {
                inside = true;
                quoted = true;
                fresh = false;
            } else {
                fresh = false;
            }
            index++;
        }
        // The last record counts when the file ends it.
        if (whole && index >= length && counts.size() < most) {
            if (inside) {
                return Result.ok(null);
            }
            if (!blank && (comment == null || !sample.startsWith(comment, start))) {
                counts.add(fields);
                spans.add(new Span(start, length));
            }
        }
        return Result.ok(new Parse(counts, spans, quoted, escaped));
    }

    /**
     * A quote and escape pair a candidate tries; empty for none.
     *
     * @param quote  the quote
     * @param escape the escape
     */
    public record Quoting(String quote, String escape) {
    }

    /**
     * A dialect the sniffer detects. An empty quote is none, as DuckDB's {@code sniff_csv} shows it; an escape equal
     * to the quote doubles it, as RFC 4180 does.
     *
     * @param delimiter the delimiter
     * @param quote     the quote, empty for none
     * @param escape    the escape, empty for none
     */
    public record Sniffed(String delimiter, String quote, String escape) {
    }

    private record Mode(int columns, int rows) {
    }

    private record Best(Sniffed dialect, int rows, int columns, boolean quoted) {
    }

    private record Span(int start, int end) {
    }

    private record Parse(List<Integer> counts, List<Span> spans, boolean quoted, boolean escaped) {
    }
}

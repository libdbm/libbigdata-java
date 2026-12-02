package org.libdbm.bigdata.cli.internal;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.Result;
import org.libdbm.bigdata.core.Table;
import org.libdbm.bigdata.core.internal.Text;
import org.libdbm.bigdata.format.csv.CSVOptions;
import org.libdbm.bigdata.format.csv.CSVWriter;
import org.libdbm.bigdata.format.json.JSONOptions;
import org.libdbm.bigdata.format.json.JSONWriter;

import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * Prints a result in one of the CLI's output formats: every value in the text
 * {@code CAST(... AS VARCHAR)} gives it.
 */
public final class Printer {

    /**
     * The rows a column's width is measured over.
     */
    private static final int SAMPLE = 100;

    /**
     * The narrowest a column is.
     */
    private static final int NARROW = 3;

    /**
     * The widest a column is padded to; a longer cell is printed whole.
     */
    private static final int WIDE = 50;

    /**
     * The rows a table prints on a terminal.
     */
    private static final int CAP = 1000;

    private Printer() {
    }

    /**
     * Print {@code batches}, a result, as {@code format}, each batch as it arrives: {@code json} an indented array
     * written a row at a time (no {@code (n rows)} after it, so the output parses), {@code csv} the CSV
     * writer's text, anything else a table ({@link #table}). The text is the whole result's, as the writers give it
     * for one table. A write the output refuses stops the printing.
     *
     * @param batches  the result's batches, closed here; a CSV result needs at least one, for its header
     * @param format   {@code table}, {@code json} or {@code csv}
     * @param output   where it goes
     * @param terminal whether {@code output} is a terminal
     * @return Ok; a failed batch's error; the writer's Err for a value it cannot write; or IO when the output
     * failed
     */
    public static Result<Void, ErrorDetails> print(final Stream<Result<Table, ErrorDetails>> batches,
                                                   final String format, final PrintStream output, final boolean terminal) {
        final var written = switch (format) {
            case "json" -> new JSONWriter(JSONOptions.indented()).write(checked(output), batches);
            case "csv" -> new CSVWriter(CSVOptions.defaults()).write(checked(output), batches);
            default -> table(batches, output, terminal);
        };
        if (written.ok() && !format.equals("table")) {
            output.println();
        }
        return written;
    }

    /**
     * {@code output} as a stream whose write fails once {@code output} has failed, so a writer stops at once where a
     * {@code PrintStream} would swallow the failure. Each write is flushed: the writers write large chunks.
     */
    private static OutputStream checked(final PrintStream output) {
        return new OutputStream() {
            @Override
            public void write(final int value) throws IOException {
                write(new byte[]{(byte) value}, 0, 1);
            }

            @Override
            public void write(final byte[] bytes, final int offset, final int length) throws IOException {
                output.write(bytes, offset, length);
                if (output.checkError()) {
                    throw new IOException("The output failed");
                }
            }
        };
    }

    /**
     * Print {@code batches} as a table: the names and the cells padded to each column's width (its
     * widest of the name and the first 100 cells, at least 3 and at most 50, a longer cell not cut), joined by
     * {@code " | "}; a rule of dashes as long as the header; at most 1000 rows on a terminal, then
     * {@code ... (<n> more rows)}; then an empty line and {@code (<n> rows)}. No rows print just {@code (0 rows)}.
     * Only the batches holding the first 100 rows are held, for the widths; the rest print as they arrive, and on a
     * terminal past 1000 rows are only counted.
     *
     * @param batches  the result's batches, closed here
     * @param output   where it goes
     * @param terminal whether {@code output} is a terminal
     * @return Ok, a failed batch's error, or IO when the output failed
     */
    static Result<Void, ErrorDetails> table(final Stream<Result<Table, ErrorDetails>> batches,
                                            final PrintStream output, final boolean terminal) {
        try (batches) {
            final var iterator = batches.iterator();
            final var held = new ArrayList<Table>();
            var seen = 0L;
            while (seen < SAMPLE && iterator.hasNext()) {
                final var batch = iterator.next();
                if (!batch.ok()) {
                    return batch.cast();
                }
                held.add(batch.value());
                seen += batch.value().size();
            }
            if (seen == 0) {
                output.println("(0 rows)");
                return Result.ok(null);
            }
            final var fields = held.getFirst().schema().fields();
            final var widths = IntStream.range(0, fields.size()).map(column -> width(held, column)).toArray();
            final var header = IntStream.range(0, fields.size()).mapToObj(column -> pad(fields.get(column).name(),
                    widths[column])).collect(Collectors.joining(" | "));
            output.println(header);
            output.println("-".repeat(header.length()));
            final var limit = terminal ? CAP : Long.MAX_VALUE;
            var size = 0L;
            for (final var table : held) {
                size = rows(table, size, limit, widths, output);
            }
            while (!output.checkError() && iterator.hasNext()) {
                final var batch = iterator.next();
                if (!batch.ok()) {
                    return batch.cast();
                }
                size = rows(batch.value(), size, limit, widths, output);
            }
            if (output.checkError()) {
                return Result.fail(Kind.IO, "The output failed");
            }
            if (size > limit) {
                output.println("... (" + (size - limit) + " more rows)");
            }
            output.println();
            output.println("(" + size + " rows)");
            return Result.ok(null);
        }
    }

    /**
     * Print the rows of {@code table} that fall before {@code limit}, {@code size} rows having come before it; the
     * rows counted with it.
     */
    private static long rows(final Table table, final long size, final long limit, final int[] widths,
                             final PrintStream output) {
        for (var row = 0; row < table.size() && size + row < limit; row++) {
            output.println(line(table, row, widths));
        }
        return size + table.size();
    }

    /**
     * Row {@code row} of {@code table}, each cell padded to its column's width.
     */
    private static String line(final Table table, final int row, final int[] widths) {
        final var line = new StringBuilder();
        for (var column = 0; column < widths.length; column++) {
            if (column > 0) {
                line.append(" | ");
            }
            line.append(pad(cell(table, row, column), widths[column]));
        }
        return line.toString();
    }

    /**
     * Column {@code column}'s width over the first 100 rows of {@code held}.
     */
    private static int width(final List<Table> held, final int column) {
        var widest = held.getFirst().schema().fields().get(column).name().length();
        var left = SAMPLE;
        for (final var table : held) {
            for (var row = 0; row < table.size() && left > 0; row++, left--) {
                widest = Math.max(widest, cell(table, row, column).length());
            }
        }
        return Math.clamp(widest, NARROW, WIDE);
    }

    private static String cell(final Table table, final int row, final int column) {
        final var value = table.column(column).value(row);
        return value == null ? "NULL" : Text.of(value, table.schema().fields().get(column));
    }

    private static String pad(final String text, final int width) {
        return text.length() >= width ? text : text + " ".repeat(width - text.length());
    }
}

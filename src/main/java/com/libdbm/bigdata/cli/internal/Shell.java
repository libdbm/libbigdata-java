package com.libdbm.bigdata.cli.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.sql.Session;
import com.libdbm.bigdata.storage.Location;

import java.io.PrintStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.OptionalInt;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * What the command line and the REPL do on an engine: load a file as a table and run a statement, printing to the
 * CLI's streams. Statements run through one {@link Session}, so a script or the REPL may run {@code BEGIN},
 * {@code COMMIT} and {@code ROLLBACK}; closing the session rolls back a transaction left open.
 *
 * @param engine   the engine
 * @param session  the session statements run in
 * @param output   where results go
 * @param error    where errors go
 * @param terminal whether {@code output} is a terminal, where a table prints at most 1000 rows
 */
public record Shell(SQLEngine engine, Session session, PrintStream output, PrintStream error, boolean terminal) {

    /**
     * A shell on a new session of {@code engine}, which the engine's disposal closes.
     *
     * @param engine   the engine
     * @param output   where results go
     * @param error    where errors go
     * @param terminal whether {@code output} is a terminal
     */
    public Shell(final SQLEngine engine, final PrintStream output, final PrintStream error, final boolean terminal) {
        this(engine, engine.session(), output, error, terminal);
    }

    /**
     * Register the {@code format} file {@code spec} names ({@code name:path}). The name
     * ends at the first colon, so a path may hold more ({@code C:\data.csv}); the path must end with
     * {@code extension} in any case, since the engine picks the reader by extension. With no extension, the path is
     * a dataset: a directory, a glob or a file, read as one table.
     *
     * @param spec      the {@code name:path}
     * @param format    the format's name in messages: {@code CSV}, {@code Parquet} or {@code dataset}
     * @param extension the extension the path must have: {@code .csv} or {@code .parquet}; or null for a dataset
     * @param verbose   whether {@code Loading ...} prints before the load and {@code Successfully loaded ...} after
     *                  it succeeds
     * @return Ok, or an Err: INVALID for a spec without a name or a path, or a path without the extension; the
     * engine's for a file it cannot register
     */
    public Result<Void, ErrorDetails> load(final String spec, final String format, final String extension,
            final boolean verbose) {
        final var colon = spec.indexOf(':');
        if (colon <= 0 || colon == spec.length() - 1) {
            return Result.fail(Kind.INVALID, format + " spec must be in format name:path");
        }
        final var name = spec.substring(0, colon);
        final var path = spec.substring(colon + 1);
        if (extension != null && !path.toLowerCase(Locale.ROOT).endsWith(extension)) {
            return Result.fail(Kind.INVALID, path + " is not a " + format + " file (expected a " + extension
                    + " extension)");
        }
        final var noun = extension == null ? format : format + " file";
        if (verbose) {
            output.println("Loading " + noun + ": " + path + " as table \"" + name + "\"...");
        }
        final var loaded = Location.parse(path).then(location -> engine.register(name, location));
        if (verbose && loaded.ok()) {
            output.println("Successfully loaded " + noun + " as table \"" + name + "\"");
        }
        return loaded;
    }

    /**
     * Register each file and subdirectory of the directory at {@code path} as its own table, as
     * {@link SQLEngine#attach} does.
     *
     * @param path    the directory
     * @param verbose whether {@code Attached tables from path: names} prints after it succeeds
     * @return Ok, or the engine's Err
     */
    public Result<Void, ErrorDetails> attach(final String path, final boolean verbose) {
        final var attached = Location.parse(path).then(engine::attach);
        if (verbose && attached instanceof Ok<List<String>, ErrorDetails>(var names)) {
            output.println("Attached tables from " + path + ": " + String.join(", ", names));
        }
        return attached.map(_ -> null);
    }

    /**
     * Print {@code line} on the error stream once the output before it is out, so the two read in order when they
     * go to one terminal.
     *
     * @param line the line
     */
    public void report(final String line) {
        output.flush();
        error.println(line);
    }

    /**
     * Run each statement of {@code script} as the {@link Splitter} ends it, the script read a line at a time: when
     * verbose, an empty line and
     * {@code Executing statement <i>/<n>} before each, or {@code Executing statement <i>} when the count is not known;
     * a failed one does not stop the rest, but a failed write stops the run, and so does a script that cannot be read
     * further ({@code Error: ...}), after the statements before the failure.
     *
     * @param script   the script, read to its end or its failure here
     * @param total    the number of statements, for verbose, or empty when it is not known
     * @param settings how the results print
     * @return {@code DONE} when every statement was, {@code BROKEN} when the output failed, {@code FAILED} when the
     * script could not be read, else the first other outcome
     */
    public Outcome script(final Script script, final OptionalInt total, final Settings settings) {
        final var splitter = new Splitter();
        var outcome = Outcome.DONE;
        var index = 0;
        var number = 0L;
        while (true) {
            final var line = script.next();
            if (!line.ok()) {
                report("Error: " + line.error());
                return Outcome.FAILED;
            }
            final var text = line.value();
            var added = Result.<Void, ErrorDetails>ok(null);
            if (text != null) {
                number++;
                added = splitter.add(text);
            }
            for (final var sql : text == null ? splitter.statements().list() : splitter.take()) {
                index++;
                if (settings.verbose()) {
                    output.println();
                    output.println("Executing statement " + index + (total.isPresent() ? "/" + total.getAsInt()
                            : ""));
                }
                final var ran = query(sql, settings);
                if (ran == Outcome.BROKEN) {
                    return ran;
                }
                outcome = outcome == Outcome.DONE ? ran : outcome;
            }
            if (!added.ok()) {
                // After the statements the line ended before the one past the limit.
                report("Error: " + added.error() + ", at line " + number);
                return Outcome.FAILED;
            }
            if (text == null) {
                return outcome;
            }
        }
    }

    /**
     * Run {@code sql} and print its result: when verbose, {@code Executing: <sql>}
     * and a rule first; when timing, {@code Execution time: <ms>ms} (to the first batch, in whole milliseconds) and
     * an empty line before the result; a failure {@code Query failed: <kind>: <message>} on the error stream, and a
     * result the writer refuses {@code Error: <kind>: <message>} there. The result is streamed in the session
     * ({@code Session.streamed}, no result cap) and printed as its batches arrive, so a failure after the first batch
     * follows the rows printed before it; a statement that throws is a failure of kind INVALID. A CSV result of no
     * batches prints the header of the schema the engine planned.
     *
     * @param sql      the statement
     * @param settings how the result prints
     * @return how it ended: {@code BROKEN} when the output failed, whatever the statement did
     */
    public Outcome query(final String sql, final Settings settings) {
        final var outcome = run(sql, settings);
        // checkError flushes, so the statement's output is out before the next one runs.
        return output.checkError() ? Outcome.BROKEN : outcome;
    }

    private Outcome run(final String sql, final Settings settings) {
        if (settings.verbose()) {
            output.println("Executing: " + sql);
            output.println("-".repeat(60));
        }
        final var start = System.nanoTime();
        final var planned = new AtomicReference<Schema>();
        try (final var batches = session.streamed(sql, planned::set)) {
            final var iterator = batches.iterator();
            final var first = iterator.hasNext() ? iterator.next() : null;
            if (first != null && !first.ok()) {
                report("Query failed: " + first.error());
                return Outcome.FAILED;
            }
            if (settings.timing()) {
                output.println("Execution time: " + (System.nanoTime() - start) / 1_000_000 + "ms");
                output.println();
            }
            final Stream<Result<Table, ErrorDetails>> result;
            if (first != null) {
                result = Stream.concat(Stream.of(first), StreamSupport.stream(
                        Spliterators.spliteratorUnknownSize(iterator, Spliterator.ORDERED), false));
            } else {
                result = settings.format().equals("csv") && planned.get() != null
                        ? Stream.of(Result.ok(Table.empty("result", planned.get()))) : Stream.empty();
            }
            final var failed = new ArrayList<ErrorDetails>(1);
            final var printed = Printer.print(result.peek(batch -> {
                if (!batch.ok()) {
                    failed.add(batch.error());
                }
            }), settings.format(), output, terminal);
            if (!failed.isEmpty()) {
                report("Query failed: " + failed.getFirst());
                return Outcome.FAILED;
            }
            if (!printed.ok() && !output.checkError()) {
                report("Error: " + printed.error());
                return Outcome.UNWRITTEN;
            }
            return Outcome.DONE;
        } catch (final RuntimeException thrown) {
            report("Query failed: " + ErrorDetails.of(thrown, Kind.INVALID));
            return Outcome.FAILED;
        }
    }

    /**
     * How a statement ended.
     */
    public enum Outcome {
        /**
         * It ran and its result printed.
         */
        DONE,
        /**
         * It failed: {@code Query failed: ...} printed.
         */
        FAILED,
        /**
         * It ran, but its result could not be written: {@code Error: ...} printed.
         */
        UNWRITTEN,
        /**
         * The output failed: the run stops, and {@code Main.run} reports it.
         */
        BROKEN
    }

    /**
     * How results print, which the REPL changes as it runs.
     *
     * @param format  {@code table}, {@code json} or {@code csv}
     * @param timing  whether each statement's execution time prints before its result
     * @param verbose whether each statement prints before it runs, and each load around it
     */
    public record Settings(String format, boolean timing, boolean verbose) {
    }
}

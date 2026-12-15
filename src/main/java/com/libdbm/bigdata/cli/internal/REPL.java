package com.libdbm.bigdata.cli.internal;

import com.libdbm.bigdata.cli.internal.Shell.Outcome;
import com.libdbm.bigdata.cli.internal.Shell.Settings;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Text;
import com.libdbm.bigdata.core.internal.Version;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;

/**
 * The CLI's interactive mode: its banner and prompts, printed when stdin is a terminal, its commands, with the statements split as {@code -f} splits them,
 * the commands split on runs of white space and {@code .schema} reading a table in any case. The output is flushed
 * before each prompt. There is no line editing or history.
 */
public final class REPL {

    private REPL() {
    }

    /**
     * Read statements and commands from {@code input} until {@code .quit}, {@code .exit} or the end of the input. A
     * failed statement prints its error and the REPL goes on, failing the run at its end when stdin is not a
     * terminal; a failed write or read ends it.
     *
     * @param shell    the engine and the streams
     * @param input    the lines, in UTF-8
     * @param settings how results print, until a command changes them
     * @param prompted whether stdin is a terminal, so the banner and prompts print
     * @return the exit code: 0, or 1 when a result could not be written, the output failed or the input could not be
     * read; a failed statement leaves it 0 when {@code prompted}, and sets it to 1 otherwise
     */
    public static int run(final Shell shell, final InputStream input, final Settings settings,
            final boolean prompted) {
        final var output = shell.output();
        if (prompted) {
            output.println("BigData SQL Interactive Mode v" + Version.VALUE);
            output.println("Type \".help\" for help, \".quit\" to exit");
            output.println();
        }
        final var reader = new BufferedReader(new InputStreamReader(input, StandardCharsets.UTF_8));
        var current = settings;
        var code = 0;
        lines:
        while (true) {
            if (!prompt(shell, prompted ? "sql> " : "")) {
                return 1;
            }
            final var read = line(shell, reader);
            if (!read.ok()) {
                if (read.error().kind() == Kind.LIMIT) {
                    continue;
                }
                return 1;
            }
            final var line = read.value();
            if (line == null) {
                return code;
            }
            final var trimmed = Text.trim(line);
            if (trimmed.isEmpty()) {
                continue;
            }
            if (trimmed.startsWith(".")) {
                final var parts = List.of(trimmed.split("\\s+", 3));
                final var keyword = parts.getFirst().toLowerCase(Locale.ROOT);
                if (keyword.equals(".quit") || keyword.equals(".exit")) {
                    output.println("Goodbye!");
                    return code;
                }
                current = command(shell, keyword, parts, current);
                continue;
            }
            // One splitter for the statement's lines, so each line is read once, each as it was typed, so a
            // literal over lines keeps its blanks.
            final var splitter = new Splitter();
            var added = splitter.add(line);
            while (!splitter.ended()) {
                if (!prompt(shell, prompted ? "   > " : "")) {
                    return 1;
                }
                final var more = line(shell, reader);
                if (!more.ok()) {
                    if (more.error().kind() == Kind.LIMIT) {
                        continue lines;
                    }
                    return 1;
                }
                final var next = more.value();
                if (next == null) {
                    break;
                }
                added = splitter.add(next);
            }
            for (final var sql : splitter.statements().list()) {
                final var outcome = shell.query(sql, current);
                if (outcome == Outcome.BROKEN) {
                    return 1;
                }
                // Piped input is a script: a failed statement fails the run.
                if (outcome == Outcome.UNWRITTEN || (outcome == Outcome.FAILED && !prompted)) {
                    code = 1;
                }
            }
            if (!added.ok()) {
                // The statement past the parser's limit, after those ended before it.
                shell.report("Error: " + added.error());
            }
        }
    }

    /**
     * Print {@code prompt} once everything before it is out; whether the output still writes.
     */
    private static boolean prompt(final Shell shell, final String prompt) {
        shell.error().flush();
        shell.output().print(prompt);
        return !shell.output().checkError();
    }

    /**
     * The next line, ended by {@code \n}, {@code \r} or {@code \r\n}, null at the end of the input; an Err, printed:
     * LIMIT past {@link Script#LINE} characters, the rest of the line read but not kept, or IO when it cannot be read.
     */
    private static Result<String, ErrorDetails> line(final Shell shell, final BufferedReader reader) {
        try {
            final var text = new StringBuilder();
            var any = false;
            var over = false;
            while (true) {
                final var next = reader.read();
                if (next == -1) {
                    if (!any) {
                        return Result.ok(null);
                    }
                    break;
                }
                any = true;
                if (next == '\n') {
                    break;
                }
                if (next == '\r') {
                    reader.mark(1);
                    if (reader.read() != '\n') {
                        reader.reset();
                    }
                    break;
                }
                if (text.length() < Script.LINE) {
                    text.append((char) next);
                } else {
                    over = true;
                }
            }
            if (over) {
                final var error = new ErrorDetails(Kind.LIMIT, "Line is longer than " + Script.LINE + " characters");
                shell.report("Error: " + error);
                return Result.err(error);
            }
            return Result.ok(text.toString());
        } catch (final IOException failed) {
            final var error = ErrorDetails.of(failed, Kind.IO);
            shell.report("Error: " + error);
            return Result.err(error);
        }
    }

    /**
     * Run the command {@code keyword}, its words {@code parts} (the third the rest of the line); the new settings.
     */
    private static Settings command(final Shell shell, final String keyword, final List<String> parts,
            final Settings settings) {
        final var output = shell.output();
        final var engine = shell.engine();
        switch (keyword) {
            case ".help" -> output.println(Options.COMMANDS);
            case ".tables" -> {
                final var names = engine.tables().stream().sorted().toList();
                if (names.isEmpty()) {
                    output.println("No tables loaded");
                    break;
                }
                // A loaded file is read lazily, so its row count is not known here.
                output.println("Tables:");
                for (final var name : names) {
                    // Checked, though the catalog lists only tables it holds.
                    final var schema = engine.schema(name);
                    output.println("  " + name + (schema.ok() ? " (" + schema.value().fields().size() + " columns)"
                            : " (" + schema.error().message() + ")"));
                }
            }
            case ".schema" -> {
                if (parts.size() < 2) {
                    output.println("Usage: .schema TABLE");
                    break;
                }
                final var name = parts.get(1);
                final var schema = engine.schema(name);
                if (!schema.ok()) {
                    output.println("Table \"" + name + "\" not found");
                    break;
                }
                output.println("Schema for " + name + ":");
                for (final var field : schema.value().fields()) {
                    output.println("  " + field.name() + ": " + field.type().label());
                }
            }
            case ".load" -> {
                if (parts.size() < 3) {
                    output.println("Usage: .load csv|parquet|dataset NAME:PATH");
                    break;
                }
                final var type = parts.get(1).toLowerCase(Locale.ROOT);
                final var spec = parts.get(2);
                final var loaded = switch (type) {
                    case "csv" -> shell.load(spec, "CSV", ".csv", true);
                    case "parquet" -> shell.load(spec, "Parquet", ".parquet", true);
                    case "dataset" -> shell.load(spec, "dataset", null, true);
                    default -> null;
                };
                if (loaded == null) {
                    output.println("Unknown file type: " + type);
                } else if (!loaded.ok()) {
                    output.println("Failed to load file: " + loaded.error());
                }
            }
            case ".files" -> {
                if (parts.size() < 2) {
                    output.println("Usage: .files PATH");
                    break;
                }
                final var attached = shell.attach(String.join(" ", parts.subList(1, parts.size())), true);
                if (!attached.ok()) {
                    output.println("Failed to attach: " + attached.error());
                }
            }
            case ".output" -> {
                if (parts.size() < 2) {
                    output.println("Current output format: " + settings.format());
                    break;
                }
                final var format = parts.get(1).toLowerCase(Locale.ROOT);
                if (!Options.FORMATS.contains(format)) {
                    output.println("Invalid format. Use: table, json, or csv");
                    break;
                }
                output.println("Output format set to: " + format);
                return new Settings(format, settings.timing(), settings.verbose());
            }
            case ".timing" -> {
                if (parts.size() < 2) {
                    output.println("Usage: .timing on|off");
                    break;
                }
                final var on = parts.get(1).equalsIgnoreCase("on");
                output.println("Timing " + (on ? "enabled" : "disabled"));
                return new Settings(settings.format(), on, settings.verbose());
            }
            case ".verbose" -> {
                if (parts.size() < 2) {
                    output.println("Usage: .verbose on|off");
                    break;
                }
                final var on = parts.get(1).equalsIgnoreCase("on");
                output.println("Verbose output " + (on ? "enabled" : "disabled"));
                return new Settings(settings.format(), settings.timing(), on);
            }
            default -> {
                output.println("Unknown command: " + keyword);
                output.println("Type .help for available commands");
            }
        }
        return settings;
    }
}

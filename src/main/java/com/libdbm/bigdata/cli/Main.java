package com.libdbm.bigdata.cli;

import com.libdbm.bigdata.cli.internal.Options;
import com.libdbm.bigdata.cli.internal.REPL;
import com.libdbm.bigdata.cli.internal.Script;
import com.libdbm.bigdata.cli.internal.Shell;
import com.libdbm.bigdata.cli.internal.Shell.Outcome;
import com.libdbm.bigdata.cli.internal.Shell.Settings;
import com.libdbm.bigdata.cli.internal.Sink;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Version;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Mount;

import java.io.BufferedOutputStream;
import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.OptionalInt;

/**
 * The {@code libbigdata} command-line tool. Its output is the program's interface, so it
 * goes to the streams {@link #run} is given, never to a logger.
 */
public final class Main {

    /**
     * The longest a signal waits for a running statement before the spill session is left to the sweep.
     */
    private static final Duration GRACE = Duration.ofSeconds(2);
    /**
     * The longest a signal waits for the output's flush: a write stuck in a pipe nobody reads holds its lock.
     */
    private static final Duration FLUSH = Duration.ofMillis(500);

    private Main() {
    }

    /**
     * Run the CLI on the process's streams and exit with its code. SLF4J is told to keep quiet first, so a run with
     * no SLF4J provider prints none of its warnings. Both streams are UTF-8 whatever the locale.
     *
     * @param arguments the command line
     */
    static void main(final String[] arguments) {
        System.setProperty("slf4j.internal.verbosity", "ERROR");
        final var error = new PrintStream(new FileOutputStream(FileDescriptor.err), true, StandardCharsets.UTF_8);
        System.exit(run(List.of(arguments), System.in, new FileOutputStream(FileDescriptor.out), error,
                terminal(Path.of("/dev/fd/1")), terminal(Path.of("/dev/fd/0")), EngineOptions.defaults(), true,
                pipe()));
    }

    /**
     * Whether the stream {@code descriptor} names ({@code /dev/fd/1} for stdout, {@code /dev/fd/0} for stdin) is a
     * terminal: a character device other than {@code /dev/null}, by its {@code unix} attributes.
     * {@code System.console()} is null on JDK 25 unless stdin is a terminal too, and {@code Console.isTerminal} asks
     * the same. Where the {@code unix} view or {@code /dev/fd} is missing, the console's answer is taken.
     */
    private static Terminal terminal(final Path descriptor) {
        try {
            final var mode = (Integer) Files.getAttribute(descriptor, "unix:mode");
            final var device = Files.getAttribute(descriptor, "unix:rdev");
            final var character = (mode & 61440) == 8192;
            return character && !device.equals(Files.getAttribute(Path.of("/dev/null"), "unix:rdev")) ? Terminal.YES
                    : Terminal.NO;
        } catch (final IOException | UnsupportedOperationException | IllegalArgumentException missing) {
            return System.console() != null ? Terminal.YES : Terminal.NO;
        }
    }

    /**
     * Whether stdout is a pipe or a socket: its {@code unix:mode} type, as {@link #terminal} reads it, so a
     * failed write is told to be a broken pipe without reading the error's text, which a locale may translate. False
     * where the {@code unix} view or {@code /dev/fd} is missing.
     */
    private static boolean pipe() {
        try {
            final var type = (Integer) Files.getAttribute(Path.of("/dev/fd/1"), "unix:mode") & 61440;
            return type == 4096 || type == 49152;
        } catch (final IOException | UnsupportedOperationException | IllegalArgumentException missing) {
            return false;
        }
    }

    /**
     * Run the CLI over {@code arguments} and return its exit code. The results go to {@code output} in UTF-8, through
     * a 64 KiB buffer flushed before each line of {@code error} and before this returns. A failed write stops the
     * run with {@code Error: io: <message>}; {@code output} is not taken for a pipe, so a broken pipe is such a
     * failure here.
     *
     * @param arguments the command line
     * @param input     the REPL's input
     * @param output    where results go
     * @param error     where errors go
     * @param terminal  whether {@code output} is a terminal
     * @return the exit code: 0; 1 for an argument error, a failure or a failed write
     */
    public static int run(final List<String> arguments, final InputStream input, final OutputStream output,
            final PrintStream error, final Terminal terminal) {
        return run(arguments, input, output, error, terminal, Terminal.NO, EngineOptions.defaults(), false, false);
    }

    /**
     * {@link #run(List, InputStream, OutputStream, PrintStream, Terminal)} with the engine's other settings (its spill
     * directory) from {@code defaults}.
     *
     * @param arguments the command line
     * @param input     the REPL's input
     * @param output    where results go
     * @param error     where errors go
     * @param terminal  whether {@code output} is a terminal
     * @param defaults  the engine's settings, which the command line's mounts and writes replace
     * @return the exit code
     */
    static int run(final List<String> arguments, final InputStream input, final OutputStream output,
            final PrintStream error, final Terminal terminal, final EngineOptions defaults) {
        return run(arguments, input, output, error, terminal, Terminal.NO, defaults, false, false);
    }

    /**
     * {@link #run(List, InputStream, OutputStream, PrintStream, Terminal, EngineOptions)} with {@code stdin} a
     * terminal or not: the REPL prints its banner and prompts only for a terminal.
     *
     * @param arguments the command line
     * @param input     the REPL's input
     * @param output    where results go
     * @param error     where errors go
     * @param terminal  whether {@code output} is a terminal
     * @param stdin     whether {@code input} is a terminal
     * @param defaults  the engine's settings, which the command line's mounts and writes replace
     * @return the exit code
     */
    static int run(final List<String> arguments, final InputStream input, final OutputStream output,
            final PrintStream error, final Terminal terminal, final Terminal stdin, final EngineOptions defaults) {
        return run(arguments, input, output, error, terminal, stdin, defaults, false, false);
    }

    /**
     * {@link #run(List, InputStream, OutputStream, PrintStream, Terminal, EngineOptions)} with {@code output} a pipe
     * or not: when it is, a failed write is a broken pipe, the run ending quietly with {@link Sink#PIPE} (141).
     *
     * @param arguments the command line
     * @param input     the REPL's input
     * @param output    where results go
     * @param error     where errors go
     * @param terminal  whether {@code output} is a terminal
     * @param defaults  the engine's settings, which the command line's mounts and writes replace
     * @param pipe      whether {@code output} is a pipe or a socket
     * @return the exit code
     */
    static int run(final List<String> arguments, final InputStream input, final OutputStream output,
            final PrintStream error, final Terminal terminal, final EngineOptions defaults, final boolean pipe) {
        return run(arguments, input, output, error, terminal, Terminal.NO, defaults, false, pipe);
    }

    /**
     * {@link #run(List, InputStream, OutputStream, PrintStream, Terminal, EngineOptions)}, and when {@code signals},
     * a shutdown hook while the engine is open, so SIGTERM and SIGINT dispose of the engine, removing its spill
     * session, and flush the output ({@link #stop}): the process's own run, never a test's.
     */
    private static int run(final List<String> arguments, final InputStream input, final OutputStream output,
            final PrintStream error, final Terminal terminal, final Terminal stdin, final EngineOptions defaults,
            final boolean signals, final boolean pipe) {
        final var sink = new Sink(output, pipe);
        final var printer = new PrintStream(new BufferedOutputStream(sink, 1 << 16), false, StandardCharsets.UTF_8);
        try {
            final var code = execute(arguments, input, printer, error, terminal, stdin, defaults, signals);
            printer.flush();
            final var failure = sink.failure();
            if (failure == null) {
                return code;
            }
            if (sink.broken()) {
                return Sink.PIPE;
            }
            error.println("Error: " + ErrorDetails.of(failure, Kind.IO));
            return 1;
        } finally {
            error.flush();
        }
    }

    /**
     * Whether {@code root} names a directory: false for a path the platform cannot hold, as for a missing one.
     */
    private static boolean directory(final String root) {
        try {
            return Files.isDirectory(Path.of(root));
        } catch (final InvalidPathException error) {
            return false;
        }
    }

    /**
     * Load each of {@code specs} in order, stopping at the first that fails.
     */
    private static Result<Void, ErrorDetails> attach(final Shell shell, final List<String> paths,
            final boolean verbose) {
        for (final var path : paths) {
            final var attached = shell.attach(path, verbose);
            if (!attached.ok()) {
                return attached;
            }
        }
        return Result.ok(null);
    }

    private static Result<Void, ErrorDetails> load(final Shell shell, final List<String> specs, final String format,
            final String extension, final boolean verbose) {
        for (final var spec : specs) {
            final var loaded = shell.load(spec, format, extension, verbose);
            if (!loaded.ok()) {
                return loaded;
            }
        }
        return Result.ok(null);
    }

    /**
     * The exit code of a statement that ended as {@code outcome}.
     */
    private static int code(final Outcome outcome) {
        return outcome == Outcome.DONE ? 0 : 1;
    }

    /**
     * Run the script at {@code path} as it is read ({@link Script}). With {@code --verbose}, a regular file is
     * read through once first for its count of statements; a pipe cannot be read twice, so its statements print
     * without the count.
     */
    private static int script(final Shell shell, final String path, final Settings settings) {
        var total = OptionalInt.empty();
        if (settings.verbose() && regular(path)) {
            final var counted = Script.count(path);
            if (!counted.ok()) {
                shell.report("Error: " + counted.error());
                return 1;
            }
            total = OptionalInt.of(counted.value());
        }
        final var opened = Script.open(path);
        if (!opened.ok()) {
            shell.report("Error: " + opened.error());
            return 1;
        }
        try (final var script = opened.value()) {
            return code(shell.script(script, total, settings));
        }
    }

    /**
     * Whether {@code path} names a regular file, which can be read twice.
     */
    private static boolean regular(final String path) {
        try {
            return Files.isRegularFile(Path.of(path));
        } catch (final InvalidPathException error) {
            return false;
        }
    }

    private static int execute(final List<String> arguments, final InputStream input, final PrintStream output,
            final PrintStream error, final Terminal terminal, final Terminal stdin, final EngineOptions defaults,
            final boolean signals) {
        final var parsed = Options.parse(arguments);
        if (!(parsed instanceof Ok<Options, ErrorDetails>(final var options))) {
            error.println("Error: " + parsed.error().message());
            return 1;
        }
        if (options.help()) {
            output.println(Options.HELP);
            return 0;
        }
        if (options.version()) {
            output.println("BigData SQL CLI v" + Version.VALUE);
            output.println("A pure Java SQL engine for data analysis");
            return 0;
        }
        final var root = options.root();
        if (root != null && !directory(root)) {
            error.println("Error: --root \"" + root + "\" is not a directory");
            return 1;
        }
        final var builder = defaults.toBuilder().readOnly(false).create(options.create());
        if (defaults.memory() == null && !defaults.uncapped()) {
            // The operators' budget fits the heap, so a sort under a small -Xmx spills rather than failing. A
            // sixth, since writing a run needs about three times the bytes it holds (measured at -Xmx96m).
            builder.memory(Math.min(EngineOptions.MEMORY, Runtime.getRuntime().maxMemory() / 6));
        }
        if (root != null) {
            builder.mounts(List.of(new Mount(new LocalStorage(), Location.file(Path.of(root).toAbsolutePath()
                    .toString()))));
        }
        final var opened = SQLEngine.open(builder.build());
        if (!(opened instanceof Ok<SQLEngine, ErrorDetails>(final var engine))) {
            error.println("Error: " + opened.error());
            return 1;
        }
        final var hook = new Thread(() -> stop(engine, output), "libbigdata-shutdown");
        if (signals) {
            Runtime.getRuntime().addShutdownHook(hook);
        }
        try (engine) {
            return execute(engine, options, input, output, error, terminal, stdin);
        } finally {
            if (signals) {
                unhook(hook);
            }
        }
    }

    /**
     * What a signal does while the engine is open: cancel the statement in flight, so the dispose that follows
     * finds nothing running and removes the spill session, waiting at most {@link #GRACE} for a statement that checks
     * no deadline; then flush the output on a daemon thread, waited for at most {@link #FLUSH}, since a write
     * stuck in a pipe nobody reads holds the output's lock, and a flush waiting for it would hold the process.
     */
    private static void stop(final SQLEngine engine, final PrintStream output) {
        engine.cancel();
        engine.dispose(GRACE);
        final var flush = Thread.ofPlatform().name("libbigdata-flush").daemon(true).start(output::flush);
        try {
            flush.join(FLUSH);
        } catch (final InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Remove {@code hook}, unless the JVM is already running it.
     */
    private static void unhook(final Thread hook) {
        try {
            Runtime.getRuntime().removeShutdownHook(hook);
        } catch (final IllegalStateException shutting) {
            // The JVM is shutting down: the hook runs, or ran, and disposes of the engine.
        }
    }

    /**
     * The loads, then {@code -e}, {@code -f}, the REPL or the rest, on the open {@code engine}.
     */
    private static int execute(final SQLEngine engine, final Options options, final InputStream input,
            final PrintStream output, final PrintStream error, final Terminal terminal, final Terminal stdin) {
        // Closed on the way out, which rolls back a transaction a script or the REPL left open.
        try (var session = engine.session()) {
            return execute(new Shell(engine, session, output, error, terminal == Terminal.YES), options, input,
                    stdin);
        }
    }

    /**
     * The loads, then {@code -e}, {@code -f}, the REPL or the rest, on {@code shell}.
     */
    private static int execute(final Shell shell, final Options options, final InputStream input,
            final Terminal stdin) {
        final var settings = new Settings(options.output(), options.timing(), options.verbose());
        // Every CSV file, then every Parquet file, every dataset, every --files directory; the first that fails ends
        // the run.
        final var loaded = Result.all(() -> load(shell, options.csv(), "CSV", ".csv", settings.verbose()),
                () -> load(shell, options.parquet(), "Parquet", ".parquet", settings.verbose()),
                () -> load(shell, options.dataset(), "dataset", null, settings.verbose()),
                () -> attach(shell, options.files(), settings.verbose()));
        if (!loaded.ok()) {
            shell.report("Error: " + loaded.error());
            return 1;
        }
        if (options.execute() != null) {
            return code(shell.query(options.execute(), settings));
        }
        if (options.file() != null) {
            return script(shell, options.file(), settings);
        }
        if (options.interactive() || options.rest().isEmpty()) {
            return REPL.run(shell, input, settings, stdin == Terminal.YES);
        }
        return code(shell.query(String.join(" ", options.rest()), settings));
    }

    /**
     * Whether a stream is a terminal: the output, where a table prints at most 1000 rows, or the input, where the
     * REPL prints its banner and prompts.
     */
    public enum Terminal {
        /**
         * The stream is a terminal.
         */
        YES,
        /**
         * The stream is a file or a pipe.
         */
        NO
    }
}

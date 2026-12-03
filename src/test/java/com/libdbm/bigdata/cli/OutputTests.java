package com.libdbm.bigdata.cli;

import com.libdbm.bigdata.cli.Main.Terminal;
import com.libdbm.bigdata.core.internal.Version;
import com.libdbm.bigdata.sql.EngineOptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The CLI's output, in process: a write failure stops the run (exit 141 on a broken pipe, 1 on any other), stdout is
 * out before each stderr line, and a REPL read error exits 1.
 */
@Timeout(60)
class OutputTests {

    // A pipe whose reader closed it.
    private final OutputStream broken = failing("Broken pipe");
    @TempDir
    private Path directory;

    /**
     * An output whose every write fails with {@code message}, as a full disk or a closed pipe does.
     */
    private static OutputStream failing(final String message) {
        return new OutputStream() {
            @Override
            public void write(final int value) throws IOException {
                throw new IOException(message);
            }

            @Override
            public void write(final byte[] bytes, final int offset, final int length) throws IOException {
                throw new IOException(message);
            }
        };
    }

    private static InputStream empty() {
        return new ByteArrayInputStream(new byte[0]);
    }

    /**
     * Run the CLI over {@code arguments} with {@code input} as stdin, {@code output} as stdout, a pipe when its writes
     * fail {@code Broken pipe}; stderr returned.
     */
    private int run(final InputStream input, final OutputStream output, final OutputStream error,
            final String... arguments) {
        return Main.run(List.of(arguments), input, output, new PrintStream(error, true, StandardCharsets.UTF_8),
                Terminal.NO, EngineOptions.builder().directory(directory.resolve("spill")).build(), output == broken);
    }

    private Path script(final String text) throws IOException {
        return Files.writeString(directory.resolve("s.sql"), text);
    }

    /**
     * The failure is reported, the run stops at the statement whose output failed, and the code is 1.
     */
    @Test
    void testAWriteFailureStopsTheRunAndExits1() throws IOException {
        final var error = new ByteArrayOutputStream();
        final var code = run(empty(), failing("No space left on device"), error, "-o", "csv", "-f",
                script("SELECT 1 AS a; SELECT nope; SELECT 2 AS b;").toString());
        assertEquals(1, code);
        assertEquals("Error: io: No space left on device\n", error.toString(StandardCharsets.UTF_8));
    }

    /**
     * A broken pipe stops the run quietly with 141, as a process killed by SIGPIPE exits.
     */
    @Test
    void testABrokenPipeExits141Quietly() throws IOException {
        final var error = new ByteArrayOutputStream();
        final var code = run(empty(), broken, error, "-o", "csv", "-f",
                script("SELECT 1 AS a; SELECT nope;").toString());
        assertEquals(141, code);
        assertEquals("", error.toString(StandardCharsets.UTF_8));
        final var repl = new ByteArrayOutputStream();
        assertEquals(141, run(new ByteArrayInputStream("SELECT 1 AS a;\nSELECT nope;\n"
                .getBytes(StandardCharsets.UTF_8)), broken, repl, "-o", "csv"));
        assertEquals("", repl.toString(StandardCharsets.UTF_8));
    }

    /**
     * With both streams on one terminal, each stderr line follows the stdout lines printed before it.
     */
    @Test
    void testStdoutIsOutBeforeEachStderrLine() throws IOException {
        final var both = new ByteArrayOutputStream();
        assertEquals(1, run(empty(), both, both, "-o", "csv", "-f",
                script("SELECT 1 AS a; SELECT nope; SELECT 2 AS b;").toString()));
        assertEquals("a\n1\nQuery failed: invalid: Unknown column: nope (for the string 'nope', use single quotes)\n"
                + "b\n2\n", both.toString(StandardCharsets.UTF_8));
        final var load = new ByteArrayOutputStream();
        assertEquals(1, run(empty(), load, load, "--root", directory.toString(), "--verbose", "-c",
                "t:missing.csv"));
        final var text = load.toString(StandardCharsets.UTF_8);
        assertTrue(text.startsWith("Loading CSV file: missing.csv as table \"t\"...\nError: "), text);
    }

    /**
     * A REPL whose input cannot be read reports it and exits 1.
     */
    @Test
    void testAREPLReadErrorExits1() {
        final var input = new InputStream() {
            @Override
            public int read() throws IOException {
                throw new IOException("Is a directory");
            }
        };
        final var output = new ByteArrayOutputStream();
        final var error = new ByteArrayOutputStream();
        assertEquals(1, run(input, output, error));
        assertEquals("BigData SQL Interactive Mode v" + Version.VALUE + "\nType \".help\" for help, \".quit\" to exit"
                + "\n\nsql> ", output.toString(StandardCharsets.UTF_8));
        assertEquals("Error: io: Is a directory\n", error.toString(StandardCharsets.UTF_8));
    }
}

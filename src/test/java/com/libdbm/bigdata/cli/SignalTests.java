package com.libdbm.bigdata.cli;

import com.libdbm.bigdata.core.internal.Version;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The CLI as a process on a terminal and under signals: the 1000-row cap when stdout alone is a terminal,
 * SIGTERM and SIGINT flushing the output and removing the spill session, a run whose output is blocked ending
 * on SIGTERM, and a running statement cancelled so its spill session goes.
 */
@Timeout(120)
class SignalTests {

    private static final Path PARQUET = Path.of("src/test/resources/com/libdbm/bigdata/format/parquet")
            .toAbsolutePath();

    @TempDir
    private Path directory;

    /**
     * {@code kill -<name>} of {@code process}.
     */
    private static void kill(final Process process, final String name) throws IOException, InterruptedException {
        assertEquals(0, new ProcessBuilder("kill", "-" + name, Long.toString(process.pid())).start().waitFor());
    }

    /**
     * {@code command} run by {@code script} on a pseudo-terminal, with stdin {@code /dev/null}: stdout alone is a
     * terminal.
     */
    private static List<String> terminal(final List<String> command) {
        return pseudo(Stream.concat(Stream.of("/bin/sh", "-c", "exec \"$@\" < /dev/null", "sh"), command.stream())
                .toList());
    }

    /**
     * {@code shell} run by {@code script} on a pseudo-terminal, which is its stdin and stdout.
     */
    private static List<String> pseudo(final List<String> shell) {
        final var mac = System.getProperty("os.name").toLowerCase(Locale.ROOT).contains("mac");
        if (mac) {
            return Stream.concat(Stream.of("script", "-q", "/dev/null"), shell.stream()).toList();
        }
        final var quoted = shell.stream().map(word -> "'" + word.replace("'", "'\\''") + "'")
                .collect(Collectors.joining(" "));
        return List.of("script", "-qec", quoted, "/dev/null");
    }

    /**
     * The CLI's command, its temporary directory (where the spill sessions go) the test's.
     */
    private List<String> command(final String... arguments) throws IOException {
        Files.createDirectories(directory.resolve("tmp"));
        final var command = LaunchTests.command(arguments);
        return Stream.concat(Stream.of(command.getFirst(), "-Djava.io.tmpdir=" + directory.resolve("tmp")),
                command.stream().skip(1)).toList();
    }

    /**
     * The spill sessions left under the test's temporary directory.
     */
    private long sessions() throws IOException {
        final var base = directory.resolve("tmp").resolve("libbigdata-spill");
        if (!Files.isDirectory(base)) {
            return 0;
        }
        try (final var entries = Files.list(base)) {
            return entries.count();
        }
    }

    /**
     * The spill files under the test's temporary directory, at any depth.
     */
    private long spills() throws IOException {
        try (final var paths = Files.walk(directory.resolve("tmp"))) {
            return paths.filter(path -> path.getFileName().toString().startsWith("spill-")).count();
        }
    }

    /**
     * With stdout a terminal and stdin not, a table stops at 1000 rows.
     */
    @Test
    void testTheTerminalTestIsStdoutsAlone() throws IOException, InterruptedException {
        assumeTrue(Files.isExecutable(Path.of("/usr/bin/script")), "script(1) is needed for a pseudo-terminal");
        Files.writeString(directory.resolve("rows.csv"), IntStream.range(0, 1005).mapToObj(Integer::toString)
                .collect(Collectors.joining("\n", "n\n", "\n")));
        final var process = new ProcessBuilder(terminal(command("--root", directory.toString(), "-e",
                "SELECT n FROM 'rows.csv'"))).directory(directory.toFile())
                .redirectInput(Redirect.from(Path.of("/dev/null").toFile())).redirectErrorStream(true).start();
        final var output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8)
                .replace("\r\n", "\n");
        assertTrue(process.waitFor(60, TimeUnit.SECONDS), "the CLI did not end");
        assertTrue(output.contains("\n999\n... (5 more rows)\n\n(1005 rows)\n"), output.substring(0, 200));
    }

    /**
     * With stdin a terminal, the REPL prints its banner and prompts.
     */
    @Test
    void testATerminalStdinGetsTheBannerAndPrompts() throws IOException, InterruptedException {
        assumeTrue(Files.isExecutable(Path.of("/usr/bin/script")), "script(1) is needed for a pseudo-terminal");
        final var process = new ProcessBuilder(pseudo(command())).directory(directory.toFile())
                .redirectErrorStream(true).start();
        final var input = process.getOutputStream();
        input.write(".quit\n".getBytes(StandardCharsets.UTF_8));
        input.flush();
        final var output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8)
                .replace("\r\n", "\n");
        input.close();
        assertTrue(process.waitFor(60, TimeUnit.SECONDS), "the CLI did not end");
        assertTrue(output.contains("BigData SQL Interactive Mode v" + Version.VALUE + "\n"), output);
        assertTrue(output.contains("sql> Goodbye!\n"), output);
    }

    /**
     * SIGTERM while the run waits (here for {@code -f}'s script) prints what was printed before it (the load
     * lines, still in the buffer) and removes the spill session.
     */
    @Test
    void testSIGTERMFlushesTheOutputAndRemovesTheSpillSession() throws IOException, InterruptedException {
        signal("TERM", 143);
    }

    /**
     * SIGINT (Ctrl-C) does the same.
     */
    @Test
    void testSIGINTFlushesTheOutputAndRemovesTheSpillSession() throws IOException, InterruptedException {
        signal("INT", 130);
    }

    private void signal(final String name, final int code) throws IOException, InterruptedException {
        Files.writeString(directory.resolve("t.csv"), "a\n1\n");
        // -f reads stdin, a pipe kept open, so the run waits after the loads with their lines in the buffer.
        final var process = new ProcessBuilder(command("--root", directory.toString(), "--verbose", "-c", "t:t.csv",
                "-f", "/dev/stdin")).directory(directory.toFile()).start();
        for (var wait = 0; wait < 600 && sessions() == 0; wait++) {
            Thread.sleep(50);
        }
        assertEquals(1, sessions(), "the engine did not open");
        Thread.sleep(1500);
        kill(process, name);
        final var output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertTrue(process.waitFor(30, TimeUnit.SECONDS), "the CLI did not end");
        process.getOutputStream().close();
        assertEquals(code, process.exitValue());
        assertEquals("Loading CSV file: t.csv as table \"t\"...\nSuccessfully loaded CSV file as table \"t\"\n",
                output);
        assertEquals(0, sessions());
    }

    /**
     * SIGTERM ends, within 3 s, a run whose stdout is a FIFO nobody reads, so a write is stuck in it: the hook's
     * flush does not wait for the stuck write's lock.
     */
    @Test
    void testSIGTERMEndsARunWhoseOutputIsBlocked() throws IOException, InterruptedException {
        final var fifo = directory.resolve("fifo");
        assertEquals(0, new ProcessBuilder("mkfifo", fifo.toString()).start().waitFor());
        Files.writeString(directory.resolve("rows.csv"), IntStream.range(0, 200_000).mapToObj(Integer::toString)
                .collect(Collectors.joining("\n", "n\n", "\n")));
        // Opened for reading and writing, so the open does not wait for a reader; nothing reads it, so the CLI's
        // writes block once the FIFO's buffer is full.
        final var shell = Stream.concat(Stream.of("/bin/sh", "-c", "exec \"$@\" 1<>\"$0\"", fifo.toString()),
                command("--root", directory.toString(), "-o", "csv", "-e", "SELECT n FROM 'rows.csv'").stream())
                .toList();
        final var process = new ProcessBuilder(shell).directory(directory.toFile())
                .redirectInput(Redirect.from(Path.of("/dev/null").toFile())).redirectError(Redirect.DISCARD).start();
        try {
            for (var wait = 0; wait < 600 && sessions() == 0; wait++) {
                Thread.sleep(50);
            }
            assertEquals(1, sessions(), "the engine did not open");
            Thread.sleep(1500);
            assertTrue(process.isAlive(), "the run did not block");
            kill(process, "TERM");
            assertTrue(process.waitFor(3, TimeUnit.SECONDS), "the CLI did not end within 3 s of SIGTERM");
            assertEquals(143, process.exitValue());
            assertEquals(0, sessions());
        } finally {
            process.destroyForcibly().waitFor();
        }
    }

    /**
     * SIGTERM while an 8-way sort spills cancels it, so the hook's dispose finds nothing running and removes
     * the spill session.
     */
    @Test
    void testSIGTERMDuringASpillingSortRemovesTheSpillSession() throws IOException, InterruptedException {
        signalled("TERM", 143);
    }

    /**
     * SIGINT does the same.
     */
    @Test
    void testSIGINTDuringASpillingSortRemovesTheSpillSession() throws IOException, InterruptedException {
        signalled("INT", 130);
    }

    private void signalled(final String name, final int code) throws IOException, InterruptedException {
        // Each row padded, so the 8M rows pass the default spill threshold of 256 MiB.
        final var copy = "SELECT *, CAST(DEP_TIME AS VARCHAR) || '" + "x".repeat(50)
                + "' AS pad FROM 'flights-1m.parquet'";
        final var sql = "SELECT * FROM (" + String.join(" UNION ALL ", Collections.nCopies(8, copy))
                + ") ORDER BY DEP_TIME, ARR_DELAY";
        final var process = new ProcessBuilder(command("-e", sql)).directory(PARQUET.toFile())
                .redirectInput(Redirect.from(Path.of("/dev/null").toFile())).redirectOutput(Redirect.DISCARD)
                .redirectError(Redirect.DISCARD).start();
        try {
            for (var wait = 0; wait < 1200 && spills() == 0; wait++) {
                Thread.sleep(50);
            }
            assertTrue(spills() > 0, "the sort did not spill");
            kill(process, name);
            assertTrue(process.waitFor(10, TimeUnit.SECONDS), "the CLI did not end");
            assertEquals(code, process.exitValue());
            assertEquals(0, sessions());
        } finally {
            process.destroyForcibly().waitFor();
        }
    }
}

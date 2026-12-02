package org.libdbm.bigdata.cli;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.libdbm.bigdata.cli.Main.Terminal;
import org.libdbm.bigdata.sql.EngineOptions;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code -f} reading its script as it runs: each statement run once the splitter has read it, malformed input
 * named by its offset, a leading comment not counted toward a statement's limit, and the per-statement
 * handoff to the engine's large-stack thread.
 */
@Timeout(60)
class ScriptTests {

    @TempDir
    private Path directory;

    private Run run(final String... arguments) {
        final var output = new ByteArrayOutputStream();
        final var error = new ByteArrayOutputStream();
        final var code = Main.run(List.of(arguments), new ByteArrayInputStream(new byte[0]), output,
                new PrintStream(error, true, StandardCharsets.UTF_8), Terminal.NO,
                EngineOptions.builder().directory(directory.resolve("spill")).build());
        return new Run(code, output.toString(StandardCharsets.UTF_8), error.toString(StandardCharsets.UTF_8));
    }

    private String write(final byte[] bytes) throws IOException {
        return Files.write(directory.resolve("s.sql"), bytes).toString();
    }

    /**
     * A statement runs once it is read, before the script ends: through a pipe kept open, the first result
     * prints while the second statement is still to come.
     */
    @Test
    void testEachStatementRunsAsItIsRead() throws IOException, InterruptedException {
        final var process = new ProcessBuilder(LaunchTests.command("-o", "csv", "-f", "/dev/stdin"))
                .directory(directory.toFile()).redirectError(Redirect.DISCARD).start();
        try {
            final var input = process.getOutputStream();
            input.write("SELECT 1 AS a;\n".getBytes(StandardCharsets.UTF_8));
            input.flush();
            final var stdout = process.getInputStream();
            final var first = CompletableFuture.supplyAsync(() -> {
                try {
                    return new String(stdout.readNBytes(4), StandardCharsets.UTF_8);
                } catch (final IOException failed) {
                    return failed.toString();
                }
            });
            assertEquals("a\n1\n", first.completeOnTimeout("nothing printed", 20, TimeUnit.SECONDS).join());
            input.write("SELECT 2 AS b;\n".getBytes(StandardCharsets.UTF_8));
            input.close();
            assertEquals("b\n2\n", new String(stdout.readAllBytes(), StandardCharsets.UTF_8));
            assertTrue(process.waitFor(30, TimeUnit.SECONDS), "the CLI did not end");
            assertEquals(0, process.exitValue());
        } finally {
            process.destroyForcibly().waitFor();
        }
    }

    /**
     * With {@code --verbose}, a script from a pipe, which cannot be read twice for its count, numbers its
     * statements without one; a regular file keeps {@code <i>/<n>} (CLITests).
     */
    @Test
    void testAPipedVerboseScriptNumbersItsStatementsWithoutACount() throws IOException, InterruptedException {
        final var process = new ProcessBuilder(LaunchTests.command("-o", "csv", "--verbose", "-f", "/dev/stdin"))
                .directory(directory.toFile()).redirectError(Redirect.DISCARD).start();
        try {
            try (final var input = process.getOutputStream()) {
                input.write("SELECT 1 AS a;\n".getBytes(StandardCharsets.UTF_8));
            }
            final var rule = "-".repeat(60);
            assertEquals("\nExecuting statement 1\nExecuting: SELECT 1 AS a\n" + rule + "\na\n1\n",
                    new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8));
            assertTrue(process.waitFor(30, TimeUnit.SECONDS), "the CLI did not end");
        } finally {
            process.destroyForcibly().waitFor();
        }
    }

    /**
     * Malformed UTF-8 is an error naming the file and the byte's offset, once the statements before it have run.
     */
    @Test
    void testMalformedInputNamesTheFileAndTheOffset() throws IOException {
        final var script = write("SELECT 1 AS a;\nSELECT 'bÿ' AS b;\n".getBytes(StandardCharsets.ISO_8859_1));
        assertEquals(new Run(1, "a\n1\n", "Error: corrupt: Failed to decode data using encoding 'utf-8': " + script
                + " (at byte offset 24)\n"), run("-o", "csv", "-f", script));
    }

    /**
     * A comment before a statement's first token is not part of the statement, so it does not count toward
     * the parser's 1 MiB: the statement after a comment of 1 MiB runs.
     */
    @Test
    void testALeadingCommentIsNotCountedTowardTheLimit() throws IOException {
        final var script = write(("-- " + "x".repeat(1 << 20) + "\n/* c */ SELECT 1 AS a;\n")
                .getBytes(StandardCharsets.UTF_8));
        assertEquals(new Run(0, "a\n1\n", ""), run("-o", "csv", "-f", script));
    }

    /**
     * A statement past the parser's 1 MiB is refused as the splitter reads it, with the line it passed the limit on,
     * once the statements before it have run, never held whole for the parser to refuse.
     */
    @Test
    void testAStatementOnOneLinePastTheLimitIsLimitWithItsLine() throws IOException {
        final var script = write(("SELECT 1 AS a;\nSELECT '" + "x".repeat(2 << 20) + "' AS b;\n")
                .getBytes(StandardCharsets.UTF_8));
        assertEquals(new Run(1, "a\n1\n", "Error: limit: Statement too large: more than 1048576 characters (the "
                + "parser's limit), at line 2\n"), run("-o", "csv", "-f", script));
    }

    @Test
    void testAStatementOverLinesPastTheLimitIsLimitWithTheLineItPassedItOn() throws IOException {
        // Each comment line adds 1,004 characters to "SELECT 1": the 1,045th, line 1,046, passes 1 MiB.
        final var text = new StringBuilder("SELECT 1\n");
        for (var i = 0; i < 1100; i++) {
            text.append("-- ").append("x".repeat(1000)).append('\n');
        }
        final var script = write(text.append(";\n").toString().getBytes(StandardCharsets.UTF_8));
        assertEquals(new Run(1, "", "Error: limit: Statement too large: more than 1048576 characters (the parser's "
                + "limit), at line 1046\n"), run("-o", "csv", "-f", script));
    }

    /**
     * A line is held to four times the parser's limit, for a long comment line only.
     */
    @Test
    void testALinePastFourTimesTheLimitIsLimitWithItsNumber() throws IOException {
        final var script = write(("SELECT 1 AS a;\n-- " + "x".repeat(4 << 20) + "\n").getBytes(StandardCharsets.UTF_8));
        assertEquals(new Run(1, "a\n1\n", "Error: limit: Line 2 of " + script + " is longer than 4194304 characters"
                + "\n"), run("-o", "csv", "-f", script));
    }

    /**
     * 2,000 statements start a handful of threads, never a thread with a 256 MiB stack each.
     */
    @Test
    void testStatementsShareTheirLargeStackThreads() throws IOException {
        final var script = write(IntStream.range(0, 2000).mapToObj(i -> "SELECT " + i + " AS a;")
                .collect(Collectors.joining("\n")).getBytes(StandardCharsets.UTF_8));
        // A thread's identifier is the next of one counter, so the difference counts the threads made in between.
        final var before = Thread.ofPlatform().unstarted(() -> {
        }).threadId();
        final var result = run("-o", "csv", "-f", script);
        final var started = Thread.ofPlatform().unstarted(() -> {
        }).threadId() - before - 1;
        assertEquals(0, result.code(), result.error());
        assertTrue(started < 100, started + " threads started");
    }

    /**
     * One run's exit code and output.
     *
     * @param code   the exit code
     * @param output what went to stdout
     * @param error  what went to stderr
     */
    record Run(int code, String output, String error) {
    }
}

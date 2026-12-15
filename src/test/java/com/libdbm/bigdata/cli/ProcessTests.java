package com.libdbm.bigdata.cli;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The CLI as a process on the streams a shell gives it: stdout UTF-8 whatever the locale, a pipe closed by its
 * reader exiting 141 and a closed stdout 1.
 */
@Timeout(120)
class ProcessTests {

    @TempDir
    private Path directory;

    /**
     * Wait for {@code process} and return its exit code.
     */
    private static int code(final Process process) throws InterruptedException {
        assertTrue(process.waitFor(60, TimeUnit.SECONDS), "the process did not end");
        return process.exitValue();
    }

    /**
     * A process started in the test's directory, with stdin empty.
     */
    private ProcessBuilder builder(final List<String> command) {
        return new ProcessBuilder(command).directory(directory.toFile())
                .redirectInput(Redirect.from(Path.of("/dev/null").toFile()));
    }

    /**
     * Under {@code LC_ALL=C} the text is still UTF-8, never {@code ?} for each character.
     */
    @Test
    void testStdoutIsUTF8UnderTheCLocale() throws IOException, InterruptedException {
        // A script, since on Linux the JVM decodes its arguments in the locale's encoding.
        Files.writeString(directory.resolve("s.sql"), "SELECT 'é€' AS s;");
        final var builder = builder(LaunchTests.command("-o", "csv", "-f", "s.sql"));
        builder.environment().keySet().removeIf(name -> name.equals("LANG") || name.startsWith("LC_"));
        builder.environment().put("LC_ALL", "C");
        final var process = builder.start();
        final var output = process.getInputStream().readAllBytes();
        final var error = new String(process.getErrorStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, code(process), error);
        assertArrayEquals("s\né€\n".getBytes(StandardCharsets.UTF_8), output);
    }

    /**
     * {@code | head -1} ends the run at once with 141 and nothing on stderr.
     */
    @Test
    void testAPipeClosedByItsReaderExits141() throws IOException, InterruptedException {
        Files.writeString(directory.resolve("rows.csv"), IntStream.range(0, 200_000).mapToObj(Integer::toString)
                .collect(Collectors.joining("\n", "n\n", "\n")));
        final var processes = ProcessBuilder.startPipeline(List.of(builder(LaunchTests.command("--root",
                directory.toString(), "-o", "csv", "-e", "SELECT n FROM 'rows.csv'")), new ProcessBuilder("head",
                        "-1")));
        final var cli = processes.getFirst();
        final var head = processes.getLast();
        assertEquals("n\n", new String(head.getInputStream().readAllBytes(), StandardCharsets.UTF_8));
        assertEquals(141, code(cli));
        assertEquals("", new String(cli.getErrorStream().readAllBytes(), StandardCharsets.UTF_8));
        assertEquals(0, code(head));
    }

    /**
     * A closed stdout is a failed write: the error and exit 1.
     */
    @Test
    void testAClosedStdoutExits1() throws IOException, InterruptedException {
        final var command = Stream.concat(Stream.of("/bin/sh", "-c", "exec \"$@\" >&-", "sh"),
                LaunchTests.command("-e", "SELECT 1").stream()).toList();
        final var process = builder(command).start();
        final var error = new String(process.getErrorStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(1, code(process), error);
        assertTrue(error.startsWith("Error: io: "), error);
    }

    /**
     * Statements on a piped stdin print only their results.
     */
    @Test
    void testAPipedStdinPrintsOnlyTheResults() throws IOException, InterruptedException {
        final var process = new ProcessBuilder(LaunchTests.command("-o", "csv")).directory(directory.toFile())
                .start();
        try (final var input = process.getOutputStream()) {
            input.write("SELECT 1 AS x;\n".getBytes(StandardCharsets.UTF_8));
        }
        final var output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        final var error = new String(process.getErrorStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, code(process), error);
        assertEquals("x\n1\n", output);
    }

    /**
     * A failed statement on a piped stdin exits 1 once every statement has run.
     */
    @Test
    void testAFailedStatementOnAPipedStdinExits1() throws IOException, InterruptedException {
        final var process = new ProcessBuilder(LaunchTests.command("-o", "csv")).directory(directory.toFile())
                .start();
        try (final var input = process.getOutputStream()) {
            input.write("SELECT nope;\nSELECT 1 AS x;\n".getBytes(StandardCharsets.UTF_8));
        }
        final var output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        final var error = new String(process.getErrorStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(1, code(process), error);
        assertEquals("x\n1\n", output);
    }

    /**
     * With stderr on stdout, each error follows the results printed before it.
     */
    @Test
    void testEachErrorFollowsTheOutputBeforeIt() throws IOException, InterruptedException {
        Files.writeString(directory.resolve("s.sql"), "SELECT 1 AS a; SELECT nope; SELECT 2 AS b;");
        final var command = Stream.concat(Stream.of("/bin/sh", "-c", "exec \"$@\" 2>&1", "sh"),
                LaunchTests.command("-o", "csv", "-f", "s.sql").stream()).toList();
        final var process = builder(command).start();
        final var output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(1, code(process), output);
        assertEquals("a\n1\nQuery failed: invalid: Unknown column: nope (for the string 'nope', use single quotes)\n"
                + "b\n2\n", output);
    }
}

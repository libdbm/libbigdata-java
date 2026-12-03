package com.libdbm.bigdata.cli;

import com.libdbm.bigdata.cli.Main.Terminal;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.core.internal.Version;
import com.libdbm.bigdata.sql.EngineOptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The REPL's lines, the output and the memory budget: the REPL passes each line as it was typed, an empty CSV
 * result's header comes from its plan, the operators' budget follows a small heap, and a broken pipe is told by the
 * output being a pipe, not by the error's text.
 */
@Timeout(120)
class ConsoleTests {

    private static final Path PARQUET = Path.of("src/test/resources/com/libdbm/bigdata/format/parquet")
            .toAbsolutePath();

    private static final String BANNER = "BigData SQL Interactive Mode v" + Version.VALUE
            + "\nType \".help\" for help, \".quit\" to exit\n\n";

    @TempDir
    private Path directory;

    /**
     * An output whose every write fails with {@code message}.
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

    private Run run(final String input, final String... arguments) {
        final var output = new ByteArrayOutputStream();
        final var error = new ByteArrayOutputStream();
        final var code = Main.run(List.of(arguments), new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8)),
                output, new PrintStream(error, true, StandardCharsets.UTF_8), Terminal.NO,
                EngineOptions.builder().directory(directory.resolve("spill")).build());
        return new Run(code, output.toString(StandardCharsets.UTF_8), error.toString(StandardCharsets.UTF_8));
    }

    /**
     * The REPL passes a line to the splitter as typed, so a literal over two lines keeps the first line's trailing
     * blanks, as {@code -f} gives it, never trimmed to {@code "a\n b"}.
     */
    @Test
    void testTheREPLPassesTheRawLine() throws IOException {
        final var text = "SELECT 'a   \n b' AS s;\n";
        final var script = Files.writeString(directory.resolve("s.sql"), text).toString();
        final var expected = "s\n\"a   \n b\"\n";
        assertEquals(new Run(0, expected, ""), run("", "-o", "csv", "-f", script));
        assertEquals(new Run(0, BANNER + "sql>    > " + expected + "sql> ", ""), run(text, "-o", "csv"));
    }

    /**
     * A CSV result of no rows prints its header from the plan, the query run once: as many column reads as the same
     * query in JSON, never a second run for the header. Duplicate names are numbered as the batches number them.
     */
    @Test
    void testAnEmptyCSVResultRunsItsQueryOnce() {
        final var sql = "SELECT * FROM '" + PARQUET.resolve("iris.parquet") + "' WHERE length(variety) > 100";
        final var json = new Counters();
        assertEquals(new Run(0, "[]\n", ""), json.measure(() -> run("", "-o", "json", "-e", sql)));
        final var csv = new Counters();
        assertEquals(new Run(0, "sepal.length,sepal.width,petal.length,petal.width,variety\n\n", ""),
                csv.measure(() -> run("", "-o", "csv", "-e", sql)));
        assertTrue(json.columns.get() > 0, "the query reads no column");
        assertEquals(json.columns.get(), csv.columns.get());
        assertEquals(new Run(0, "variety,variety_1\n\n", ""), run("", "-o", "csv", "-e", sql.replace("*",
                "variety, variety")));
        assertEquals(new Run(0, "a,a_1\n\n", ""), run("", "-o", "csv", "-e",
                "SELECT * FROM (SELECT 1 AS a) x CROSS JOIN (SELECT 2 AS a) y WHERE x.a = 5"));
    }

    /**
     * Under {@code -Xmx96m} a sort of 6M BIGINT rows spills and ends: the operators' budget is a sixth of the heap,
     * 16 MiB, as writing a run needs about three times the bytes it holds.
     */
    @Test
    void testTheBudgetFitsASmallHeap() throws IOException, InterruptedException {
        final var random = new Random(2);
        Files.writeString(directory.resolve("ints.csv"), Stream.generate(() -> Long.toString(random.nextLong(1L << 40)))
                .limit(6_000_000).collect(Collectors.joining("\n", "n\n", "\n")));
        final var launch = LaunchTests.command("-o", "csv", "-e", "SELECT n FROM 'ints.csv' ORDER BY n");
        final var command = Stream.concat(Stream.of(launch.getFirst(), "-Xmx96m", "-Djava.io.tmpdir=" + directory),
                launch.stream().skip(1)).toList();
        final var process = new ProcessBuilder(command).directory(directory.toFile())
                .redirectInput(Redirect.from(Path.of("/dev/null").toFile())).redirectOutput(Redirect.DISCARD).start();
        try {
            final var error = new String(process.getErrorStream().readAllBytes(), StandardCharsets.UTF_8);
            assertTrue(process.waitFor(90, TimeUnit.SECONDS), "the CLI did not end");
            assertEquals(0, process.exitValue(), error);
        } finally {
            process.destroyForcibly().waitFor();
        }
    }

    /**
     * A failed write to a pipe is its reader gone, whatever the error's text: glibc under a German locale says
     * {@code Datenübergabe unterbrochen (broken pipe)}. Elsewhere even {@code Broken pipe} is a failed write, exit 1.
     */
    @Test
    void testABrokenPipeIsToldByThePipeNotTheText() throws IOException {
        final var script = Files.writeString(directory.resolve("s.sql"), "SELECT 1 AS a;").toString();
        final var error = new ByteArrayOutputStream();
        assertEquals(141, Main.run(List.of("-f", script), new ByteArrayInputStream(new byte[0]),
                failing("Datenübergabe unterbrochen (broken pipe)"), new PrintStream(error, true,
                        StandardCharsets.UTF_8),
                Terminal.NO, EngineOptions.builder()
                        .directory(directory.resolve("spill")).build(),
                true));
        assertEquals("", error.toString(StandardCharsets.UTF_8));
        assertEquals(1, Main.run(List.of("-f", script), new ByteArrayInputStream(new byte[0]),
                failing("Broken pipe"), new PrintStream(error, true, StandardCharsets.UTF_8), Terminal.NO,
                EngineOptions.builder().directory(directory.resolve("spill")).build(), false));
        assertEquals("Error: io: Broken pipe\n", error.toString(StandardCharsets.UTF_8));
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

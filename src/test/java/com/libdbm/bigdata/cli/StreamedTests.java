package com.libdbm.bigdata.cli;

import com.libdbm.bigdata.cli.Main.Terminal;
import com.libdbm.bigdata.cli.internal.Printer;
import com.libdbm.bigdata.cli.internal.REPL;
import com.libdbm.bigdata.cli.internal.Shell;
import com.libdbm.bigdata.cli.internal.Shell.Settings;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.csv.CSVWriter;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.format.json.JSONWriter;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Mount;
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
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Results written as their batches arrive: byte for byte the text of the whole result, in bounded memory; and a
 * statement that throws reported as a failure.
 */
@Timeout(180)
class StreamedTests {

    @TempDir
    private Path directory;

    private EngineOptions options() {
        return EngineOptions.builder().directory(directory.resolve("spill")).build();
    }

    /**
     * {@code count} rows of an integer, a double and a text column, as a CSV file under the test's directory.
     */
    private Path rows(final int count) throws IOException {
        return Files.writeString(directory.resolve("rows.csv"), IntStream.range(0, count)
                .mapToObj(row -> row + "," + row / 8.0 + ",text " + (row % 977))
                .collect(Collectors.joining("\n", "n,x,s\n", "\n")));
    }

    private String run(final Terminal terminal, final String... arguments) {
        final var output = new ByteArrayOutputStream();
        final var error = new ByteArrayOutputStream();
        final var code = Main.run(List.of(arguments), new ByteArrayInputStream(new byte[0]), output,
                new PrintStream(error, true, StandardCharsets.UTF_8), terminal, options());
        assertEquals(0, code, error.toString(StandardCharsets.UTF_8));
        return output.toString(StandardCharsets.UTF_8);
    }

    /**
     * A result of many batches prints as the whole result did: the writers' text of the materialized table, and the
     * table with its widths from the first 100 rows. The values fixtures and the REPL transcript check each value
     * kind; this checks the joins between batches.
     */
    @Test
    void testAResultOfManyBatchesPrintsAsTheWholeResult() throws IOException {
        rows(20_000);
        final var root = directory.toString();
        final var sql = "SELECT n, x, s FROM 'rows.csv' ORDER BY n DESC";
        final var mount = new Mount(new LocalStorage(), ok(Location.parse(directory.toAbsolutePath().toString())));
        try (final var engine = ok(SQLEngine.open(options().toBuilder().mounts(List.of(mount)).build()))) {
            final var whole = ok(engine.execute(sql));
            assertEquals(ok(new CSVWriter(CSVOptions.defaults()).text(whole)) + "\n",
                    run(Terminal.NO, "--root", root, "-o", "csv", "-e", sql));
            assertEquals(ok(new JSONWriter(JSONOptions.indented()).text(whole)) + "\n",
                    run(Terminal.NO, "--root", root, "-o", "json", "-e", sql));
        }
        final var table = run(Terminal.NO, "--root", root, "-e", sql).split("\n");
        assertEquals("n     | x        | s       ", table[0]);
        assertEquals("19999 | 2499.875 | text 459", table[2]);
        assertEquals("9     | 1.125    | text 9  ", table[19992]);
        assertEquals("(20000 rows)", table[table.length - 1]);
        // A scan, whose batches arrive one by one, past the 1000 printed.
        final var capped = run(Terminal.YES, "--root", root, "-e", "SELECT n, x, s FROM 'rows.csv'").split("\n");
        assertEquals("... (19000 more rows)", capped[1002]);
        assertEquals("(20000 rows)", capped[1004]);
    }

    /**
     * 1M rows of JSON under {@code -Xmx400m}, the result never held whole.
     */
    @Test
    void testAMillionRowsOfJSONFitInAFewHundredMegabytes() throws IOException, InterruptedException {
        rows(1_000_000);
        final var out = directory.resolve("out.json");
        final var command = LaunchTests.command("--root", directory.toString(), "-o", "json", "-e",
                "SELECT n, x, s FROM 'rows.csv'");
        final var java = Stream.concat(Stream.of(command.getFirst(), "-Xmx400m"), command.stream().skip(1)).toList();
        final var process = new ProcessBuilder(java).directory(directory.toFile())
                .redirectInput(Redirect.from(Path.of("/dev/null").toFile())).redirectOutput(out.toFile()).start();
        final var error = new String(process.getErrorStream().readAllBytes(), StandardCharsets.UTF_8);
        assertTrue(process.waitFor(150, TimeUnit.SECONDS), "the CLI did not end");
        assertEquals(0, process.exitValue(), error);
        assertEquals("", error);
        try (final var lines = Files.lines(out)) {
            assertEquals(5_000_002, lines.count());
        }
        assertTrue(Files.readString(out).endsWith("    \"s\": \"text 528\"\n  }\n]\n"));
    }

    /**
     * A statement that fails (here on a closed engine, whose disposal closed the shell's session) is
     * {@code Query failed:}, and the REPL goes on.
     */
    @Test
    void testAStatementThatThrowsIsAFailureAndTheREPLGoesOn() {
        final var engine = ok(SQLEngine.open(options()));
        final var output = new ByteArrayOutputStream();
        final var error = new ByteArrayOutputStream();
        final var shell = new Shell(engine, new PrintStream(output, true, StandardCharsets.UTF_8),
                new PrintStream(error, true, StandardCharsets.UTF_8), false);
        engine.close();
        final var input = new ByteArrayInputStream("SELECT 1;\nSELECT 2;\n".getBytes(StandardCharsets.UTF_8));
        assertEquals(0, REPL.run(shell, input, new Settings("csv", false, false), true));
        final var lines = error.toString(StandardCharsets.UTF_8).lines().toList();
        assertEquals(2, lines.size(), lines.toString());
        assertTrue(lines.getFirst().startsWith("Query failed: invalid: "), lines.getFirst());
    }

    /**
     * A failed write stops the printing at once, in every format, the result's later batches unread.
     */
    @Test
    void testAFailedWriteStopsReadingTheResult() {
        final var text = "x".repeat(2000);
        final var batch = ok(Table.rows("t", IntStream.range(0, 1000).mapToObj(row -> Map.<String, Object>of("s", text))
                .toList()));
        final var failing = new PrintStream(new OutputStream() {
            @Override
            public void write(final int value) throws IOException {
                throw new IOException("No space left on device");
            }
        }, false, StandardCharsets.UTF_8);
        for (final var format : List.of("csv", "json", "table")) {
            final var pulled = new AtomicInteger();
            final var batches = Stream.generate(() -> Result.<Table, ErrorDetails>ok(batch)).limit(100)
                    .peek(_ -> pulled.incrementAndGet());
            assertFalse(Printer.print(batches, format, failing, false).ok(), format);
            assertTrue(pulled.get() <= 2, format + ": " + pulled.get() + " batches read");
        }
    }
}

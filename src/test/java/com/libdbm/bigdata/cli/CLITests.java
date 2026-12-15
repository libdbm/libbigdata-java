package com.libdbm.bigdata.cli;

import com.libdbm.bigdata.cli.Main.Terminal;
import com.libdbm.bigdata.cli.internal.Options;
import com.libdbm.bigdata.cli.internal.REPL;
import com.libdbm.bigdata.cli.internal.Shell;
import com.libdbm.bigdata.cli.internal.Shell.Outcome;
import com.libdbm.bigdata.cli.internal.Shell.Settings;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Version;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedOutputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The CLI in process: {@link Main#run} with captured streams, the spill directory set through {@link EngineOptions},
 * and {@code --root} for files. Where a test compares with a resource, the resource is the output of a reference
 * CLI, and the test names each place this CLI prints otherwise.
 */
@Timeout(60)
class CLITests {

    private static final String DECIMAL = "SELECT CAST(1.5 AS DECIMAL(10,2)) AS d";
    @TempDir
    private Path directory;

    /**
     * Run the CLI over {@code arguments} with {@code input} on stdin, output not a terminal.
     */
    Run feed(final String input, final String... arguments) {
        return run(Terminal.NO, input, arguments);
    }

    /**
     * Run the CLI over {@code arguments}, stdin empty.
     */
    Run run(final String... arguments) {
        return feed("", arguments);
    }

    /**
     * Run the CLI over {@code arguments} with {@code input} on stdin as a terminal's, output not a terminal: the
     * REPL's banner and prompts print.
     */
    Run typed(final String input, final String... arguments) {
        return run(Terminal.NO, Terminal.YES, input, arguments);
    }

    /**
     * Run the CLI over {@code arguments} with {@code input} on stdin and {@code terminal} as the output's kind.
     */
    Run run(final Terminal terminal, final String input, final String... arguments) {
        return run(terminal, Terminal.NO, input, arguments);
    }

    /**
     * Run the CLI over {@code arguments} with {@code input} on stdin, {@code stdin} as its kind and {@code terminal}
     * as the output's kind.
     */
    Run run(final Terminal terminal, final Terminal stdin, final String input, final String... arguments) {
        final var output = new ByteArrayOutputStream();
        final var error = new ByteArrayOutputStream();
        final var options = EngineOptions.builder().directory(directory.resolve("tmp").resolve("libbigdata-spill"))
                .build();
        final var code = Main.run(List.of(arguments),
                new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8)),
                new PrintStream(output, false, StandardCharsets.UTF_8),
                new PrintStream(error, false, StandardCharsets.UTF_8), terminal, stdin, options);
        return new Run(code, output.toString(StandardCharsets.UTF_8), error.toString(StandardCharsets.UTF_8));
    }

    @Test
    void testAnIntervalPrintsAsItsTextInJSON() {
        final var json = run("-o", "json", "-e", "SELECT INTERVAL 2 DAY AS i");
        assertEquals(0, json.code(), json.error());
        assertTrue(json.output().contains("\"2 days\""), json.output());
    }

    @Test
    void testADecimalPrintsAtItsScaleInTableCSVAndJSON() {
        final var table = run("-e", DECIMAL);
        assertTrue(table.output().contains("1.50"), table.output());
        final var csv = run("-o", "csv", "-e", DECIMAL);
        assertTrue(csv.output().contains("1.50"), csv.output());
        final var json = run("-o", "json", "-e", DECIMAL);
        assertEquals(0, json.code(), json.error());
        assertTrue(json.output().contains("1.50"), json.output());
        assertFalse(json.output().contains("\"1.50\""), json.output());
    }

    @Test
    void testADateEncodesInJSON() {
        final var json = run("-o", "json", "-e", "SELECT DATE '2024-01-02' AS d");
        assertEquals(0, json.code(), json.error());
        assertTrue(json.output().contains("\"d\": \"2024-01-02\"\n"), json.output());
    }

    @Test
    void testADateAndATimePrintAsCASTTextInATable() {
        final var table = run("-e", "SELECT DATE '2024-01-02' AS d, TIME '01:02:03.004' AS t");
        assertEquals(0, table.code(), table.error());
        assertTrue(table.output().contains("2024-01-02 | 01:02:03.004\n"), table.output());
    }

    @Test
    void testRepeatedCsvAndParquetLoadEveryFile() throws IOException {
        Files.writeString(directory.resolve("a.csv"), "x\n1\n");
        Files.writeString(directory.resolve("b.csv"), "y\n2\n");
        final var result = run("--root", directory.toString(), "-c", "t1:" + directory.resolve("a.csv"), "-c",
                "t2:" + directory.resolve("b.csv"), "-o", "csv", "-e", "SELECT x, y FROM t1, t2");
        assertEquals(0, result.code(), result.error());
        assertTrue(result.output().contains("1,2"), result.output());
    }

    @Test
    void testAFailingQueryExitsWithCode1() {
        final var result = run("-e", "SELECT nope FROM nowhere");
        assertEquals(1, result.code());
        assertTrue(result.error().contains("Query failed"), result.error());
        assertEquals("Query failed: missing: Table not found: nowhere\n", result.error());
    }

    @Test
    void testAFFileThatCannotBeReadIsAPlainError() {
        final var result = run("-f", directory.resolve("nope.sql").toString());
        assertEquals(1, result.code());
        assertTrue(result.error().startsWith("Error: missing: "), result.error());
        assertFalse(result.error().contains("PathNotFoundException"), result.error());
        assertFalse(result.error().contains("NoSuchFileException"), result.error());
        assertEquals("Error: missing: Cannot open file: " + directory.resolve("nope.sql")
                + " (No such file or directory)\n", result.error());
    }

    /**
     * Statements piped in print only their results, with no banner or prompts, so JSON output parses.
     */
    @Test
    void testPipedStatementsPrintOnlyTheirResults() {
        assertEquals(new Run(0, "[\n  {\n    \"x\": 1\n  }\n]\n", ""), feed("SELECT 1 AS x;\n", "-o", "json"));
    }

    /**
     * A failed piped statement fails the run: every statement runs, and the exit code is 1. A failed command does not.
     */
    @Test
    void testAFailedPipedStatementFailsTheRun() {
        final var failed = feed("SELECT nope;\nSELECT 1 AS x;\n", "-o", "csv");
        assertEquals(1, failed.code());
        assertEquals("x\n1\n", failed.output());
        assertTrue(failed.error().startsWith("Query failed: invalid: Unknown column: nope"), failed.error());
        assertEquals(1, feed("SELECT nope;\n.quit\n").code());
        final var command = feed(".schema missing\n");
        assertEquals(new Run(0, "Table \"missing\" not found\n", ""), command);
    }

    @Test
    void testAnEmptyStdinEndsTheREPLWithCode0() {
        final var result = run("-i");
        assertEquals(0, result.code(), result.error());
        assertEquals("", result.output());
    }

    @Test
    void testQuitDisposesTheEngineAndLeavesNoSpillDirectory() throws IOException {
        final var spill = directory.resolve("tmp").resolve("libbigdata-spill");
        for (final var input : List.of(".quit\n", ".exit\n", "SELECT 1;\n")) {
            final var result = feed(input, "-i");
            assertEquals(0, result.code(), result.error());
            try (final var sessions = Files.list(spill)) {
                assertEquals(List.of(), sessions.filter(Files::isDirectory).toList(), input);
            }
        }
    }

    @Test
    void testOutputWithNoArgumentNamesTheCurrentFormat() {
        final var result = feed(".output\n.quit\n", "-i", "-o", "csv");
        assertTrue(result.output().contains("Current output format: csv"), result.output());
    }

    /**
     * A load: the spec's checks, the extension in any case, and every CSV file before any Parquet.
     */
    @Test
    void testALoadChecksItsSpecAndLoadsCSVFirst() throws IOException {
        final var root = directory.toString();
        for (final var spec : List.of("t", ":x.csv", "t:")) {
            final var result = run("--root", root, "-c", spec, "-e", "SELECT 1");
            assertEquals(1, result.code(), spec);
            assertEquals("Error: invalid: CSV spec must be in format name:path\n", result.error(), spec);
        }
        final var parquet = run("--root", root, "-p", "t:x.csv", "-e", "SELECT 1");
        assertEquals("Error: invalid: x.csv is not a Parquet file (expected a .parquet extension)\n",
                parquet.error());
        final var order = run("--root", root, "-p", "b:missing.parquet", "-c", "a:missing.csv", "-e", "SELECT 1");
        assertEquals(1, order.code());
        assertEquals("Error: missing: File not found: missing.csv\n", order.error());
        assertEquals("", order.output());
        Files.writeString(directory.resolve("t.CSV"), "a\n1\n");
        final var upper = run("--root", root, "-o", "csv", "-c", "T:t.CSV", "-e", "SELECT a FROM t");
        assertEquals(0, upper.code(), upper.error());
        assertEquals("a\n1\n", upper.output());
    }

    @Test
    void testVersionMatchesPubspecYaml() throws IOException {
        // pom.xml's project version.
        final var pom = Files.readString(Path.of("pom.xml"));
        final var project = Pattern.compile("<artifactId>libbigdata</artifactId>\\s*<version>([^<]+)</version>")
                .matcher(pom);
        assertTrue(project.find());
        final var result = run("--version");
        assertTrue(result.output().contains("v" + project.group(1)), result.output());
    }

    @Test
    void testTheHelpExampleForTimingAndVerboseOutputIsValid() {
        final var result = run("--help");
        assertFalse(result.output().contains("-tv"));
        assertTrue(result.output().contains("-t --verbose"));
    }

    /**
     * The help, byte for byte, as {@code help.txt} holds it, and the command list of {@code .help}.
     */
    @Test
    void testTheHelpTextHasOneCommandList() throws IOException {
        final String expected;
        try (final var stream = Objects.requireNonNull(CLITests.class.getResourceAsStream("help.txt"))) {
            expected = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        }
        final var result = run("--help");
        assertEquals(0, result.code());
        assertEquals(expected, result.output());
        assertEquals("", result.error());
        assertEquals(expected, run("-v", "-h").output());
    }

    /**
     * One command list, with {@code .exit} and the {@code NAME:PATH} of {@code .load}.
     */
    @Test
    void testTheHelpListsTheCommandsAsTheREPLDoes() {
        final var help = run("--help").output();
        assertTrue(help.contains("  .load csv NAME:PATH    Load CSV file as table\n"), help);
        assertTrue(help.contains("  .timing on/off     Toggle query timing\n"), help);
        assertTrue(help.contains(".exit"), help);
        assertFalse(help.contains("ON/OFF"), help);
    }

    /**
     * {@code -d} loads a directory, a glob or a file as one table, with no extension asked of the path.
     */
    @Test
    void testDatasetLoadsADirectoryOrAGlobAsOneTable() throws IOException {
        Files.createDirectories(directory.resolve("events"));
        Files.writeString(directory.resolve("events/a.csv"), "id\n1\n2\n");
        Files.writeString(directory.resolve("events/b.csv"), "id\n3\n");
        assertEquals(new Run(0, "n\n3\n", ""), run("--root", directory.toString(), "-o", "csv", "-d", "events:events",
                "-e", "SELECT COUNT(*) AS n FROM events"));
        assertEquals(new Run(0, "n\n3\n", ""), run("--root", directory.toString(), "-o", "csv", "--dataset",
                "events:events/*.csv", "-e", "SELECT COUNT(*) AS n FROM events"));
        final var bad = run("--root", directory.toString(), "-d", "events", "-e", "SELECT 1");
        assertEquals(1, bad.code());
        assertTrue(bad.error().contains("spec must be in format name:path"), bad.error());
    }

    /**
     * {@code --create} lets an INSERT create a table at a missing path; without it the INSERT fails.
     */
    @Test
    void testCreateLetsAnInsertCreateATable() {
        assertEquals(1, run("--root", directory.toString(), "-e", "INSERT INTO 'made' VALUES (1)").code());
        assertFalse(Files.exists(directory.resolve("made")));
        assertEquals(0, run("--root", directory.toString(), "--create", "-e", "INSERT INTO 'made' VALUES (1)")
                .code());
        assertTrue(Files.isDirectory(directory.resolve("made/_delta_log")));
    }

    /**
     * {@code --files} registers each file and subdirectory of a directory as its own table, and reports them with
     * {@code --verbose}.
     */
    @Test
    void testFilesRegistersEachEntryAsATable() throws IOException {
        Files.createDirectories(directory.resolve("exports/logs"));
        Files.writeString(directory.resolve("exports/orders.csv"), "id\n1\n2\n");
        Files.writeString(directory.resolve("exports/logs/a.csv"), "id\n1\n");
        assertEquals(new Run(0, "n\n3\n", ""), run("--root", directory.toString(), "-o", "csv", "--files", "exports",
                "-e", "SELECT (SELECT COUNT(*) FROM orders) + (SELECT COUNT(*) FROM logs) AS n"));
        final var verbose = run("--root", directory.toString(), "-o", "csv", "--verbose", "--files", "exports", "-e",
                "SELECT 1 AS one");
        assertTrue(verbose.output().startsWith("Attached tables from exports: logs, orders\n"), verbose.output());
        final var missing = run("--root", directory.toString(), "--files", "nowhere", "-e", "SELECT 1");
        assertEquals(1, missing.code());
        assertTrue(missing.error().contains("nowhere is not a directory"), missing.error());
    }

    /**
     * The help lists {@code -d}, {@code --create} and {@code .load dataset}.
     */
    @Test
    void testTheHelpListsTheDatasetOptionAndCreate() {
        final var help = run("--help").output();
        assertTrue(help.contains("-d, --dataset"), help);
        assertTrue(help.contains("--[no-]create"), help);
        assertTrue(help.contains(".load dataset NAME:PATH"), help);
        assertTrue(help.contains("--files"), help);
        assertTrue(help.contains(".files PATH"), help);
    }

    @Test
    void testVersionPrintsTheJavaVersion() {
        final var result = run("--version");
        assertEquals(0, result.code());
        assertEquals("BigData SQL CLI v" + Version.VALUE + "\nA pure Java SQL engine for data analysis\n",
                result.output());
        assertEquals("", result.error());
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

    /**
     * The command line, against a reference CLI: each form probed, the reference answer where picocli gives it,
     * picocli's message for an argument error and, where picocli takes what the reference refuses or the reverse,
     * picocli's answer.
     */
    @Nested
    class Arguments {

        private static Options parse(final String... arguments) {
            return ok(Options.parse(List.of(arguments)));
        }

        /**
         * The message alone, without the exception's type, exit 1.
         */
        @Test
        void testAnArgumentErrorIsItsMessageAlone() {
            final var result = run("--bogus");
            assertEquals(1, result.code());
            assertEquals("Error: Unknown option: '--bogus'\n", result.error());
            assertEquals("", result.output());
        }

        @Test
        void testEachRefusedFormIsAnErrorWithPicocliSMessage() {
            final var messages = new LinkedHashMap<List<String>, String>();
            messages.put(List.of("--out", "json"), "Unknown option: '--out'");
            messages.put(List.of("-x"), "Unknown option: '-x'");
            messages.put(List.of("--no-root"), "Unknown option: '--no-root'");
            messages.put(List.of("--no-csv"), "Unknown option: '--no-csv'");
            messages.put(List.of("-e"), "Missing required parameter for option '--execute' (SQL)");
            messages.put(List.of("-o"), "Missing required parameter for option '--output' (FORMAT)");
            messages.put(List.of("-oj"),
                    "Invalid value for option '--output': expected one of [table, json, csv] (case-sensitive) but "
                            + "was 'j'");
            messages.put(List.of("-o", "JSON"),
                    "Invalid value for option '--output': expected one of [table, json, csv] (case-sensitive) but "
                            + "was 'JSON'");
            messages.put(List.of("--timing=x"), "Invalid value for option '--timing': 'x' is not a boolean");
            messages.put(List.of("--help=x"), "Invalid value for option '--help': 'x' is not a boolean");
            messages.forEach((arguments, message) -> {
                final var result = run(arguments.toArray(String[]::new));
                assertEquals(1, result.code(), arguments.toString());
                assertEquals("Error: " + message + "\n", result.error(), arguments.toString());
                assertEquals("", result.output(), arguments.toString());
            });
        }

        @Test
        void testOptionsTakeTheirValueAsPackageArgsDoes() {
            assertEquals("csv", parse("--output=csv").output());
            assertEquals("csv", parse("--output", "csv").output());
            assertEquals("json", parse("-ojson").output());
            assertEquals("json", parse("-o", "json").output());
            assertEquals("table", parse().output());
            // A value is the next argument, whatever it looks like.
            assertEquals("-1", parse("-e", "-1").execute());
            assertEquals(List.of("t:a.csv"), parse("-ct:a.csv").csv());
            assertNull(parse().execute());
            assertNull(parse().root());
        }

        @Test
        void testFlagsCollapseAndNegate() {
            final var collapsed = parse("-ti");
            assertTrue(collapsed.timing());
            assertTrue(collapsed.interactive());
            assertFalse(collapsed.verbose());
            assertFalse(parse("-t", "--no-timing").timing());
            assertFalse(parse("--no-verbose").verbose());
            assertTrue(parse("--verbose").verbose());
            assertFalse(parse("--no-help").help());
        }

        @Test
        void testASingleOptionRepeatedKeepsItsLastValue() {
            assertEquals("SELECT 2", parse("-e", "SELECT 1", "-e", "SELECT 2").execute());
            assertEquals("csv", parse("-o", "json", "-o", "csv").output());
            final var result = run("-o", "csv", "-e", "SELECT 1 AS a", "-e", "SELECT 2 AS b");
            assertEquals(0, result.code(), result.error());
            assertEquals("b\n2\n", result.output());
        }

        @Test
        void testARepeatableOptionKeepsEveryValueInOrder() {
            final var options = parse("-c", "b:b.csv", "-p", "p:p.parquet", "--csv", "a:a.csv", "-c", "c:x,y.csv");
            assertEquals(List.of("b:b.csv", "a:a.csv", "c:x,y.csv"), options.csv());
            assertEquals(List.of("p:p.parquet"), options.parquet());
        }

        @Test
        void testOptionsAfterTheStatementAndAfterTheEndOfOptions() throws IOException {
            final var trailing = parse("SELECT", "1", "-t");
            assertTrue(trailing.timing());
            assertEquals(List.of("SELECT", "1"), trailing.rest());
            final var ended = parse("--", "-e", "x");
            assertNull(ended.execute());
            assertEquals(List.of("-e", "x"), ended.rest());
            // No @file expansion, as package:args has none.
            final var file = Files.writeString(directory.resolve("arguments.txt"), "-t\n");
            final var at = parse("@" + file);
            assertFalse(at.timing());
            assertEquals(List.of("@" + file), at.rest());
            assertEquals("@" + file, parse("-e", "@" + file).execute());
        }

        /**
         * Where picocli takes what package:args refuses, or reads a form otherwise: picocli's answer.
         */
        @Test
        void testTheFormsPicocliReadsOtherwise() {
            // args: Option "-e" must be a flag to be in a collapsed "-".
            final var cluster = parse("-te", "SQL");
            assertTrue(cluster.timing());
            assertEquals("SQL", cluster.execute());
            // args: Flag option "--timing" should not be given a value.
            assertTrue(parse("--timing=true").timing());
            // args: the value "=X".
            assertEquals("X", parse("-e=X").execute());
            // args: Could not find an option or flag "-1".
            assertEquals(List.of("-1"), parse("-1").rest());
            // args: a value holding a line break after = is not an option, and lands in the rest.
            assertEquals("a\nb", parse("--execute=a\nb").execute());
        }

        @Test
        void testTheRestIsOneStatementAndExecuteWinsOverIt() {
            final var rest = run("-o", "csv", "SELECT", "1", "AS", "a");
            assertEquals(0, rest.code(), rest.error());
            assertEquals("a\n1\n", rest.output());
            final var both = run("-o", "csv", "-e", "SELECT 2 AS b", "SELECT", "1", "AS", "a");
            assertEquals(0, both.code(), both.error());
            assertEquals("b\n2\n", both.output());
            final var failed = run("SELECT", "nope", "FROM", "nowhere");
            assertEquals(1, failed.code());
            assertEquals("Query failed: missing: Table not found: nowhere\n", failed.error());
        }
    }

    /**
     * The three output formats, against the reference output.
     */
    @Nested
    class Output {

        private static final Path RESOURCES = Path.of("src/test/resources/com/libdbm/bigdata/cli");

        private static final List<String> VALUES = List.of("SELECT 1 AS a, 2.5 AS b, CAST(1.5 AS DECIMAL(10,2)) AS d, "
                + "DATE '2024-01-02' AS dt, TIMESTAMP '2024-01-02 03:04:05.678' AS ts, TIME '01:02:03.004' AS t, "
                + "INTERVAL 2 DAY AS i, TRUE AS bo, 'x\"y,z' AS s, NULL AS n, CAST(0.1 AS FLOAT) AS f, 1e20 AS big, "
                + "CAST('a\\b' AS BLOB) AS bl",
                "SELECT CAST('NaN' AS DOUBLE) AS a, CAST('Infinity' AS DOUBLE) AS b, CAST('-Infinity' AS DOUBLE) AS c",
                "SELECT * FROM 'nested.jsonl'", "SELECT * FROM 'map.parquet'", "SELECT 1 AS a WHERE 1 = 0");

        /**
         * {@code count} rows of one column {@code n}, as a CSV file under the test's directory.
         */
        private Path rows(final int count) throws IOException {
            return Files.writeString(directory.resolve("rows.csv"), "n\n" + IntStream.range(0, count)
                    .mapToObj(Integer::toString).collect(Collectors.joining("\n", "", "\n")));
        }

        /**
         * Every value kind, a NULL, the non-finite doubles, a list, a struct, a map and no rows, in each format: the
         * bytes the reference CLI prints (the resources {@code values.<format>.txt}; {@code map.parquet} is written by
         * the reference writer), but for JSON's {@code (n rows)}, which this CLI does not print, and the empty line
         * closing the map's CSV, whose last row is a NULL.
         */
        @Test
        void testEveryValueKindPrints() throws IOException {
            // The JSON Lines file is written here, so the suites that read every JSON resource do not read it.
            Files.writeString(directory.resolve("nested.jsonl"), "{\"s\": {\"a\": 1, \"b\": \"x\"}, "
                    + "\"l\": [1, null, 3], \"e\": null}\n{\"s\": null, \"l\": [], \"e\": 2}\n");
            Files.copy(RESOURCES.resolve("map.parquet"), directory.resolve("map.parquet"));
            for (final var format : Options.FORMATS) {
                final var printed = new StringBuilder();
                for (final var sql : VALUES) {
                    final var result = run("--root", directory.toString(), "-o", format, "-e", sql);
                    assertEquals(0, result.code(), result.error());
                    printed.append(result.output());
                }
                assertEquals(Files.readString(RESOURCES.resolve("values." + format + ".txt")), printed.toString(),
                        format);
            }
        }

        /**
         * JSON output is the array alone, so stdout parses as one document.
         */
        @Test
        void testJSONOutputHasNoRowCountAfterIt() {
            assertEquals("[\n  {\n    \"a\": 1\n  }\n]\n", run("-o", "json", "-e", "SELECT 1 AS a").output());
            assertEquals("[]\n", run("-o", "json", "-e", "SELECT 1 AS a WHERE 1 = 0").output());
        }

        @Test
        void testATableCountsItsRowsAndPadsEveryCell() {
            assertEquals("a  \n---\n1  \n\n(1 rows)\n", run("-e", "SELECT 1 AS a").output());
            assertEquals("(0 rows)\n", run("-e", "SELECT 1 AS a WHERE 1 = 0").output());
        }

        /**
         * A column is at most 50 wide, a longer cell printed whole; a column's width is its first 100 cells'.
         */
        @Test
        void testAColumnIsThreeToFiftyWideAndACellIsNeverCut() throws IOException {
            final var text = "x".repeat(60);
            final var wide = run("-e", "SELECT '" + text + "' AS s, 1 AS n").output().split("\n");
            assertEquals("s" + " ".repeat(49) + " | n  ", wide[0]);
            assertEquals(text + " | 1  ", wide[2]);
            Files.writeString(directory.resolve("late.csv"), "s\n" + "a\n".repeat(100) + "bbbbbbbb\n");
            final var late = run("--root", directory.toString(), "-e", "SELECT s FROM 'late.csv'").output()
                    .split("\n");
            assertEquals("s  ", late[0]);
            assertEquals("bbbbbbbb", late[102]);
        }

        @Test
        void testATerminalPrintsAtMost1000Rows() throws IOException {
            rows(1005);
            final var root = directory.toString();
            final var capped = run(Terminal.YES, "", "--root", root, "-e", "SELECT n FROM 'rows.csv'").output()
                    .split("\n");
            assertEquals(2 + 1000 + 3, capped.length);
            assertEquals("999", capped[1001]);
            assertEquals("... (5 more rows)", capped[1002]);
            assertEquals("(1005 rows)", capped[1004]);
            final var piped = run(Terminal.NO, "", "--root", root, "-e", "SELECT n FROM 'rows.csv'").output()
                    .split("\n");
            assertEquals(2 + 1005 + 2, piped.length);
            assertEquals("1004", piped[1006]);
            assertEquals("(1005 rows)", piped[1008]);
            rows(1000);
            final var exact = run(Terminal.YES, "", "--root", root, "-e", "SELECT n FROM 'rows.csv'").output();
            assertFalse(exact.contains("more rows"), exact);
            final var csv = run(Terminal.YES, "", "--root", root, "-o", "csv", "-e", "SELECT n FROM 'rows.csv'");
            assertEquals(1000 + 1, csv.output().lines().count());
        }

        @Test
        void testTimingAndVerbosePrintAroundTheResult() throws IOException {
            Files.writeString(directory.resolve("t.csv"), "a\n1\n");
            final var result = run("--root", directory.toString(), "-t", "--verbose", "-o", "csv", "-c",
                    "t:t.csv", "-e", "SELECT a FROM t");
            assertEquals(0, result.code(), result.error());
            final var lines = result.output().split("\n", -1);
            assertEquals(List.of("Loading CSV file: t.csv as table \"t\"...",
                    "Successfully loaded CSV file as table \"t\"", "Executing: SELECT a FROM t", "-".repeat(60)),
                    List.of(lines).subList(0, 4));
            assertTrue(lines[4].matches("Execution time: \\d+ms"), lines[4]);
            assertEquals(List.of("", "a", "1", ""), List.of(lines).subList(5, lines.length));
            final var failed = run("-t", "--verbose", "-e", "SELECT nope FROM nowhere");
            assertEquals("Executing: SELECT nope FROM nowhere\n" + "-".repeat(60) + "\n", failed.output());
            final var missing = run("--root", directory.toString(), "--verbose", "-c", "t:missing.csv");
            assertEquals("Loading CSV file: missing.csv as table \"t\"...\n", missing.output());
            final var quiet = run("--root", directory.toString(), "--no-verbose", "-o", "csv", "-c", "t:t.csv", "-e",
                    "SELECT a FROM t");
            assertEquals("a\n1\n", quiet.output());
        }

        /**
         * A value the writer refuses is {@code Error: <kind>: <message>}, nothing printed.
         */
        @Test
        void testAResultTheWriterRefusesIsAnError() {
            try (final var engine = ok(SQLEngine.open(EngineOptions.builder().directory(directory.resolve("spill"))
                    .build()))) {
                ok(engine.register("t", ok(Table.rows("t", List.of(Map.of("l", List.of("\ud800")))))));
                final var output = new ByteArrayOutputStream();
                final var error = new ByteArrayOutputStream();
                final var shell = new Shell(engine, new PrintStream(output, true, StandardCharsets.UTF_8),
                        new PrintStream(error, true, StandardCharsets.UTF_8), false);
                assertEquals(Outcome.UNWRITTEN, shell.query("SELECT l FROM t", new Settings("json", false, false)));
                assertEquals("", output.toString(StandardCharsets.UTF_8));
                assertEquals("Error: invalid: Column \"l\" value at index 0 holds an unpaired UTF-16 surrogate, "
                        + "which UTF-8 cannot represent\n", error.toString(StandardCharsets.UTF_8));
                assertEquals(Outcome.DONE, shell.query("SELECT l FROM t", new Settings("table", false, false)));
                assertEquals(Outcome.FAILED, shell.query("SELECT nope", new Settings("json", false, false)));
            }
        }
    }

    @Nested
    class Root {

        private Path root;
        private Path file;
        private Path outside;

        @BeforeEach
        void setup() throws IOException {
            root = Files.createTempDirectory(directory, "root_");
            file = root.resolve("people.csv");
            Files.writeString(file, "name,age\nann,30\nbob,40\n");
            outside = Files.createTempDirectory(directory, "outside_").resolve("x.csv");
            Files.writeString(outside, "a\n1\n");
        }

        @Test
        void testAQueryReadsAnAbsolutePathUnderTheRoot() {
            final var result = run("--root", root.toString(), "-o", "csv", "-e",
                    "SELECT COUNT(*) AS n FROM '" + file + "'");
            assertEquals(0, result.code(), result.error());
            assertTrue(result.output().contains("2"), result.output());
        }

        @Test
        void testWithoutRootAnAbsolutePathIsRefused() {
            final var result = run("-e", "SELECT COUNT(*) FROM '" + file + "'");
            assertEquals(1, result.code());
            assertTrue(result.error().contains("denied"), result.error());
        }

        @Test
        void testCsvLoadsAnAbsolutePathUnderTheRoot() {
            final var result = run("--root", root.toString(), "-o", "csv", "-c", "people:" + file, "-e",
                    "SELECT MAX(age) AS m FROM people");
            assertEquals(0, result.code(), result.error());
            assertTrue(result.output().contains("40"), result.output());
        }

        @Test
        void testAPathOutsideTheRootIsRefused() {
            final var query = run("--root", root.toString(), "-e", "SELECT * FROM '" + outside + "'");
            assertEquals(1, query.code());
            assertTrue(query.error().contains("denied"), query.error());
            final var load = run("--root", root.toString(), "-c", "x:" + outside, "-e", "SELECT 1");
            assertEquals(1, load.code());
            assertTrue(load.error().contains("denied"), load.error());
            assertTrue(load.error().startsWith("Error: denied: "), load.error());
        }

        @Test
        void testARelativePathResolvesAgainstTheRoot() {
            final var result = run("--root", root.toString(), "-o", "csv", "-e",
                    "SELECT COUNT(*) AS n FROM 'people.csv'");
            assertEquals(0, result.code(), result.error());
            assertTrue(result.output().contains("2"), result.output());
        }

        @Test
        void testAMissingRootExitsBeforeAnyQuery() {
            final var result = run("--root", root.resolve("missing").toString(), "-e", "SELECT 1 AS one");
            assertEquals(1, result.code());
            assertTrue(result.error().contains("is not a directory"), result.error());
            assertFalse(result.output().contains("one"), result.output());
            assertEquals("Error: --root \"" + root.resolve("missing") + "\" is not a directory\n", result.error());
        }

        @Test
        void testTheRootStillAllowsWritesSuchAsCREATEVIEW() {
            final var result = feed("CREATE VIEW v AS (SELECT * FROM 'people.csv');\n"
                    + "SELECT COUNT(*) AS n FROM v;\n" + ".quit\n", "--root", root.toString(), "-i", "-o", "csv");
            assertEquals(0, result.code(), result.error());
            assertFalse((result.output() + result.error()).contains("failed"), result.output() + result.error());
            assertTrue(result.output().contains("2"), result.output());
            assertTrue(result.output().contains("n\n2\nGoodbye!\n"), result.output());
        }

        /**
         * A regular file is not a directory.
         */
        @Test
        void testARootThatIsAFileExitsBeforeAnyQuery() {
            final var result = run("--root", file.toString(), "-e", "SELECT 1 AS one");
            assertEquals(1, result.code());
            assertEquals("Error: --root \"" + file + "\" is not a directory\n", result.error());
        }
    }

    @Nested
    class Correctness {

        private Path root;

        @BeforeEach
        void setup() throws IOException {
            root = Files.createTempDirectory(directory, "correct_");
        }

        @Test
        void testAScriptSplitsOnSemicolonsOutsideStringsAndComments() throws IOException {
            final var script = Files.writeString(root.resolve("script.sql"), "SELECT 'a;b' AS s; -- c;d\n"
                    + "SELECT 2 AS n /* ; */;\n");
            final var result = run("--root", root.toString(), "-o", "csv", "-f", script.toString());
            assertEquals(0, result.code(), result.error());
            assertTrue(result.output().contains("a;b"), result.output());
            assertTrue(result.output().contains("n\n2"), result.output());
            assertEquals("s\na;b\nn\n2\n", result.output());
        }

        @Test
        void testLoadingWithoutAQueryOpensTheREPLTablesDoesNotGuessRows() throws IOException {
            Files.writeString(root.resolve("t.csv"), "a,b\n1,2\n");
            final var result = feed(".tables\n", "--root", root.toString(), "-c", "t:" + root.resolve("t.csv"));
            assertEquals(0, result.code(), result.error());
            assertTrue(result.output().contains("t (2 columns)"), result.output());
            assertFalse(result.output().contains("0 rows"), result.output());
        }

        @Test
        void testALoadPathMayContainAColon() throws IOException {
            final var folder = Files.createDirectory(root.resolve("x:y"));
            Files.writeString(folder.resolve("t.csv"), "a,b\n1,2\n");
            final var result = run("--root", root.toString(), "-o", "csv", "-c", "t:" + folder.resolve("t.csv"),
                    "-e", "SELECT a FROM t");
            assertEquals(0, result.code(), result.error());
            assertTrue(result.output().contains("a\n1"), result.output());
        }

        @Test
        void testACSVLoadRefusesAParquetFile() throws IOException {
            Files.writeString(root.resolve("t.parquet"), "");
            final var result = run("--root", root.toString(), "-c", "t:" + root.resolve("t.parquet"), "-e",
                    "SELECT 1");
            assertEquals(1, result.code());
            assertTrue(result.error().contains("CSV"), result.error());
            assertEquals("Error: invalid: " + root.resolve("t.parquet")
                    + " is not a CSV file (expected a .csv extension)\n", result.error());
        }

        @Test
        void testOCsvQuotesHeadersCarriageReturnsAndEveryValueType() throws IOException {
            Files.writeString(root.resolve("t.csv"), "s\n\"x\ry\"\n");
            final var result = run("--root", root.toString(), "-o", "csv", "-c", "t:" + root.resolve("t.csv"), "-e",
                    "SELECT s AS \"a,b\" FROM t");
            assertEquals(0, result.code(), result.error());
            assertTrue(result.output().startsWith("\"a,b\"\n\"x\ry\"\n"), result.output());
        }

        @Test
        void testTheRuleUnderTheHeaderIsAsWideAsTheHeader() {
            final var result = run("-e", "SELECT 1 AS a, 2 AS b");
            final var lines = result.output().split("\n", -1);
            assertEquals("-".repeat(lines[0].length()), lines[1]);
        }

        @Test
        void testHelpNamesTheInstalledCommandAndDoesNotPromiseAPlan() {
            final var result = run("--help");
            assertTrue(result.output().contains("Usage: libbigdata"));
            assertFalse(result.output().contains("query plan"));
        }
    }

    /**
     * {@code -f}: the script read from the working directory, split into statements, each statement run.
     */
    @Nested
    class Scripts {

        private Path write(final String name, final byte[] bytes) throws IOException {
            return Files.write(directory.resolve(name), bytes);
        }

        /**
         * The reference CLI's words for a script it cannot read, under this library's kind.
         */
        @Test
        void testAScriptThatCannotBeReadIsAnError() throws IOException {
            final var folder = Files.createDirectory(directory.resolve("dir.sql"));
            final var opened = run("-f", folder.toString());
            assertEquals(1, opened.code());
            assertEquals("Error: io: Cannot open file: " + folder + " (Is a directory)\n", opened.error());
            final var bad = write("bad.sql", new byte[]{'S', 'E', 'L', 'E', 'C', 'T', ' ', (byte) 0xFF, ';'});
            final var decoded = run("-f", bad.toString(), "-e", "SELECT 1");
            assertEquals(0, decoded.code(), "-e wins over -f, which is not read");
            final var corrupt = run("-f", bad.toString());
            assertEquals(1, corrupt.code());
            assertEquals("Error: corrupt: Failed to decode data using encoding 'utf-8': " + bad
                    + " (at byte offset 7)\n",
                    corrupt.error());
            assertEquals("", corrupt.output());
        }

        @Test
        void testAnEmptyScriptRunsNothing() throws IOException {
            final var empty = write("empty.sql", new byte[0]);
            assertEquals(new Run(0, "", ""), run("-f", empty.toString()));
            final var comments = write("comments.sql", "-- nothing\n/* here */\n".getBytes(StandardCharsets.UTF_8));
            assertEquals(new Run(0, "", ""), run("-f", comments.toString()));
        }

        @Test
        void testAByteOrderMarkAndCRLFAreRead() throws IOException {
            final var script = write("bom.sql", "\uFEFFSELECT 1 AS a;\r\nSELECT 2 AS b;\r\n"
                    .getBytes(StandardCharsets.UTF_8));
            assertEquals(new Run(0, "a\n1\nb\n2\n", ""), run("-o", "csv", "-f", script.toString()));
        }

        /**
         * A failed statement does not stop the rest, and the run exits 1; verbose numbers each statement.
         */
        @Test
        void testEveryStatementRunsAndAFailureExits1() throws IOException {
            final var script = write("fail.sql", "SELECT 1 AS a;\nSELECT nope;\nSELECT 2 AS b"
                    .getBytes(StandardCharsets.UTF_8));
            final var result = run("-o", "csv", "--verbose", "-f", script.toString());
            assertEquals(1, result.code());
            final var rule = "-".repeat(60);
            assertEquals("\nExecuting statement 1/3\nExecuting: SELECT 1 AS a\n" + rule + "\na\n1\n"
                    + "\nExecuting statement 2/3\nExecuting: SELECT nope\n" + rule + "\n"
                    + "\nExecuting statement 3/3\nExecuting: SELECT 2 AS b\n" + rule + "\nb\n2\n", result.output());
            assertEquals("Query failed: invalid: Unknown column: nope (for the string 'nope', use single quotes)\n",
                    result.error());
            assertEquals(new Run(0, "a\n1\n", ""), run("-o", "csv", "-i", "-f", write("one.sql",
                    "SELECT 1 AS a".getBytes(StandardCharsets.UTF_8)).toString()));
        }
    }

    /**
     * The REPL against the reference output, but for the places each test names.
     */
    @Nested
    class Interactive {

        private static final Path RESOURCES = Path.of("src/test/resources/com/libdbm/bigdata/cli");

        private static final String BANNER = "BigData SQL Interactive Mode v" + Version.VALUE
                + "\nType \".help\" for help, \".quit\" to exit\n\n";

        /**
         * Every command and its messages, and statements over several lines, a blank line, a failure and a comment:
         * the reference CLI's stdout for {@code repl.in.txt} ({@code repl.out.txt}), its version and its
         * {@code .help} list's {@code .quit} line replaced.
         */
        @Test
        void testEveryCommandPrints() throws IOException {
            Files.writeString(directory.resolve("t.csv"), "a,b\n1,2\n");
            final var reference = Files.readString(RESOURCES.resolve("repl.out.txt"));
            final var expected = reference
                    .replace("Interactive Mode v3.0.0\n", "Interactive Mode v" + Version.VALUE + "\n")
                    .replace("  .quit              Exit\n", "  .quit, .exit       Exit\n")
                    // This CLI adds .load dataset.
                    .replace("  .load parquet NAME:PATH Load Parquet file as table\n", "  .load parquet NAME:PATH "
                            + "Load Parquet file as table\n  .load dataset NAME:PATH Load a directory, glob or file "
                            + "as one table\n  .files PATH        Register each file and subdirectory of a directory "
                            + "as a table\n")
                    .replace("Usage: .load csv|parquet NAME:PATH", "Usage: .load csv|parquet|dataset NAME:PATH");
            final var result = typed(Files.readString(RESOURCES.resolve("repl.in.txt")), "--root",
                    directory.toString(), "-o", "csv");
            assertEquals(0, result.code(), result.error());
            assertEquals(expected, result.output());
            assertEquals("Query failed: invalid: Unknown column: nope (for the string 'nope', use single quotes)\n",
                    result.error());
        }

        /**
         * {@code .load dataset} loads a directory as one table.
         */
        @Test
        void testLoadDatasetLoadsADirectory() throws IOException {
            Files.createDirectories(directory.resolve("events"));
            Files.writeString(directory.resolve("events/a.csv"), "id\n1\n");
            final var result = typed(".load dataset events:events\nSELECT COUNT(*) AS n FROM events;\n", "--root",
                    directory.toString(), "-o", "csv");
            assertEquals(BANNER + "sql> Loading dataset: events as table \"events\"...\n"
                    + "Successfully loaded dataset as table \"events\"\nsql> n\n1\nsql> ", result.output());
        }

        /**
         * {@code .files} registers each entry of a directory and prints their names.
         */
        @Test
        void testFilesAttachesADirectory() throws IOException {
            Files.createDirectories(directory.resolve("exports"));
            Files.writeString(directory.resolve("exports/a.csv"), "id\n1\n");
            Files.writeString(directory.resolve("exports/b.csv"), "id\n2\n");
            final var result = typed(".files exports\nSELECT id FROM b;\n.files\n", "--root", directory.toString(),
                    "-o", "csv");
            assertEquals(BANNER + "sql> Attached tables from exports: a, b\nsql> id\n2\nsql> Usage: .files PATH\n"
                    + "sql> ", result.output());
        }

        /**
         * {@code .schema} finds a table in any case, as SQL does.
         */
        @Test
        void testASchemaReadsTheTableInAnyCase() throws IOException {
            Files.writeString(directory.resolve("t.csv"), "a,b\n1,2\n");
            final var result = typed(".load csv People:t.csv\n.schema People\n.schema PEOPLE\n.schema nobody\n",
                    "--root", directory.toString());
            assertEquals(BANNER + "sql> Loading CSV file: t.csv as table \"People\"...\n"
                    + "Successfully loaded CSV file as table \"People\"\n"
                    + "sql> Schema for People:\n  a: int64\n  b: int64\n"
                    + "sql> Schema for PEOPLE:\n  a: int64\n  b: int64\n"
                    + "sql> Table \"nobody\" not found\nsql> ", result.output());
        }

        /**
         * A statement ends at a {@code ;} with white space after it.
         */
        @Test
        void testAStatementEndsAtASemicolonFollowedBySpace() {
            final var result = typed("SELECT 1 AS a\nFROM (SELECT 1); \nSELECT 2 AS b;\n", "-o", "csv");
            assertEquals(new Run(0, BANNER + "sql>    > a\n1\nsql> b\n2\nsql> ", ""), result);
        }

        /**
         * The REPL's statements split as {@code -f}'s, quotes and comments kept whole.
         */
        @Test
        void testTheREPLSplitsStatementsAsAScriptDoes() {
            final var result = typed("SELECT 'x;\ny' AS s;\nSELECT 1 AS a; SELECT 2 AS b;\nSELECT 'a' AS s; -- c\n"
                    + "SELECT 3 AS c;\nSELECT 4\nAS d; SELECT\n5 AS e;\n", "-o", "csv");
            assertEquals(new Run(0, BANNER + "sql>    > s\n\"x;\ny\"\nsql> a\n1\nb\n2\nsql> s\na\nsql> c\n3\n"
                    + "sql>    >    > d\n4\ne\n5\nsql> ", ""), result);
        }

        /**
         * A command's words are split on runs of white space; {@code .load}'s path is the rest of the line.
         */
        @Test
        void testACommandSplitsOnRunsOfWhiteSpace() throws IOException {
            Files.writeString(directory.resolve("a  b.csv"), "a\n1\n");
            final var result = typed(".load   csv   t:a  b.csv\n.schema  t\n.output \t json\n", "--root",
                    directory.toString());
            assertEquals(BANNER + "sql> Loading CSV file: a  b.csv as table \"t\"...\n"
                    + "Successfully loaded CSV file as table \"t\"\n"
                    + "sql> Schema for t:\n  a: int64\nsql> Output format set to: json\nsql> ", result.output());
        }

        /**
         * The end of the input runs the statement left open.
         */
        @Test
        void testTheEndOfInputRunsTheStatementLeftOpen() {
            assertEquals(new Run(0, BANNER + "sql>    >    > a\n1\nsql> ", ""), typed("SELECT 1\nAS a", "-o", "csv"));
            final var quote = typed("SELECT 'x\n", "-o", "csv");
            assertEquals(0, quote.code());
            assertTrue(quote.error().startsWith("Query failed: invalid: SQL Parse Error"), quote.error());
        }

        /**
         * The settings commands change how later results print.
         */
        @Test
        void testTheSettingsApplyToLaterStatements() {
            final var result = typed("SELECT 1 AS a;\n.output json\n.verbose ON\nSELECT 2 AS b;\n.verbose off\n"
                    + ".output table\n.timing on\nSELECT 3 AS c;\n", "-o", "csv");
            final var output = result.output().replaceAll("Execution time: \\d+ms", "Execution time: Nms");
            assertEquals(BANNER + "sql> a\n1\nsql> Output format set to: json\nsql> Verbose output enabled\n"
                    + "sql> Executing: SELECT 2 AS b\n" + "-".repeat(60) + "\n[\n  {\n    \"b\": 2\n  }\n]\n"
                    + "sql> Verbose output disabled\nsql> Output format set to: table\nsql> Timing enabled\n"
                    + "sql> Execution time: Nms\n\nc  \n---\n3  \n\n(1 rows)\nsql> ", output);
        }

        /**
         * A line past 4194304 characters is refused unread and its statement dropped; the REPL goes on.
         */
        @Test
        void testALineOverTheCapIsRefusedAndTheREPLGoesOn() {
            final var longer = "x".repeat(4 * (1 << 20) + 1);
            for (final var input : List.of("SELECT 1 AS a;\n" + longer + "\nSELECT 2 AS b;\n",
                    "SELECT 1 AS a;\nSELECT\n" + longer + "\r\nSELECT 2 AS b;\n")) {
                final var result = typed(input, "-o", "csv");
                assertEquals(0, result.code());
                assertTrue(result.output().endsWith("sql> a\n1\nsql> " + (input.contains("\r") ? "   > " : "")
                        + "sql> b\n2\nsql> "), result.output());
                assertEquals("Error: limit: Line is longer than 4194304 characters\n", result.error());
            }
        }

        /**
         * A failed statement leaves the exit code 0; a result the writer refuses sets it to 1.
         */
        @Test
        void testAFailedStatementLeavesCode0AndAnUnwrittenResultCode1() {
            final var failed = typed("SELECT nope;\nSELECT 1 AS a;\n", "-o", "csv");
            assertEquals(0, failed.code());
            assertTrue(failed.output().endsWith("sql> sql> a\n1\nsql> "), failed.output());
            try (final var engine = ok(SQLEngine.open(EngineOptions.builder().directory(directory.resolve("spill"))
                    .build()))) {
                ok(engine.register("t", ok(Table.rows("t", List.of(Map.of("l", List.of("\ud800")))))));
                final var output = new ByteArrayOutputStream();
                final var error = new ByteArrayOutputStream();
                final var shell = new Shell(engine, new PrintStream(output, true, StandardCharsets.UTF_8),
                        new PrintStream(error, true, StandardCharsets.UTF_8), false);
                final var input = new ByteArrayInputStream("SELECT l FROM t;\nSELECT 1 AS a;\n"
                        .getBytes(StandardCharsets.UTF_8));
                assertEquals(1, REPL.run(shell, input, new Settings("json", false, false), true));
                assertTrue(output.toString(StandardCharsets.UTF_8).endsWith("sql> sql> [\n  {\n    \"a\": 1\n  }\n]\n"
                        + "sql> "), output.toString(StandardCharsets.UTF_8));
            }
        }

        /**
         * Everything printed before a prompt is out of the buffer when the REPL waits for the next line.
         */
        @Test
        void testTheOutputIsFlushedBeforeEachPrompt() {
            final var bytes = new ByteArrayOutputStream();
            final var output = new PrintStream(new BufferedOutputStream(bytes, 1 << 16), false,
                    StandardCharsets.UTF_8);
            final var seen = new ArrayList<String>();
            final var lines = new ArrayDeque<>(List.of("SELECT 1 AS a\n", "FROM (SELECT 1);\n", ".output\n"));
            // One line a read, recording what has reached the bytes when the REPL asks for it.
            final var input = new InputStream() {
                @Override
                public int read() {
                    throw new UnsupportedOperationException();
                }

                @Override
                public int read(final byte[] buffer, final int offset, final int length) {
                    seen.add(bytes.toString(StandardCharsets.UTF_8));
                    if (lines.isEmpty()) {
                        return -1;
                    }
                    final var line = lines.removeFirst().getBytes(StandardCharsets.UTF_8);
                    System.arraycopy(line, 0, buffer, offset, line.length);
                    return line.length;
                }
            };
            final var error = new PrintStream(new ByteArrayOutputStream(), false, StandardCharsets.UTF_8);
            final var code = Main.run(List.of("-o", "csv"), input, output, error, Terminal.NO, Terminal.YES,
                    EngineOptions.builder().directory(directory.resolve("spill")).build());
            assertEquals(0, code);
            assertEquals(List.of(BANNER + "sql> ", BANNER + "sql>    > ", BANNER + "sql>    > a\n1\nsql> ",
                    BANNER + "sql>    > a\n1\nsql> Current output format: csv\nsql> "), seen);
        }
    }
}

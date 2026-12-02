package com.libdbm.bigdata.cli;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import com.libdbm.bigdata.cli.Main.Terminal;
import com.libdbm.bigdata.core.internal.Version;
import com.libdbm.bigdata.sql.EngineOptions;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The statements {@code -f} and the REPL run, split as the parser reads them, and a REPL statement of
 * many lines read in linear time.
 */
@Timeout(60)
class SplitTests {

    private static final String BANNER = "BigData SQL Interactive Mode v" + Version.VALUE
            + "\nType \".help\" for help, \".quit\" to exit\n\n";

    @TempDir
    private Path directory;

    private Run run(final String input, final String... arguments) {
        final var output = new ByteArrayOutputStream();
        final var error = new ByteArrayOutputStream();
        final var code = Main.run(List.of(arguments), new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8)),
                output, new PrintStream(error, true, StandardCharsets.UTF_8), Terminal.NO,
                EngineOptions.builder().directory(directory.resolve("spill")).build());
        return new Run(code, output.toString(StandardCharsets.UTF_8), error.toString(StandardCharsets.UTF_8));
    }

    private Run script(final String text) throws IOException {
        return run("", "-o", "csv", "-f", Files.writeString(directory.resolve("s.sql"), text).toString());
    }

    /**
     * A {@code DROP VIEW} inside an {@code E'...'} literal never runs: it is one statement, the literal's text, and
     * the view is still there.
     */
    @Test
    void testSQLInsideAnEStringNeverRuns() throws IOException {
        final var result = script("CREATE VIEW v AS SELECT 1 AS a;\nSELECT E'\\'; DROP VIEW v; --' AS note;\n"
                + "SELECT * FROM v;\n");
        assertEquals(new Run(0, "result\nCREATE VIEW v\nnote\n'; DROP VIEW v; --\na\n1\n", ""), result);
    }

    /**
     * The same through a dollar string and a nested comment, which the parser reads as one literal or comment.
     */
    @Test
    void testSQLInsideADollarStringOrANestedCommentNeverRuns() throws IOException {
        final var dollar = script("CREATE VIEW v AS SELECT 1 AS a;\nSELECT $$; DROP VIEW v; $$ AS note;\n"
                + "SELECT * FROM v;\n");
        assertEquals(new Run(0, "result\nCREATE VIEW v\nnote\n; DROP VIEW v; \na\n1\n", ""), dollar);
        final var nested = script("CREATE VIEW v AS SELECT 1 AS a;\n/* /* */ ; DROP VIEW v; */\nSELECT * FROM v;\n");
        assertEquals(new Run(0, "result\nCREATE VIEW v\na\n1\n", ""), nested);
    }

    /**
     * Two valid forms: an escaped quote in an {@code E} string and a {@code ;} in a backtick name.
     */
    @Test
    void testAnEStringAndABacktickNameRunWhole() throws IOException {
        assertEquals(new Run(0, "s\na'b;c\na;b\n1\n", ""), script("SELECT e'a\\'b;c' AS s; SELECT 1 AS `a;b`;"));
        assertEquals(new Run(0, BANNER + "sql>    > s\n\"a'\n;b\"\nsql>    > x`;\n1\nsql> ", ""),
                run("SELECT E'a\\'\n;b' AS s;\nSELECT 1 AS `x``;`\n;\n", "-o", "csv"));
    }

    /**
     * A statement of 40,000 lines reads in linear time, as {@code -f} reads it.
     */
    @Test
    void testAStatementOfManyLinesReadsInLinearTime() {
        final var input = new StringBuilder("SELECT 1 AS a\n");
        for (var line = 0; line < 40_000; line++) {
            // About 400 KB in all, within the parser's 1 MiB.
            input.append("-- line ").append(line).append('\n');
        }
        input.append(";\n");
        final var start = System.nanoTime();
        final var result = run(input.toString(), "-o", "csv");
        final var elapsed = (System.nanoTime() - start) / 1_000_000;
        assertEquals(0, result.code(), result.error());
        assertTrue(result.output().endsWith("a\n1\nsql> "), result.output().substring(result.output().length() - 40));
        assertTrue(elapsed < 3000, elapsed + " ms");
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

package org.libdbm.bigdata.cli;

import com.libdbm.compress.snappy.SnappyCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.libdbm.bigdata.core.internal.Version;
import org.slf4j.Logger;
import picocli.CommandLine;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The CLI launched as a process on the module path, as a JPMS application runs it: {@code target/classes} and the
 * library's dependency jars, without the test classpath or an SLF4J provider. The run prints nothing on stderr: no
 * SLF4J warnings, and no {@code sun.misc.Unsafe} warnings at the first Snappy read, with no JDK option to allow them.
 */
@Timeout(120)
class LaunchTests {

    private static final Path PARQUET = Path.of("src/test/resources/org/libdbm/bigdata/format/parquet");

    /**
     * Where {@code type}'s classes are: a jar, or {@code target/classes}.
     */
    private static String origin(final Class<?> type) {
        try {
            return Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
        } catch (final URISyntaxException error) {
            throw new IllegalStateException(error);
        }
    }

    /**
     * The command that launches the CLI on the module path with {@code arguments}.
     *
     * @param arguments the CLI's arguments
     * @return the command
     */
    static List<String> command(final String... arguments) {
        final var path = Stream.of(Main.class, Logger.class, SnappyCodec.class, CommandLine.class)
                .map(LaunchTests::origin).collect(Collectors.joining(System.getProperty("path.separator")));
        return Stream.concat(Stream.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "--add-modules", "info.picocli", "-p", path, "-m",
                "org.libdbm.bigdata/org.libdbm.bigdata.cli.Main"), Stream.of(arguments)).toList();
    }

    /**
     * Launch the CLI with {@code arguments} in {@code directory}.
     */
    private static Run launch(final Path directory, final String... arguments) throws InterruptedException {
        try {
            final var process = new ProcessBuilder(command(arguments)).directory(directory.toFile()).start();
            process.getOutputStream().close();
            final var output = process.inputReader(StandardCharsets.UTF_8);
            final var error = process.errorReader(StandardCharsets.UTF_8);
            assertTrue(process.waitFor(60, TimeUnit.SECONDS), "the CLI did not end");
            return new Run(process.exitValue(), output.lines().collect(Collectors.joining("\n", "", "\n")),
                    error.lines().collect(Collectors.joining("\n")));
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    @Test
    void testVersionAnswersOnTheModulePath() throws InterruptedException {
        final var result = launch(PARQUET, "--version");
        assertEquals("", result.error());
        assertEquals(0, result.code());
        assertEquals("BigData SQL CLI v" + Version.VALUE + "\nA pure Java SQL engine for data analysis\n",
                result.output());
    }

    /**
     * A Snappy read on the module path, with nothing on stderr: no {@code Unsafe} warning.
     */
    @Test
    void testASnappyParquetQueryAnswersOnTheModulePath() throws InterruptedException {
        final var result = launch(PARQUET, "-o", "csv", "-e",
                "SELECT COUNT(variety) AS n, MAX(variety) AS v FROM 'iris.parquet'");
        assertEquals("", result.error());
        assertEquals(0, result.code());
        assertEquals(List.of("n,v", "150,Virginica"), result.output().lines().limit(2).toList());
    }

    /**
     * One process's exit code and output.
     *
     * @param code   the exit code
     * @param output what went to stdout
     * @param error  what went to stderr
     */
    record Run(int code, String output, String error) {
    }
}

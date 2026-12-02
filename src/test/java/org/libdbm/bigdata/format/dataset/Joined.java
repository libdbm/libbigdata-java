package org.libdbm.bigdata.format.dataset;

import org.libdbm.bigdata.core.Err;
import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Ok;
import org.libdbm.bigdata.core.Table;
import org.libdbm.bigdata.scan.ScanOptions;
import org.libdbm.bigdata.storage.LocalStorage;
import org.libdbm.bigdata.storage.Location;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Reads a local dataset eagerly, both caps off, in a child JVM of a given heap, so a join that holds two copies of
 * the files' rows is shown by the child running out of memory where one that releases each file's columns as they are
 * joined finishes. The child prints {@code ok <rows>}, the failure's kind and message, or
 * {@code THROWN} and what escaped.
 */
public final class Joined {

    /**
     * When a child that has not finished is killed.
     */
    private static final long SECONDS = 60;

    private Joined() {
    }

    /**
     * Reads the dataset at {@code args[0]} and prints the outcome.
     *
     * @param args the dataset's directory
     */
    static void main(final String[] args) {
        String outcome;
        try {
            outcome = switch (new DatasetReader(DatasetOptions.defaults()).read(new LocalStorage(),
                    Location.file(args[0]), ScanOptions.builder().maxRows(null).maxBytes(null).build())) {
                case Ok<Table, ErrorDetails>(var table) -> "ok " + table.size();
                case Err<Table, ErrorDetails>(var error) -> "ERR " + error;
            };
        } catch (final Throwable error) {
            outcome = "THROWN " + error;
        }
        System.out.println(outcome);
    }

    /**
     * The outcome of reading the dataset at {@code directory} in a child JVM of {@code heap}.
     *
     * @param heap      the child's heap option, such as {@code -Xmx160m}
     * @param directory the dataset
     * @return the line the child printed
     */
    public static String read(final String heap, final Path directory) {
        final var java = ProcessHandle.current().info().command().orElseThrow();
        final var path = Stream.of(System.getProperty("java.class.path", ""),
                        System.getProperty("jdk.module.path", ""))
                .flatMap(entries -> Arrays.stream(entries.split(File.pathSeparator)))
                .filter(entry -> !entry.isEmpty()).collect(Collectors.joining(File.pathSeparator));
        try {
            final var process = new ProcessBuilder(java, heap, "-cp", path, Joined.class.getName(),
                    directory.toString()).redirectError(ProcessBuilder.Redirect.DISCARD).start();
            try {
                final var finished = process.waitFor(SECONDS, TimeUnit.SECONDS);
                assertTrue(finished, () -> "the child ran past " + SECONDS + " s");
                final var lines = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8)
                        .strip().split("\n");
                return lines[lines.length - 1];
            } finally {
                process.destroyForcibly();
            }
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(error);
        }
    }
}

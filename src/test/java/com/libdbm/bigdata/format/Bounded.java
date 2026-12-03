package com.libdbm.bigdata.format;

import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.avro.AvroReader;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.csv.CSVReader;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaReader;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.format.json.JSONReader;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;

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
 * Reads one crafted input in a child JVM with a small heap, so a bound that holds only when the reader never allocates
 * past it is shown by the child finishing, where a reader that allocates by a declared size runs out of memory. The
 * child prints two lines: the outcome ({@code ok <rows>}, the failure's kind and message, or {@code THROWN} and what
 * escaped), then {@code ms <n>}, the milliseconds the read took, which must be under {@link #MILLIS}.
 */
public final class Bounded {

    /**
     * The child's heap: the bound on a read's peak resident memory.
     */
    public static final String HEAP = "-Xmx256m";
    /**
     * The most a read may take.
     */
    public static final long MILLIS = 1000;
    /**
     * When a child that has not finished is killed.
     */
    private static final long SECONDS = 30;

    private Bounded() {
    }

    /**
     * Reads {@code args[1]} as {@code args[0]} names: {@code parquet-first} (the first batch of 10 rows),
     * {@code parquet-read}, {@code avro-first} or {@code avro-read}, or
     * {@code delta} (a Delta table), {@code json} or {@code csv}, and prints the outcome and the milliseconds the
     * read took.
     *
     * @param args how to read, and the file
     */
    public static void main(final String[] args) {
        final var storage = new LocalStorage();
        final var location = Location.file(args[1]);
        final var start = System.nanoTime();
        String outcome;
        try {
            outcome = show(switch (args[0]) {
                case "parquet-first" -> first(new ParquetReader(ParquetOptions.defaults()).batches(storage, location,
                        10, ScanOptions.defaults()));
                case "parquet-read" -> new ParquetReader(ParquetOptions.defaults()).read(storage, location,
                        ScanOptions.defaults());
                case "avro-first" -> first(new AvroReader(AvroOptions.defaults()).batches(storage, location, 10,
                        ScanOptions.defaults()));
                case "avro-read" -> new AvroReader(AvroOptions.defaults()).read(storage, location,
                        ScanOptions.defaults());
                case "delta" -> new DeltaReader(DeltaOptions.defaults()).read(storage, location,
                        ScanOptions.defaults());
                case "json" -> new JSONReader(JSONOptions.defaults()).read(storage, location, ScanOptions.defaults());
                case "csv" -> new CSVReader(CSVOptions.defaults()).read(storage, location, ScanOptions.defaults());
                default -> throw new IllegalArgumentException("unknown read: " + args[0]);
            });
        } catch (final Throwable error) {
            outcome = "THROWN " + error;
        }
        System.out.println(outcome);
        System.out.println("ms " + (System.nanoTime() - start) / 1_000_000);
    }

    private static Result<Table, ErrorDetails> first(final Stream<Result<Table, ErrorDetails>> batches) {
        try (batches) {
            return batches.findFirst().orElseThrow();
        }
    }

    private static String show(final Result<Table, ErrorDetails> result) {
        return switch (result) {
            case Ok<Table, ErrorDetails>(var table) -> "ok " + table.size();
            case Err<Table, ErrorDetails>(var error) -> error.kind() + " " + error.message();
        };
    }

    /**
     * The outcome of reading {@code file} as {@code how} in a child JVM of {@link #HEAP}, failing the test when the
     * child runs past its time or the read past {@link #MILLIS}.
     *
     * @param how  how to read, as {@link #main} takes it
     * @param file the file
     * @return the outcome the child printed
     */
    public static String read(final String how, final Path file) {
        final var java = ProcessHandle.current().info().command().orElseThrow();
        final var path = Stream.of(System.getProperty("java.class.path", ""),
                System.getProperty("jdk.module.path", ""))
                .flatMap(entries -> Arrays.stream(entries.split(File.pathSeparator)))
                .filter(entry -> !entry.isEmpty()).collect(Collectors.joining(File.pathSeparator));
        try {
            final var process = new ProcessBuilder(java, HEAP, "-cp", path, Bounded.class.getName(), how,
                    file.toString()).redirectError(ProcessBuilder.Redirect.DISCARD).start();
            try {
                final var finished = process.waitFor(SECONDS, TimeUnit.SECONDS);
                assertTrue(finished, () -> how + " of " + file + " ran past " + SECONDS + " s");
                final var lines = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8)
                        .strip().split("\n");
                final var outcome = lines.length < 2 ? lines[lines.length - 1] : lines[lines.length - 2];
                final var last = lines[lines.length - 1];
                assertTrue(last.startsWith("ms "), () -> how + " of " + file + " printed no time: " + outcome);
                final var millis = Long.parseLong(last.substring(3));
                assertTrue(millis < MILLIS, () -> how + " of " + file + " took " + millis + " ms: " + outcome);
                return outcome;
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

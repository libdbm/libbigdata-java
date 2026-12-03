package com.libdbm.bigdata.format.arrow;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URISyntaxException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Hostile Arrow fixtures (the Parquet and Avro ones are in their modules' {@code FuzzTests}) each fail with their
 * message, and mutated Arrow files and streams, read through {@link ArrowReader#read(byte[])}, fail only with domain
 * errors; the mutation runs only when asked ({@code RUN_FUZZ=1}). Every domain error is an Err, so any thrown
 * exception fails the run, as does an Err of another kind. Memory use is left to the JVM's heap limit.
 */
class FuzzTests {

    private static final Logger LOGGER = LoggerFactory.getLogger(FuzzTests.class);

    /**
     * Each Arrow fixture's message.
     */
    private static final Map<String, String> EXPECTED = Map.of(
            "arrow_bad_int_width.arrow", "Arrow int bitWidth",
            "arrow_bad_type_code.arrow", "Invalid Arrow type code",
            "arrow_bad_float_precision.arrow", "Arrow float precision");

    /**
     * The kinds of Err a mutated file may fail with.
     */
    private static final Set<Kind> ACCEPTED = Set.of(Kind.CORRUPT, Kind.UNSUPPORTED, Kind.LIMIT, Kind.INVALID);

    private static final ArrowReader READER = new ArrowReader(ArrowOptions.defaults());

    static Stream<String> names() {
        return EXPECTED.keySet().stream().sorted();
    }

    private static Path hostile() {
        try {
            return Path.of(Objects.requireNonNull(FuzzTests.class.getResource("hostile")).toURI());
        } catch (final URISyntaxException error) {
            throw new IllegalStateException(error);
        }
    }

    /**
     * The seed table: int64, string, float64 and boolean columns with nulls.
     */
    private static Table table(final int rows) {
        final var columns = List.of(
                column("i", DataType.INT64, rows, i -> i % 7 == 0 ? null : (long) i * 1000003),
                column("s", DataType.STRING, rows, i -> i % 5 == 0 ? null : "v" + i % 13),
                column("d", DataType.FLOAT64, rows, i -> i % 3 == 0 ? null : i / 7.0),
                column("b", DataType.BOOLEAN, rows, i -> i % 4 == 0 ? null : i % 2 == 0));
        return ok(Table.of("t", columns, new Schema(columns.stream()
                .map(column -> Field.of(column.name(), column.type(), true)).toList())));
    }

    private static Column column(final String name, final DataType type, final int rows, final Value value) {
        return ok(ListColumn.of(name, type, IntStream.range(0, rows).mapToObj(value::at).toList(), true));
    }

    /**
     * The seeds: this writer's output under each compression, as a file or a stream.
     */
    private static List<byte[]> seeds(final boolean stream) {
        final var location = Location.parse("mem://fuzz/own.arrow").value();
        final var out = new ArrayList<byte[]>();
        for (final var compression : ArrowCompression.values()) {
            final var storage = new MemoryStorage();
            ok(new ArrowWriter(ArrowOptions.builder().stream(stream).compression(compression).build())
                    .write(storage, location, table(300)));
            try (var input = ok(storage.open(location))) {
                out.add(ok(input.read(0, (int) input.length())));
            }
        }
        return out;
    }

    /**
     * A mutant of a seed: bit flips, an extreme byte, a truncation, or an extreme 32-bit length.
     */
    private static byte[] mutate(final byte[] seed, final Random random) {
        final var out = seed.clone();
        switch (random.nextInt(4)) {
            case 0 -> {
                final var flips = 1 + random.nextInt(8);
                for (var k = 0; k < flips; k++) {
                    out[random.nextInt(out.length)] ^= (byte) (1 << random.nextInt(8));
                }
                return out;
            }
            case 1 -> {
                out[random.nextInt(out.length)] = (byte) new int[]{0, 0x7F, 0x80, 0xFF}[random.nextInt(4)];
                return out;
            }
            case 2 -> {
                return Arrays.copyOf(out, random.nextInt(out.length));
            }
            default -> {
                final int[] extremes = {0x7FFFFFFF, 0xFFFFFFFF, 0x80000000, 0, 1, 0x10000};
                ByteBuffer.wrap(out).order(ByteOrder.LITTLE_ENDIAN).putInt(random.nextInt(out.length - 3),
                        extremes[random.nextInt(extremes.length)]);
                return out;
            }
        }
    }

    // 10,000 mutants of the seeds in turn, each failing only with a domain error, each under 2 s.
    private static void run(final String format, final List<byte[]> seeds) throws IOException {
        final var random = new Random(42);
        final var counts = new EnumMap<Kind, Integer>(Kind.class);
        var passed = 0;
        for (var run = 0; run < 10000; run++) {
            final var input = mutate(seeds.get(run % seeds.size()), random);
            final var start = System.nanoTime();
            try {
                if (READER.read(input) instanceof Err<?, ErrorDetails>(ErrorDetails error)) {
                    if (!ACCEPTED.contains(error.kind())) {
                        fail("run " + run + ": " + error + "; input saved to " + keep(input, run));
                    }
                    counts.merge(error.kind(), 1, Integer::sum);
                } else {
                    passed++;
                }
            } catch (final RuntimeException | StackOverflowError error) {
                fail("run " + run + ": " + error + "; input saved to " + keep(input, run), error);
            }
            final var elapsed = (System.nanoTime() - start) / 1_000_000;
            final var number = run;
            assertTrue(elapsed < 2000, () -> "run " + number + " decoded too slowly");
        }
        final var summary = new LinkedHashMap<String, Integer>();
        summary.put("OK", passed);
        counts.forEach((kind, count) -> summary.put(kind.name(), count));
        LOGGER.info("Arrow {} mutation outcomes: {}", format, summary);
    }

    /**
     * Saves a failing input so it can become a hostile fixture; returns where.
     */
    private static Path keep(final byte[] input, final int run) throws IOException {
        return Files.write(Path.of(System.getProperty("java.io.tmpdir"), "fuzz_failure_" + run + ".arrow"), input);
    }

    @Test
    void testEveryFixtureHasAnExpectation() throws IOException {
        try (var files = Files.list(hostile())) {
            assertEquals(EXPECTED.keySet(), files.map(path -> path.getFileName().toString())
                    .collect(Collectors.toSet()));
        }
    }

    @ParameterizedTest
    @MethodSource("names")
    void testNameIsRejected(final String name) {
        try {
            failsWith(READER.read(Files.readAllBytes(hostile().resolve(name))), Kind.CORRUPT, EXPECTED.get(name));
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    @Test
    @Timeout(600)
    void testMutatedArrowFilesFailOnlyWithDomainErrors() throws IOException {
        assumeTrue("1".equals(System.getenv("RUN_FUZZ")), "set RUN_FUZZ=1 to run the mutation fuzz");
        run("file", seeds(false));
    }

    @Test
    @Timeout(600)
    void testMutatedArrowStreamsFailOnlyWithDomainErrors() throws IOException {
        assumeTrue("1".equals(System.getenv("RUN_FUZZ")), "set RUN_FUZZ=1 to run the mutation fuzz");
        run("stream", seeds(true));
    }

    private interface Value {
        Object at(int index);
    }
}

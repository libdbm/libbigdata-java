package com.libdbm.bigdata.format.avro;

import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Avro fuzzing: each hostile Avro fixture is refused with its expected message (the Parquet ones are in
 * {@code format.parquet.FuzzTests}), and a mutation run, which runs only when asked ({@code RUN_FUZZ=1}), reads
 * mutated files through {@link AvroReader#read(byte[])}. Every failure must be an Err of an accepted kind, so any
 * thrown exception fails the run, as does an Err of another kind.
 */
class FuzzTests {

    private static final Logger LOGGER = LoggerFactory.getLogger(FuzzTests.class);

    /**
     * Each hostile Avro fixture's expected message.
     */
    private static final Map<String, String> EXPECTED = Map.of(
            "avro_bad_schema_shape.avro", "Avro schema:",
            "avro_value_budget_across_records.avro", "value budget",
            "avro_deep_schema.avro", "nesting exceeds depth");

    /**
     * The kinds of Err a mutated file may fail with.
     */
    private static final Set<Kind> ACCEPTED = Set.of(Kind.CORRUPT, Kind.UNSUPPORTED, Kind.LIMIT, Kind.INVALID);

    /**
     * The schema of the seed files this writer writes.
     */
    private static final String SCHEMA = "{\"type\":\"record\",\"name\":\"r\",\"fields\":["
            + "{\"name\":\"a\",\"type\":\"long\"},"
            + "{\"name\":\"s\",\"type\":[\"null\",\"string\"]},"
            + "{\"name\":\"xs\",\"type\":{\"type\":\"array\",\"items\":\"int\"}},"
            + "{\"name\":\"m\",\"type\":{\"type\":\"map\",\"values\":\"double\"}}]}";

    private static final AvroReader READER = new AvroReader(AvroOptions.defaults());

    static Stream<String> names() {
        return EXPECTED.keySet().stream().sorted();
    }

    /**
     * The seeds: the fastavro fixture and this writer's output under null and deflate.
     */
    private static List<byte[]> seeds() {
        final var records = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 50; i++) {
            final var record = new HashMap<String, Object>();
            record.put("a", (long) i);
            record.put("s", i % 2 == 0 ? null : "s" + i);
            record.put("xs", List.of(i, i + 1));
            record.put("m", Map.of("k" + i, i / 3.0));
            records.add(record);
        }
        final var out = new ArrayList<byte[]>();
        out.add(OracleTests.bytes("logical_types.avro"));
        for (final var codec : List.of(AvroCodec.NULL, AvroCodec.DEFLATE)) {
            out.add(ok(new AvroWriter(AvroOptions.builder().codec(codec).build()).bytes(SCHEMA, records)));
        }
        return out;
    }

    /**
     * A mutation of {@code seed}: bit flips, an extreme byte, a truncation, or an extreme 32-bit length.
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

    /**
     * Saves a failing input so it can become a hostile fixture; returns where.
     */
    private static Path keep(final byte[] input, final int run) throws IOException {
        return Files.write(Path.of(System.getProperty("java.io.tmpdir"), "fuzz_failure_" + run + ".avro"), input);
    }

    @Test
    void testEveryFixtureHasAnExpectation() throws IOException {
        try (var files = Files.list(OracleTests.root().resolve("hostile"))) {
            assertEquals(EXPECTED.keySet(), files.map(path -> path.getFileName().toString())
                    .collect(Collectors.toSet()));
        }
    }

    @ParameterizedTest
    @MethodSource("names")
    void testNameIsRejected(final String name) {
        failsWith(READER.read(OracleTests.bytes("hostile/" + name)), Kind.CORRUPT, EXPECTED.get(name));
    }

    @Test
    void testMutatedAvroFilesFailOnlyWithDomainErrors() throws IOException {
        assumeTrue("1".equals(System.getenv("RUN_FUZZ")), "set RUN_FUZZ=1 to run the mutation fuzz");
        final var seeds = seeds();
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
            } catch (final RuntimeException error) {
                fail("run " + run + ": " + error + "; input saved to " + keep(input, run), error);
            }
            final var elapsed = (System.nanoTime() - start) / 1_000_000;
            final var number = run;
            assertTrue(elapsed < 2000, () -> "run " + number + " decoded too slowly");
        }
        final var summary = new LinkedHashMap<String, Integer>();
        summary.put("OK", passed);
        counts.forEach((kind, count) -> summary.put(kind.name(), count));
        LOGGER.info("Avro mutation outcomes: {}", summary);
    }
}
